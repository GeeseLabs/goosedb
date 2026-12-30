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

//! Cluster membership types, version validation, heartbeat descriptors, and opaque JSON ID codecs.

use fastant::Instant;
use serde::Deserialize;
use serde::Serialize;

use crate::ControlError;
use crate::cluster::ClusterState;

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

pub(crate) enum WorkerTransport {
    Direct {
        rpc_addr: String,
        observed_generation: Option<u64>,
    },
    Tunnel {
        tunnel_addr: String,
        direct_tcp_addr: Option<String>,
        generation: u64,
    },
}

pub(crate) struct WorkerRegistration {
    pub(crate) worker_id: String,
    pub(crate) http_addr: Option<String>,
    pub(crate) cpu_cores: usize,
    pub(crate) slot_capacity: usize,
    pub(crate) memory_budget_bytes: Option<u64>,
    pub(crate) instance_id: u64,
    pub(crate) build: WorkerBuildInfo,
    pub(crate) transport: WorkerTransport,
}

pub(crate) struct WorkerHeartbeat<'a> {
    pub(crate) worker_id: &'a str,
    pub(crate) generation: Option<u64>,
    pub(crate) active_tasks: usize,
    pub(crate) cpu_cores: Option<usize>,
    pub(crate) cache: Option<goose_io::caching::CacheStats>,
    pub(crate) memory_budget_bytes: Option<u64>,
    pub(crate) shuffle_reservoir: Option<WorkerShuffleReservoirStats>,
}

impl<'a> WorkerHeartbeat<'a> {
    pub(crate) fn basic(
        worker_id: &'a str,
        generation: Option<u64>,
        active_tasks: usize,
        cpu_cores: Option<usize>,
    ) -> Self {
        Self {
            worker_id,
            generation,
            active_tasks,
            cpu_cores,
            cache: None,
            memory_budget_bytes: None,
            shuffle_reservoir: None,
        }
    }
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
    pub fn into_snapshot(self) -> goose_exec::metrics::shuffle::ShuffleReservoirMetricsSnapshot {
        goose_exec::metrics::shuffle::ShuffleReservoirMetricsSnapshot {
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

/// When a heartbeat arrived: `now` orders load samples, `now_ns` decides liveness.
#[derive(Clone, Copy)]
pub(crate) struct HeartbeatAt {
    pub(crate) now: Instant,
    pub(crate) now_ns: u64,
}

/// The current reading of the context's monotonic clock.
pub(crate) fn monotonic_now_ns() -> u64 {
    goose_ir::GlobalContext::current().monotonic_ns()
}

/// Whether the current context runs under a simulation runtime.
pub(crate) fn simulation_active() -> bool {
    goose_ir::runtime::simulation_installed()
        && goose_ir::GlobalContext::current().simulation().is_some()
}

pub(crate) fn duration_ns(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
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
    pub(crate) last_seen: Instant,
    /// Liveness on the context's monotonic clock, so worker timeouts follow virtual
    /// time under a simulation runtime. `last_seen` orders load samples only.
    #[serde(skip, default = "monotonic_now_ns")]
    pub(crate) seen_ns: u64,
    #[serde(skip)]
    pub(crate) drain_sample: Option<Instant>,
    #[serde(skip)]
    pub(crate) maintenance_leases: usize,
}

impl WorkerEntry {
    pub(crate) fn from_registration(
        reg: WorkerRegistration,
        state: WorkerLifecycleState,
        generation: u64,
        now_ms: u64,
        at: HeartbeatAt,
    ) -> Self {
        let (rpc_addr, direct_tcp_addr) = match reg.transport {
            WorkerTransport::Direct { rpc_addr, .. } => {
                let direct = Some(rpc_addr.clone());
                (rpc_addr, direct)
            }
            WorkerTransport::Tunnel {
                tunnel_addr,
                direct_tcp_addr,
                ..
            } => (tunnel_addr, direct_tcp_addr),
        };
        Self {
            slot_capacity: reg.slot_capacity,
            memory_budget_bytes: reg.memory_budget_bytes,
            cache: None,
            shuffle_reservoir: None,
            instance_id: reg.instance_id,
            worker_id: reg.worker_id,
            rpc_addr,
            direct_tcp_addr,
            http_addr: reg.http_addr,
            engine_version: reg.build.engine_version,
            git_sha: reg.build.git_sha,
            protocol_version: reg.build.protocol_version,
            cpu_cores: reg.cpu_cores.max(1),
            active_tasks: 0,
            last_heartbeat_ms: now_ms,
            registered_at_ms: now_ms,
            state,
            generation,
            offline_reason: None,
            last_seen: at.now,
            seen_ns: at.now_ns,
            drain_sample: None,
            maintenance_leases: 0,
        }
    }

    pub(crate) fn touch_heartbeat(&mut self, at: HeartbeatAt, now_ms: u64) {
        self.last_seen = at.now;
        self.seen_ns = at.now_ns;
        self.last_heartbeat_ms = now_ms;
    }

    pub(crate) fn mark_offline(&mut self, reason: &'static str) {
        self.state = WorkerLifecycleState::Offline;
        self.offline_reason = Some(reason);
        goose_io::execution_log::warning("worker_offline", || {
            serde_json::json!({
                "worker_id": self.worker_id, "reason": reason, "generation": self.generation,
                "last_heartbeat_ms": self.last_heartbeat_ms
            })
        });
    }

    pub(crate) fn idle_for_extra_work(&self) -> bool {
        self.active_tasks == 0 && self.maintenance_leases == 0
    }

    pub(crate) fn silent_longer_than(&self, now_ns: u64, timeout: std::time::Duration) -> bool {
        now_ns.saturating_sub(self.seen_ns) > duration_ns(timeout)
    }

    pub(crate) fn stale_at(&self, now_ns: u64, timeout: std::time::Duration) -> bool {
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

    pub use crate::cluster::types::generation_json::serialize;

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
