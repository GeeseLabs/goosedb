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

//! Worker registration, heartbeats, drain/undrain lifecycle, stale eviction, and probes.

use std::sync::atomic::Ordering;

use fastant::Instant;

use crate::ControlError;
use crate::cluster::ClusterState;
use crate::cluster::WarmWorkerLease;
use crate::cluster::types::HeartbeatAt;
use crate::cluster::types::WorkerEntry;
use crate::cluster::types::WorkerHeartbeat;
use crate::cluster::types::WorkerLifecycleState;
use crate::cluster::types::WorkerRegistration;
use crate::cluster::types::WorkerTransport;
use crate::cluster::types::simulation_active;

impl HeartbeatAt {
    pub(crate) fn now(host: &goose_ir::GlobalContext) -> Self {
        Self {
            now: Instant::now(),
            now_ns: host.monotonic_ns(),
        }
    }
}

impl goose_exec::distributed::cluster::WorkerActivityObserver for ClusterState {
    fn observe(&self, addr: &str, instance: u64, sampled_after: Instant, active: usize) {
        // `sampled_after` is a host timestamp, so under a simulation runtime its order
        // against heartbeats would follow host timing. Load then follows heartbeats only.
        if simulation_active(&self.global_context()) {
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

impl ClusterState {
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
        reg: WorkerRegistration,
    ) -> exn::Result<WorkerEntry, ControlError> {
        let WorkerTransport::Tunnel { generation, .. } = &reg.transport else {
            exn::bail!(ControlError::internal(
                "Expected tunnel transport for register_tunnel_worker"
            ));
        };
        let generation = *generation;
        if !Self::valid_worker_id(&reg.worker_id) {
            exn::bail!(ControlError::invalid_sql(
                "Worker ID must contain only letters, digits, hyphens, underscores or dots"
            ));
        }
        if reg.slot_capacity == 0 {
            exn::bail!(ControlError::invalid_sql(
                "Worker advertised zero physical slots"
            ));
        }
        let now = self.now_epoch_ms();
        let at = HeartbeatAt::now(&self.global_context());
        let mut live = self.workers.write();
        live.evict_stale(at.now_ns, self.stale_timeout());
        if let Some(worker) = live.active.get(&reg.worker_id) {
            match worker.state {
                WorkerLifecycleState::Draining if worker.instance_id == reg.instance_id => {
                    return Err(exn::Exn::new(ControlError::cas_conflict(
                        "Worker ID is already draining",
                    )));
                }
                WorkerLifecycleState::Joining | WorkerLifecycleState::Healthy
                    if worker.instance_id != reg.instance_id =>
                {
                    return Err(exn::Exn::new(ControlError::cas_conflict(
                        "Worker ID is already assigned to another active worker",
                    )));
                }
                _ => {}
            }
        }
        let entry =
            WorkerEntry::from_registration(reg, WorkerLifecycleState::Healthy, generation, now, at);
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
        reg: WorkerRegistration,
    ) -> exn::Result<WorkerEntry, ControlError> {
        let WorkerTransport::Direct {
            ref rpc_addr,
            observed_generation,
        } = reg.transport
        else {
            exn::bail!(ControlError::internal(
                "Expected direct transport for start_worker_registration"
            ));
        };
        Self::validate_worker_endpoint(&reg.worker_id, rpc_addr)?;
        if reg.slot_capacity == 0 {
            exn::bail!(ControlError::invalid_sql(
                "Worker advertised zero physical slots"
            ));
        }
        let now = self.now_epoch_ms();
        let at = HeartbeatAt::now(&self.global_context());
        let mut live = self.workers.write();
        // Compare the pre-probe snapshot before this registration retires stale entries.
        if live
            .active
            .get(&reg.worker_id)
            .map(|entry| entry.generation)
            != observed_generation
        {
            exn::bail!(ControlError::cas_conflict(
                "Worker registration changed during join"
            ));
        }
        live.evict_stale(at.now_ns, self.stale_timeout());
        if live
            .active
            .get(&reg.worker_id)
            .is_some_and(|worker| match worker.state {
                WorkerLifecycleState::Draining => worker.instance_id == reg.instance_id,
                WorkerLifecycleState::Offline => false,
                _ => worker.rpc_addr != *rpc_addr,
            })
        {
            return Err(exn::Exn::new(ControlError::cas_conflict(
                "Worker ID is already assigned to a different or draining worker",
            )));
        }
        if live.active.values().any(|worker| {
            worker.worker_id != reg.worker_id
                && worker.rpc_addr == *rpc_addr
                && worker.state != WorkerLifecycleState::Offline
        }) {
            return Err(exn::Exn::new(ControlError::cas_conflict(
                "RPC address is already assigned to another worker",
            )));
        }
        let generation = self.next_worker_generation();
        let entry =
            WorkerEntry::from_registration(reg, WorkerLifecycleState::Joining, generation, now, at);
        live.register(entry)
    }

    pub(crate) fn finish_worker_registration(
        &self,
        worker: &WorkerEntry,
    ) -> exn::Result<WorkerEntry, ControlError> {
        let at = HeartbeatAt::now(&self.global_context());
        let now_ms = self.now_epoch_ms();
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
        entry.touch_heartbeat(at, now_ms);
        let snapshot = entry.clone();
        drop(live);
        goose_io::execution_log::event("worker_registered", || {
            serde_json::json!({
                "worker_id": snapshot.worker_id,
                "generation": snapshot.generation,
                "instance_id": snapshot.instance_id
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
        let now_ns = self.monotonic_now_ns();
        let mut workers = self.workers.write();
        let entries = workers
            .active
            .values_mut()
            .filter_map(|entry| {
                if entry.state != WorkerLifecycleState::Healthy
                    || entry.silent_longer_than(now_ns, timeout)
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
                                "worker_id": entry.worker_id,
                                "file_category": "socket",
                                "errno": goose_io::execution_log::os_errno(&e.message),
                                "error_code": e.code.as_str()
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
        self.record_heartbeat(WorkerHeartbeat::basic(
            worker_id,
            None,
            active_tasks,
            cpu_cores,
        ))
    }

    pub(crate) fn record_heartbeat(
        &self,
        hb: WorkerHeartbeat<'_>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.record_heartbeat_at(hb, HeartbeatAt::now(&self.global_context()))
    }

    fn record_heartbeat_at(
        &self,
        hb: WorkerHeartbeat<'_>,
        at: HeartbeatAt,
    ) -> exn::Result<WorkerEntry, ControlError> {
        let worker_id = hb.worker_id;
        let timeout = self.stale_timeout();
        let mut guard = self.workers.write();
        let entry = guard.active.get_mut(worker_id).ok_or_else(|| {
            ControlError::not_found(format!("Worker '{worker_id}' is not registered"))
        })?;
        if hb
            .generation
            .is_some_and(|generation| generation != entry.generation)
        {
            return Err(ControlError::not_found(format!(
                "Worker '{worker_id}' registration is stale and must re-register"
            ))
            .into());
        }
        if entry.stale_at(at.now_ns, timeout) {
            entry.mark_offline("heartbeat_timeout");
        }
        if entry.state == WorkerLifecycleState::Offline {
            // A final, generation-fenced load report can confirm drain, but cannot renew liveness.
            if hb.generation.is_some() && hb.active_tasks == 0 {
                entry.active_tasks = 0;
            }
            return Err(ControlError::not_found(format!(
                "Worker '{worker_id}' registration is stale and must re-register"
            ))
            .into());
        }
        let now_ms = self.now_epoch_ms();
        entry.touch_heartbeat(at, now_ms);
        entry.cache = hb.cache;
        entry.active_tasks = hb.active_tasks;
        if let Some(cores) = hb.cpu_cores {
            entry.cpu_cores = cores.max(1);
        }
        if hb.memory_budget_bytes.is_some() {
            entry.memory_budget_bytes = hb.memory_budget_bytes;
        }
        if hb.shuffle_reservoir.is_some() {
            entry.shuffle_reservoir = hb.shuffle_reservoir;
        }
        let snapshot = entry.clone();
        drop(guard);
        self.wake_pool();
        Ok(snapshot)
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

    /// Aggregates three-tier shuffle reservoir metrics across all registered non-offline workers.
    pub fn aggregate_worker_shuffle_reservoir(
        &self,
    ) -> goose_exec::metrics::shuffle::ShuffleReservoirMetricsSnapshot {
        let mut total = goose_exec::metrics::shuffle::ShuffleReservoirMetricsSnapshot::default();
        for w in self.workers.read().active.values() {
            if w.state != WorkerLifecycleState::Offline
                && let Some(snap) = w.shuffle_reservoir
            {
                total.merge_add(&snap.into_snapshot());
            }
        }
        total
    }

    pub fn drain_worker(&self, worker_id: &str) -> exn::Result<WorkerEntry, ControlError> {
        self.drain_worker_generation(worker_id, None)
    }

    pub(crate) fn drain_worker_generation(
        &self,
        worker_id: &str,
        generation: Option<u64>,
    ) -> exn::Result<WorkerEntry, ControlError> {
        let timeout = self.stale_timeout();
        let now_ns = self.monotonic_now_ns();
        let mut guard = self.workers.write();
        let Some(entry) = guard.active.get_mut(worker_id) else {
            if guard
                .retired
                .get(worker_id)
                .is_some_and(|w| generation.is_none_or(|g| g == w.generation))
            {
                exn::bail!(ControlError::conflict(format!(
                    "Worker '{worker_id}' is offline and must re-register"
                )));
            }
            exn::bail!(ControlError::not_found(format!(
                "Worker '{worker_id}' is not registered"
            )));
        };
        if generation.is_some_and(|generation| generation != entry.generation) {
            return Err(exn::Exn::new(ControlError::not_found(format!(
                "Worker '{worker_id}' registration changed"
            ))));
        }
        if entry.stale_at(now_ns, timeout) {
            entry.mark_offline("heartbeat_timeout");
        }
        if entry.state == WorkerLifecycleState::Offline {
            drop(guard);
            self.wake_pool();
            return Err(exn::Exn::new(ControlError::conflict(format!(
                "Worker '{worker_id}' is offline and must re-register"
            ))));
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
        let now_ns = self.monotonic_now_ns();
        let mut guard = self.workers.write();
        let Some(entry) = guard.active.get_mut(worker_id) else {
            if guard
                .retired
                .get(worker_id)
                .is_some_and(|w| generation.is_none_or(|g| g == w.generation))
            {
                exn::bail!(ControlError::conflict(format!(
                    "Worker '{worker_id}' is offline and must re-register"
                )));
            }
            exn::bail!(ControlError::not_found(format!(
                "Worker '{worker_id}' is not registered"
            )));
        };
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
        self.evict_stale_workers_at(self.monotonic_now_ns())
    }

    fn evict_stale_workers_at(&self, now_ns: u64) -> usize {
        let evicted = self
            .workers
            .write()
            .evict_stale(now_ns, self.stale_timeout());
        if evicted > 0 {
            self.wake_pool();
        }
        evicted
    }

    pub(crate) fn stale_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.stale_timeout_ms.load(Ordering::Relaxed))
    }

    pub(crate) fn active_workers(&self) -> Vec<WorkerEntry> {
        let now_ns = self.monotonic_now_ns();
        self.workers
            .read()
            .active_snapshot(now_ns, self.stale_timeout())
    }

    pub fn list_workers(&self) -> Vec<WorkerEntry> {
        let now_ns = self.monotonic_now_ns();
        let workers = self.workers.read();
        let mut snapshot = workers.active_snapshot(now_ns, self.stale_timeout());
        snapshot.extend(workers.retired.values().cloned());
        drop(workers);
        snapshot.sort_unstable_by(|a, b| a.worker_id.cmp(&b.worker_id));
        snapshot
    }

    pub fn healthy_workers(&self) -> Vec<WorkerEntry> {
        let timeout = self.stale_timeout();
        let now_ns = self.monotonic_now_ns();
        self.workers
            .read()
            .active
            .values()
            .filter(|w| {
                w.state == WorkerLifecycleState::Healthy && !w.silent_longer_than(now_ns, timeout)
            })
            .cloned()
            .collect()
    }
}

#[cfg(feature = "test-utils")]
impl ClusterState {
    /// Overrides the cluster's monotonic worker generation counter in tests.
    pub fn set_worker_generation_for_test(&self, generation: u64) {
        self.worker_generation.store(generation, Ordering::Relaxed);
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
        self.start_worker_registration(WorkerRegistration {
            worker_id,
            http_addr,
            cpu_cores: capacity.0,
            slot_capacity: capacity.1,
            memory_budget_bytes: None,
            instance_id,
            build: crate::cluster::types::WorkerBuildInfo::current(),
            transport: WorkerTransport::Direct {
                rpc_addr,
                observed_generation,
            },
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
        self.record_heartbeat(WorkerHeartbeat::basic(
            worker_id,
            generation,
            active_tasks,
            cpu_cores,
        ))
    }

    pub fn heartbeat_with_cache_at_for_test(
        &self,
        worker_id: &str,
        generation: Option<u64>,
        active_tasks: usize,
        cpu_cores: Option<usize>,
        cache: Option<goose_io::caching::CacheStats>,
        at: (Instant, u64),
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.record_heartbeat_at(
            WorkerHeartbeat {
                worker_id,
                generation,
                active_tasks,
                cpu_cores,
                cache,
                memory_budget_bytes: None,
                shuffle_reservoir: None,
            },
            HeartbeatAt {
                now: at.0,
                now_ns: at.1,
            },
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
