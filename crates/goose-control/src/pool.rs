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
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;
use std::time::Duration;

use fastant::Instant;
use goose_io::TableSource;
use goose_ir::ErrorCode;
use goose_ir::LogicalPlan;
use parking_lot::Condvar;
use parking_lot::Mutex;
use serde::Deserialize;
use serde::Serialize;

use crate::ClusterState;
use crate::ControlError;
use crate::JobState;
use crate::WorkerEntry;
use crate::WorkerLifecycleState;
use crate::provisioner::PoolWorker;
use crate::provisioner::ProvisioningPlan;
use crate::provisioner::WorkerProvisioner;
use crate::routing::WorkerDemand;

pub const DEFAULT_COLD_SCALE_OUT_THRESHOLD_BYTES: u64 = 1024 * 1024 * 1024;
/// Provisioning demand estimate for workers that have not registered yet.
pub const DEFAULT_SLOTS_PER_WORKER: usize = 4;

fn default_auto_provision() -> bool {
    true
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PoolConfig {
    pub min_workers: usize,
    pub max_workers: usize,
    pub idle_ttl_secs: u64,
    pub scale_out_threshold_bytes: u64,
    /// Above this estimated scan size, a worker lease is required even on a cold pool.
    pub max_local_scan_bytes: Option<u64>,
    /// Ask for speculative capacity while a cold query runs on the coordinator.
    pub prewarm_enabled: bool,
    /// Whether admission may wait for an external provisioner to spawn additional workers.
    /// Static clusters (`false`) execute locally in 0ms when 0 workers are healthy, lease
    /// all available idle workers immediately without waiting `provision_grace_secs`, and
    /// stay `Queued` while healthy workers are busy.
    #[serde(default = "default_auto_provision")]
    pub auto_provision: bool,
    pub cold_scale_out_threshold_bytes: u64,
    pub target_bytes_per_worker: u64,
    pub slots_per_worker: usize,
    /// When true, derive per-worker slot concurrency from each worker's advertised
    /// `slot_capacity`, `cpu_cores`, and `memory_budget_bytes`.
    #[serde(default)]
    pub auto_slots_per_worker: bool,
    pub provision_grace_secs: u64,
    pub provision_timeout_secs: u64,
    pub oom_retry_enabled: bool,
    pub local_fallback_on_timeout: bool,
    /// Optional fallback per-worker memory budget when a worker does not advertise its own.
    #[serde(default)]
    pub default_worker_memory_bytes: Option<u64>,
}
impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            min_workers: 0,
            max_workers: crate::cluster::DEFAULT_MAX_WORKERS,
            idle_ttl_secs: 120,
            scale_out_threshold_bytes: crate::DEFAULT_SCALE_OUT_THRESHOLD_BYTES,
            max_local_scan_bytes: None,
            prewarm_enabled: true,
            auto_provision: true,
            cold_scale_out_threshold_bytes: DEFAULT_COLD_SCALE_OUT_THRESHOLD_BYTES,
            target_bytes_per_worker: 256 << 20,
            slots_per_worker: DEFAULT_SLOTS_PER_WORKER,
            auto_slots_per_worker: false,
            provision_grace_secs: 3,
            provision_timeout_secs: 60,
            oom_retry_enabled: true,
            local_fallback_on_timeout: true,
            default_worker_memory_bytes: None,
        }
    }
}
impl PoolConfig {
    /// Derives per-worker slot concurrency from a worker's advertised slot capacity or hardware
    /// telemetry (`cpu_cores`, `memory_budget_bytes`).
    pub fn derive_worker_slots(
        cpu_cores: usize,
        memory_budget_bytes: Option<u64>,
        advertised_slot_capacity: usize,
    ) -> usize {
        if advertised_slot_capacity > 0 {
            return advertised_slot_capacity.clamp(1, 64);
        }
        let by_cpu = (cpu_cores / 2).max(1);
        let by_mem = memory_budget_bytes
            .filter(|&b| b > 0)
            .map_or(usize::MAX, |b| (b / (256 << 20)).max(1) as usize);
        by_cpu.min(by_mem).clamp(1, 64)
    }

    /// Effective slot limit for `worker`, using hardware-derived capacity when
    /// `auto_slots_per_worker` is enabled and `slots_per_worker` otherwise.
    pub fn effective_worker_slots(&self, worker: &WorkerEntry) -> usize {
        if self.auto_slots_per_worker {
            Self::derive_worker_slots(
                worker.cpu_cores,
                worker
                    .memory_budget_bytes
                    .or(self.default_worker_memory_bytes),
                worker.slot_capacity,
            )
        } else {
            self.slots_per_worker.max(1)
        }
    }

    pub fn validate(&self) -> exn::Result<(), ControlError> {
        if self.min_workers > self.max_workers
            || self.target_bytes_per_worker == 0
            || self.slots_per_worker == 0
        {
            return Err(exn::Exn::new(ControlError::invalid_sql(
                "Invalid pool worker limits, slots_per_worker, or target bytes",
            )));
        }
        Ok(())
    }
    pub fn effective_cold_threshold_bytes(&self) -> u64 {
        self.cold_scale_out_threshold_bytes
            .max(self.scale_out_threshold_bytes)
    }
    pub(super) fn runs_locally_when_cold(&self, bytes: u64) -> bool {
        (!self.auto_provision || bytes < self.effective_cold_threshold_bytes())
            && !self.requires_workers(bytes)
    }
    pub(super) fn requires_workers(&self, bytes: u64) -> bool {
        self.max_local_scan_bytes.is_some_and(|limit| bytes > limit)
    }

    pub fn needed(&self, distributed: bool, bytes: u64, splits: Option<usize>) -> usize {
        if !distributed
            || self.max_workers == 0
            || (bytes < self.scale_out_threshold_bytes && !self.requires_workers(bytes))
        {
            return 0;
        }
        usize::try_from(bytes.div_ceil(self.target_bytes_per_worker))
            .unwrap_or(usize::MAX)
            .max(1)
            .min(self.max_workers)
            .min(splits.unwrap_or(usize::MAX).max(1))
    }
    pub fn retry(&self, read_only: bool, used: usize, code: ErrorCode) -> Option<usize> {
        let retryable = code == ErrorCode::MemoryLimitExceeded;
        (read_only && self.oom_retry_enabled && used > 0 && used < self.max_workers && retryable)
            .then(|| used.saturating_mul(2).min(self.max_workers))
    }
}
pub fn split_count(
    plan: &LogicalPlan,
    catalog: &std::collections::HashMap<String, Arc<dyn TableSource>>,
    size: usize,
) -> Option<usize> {
    let mut total = 0usize;
    plan.try_visit(&mut |node| -> Result<(), ()> {
        if let LogicalPlan::TableScan(scan) = node {
            let count = catalog
                .get(&scan.table_name)
                .ok_or(())?
                .estimated_split_count(scan.projection.as_deref(), &scan.filters, size)
                .map_err(|_| ())?;
            total = total.saturating_add(count);
        }
        Ok(())
    })
    .ok()?;
    Some(total)
}
pub struct Waiting {
    pub tenant: goose_ir::TenantTag,
    pub need: usize,
    pub bytes: u64,
    pub since: Instant,
}
impl Waiting {
    pub fn priority_at(&self, now: Instant) -> (bool, u64) {
        let old = now.saturating_duration_since(self.since) >= Duration::from_secs(30);
        (!old, if old { 0 } else { self.bytes })
    }
}
struct PrewarmHint {
    workers: usize,
    expires_at: Instant,
}
struct ActiveLease {
    tenant: goose_ir::TenantTag,
    width: usize,
    provisioning_target: usize,
    total_reserved_memory: u64,
}
pub struct State {
    pub clock: goose_ir::WfqClock,
    pub pending: BTreeMap<String, Waiting>,
    pending_memory: BTreeMap<String, u64>,
    active_leases: BTreeMap<String, ActiveLease>,
    leased_slots: BTreeMap<String, usize>,
    leased_memory: BTreeMap<String, u64>,
    prewarm: Option<PrewarmHint>,
    stopped: bool,
    epoch: u64,
    pub provisioning: BTreeSet<String>,
}
impl Default for State {
    fn default() -> Self {
        Self {
            clock: goose_ir::WfqClock::new(1000),
            pending: Default::default(),
            pending_memory: Default::default(),
            active_leases: Default::default(),
            leased_slots: Default::default(),
            leased_memory: Default::default(),
            prewarm: None,
            stopped: false,
            epoch: 0,
            provisioning: Default::default(),
        }
    }
}
impl State {
    fn head(&self) -> Option<&str> {
        self.head_at(Instant::now())
    }

    pub fn head_at(&self, now: Instant) -> Option<&str> {
        self.pending
            .iter()
            .min_by_key(|(id, waiting)| {
                let (young, bytes) = waiting.priority_at(now);
                (
                    young,
                    if young {
                        self.clock.vruntime(waiting.tenant.id())
                    } else {
                        0
                    },
                    if young { waiting.tenant.id() } else { "" },
                    bytes,
                    *id,
                )
            })
            .map(|(id, _)| id.as_str())
    }

    fn slots_on(&self, worker_id: &str) -> usize {
        self.leased_slots.get(worker_id).copied().unwrap_or(0)
    }

    fn memory_on(&self, worker_id: &str) -> u64 {
        self.leased_memory.get(worker_id).copied().unwrap_or(0)
    }

    fn total_leased_slots(&self) -> usize {
        self.leased_slots
            .values()
            .copied()
            .fold(0, usize::saturating_add)
    }

    fn active_prewarm_workers(&self) -> usize {
        self.prewarm
            .as_ref()
            .filter(|hint| Instant::now() < hint.expires_at)
            .map_or(0, |hint| hint.workers)
    }

    #[cfg(feature = "test-utils")]
    pub fn demand(&self, limits: &PoolConfig) -> usize {
        self.demand_with_workers(limits, &[])
    }

    fn demand_with_workers(&self, limits: &PoolConfig, workers: &[WorkerEntry]) -> usize {
        let max_single_job_need = self
            .active_leases
            .values()
            .map(|lease| lease.provisioning_target)
            .chain(self.pending.values().map(|job| job.need))
            .max()
            .unwrap_or(0);
        let pending_slots = self
            .pending
            .values()
            .map(|job| job.need)
            .fold(0usize, usize::saturating_add);
        let active_demand = self
            .active_leases
            .values()
            .map(|lease| lease.provisioning_target)
            .fold(0usize, usize::saturating_add);
        let total_slot_demand = active_demand.saturating_add(pending_slots);
        let slots_per_worker = if limits.auto_slots_per_worker {
            let healthy: Vec<_> = workers
                .iter()
                .filter(|w| {
                    matches!(
                        w.state,
                        crate::cluster::WorkerLifecycleState::Healthy
                            | crate::cluster::WorkerLifecycleState::Joining
                    )
                })
                .collect();
            if healthy.is_empty() {
                limits.slots_per_worker.max(1)
            } else {
                healthy
                    .iter()
                    .map(|w| limits.effective_worker_slots(w))
                    .sum::<usize>()
                    .div_ceil(healthy.len())
                    .max(1)
            }
        } else {
            limits.slots_per_worker.max(1)
        };
        let slot_workers = total_slot_demand.div_ceil(slots_per_worker);
        let effective_budget = limits
            .default_worker_memory_bytes
            .filter(|&budget| budget > 0)
            .or_else(|| {
                workers
                    .iter()
                    .filter(|w| {
                        matches!(
                            w.state,
                            WorkerLifecycleState::Joining | WorkerLifecycleState::Healthy
                        )
                    })
                    .filter_map(|w| w.memory_budget_bytes.filter(|&b| b > 0))
                    .min()
            });
        let mem_workers = effective_budget.map_or(0, |budget| {
            let active_mem = self
                .active_leases
                .values()
                .map(|lease| lease.total_reserved_memory)
                .fold(0u64, u64::saturating_add);
            let pending_mem = self
                .pending_memory
                .values()
                .copied()
                .fold(0u64, u64::saturating_add);
            usize::try_from(active_mem.saturating_add(pending_mem).div_ceil(budget))
                .unwrap_or(usize::MAX)
        });
        let prewarm_workers = self.active_prewarm_workers();
        max_single_job_need
            .max(slot_workers)
            .max(mem_workers)
            .max(prewarm_workers)
            .clamp(limits.min_workers, limits.max_workers)
    }

    fn release_worker_leases(&mut self, leases: &[(String, u64)]) -> Vec<String> {
        let mut now_idle = Vec::new();
        for (id, mem) in leases {
            if let Some(count) = self.leased_slots.get_mut(id) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    self.leased_slots.remove(id);
                    now_idle.push(id.clone());
                }
            }
            if *mem > 0
                && let Some(reserved) = self.leased_memory.get_mut(id)
            {
                *reserved = reserved.saturating_sub(*mem);
                if *reserved == 0 {
                    self.leased_memory.remove(id);
                }
            }
        }
        now_idle
    }
}
pub struct Pool {
    pub cfg: PoolConfig,
    pub(super) name: &'static str,
    url: String,
    pub state: Mutex<State>,
    changed: Condvar,
}
pub struct PoolGuard {
    pool: Arc<Pool>,
    thread: Option<JoinHandle<()>>,
}
impl Drop for PoolGuard {
    fn drop(&mut self) {
        {
            let mut state = self.pool.state.lock();
            state.stopped = true;
            self.pool.notify(&mut state);
        }
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}
/// Armed before invoking user status callbacks or inspecting workers. Declared
/// before the state lock, so unwinding unlocks the pool before rollback.
struct Registration<'a> {
    pool: &'a Pool,
    tenant: &'a goose_ir::TenantTag,
    job_id: String,
    armed: bool,
}
impl Drop for Registration<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut s = self.pool.state.lock();
        s.pending.remove(&self.job_id);
        s.pending_memory.remove(&self.job_id);
        s.provisioning.remove(&self.job_id);
        s.clock.deactivate(self.tenant);
        self.pool.notify(&mut s);
    }
}

pub struct Lease<'a> {
    tenant: goose_ir::TenantTag,
    granted: Instant,
    pool: &'a Pool,
    cluster: &'a ClusterState,
    job_id: String,
    leases: Vec<(String, u64)>,
    pub addrs: Vec<String>,
}
impl Lease<'_> {
    #[cfg(feature = "test-utils")]
    pub fn worker_ids(&self) -> Vec<String> {
        self.leases.iter().map(|(id, _)| id.clone()).collect()
    }
}
impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let mut state = self.pool.state.lock();
        state.active_leases.remove(&self.job_id);
        state.clock.charge(
            &self.tenant,
            (self.leases.len() as u64).saturating_mul(self.granted.elapsed().as_millis() as u64),
        );
        state.clock.deactivate(&self.tenant);
        let now_idle = state.release_worker_leases(&self.leases);
        if !now_idle.is_empty() {
            self.cluster.release_idle(&now_idle);
        }
        self.pool.notify(&mut state);
    }
}
pub enum AcquireOutcome<'a> {
    Leased(Lease<'a>),
    TimedOut,
}
pub enum WarmAdmission<'a> {
    Unavailable,
    Local,
    Published(Lease<'a>),
}
fn per_worker_memory_bytes(total_memory_bytes: u64, width: usize) -> u64 {
    if total_memory_bytes == 0 {
        0
    } else {
        total_memory_bytes.div_ceil(width.max(1) as u64)
    }
}

fn affinity_table_hash(keys: &[String]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"goosedb-worker-affinity-v1");
    for key in keys {
        hasher.update(&(key.len() as u64).to_le_bytes());
        hasher.update(key.as_bytes());
    }
    *hasher.finalize().as_bytes()
}

fn rendezvous_score(table_hash: &[u8; 32], worker_id: &str) -> u64 {
    let mut hasher = blake3::Hasher::new();
    hasher.update(table_hash);
    hasher.update(worker_id.as_bytes());
    let digest = hasher.finalize();
    let bytes = digest.as_bytes();
    u64::from_le_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ])
}

impl Pool {
    fn worker_memory_budget(&self, worker: &WorkerEntry) -> Option<u64> {
        worker
            .memory_budget_bytes
            .or(self.cfg.default_worker_memory_bytes)
            .filter(|&b| b > 0)
    }

    fn effective_worker_reservation(&self, worker: &WorkerEntry, req_mem: u64) -> u64 {
        if req_mem == 0 {
            return 0;
        }
        match self.worker_memory_budget(worker) {
            Some(budget) => req_mem.min(budget),
            None => req_mem,
        }
    }

    fn worker_fits_memory(&self, state: &State, worker: &WorkerEntry, req_mem: u64) -> bool {
        if req_mem == 0 {
            return true;
        }
        let Some(budget) = self.worker_memory_budget(worker) else {
            return true;
        };
        if req_mem > budget {
            // A query whose estimated working set exceeds a single worker's memory limit
            // must wait for an empty worker rather than deadlocking or sharing memory.
            state.slots_on(&worker.worker_id) == 0 && state.memory_on(&worker.worker_id) == 0
        } else {
            state.memory_on(&worker.worker_id).saturating_add(req_mem) <= budget
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn worker_reserved_memory(&self, worker_id: &str) -> u64 {
        self.state.lock().memory_on(worker_id)
    }

    // Rank the same worker snapshot used to grant capacity. A local publication
    // covers the gap before worker heartbeat activity becomes visible.
    fn ranked_workers(
        &self,
        state: &State,
        workers: Vec<WorkerEntry>,
        affinity_keys: &[String],
        req_mem: u64,
    ) -> (Vec<WorkerEntry>, usize) {
        let busy = |w: &WorkerEntry| state.slots_on(&w.worker_id) > 0 || !w.idle_for_extra_work();
        let unfilled = !state.pending.is_empty();
        let idle = if unfilled {
            0
        } else {
            workers.iter().filter(|w| !busy(w)).count()
        };
        let mut workers = workers;
        if affinity_keys.is_empty() {
            workers.sort_by_cached_key(|w| {
                (
                    !self.worker_fits_memory(state, w, req_mem),
                    busy(w),
                    state.slots_on(&w.worker_id),
                    w.active_tasks,
                    std::cmp::Reverse(w.cpu_cores),
                    w.registered_at_ms,
                    w.worker_id.clone(),
                )
            });
            return (workers, idle);
        }

        // Bounded-load rendezvous hashing: consistently select the highest-weight
        // subcluster for a table set while each affinity worker stays within
        // ceil(1.25 * average_load) and below slot/memory limits; overflow to less-loaded
        // workers when preferred nodes are overloaded.
        let table_hash = affinity_table_hash(affinity_keys);
        let n = workers.len().max(1);
        let load = |w: &WorkerEntry| state.slots_on(&w.worker_id).max(w.active_tasks);
        let total_load: usize = workers.iter().map(load).sum();
        let avg_ceil = total_load.div_ceil(n);

        workers.sort_by_cached_key(|w| {
            let slot_limit = self.cfg.effective_worker_slots(w);
            let load_bound = ((total_load.saturating_mul(5)) / (4 * n))
                .max(avg_ceil)
                .min(slot_limit.saturating_sub(1));
            let cur_load = load(w);
            let slots_full = state.slots_on(&w.worker_id) >= slot_limit
                || (slot_limit == 1 && w.active_tasks > 0);
            let mem_blocked = !self.worker_fits_memory(state, w, req_mem);
            let overloaded = slots_full || mem_blocked || cur_load > load_bound;
            let score = rendezvous_score(&table_hash, &w.worker_id);
            (
                mem_blocked,
                slots_full,
                overloaded,
                if overloaded { cur_load } else { 0 },
                std::cmp::Reverse(score),
                cur_load,
                w.worker_id.clone(),
            )
        });
        (workers, idle)
    }

    /// Previews which worker IDs would be selected for a query width and table affinity set.
    #[cfg(feature = "test-utils")]
    pub fn select_workers_preview(
        &self,
        cluster: &ClusterState,
        width: usize,
        affinity_keys: &[String],
        estimated_memory_bytes: u64,
    ) -> Vec<String> {
        let state = self.state.lock();
        let req_mem = per_worker_memory_bytes(estimated_memory_bytes, width);
        let (workers, _) =
            self.ranked_workers(&state, cluster.healthy_workers(), affinity_keys, req_mem);
        workers
            .into_iter()
            .filter(|w| {
                let limit = self.cfg.effective_worker_slots(w);
                state.slots_on(&w.worker_id) < limit
                    && (limit > 1 || w.active_tasks == 0)
                    && self.worker_fits_memory(&state, w, req_mem)
            })
            .take(width)
            .map(|w| w.worker_id)
            .collect()
    }

    pub fn preview_width(&self, cluster: &ClusterState, demand: &WorkerDemand) -> usize {
        if demand.cold == 0 {
            return 0;
        }
        let state = self.state.lock();
        let req_mem = per_worker_memory_bytes(demand.estimated_memory_bytes, demand.cold);
        let (workers, idle) = self.ranked_workers(
            &state,
            cluster.healthy_workers(),
            &demand.affinity_keys,
            req_mem,
        );
        if workers.is_empty() {
            demand.cold
        } else {
            demand.warm_width(&self.cfg, &workers, idle, demand.cold)
        }
    }

    pub fn try_publish_warm<'a>(
        &'a self,
        cluster: &'a ClusterState,
        id: &str,
        demand: &WorkerDemand,
        required: usize,
        retry: bool,
    ) -> WarmAdmission<'a> {
        let mut state = self.state.lock();
        let snapshot = cluster.list_workers();
        let req_mem = per_worker_memory_bytes(demand.estimated_memory_bytes, required);
        let reason = |w: &WorkerEntry| {
            let limit = self.cfg.effective_worker_slots(w);
            match w.state {
                crate::cluster::WorkerLifecycleState::Offline => {
                    w.offline_reason.or(Some("offline"))
                }
                crate::cluster::WorkerLifecycleState::Joining => Some("joining"),
                crate::cluster::WorkerLifecycleState::Draining => Some("draining"),
                _ if state.slots_on(&w.worker_id) >= limit => Some("slots_leased"),
                _ if limit == 1 && w.active_tasks > 0 => Some("active_tasks"),
                _ if !self.worker_fits_memory(&state, w, req_mem) => Some("memory_budget"),
                _ => None,
            }
        };
        goose_io::execution_log::event("admission_candidates", || {
            serde_json::json!({
                "job_id":id,"requested_workers":required,"retry":retry,"estimated_memory_per_worker":req_mem,"candidates":snapshot.iter().map(|w| {
                    let limit = self.cfg.effective_worker_slots(w);
                    serde_json::json!({"worker_id":w.worker_id,"state":w.state,"excluded_reason":reason(w),
                        "rpc_addr":w.rpc_addr,"instance_id":w.instance_id,
                        "leased_slots":state.slots_on(&w.worker_id),"active_tasks":w.active_tasks,"slot_limit":limit,
                        "reserved_memory_bytes":state.memory_on(&w.worker_id),
                        "memory_budget_bytes":self.worker_memory_budget(w)})
                }).collect::<Vec<_>>()
            })
        });
        let healthy: Vec<_> = snapshot
            .into_iter()
            .filter(|w| w.state == crate::cluster::WorkerLifecycleState::Healthy)
            .collect();
        let healthy_count = healthy.len();
        let (workers, idle) = self.ranked_workers(&state, healthy, &demand.affinity_keys, req_mem);
        // Cold provisioning can continue while a smaller, already-warm cluster runs
        // its first attempt. Busy workers and retries still require the full grant.
        let minimum = if retry {
            required
        } else {
            required.min(healthy_count)
        };
        let total_slots_cap = if self.cfg.auto_slots_per_worker && !workers.is_empty() {
            let sum_slots: usize = workers
                .iter()
                .map(|w| self.cfg.effective_worker_slots(w))
                .sum();
            let avg_slots = sum_slots.div_ceil(workers.len()).max(1);
            let extra = self.cfg.max_workers.saturating_sub(workers.len());
            sum_slots.saturating_add(extra.saturating_mul(avg_slots))
        } else {
            self.cfg
                .max_workers
                .saturating_mul(self.cfg.slots_per_worker.max(1))
        };
        let workers: Vec<_> = workers
            .into_iter()
            .filter(|w| {
                let w_limit = self.cfg.effective_worker_slots(w);
                state.slots_on(&w.worker_id) < w_limit
                    && (w_limit > 1 || w.active_tasks == 0)
                    && self.worker_fits_memory(&state, w, req_mem)
            })
            .collect();
        if state.stopped || !state.pending.is_empty() || minimum == 0 || workers.len() < minimum {
            return WarmAdmission::Unavailable;
        }
        let room = total_slots_cap.saturating_sub(state.total_leased_slots());
        if room < minimum {
            return WarmAdmission::Unavailable;
        }
        let width = demand.warm_width(&self.cfg, &workers, idle.min(room), required);
        if width == 0 {
            return WarmAdmission::Local;
        }
        let final_mem = per_worker_memory_bytes(demand.estimated_memory_bytes, width);
        let chosen: Vec<_> = workers
            .into_iter()
            .filter(|w| self.worker_fits_memory(&state, w, final_mem))
            .take(width)
            .collect();
        if chosen.len() < width {
            return WarmAdmission::Unavailable;
        }
        if width < required {
            goose_io::execution_log::warning("reduced_worker_count", || {
                serde_json::json!({
                    "job_id":id,"requested_workers":required,"needed_workers":width,
                    "available_workers":chosen.len(),"reason":"partial_warm_grant"
                })
            });
        }
        let tenant = goose_ir::TenantTag::current();
        state.clock.activate(&tenant);
        let lease = self.grant(
            &mut state,
            cluster,
            id,
            tenant,
            required,
            final_mem,
            chosen.into_iter(),
        );
        self.notify(&mut state);
        WarmAdmission::Published(lease)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Grants slot and memory reservations atomically under the pool state lock"
    )]
    fn grant<'a>(
        &'a self,
        state: &mut State,
        cluster: &'a ClusterState,
        id: &str,
        tenant: goose_ir::TenantTag,
        target: usize,
        req_mem_per_worker: u64,
        workers: impl Iterator<Item = WorkerEntry>,
    ) -> Lease<'a> {
        let mut leases = Vec::new();
        let mut addrs = Vec::new();
        let mut total_reserved = 0u64;
        for w in workers {
            let reserved = self.effective_worker_reservation(&w, req_mem_per_worker);
            *state.leased_slots.entry(w.worker_id.clone()).or_insert(0) += 1;
            if reserved > 0 {
                let entry = state.leased_memory.entry(w.worker_id.clone()).or_insert(0);
                *entry = entry.saturating_add(reserved);
                total_reserved = total_reserved.saturating_add(reserved);
            }
            leases.push((w.worker_id, reserved));
            addrs.push(w.rpc_addr);
        }
        state
            .clock
            .charge(&tenant, (leases.len() as u64).saturating_mul(1000));
        state.active_leases.insert(
            id.into(),
            ActiveLease {
                tenant: tenant.clone(),
                width: leases.len(),
                provisioning_target: target,
                total_reserved_memory: total_reserved,
            },
        );
        Lease {
            tenant,
            granted: Instant::now(),
            pool: self,
            cluster,
            job_id: id.into(),
            leases,
            addrs,
        }
    }
}
pub struct PoolMetrics {
    pub plan: ProvisioningPlan,
    pub drain_worker_ids: Vec<String>,
    pub provisioner: &'static str,
    pub provisioning: usize,
    pub queued: usize,
}
impl Pool {
    pub fn start(
        cluster: &Arc<ClusterState>,
        cfg: PoolConfig,
        url: String,
        provisioner: Box<dyn WorkerProvisioner>,
    ) -> exn::Result<PoolGuard, ControlError> {
        cfg.validate()?;
        let pool = Arc::new(Self {
            cfg,
            name: provisioner.name(),
            url,
            state: Mutex::default(),
            changed: Condvar::new(),
        });
        cluster
            .pool
            .set(pool.clone())
            .map_err(|_| ControlError::cas_conflict("Pool already enabled"))?;
        cluster.set_scale_out_threshold_bytes(pool.cfg.scale_out_threshold_bytes);
        let weak = Arc::downgrade(cluster);
        let background = pool.clone();
        let host = goose_ir::GlobalContext::current();
        let thread = std::thread::spawn(move || {
            let _context = host.enter();
            background.reconciler(weak, provisioner)
        });
        Ok(PoolGuard {
            pool,
            thread: Some(thread),
        })
    }
    fn notify(&self, state: &mut State) {
        state.epoch = state.epoch.wrapping_add(1);
        self.changed.notify_all();
    }
    pub fn wake(&self) {
        self.notify(&mut self.state.lock())
    }
    pub fn record_prewarm(&self, workers: usize) {
        let target = workers.min(self.cfg.max_workers);
        if target == 0 {
            return;
        }
        let ttl = Duration::from_secs(self.cfg.provision_timeout_secs.max(1));
        let now = Instant::now();
        let mut state = self.state.lock();
        let prev = state
            .prewarm
            .as_ref()
            .filter(|h| now < h.expires_at)
            .map_or(0, |h| h.workers);
        state.prewarm = Some(PrewarmHint {
            workers: prev.max(target),
            expires_at: now + ttl,
        });
        self.notify(&mut state);
    }
    fn metrics_locked(
        &self,
        state: &State,
        workers: &[WorkerEntry],
        coordinator_id: String,
        coordinator_http_url: Option<String>,
        shuffle_uri: Option<String>,
    ) -> PoolMetrics {
        let demand = state.demand_with_workers(&self.cfg, workers);
        let mut draining: Vec<_> = workers
            .iter()
            .filter(|w| w.state == WorkerLifecycleState::Draining)
            .collect();
        draining.sort_by_key(|w| std::cmp::Reverse((w.registered_at_ms, w.generation)));
        let live = workers
            .iter()
            .filter(|w| {
                matches!(
                    w.state,
                    WorkerLifecycleState::Joining | WorkerLifecycleState::Healthy
                )
            })
            .count();
        let mut plan_workers: Vec<_> = workers
            .iter()
            .filter(|w| w.state != WorkerLifecycleState::Offline)
            .map(|w| PoolWorker {
                releasable: w.state == WorkerLifecycleState::Draining
                    && w.idle_for_extra_work()
                    && state.slots_on(&w.worker_id) == 0,
                worker_id: w.worker_id.clone(),
                generation: w.generation,
                state: w.state,
            })
            .collect();
        plan_workers.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));
        PoolMetrics {
            plan: ProvisioningPlan {
                coordinator_id,
                desired_workers: demand.max(live).min(self.cfg.max_workers),
                min_workers: self.cfg.min_workers,
                max_workers: self.cfg.max_workers,
                workers: plan_workers,
                coordinator_http_url,
                shuffle_uri,
            },
            drain_worker_ids: draining.iter().map(|w| w.worker_id.clone()).collect(),
            provisioner: self.name,
            provisioning: state.provisioning.len(),
            queued: state.pending.len() - state.provisioning.len(),
        }
    }
    pub fn metrics_for(&self, cluster: &ClusterState, workers: &[WorkerEntry]) -> PoolMetrics {
        let state = self.state.lock();
        self.metrics_locked(&state, workers, cluster.coordinator_id(), None, None)
    }

    pub fn provisioning_plan(
        &self,
        cluster: &ClusterState,
        coordinator_id: &str,
    ) -> Option<ProvisioningPlan> {
        // Take the same lock order as admission. A last heartbeat with zero
        // active tasks can fall between two stages of a leased query.
        let state = self.state.lock();
        if state.stopped || !cluster.reconcile_enabled() {
            return None;
        }
        let workers = cluster.list_workers();
        Some(
            self.metrics_locked(&state, &workers, coordinator_id.to_owned(), None, None)
                .plan,
        )
    }

    /// Pending jobs and held worker slots for each tenant in the pool clock.
    pub fn tenant_slots(&self) -> Vec<(goose_ir::TenantWfqSnapshot, usize, usize)> {
        let state = self.state.lock();
        let mut counts = BTreeMap::<&str, (usize, usize)>::new();
        for w in state.pending.values() {
            counts.entry(w.tenant.id()).or_default().0 += 1;
        }
        for lease in state.active_leases.values() {
            counts.entry(lease.tenant.id()).or_default().1 += lease.width;
        }
        state
            .clock
            .snapshot()
            .into_iter()
            .map(|row| {
                let (queued, leased) = counts
                    .get(row.tenant_id.as_str())
                    .copied()
                    .unwrap_or_default();
                (row, queued, leased)
            })
            .collect()
    }
    fn reconciler(&self, cluster: Weak<ClusterState>, provisioner: Box<dyn WorkerProvisioner>) {
        let provisioner: Arc<dyn WorkerProvisioner> = Arc::from(provisioner);
        let mut excess_since = BTreeMap::new();
        let mut sent = None;
        let mut retry = Instant::now();
        let mut next_poll: Option<Instant> = None;
        let poll_interval = provisioner.poll_interval();
        loop {
            let (desired, epoch, can_reconcile) = {
                let mut state = self.state.lock();
                if state.stopped {
                    break;
                }
                let Some(cluster) = cluster.upgrade() else {
                    break;
                };
                if !cluster.reconcile_enabled() {
                    excess_since.clear();
                    (None, state.epoch, false)
                } else {
                    let mut healthy = cluster.healthy_workers();
                    if let Some(hint) = &state.prewarm
                        && (healthy.len() >= hint.workers || Instant::now() >= hint.expires_at)
                    {
                        state.prewarm = None;
                    }
                    let all_workers = cluster.list_workers();
                    let demand = state.demand_with_workers(&self.cfg, &all_workers);
                    healthy.sort_by_key(|w| (w.registered_at_ms, w.generation));
                    let excess = healthy.len().saturating_sub(demand);
                    let mut excess_now = BTreeSet::new();
                    let ttl = Duration::from_secs(self.cfg.idle_ttl_secs);
                    for w in healthy
                        .iter()
                        .skip(self.cfg.min_workers)
                        .rev()
                        .filter(|w| state.slots_on(&w.worker_id) == 0 && w.active_tasks == 0)
                        .take(excess)
                    {
                        let key = (w.worker_id.clone(), w.generation);
                        let since = excess_since.entry(key.clone()).or_insert_with(Instant::now);
                        excess_now.insert(key);
                        if since.elapsed() >= ttl {
                            cluster.drain_if_idle(w, ttl);
                        }
                    }
                    excess_since.retain(|k, _| excess_now.contains(k));
                    (
                        Some(
                            self.metrics_locked(
                                &state,
                                &cluster.list_workers(),
                                cluster.coordinator_id(),
                                (!self.url.is_empty()).then(|| self.url.clone()),
                                cluster.shuffle_uri(),
                            )
                            .plan,
                        ),
                        state.epoch,
                        true,
                    )
                }
            };
            if !can_reconcile {
                // Reset cached reconcile state so promoting to Leader immediately reconciles.
                sent = None;
                next_poll = None;
            } else if let Some(desired) = desired {
                let now = Instant::now();
                let poll_due = next_poll.is_some_and(|at| now >= at);
                if (sent.as_ref() != Some(&desired) || poll_due) && retry <= now {
                    let prov = Arc::clone(&provisioner);
                    let desired_clone = desired.clone();
                    match goose_io::run_io(async move { prov.reconcile(&desired_clone).await }) {
                        Ok(()) => {
                            sent = Some(desired);
                            next_poll = poll_interval.map(|interval| Instant::now() + interval);
                        }
                        Err(e) => {
                            log::warn!("Pool reconcile failed: {e}");
                            retry = Instant::now() + Duration::from_secs(1);
                            sent = None;
                            next_poll = None;
                        }
                    }
                }
            }
            let mut state = self.state.lock();
            if !state.stopped && state.epoch == epoch {
                self.changed
                    .wait_for(&mut state, Duration::from_millis(200));
            }
        }
    }
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn acquire<'a>(
        &'a self,
        cluster: &'a ClusterState,
        id: &str,
        need: usize,
        bytes: u64,
        cancel: Option<&AtomicBool>,
        status: impl FnMut(JobState) -> exn::Result<(), ControlError>,
    ) -> exn::Result<Lease<'a>, ControlError> {
        self.acquire_with_demand(cluster, id, need, bytes, &[], 0, cancel, status)
    }

    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    #[expect(
        clippy::too_many_arguments,
        reason = "Test helper exposing table affinity and memory reservation admission"
    )]
    pub fn acquire_with_demand<'a>(
        &'a self,
        cluster: &'a ClusterState,
        id: &str,
        need: usize,
        bytes: u64,
        affinity_keys: &[String],
        estimated_memory_bytes: u64,
        cancel: Option<&AtomicBool>,
        status: impl FnMut(JobState) -> exn::Result<(), ControlError>,
    ) -> exn::Result<Lease<'a>, ControlError> {
        match self.acquire_outcome_with_demand(
            cluster,
            id,
            need,
            bytes,
            affinity_keys,
            estimated_memory_bytes,
            cancel,
            status,
        )? {
            AcquireOutcome::Leased(lease) => Ok(lease),
            AcquireOutcome::TimedOut => Err(exn::Exn::new(ControlError::transport(
                "Worker provisioning timed out",
            ))),
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn acquire_outcome<'a>(
        &'a self,
        cluster: &'a ClusterState,
        id: &str,
        need: usize,
        bytes: u64,
        cancel: Option<&AtomicBool>,
        status: impl FnMut(JobState) -> exn::Result<(), ControlError>,
    ) -> exn::Result<AcquireOutcome<'a>, ControlError> {
        self.acquire_outcome_with_demand(cluster, id, need, bytes, &[], 0, cancel, status)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Carries slot, memory, and table-affinity requirements through the WFQ admission loop"
    )]
    pub fn acquire_outcome_with_demand<'a>(
        &'a self,
        cluster: &'a ClusterState,
        id: &str,
        need: usize,
        bytes: u64,
        affinity_keys: &[String],
        estimated_memory_bytes: u64,
        cancel: Option<&AtomicBool>,
        mut status: impl FnMut(JobState) -> exn::Result<(), ControlError>,
    ) -> exn::Result<AcquireOutcome<'a>, ControlError> {
        let tenant = goose_ir::TenantTag::current();
        let mut registration = Registration {
            pool: self,
            tenant: &tenant,
            job_id: id.into(),
            armed: false,
        };
        let mut state = self.state.lock();
        state.clock.activate(&tenant);
        registration.armed = true;
        state.pending.insert(
            id.into(),
            Waiting {
                tenant: tenant.clone(),
                need,
                bytes,
                since: Instant::now(),
            },
        );
        if estimated_memory_bytes > 0 {
            state
                .pending_memory
                .insert(id.into(), estimated_memory_bytes);
        }
        self.notify(&mut state);
        let mut previous_status = None;
        let mut provision_started = None;
        let mut first_available = None;
        let slots_limit = self.cfg.slots_per_worker.max(1);
        let max_slots = self.cfg.max_workers.saturating_mul(slots_limit);
        let req_mem = per_worker_memory_bytes(estimated_memory_bytes, need);
        let result = loop {
            if state.stopped || cancel.is_some_and(|f| f.load(Ordering::Acquire)) {
                break Err(exn::Exn::new(ControlError::cancelled("Job cancelled")));
            }
            if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
                break Err(exn::Exn::new(ControlError::timeout(
                    "Query timed out waiting for cluster capacity",
                )));
            }
            let head = state.head();
            let healthy = cluster.healthy_workers();
            let healthy_count = healthy.len();
            let cluster_max_slots = if self.cfg.auto_slots_per_worker && !healthy.is_empty() {
                let avg_slots = healthy
                    .iter()
                    .map(|w| self.cfg.effective_worker_slots(w))
                    .sum::<usize>()
                    .div_ceil(healthy_count);
                let extra = self.cfg.max_workers.saturating_sub(healthy_count);
                healthy
                    .iter()
                    .map(|w| self.cfg.effective_worker_slots(w))
                    .sum::<usize>()
                    .saturating_add(extra.saturating_mul(avg_slots))
            } else {
                max_slots
            };
            let room = cluster_max_slots.saturating_sub(state.total_leased_slots());
            let job_state = if head != Some(id) || room < need || need > self.cfg.max_workers {
                provision_started = None;
                first_available = None;
                JobState::Queued
            } else {
                let (ranked, _) = self.ranked_workers(&state, healthy, affinity_keys, req_mem);
                let mut free: Vec<_> = ranked
                    .into_iter()
                    .filter(|w| {
                        let w_slots = self.cfg.effective_worker_slots(w);
                        state.slots_on(&w.worker_id) < w_slots
                            && (w_slots > 1 || w.active_tasks == 0)
                            && self.worker_fits_memory(&state, w, req_mem)
                    })
                    .collect();
                if free.is_empty() {
                    first_available = None;
                }
                if free.len() >= need {
                    free.truncate(need);
                    break Ok(AcquireOutcome::Leased(self.grant(
                        &mut state,
                        cluster,
                        id,
                        tenant.clone(),
                        free.len(),
                        req_mem,
                        free.into_iter(),
                    )));
                }
                if !self.cfg.auto_provision {
                    if !free.is_empty() {
                        let mut partial = free;
                        let partial_mem = loop {
                            let mem =
                                per_worker_memory_bytes(estimated_memory_bytes, partial.len());
                            let before = partial.len();
                            partial.retain(|w| self.worker_fits_memory(&state, w, mem));
                            if partial.is_empty() || partial.len() == before {
                                break mem;
                            }
                        };
                        if !partial.is_empty() {
                            break Ok(AcquireOutcome::Leased(self.grant(
                                &mut state,
                                cluster,
                                id,
                                tenant.clone(),
                                partial.len(),
                                partial_mem,
                                partial.into_iter(),
                            )));
                        }
                    }
                    if healthy_count > 0 && !state.active_leases.is_empty() {
                        provision_started = None;
                        first_available = None;
                        JobState::Queued
                    } else {
                        break Ok(AcquireOutcome::TimedOut);
                    }
                } else {
                    // If the cluster already has max_workers healthy nodes and active leases hold
                    // memory or slots, queue behind active leases rather than timing out
                    // provisioning.
                    let waiting_for_leases =
                        !state.active_leases.is_empty() && healthy_count >= self.cfg.max_workers;
                    if waiting_for_leases {
                        provision_started = None;
                        first_available = None;
                        JobState::Queued
                    } else {
                        let elapsed = provision_started.get_or_insert_with(Instant::now).elapsed();
                        if !free.is_empty()
                            && first_available.get_or_insert_with(Instant::now).elapsed()
                                >= Duration::from_secs(self.cfg.provision_grace_secs)
                        {
                            let mut partial = free;
                            let partial_mem = loop {
                                let mem =
                                    per_worker_memory_bytes(estimated_memory_bytes, partial.len());
                                let before = partial.len();
                                partial.retain(|w| self.worker_fits_memory(&state, w, mem));
                                if partial.is_empty() || partial.len() == before {
                                    break mem;
                                }
                            };
                            if !partial.is_empty() {
                                break Ok(AcquireOutcome::Leased(self.grant(
                                    &mut state,
                                    cluster,
                                    id,
                                    tenant.clone(),
                                    partial.len(),
                                    partial_mem,
                                    partial.into_iter(),
                                )));
                            }
                        }
                        if elapsed >= Duration::from_secs(self.cfg.provision_timeout_secs) {
                            break Ok(AcquireOutcome::TimedOut);
                        }
                        JobState::Provisioning
                    }
                }
            };
            if previous_status != Some(job_state) {
                if job_state == JobState::Provisioning {
                    state.provisioning.insert(id.into());
                } else {
                    state.provisioning.remove(id);
                }
                if let Err(e) = status(job_state) {
                    break Err(e);
                }
                previous_status = Some(job_state);
            }
            self.changed
                .wait_for(&mut state, Duration::from_millis(100));
        };
        if !matches!(result, Ok(AcquireOutcome::Leased(_))) {
            state.clock.deactivate(&tenant);
        }
        state.pending.remove(id);
        state.pending_memory.remove(id);
        state.provisioning.remove(id);
        self.notify(&mut state);
        registration.armed = false;
        result
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl PoolGuard {
    pub fn pool_for_test(&self) -> &Arc<Pool> {
        &self.pool
    }
}
