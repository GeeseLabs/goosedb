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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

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
use crate::routing::WorkerDemand;

/// Default concurrent slot capacity per worker when `auto_slots_per_worker` is disabled.
pub const DEFAULT_SLOTS_PER_WORKER: usize = 4;

const AGING_THRESHOLD_NS: u64 = 30 * 1_000_000_000;

/// Slot, scan-size, affinity, and memory demand passed to pool admission.
#[derive(Clone, Copy, Debug)]
pub struct PoolAcquireRequest<'a> {
    pub need: usize,
    pub bytes: u64,
    pub affinity_keys: &'a [String],
    pub estimated_memory_bytes: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PoolConfig {
    pub scale_out_threshold_bytes: u64,
    /// Above this estimated scan size, a remote worker lease is required.
    pub max_local_scan_bytes: Option<u64>,
    pub target_bytes_per_worker: u64,
    pub slots_per_worker: usize,
    /// When true, derive per-worker slot concurrency from each worker's advertised
    /// `slot_capacity`, `cpu_cores`, and `memory_budget_bytes`.
    #[serde(default)]
    pub auto_slots_per_worker: bool,
    pub oom_retry_enabled: bool,
    /// Optional fallback per-worker memory budget when a worker does not advertise its own.
    #[serde(default)]
    pub default_worker_memory_bytes: Option<u64>,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            scale_out_threshold_bytes: crate::cluster::DEFAULT_SCALE_OUT_THRESHOLD_BYTES,
            max_local_scan_bytes: None,
            target_bytes_per_worker: 256 << 20,
            slots_per_worker: DEFAULT_SLOTS_PER_WORKER,
            auto_slots_per_worker: false,
            oom_retry_enabled: true,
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
        if self.target_bytes_per_worker == 0 || self.slots_per_worker == 0 {
            return Err(exn::Exn::new(ControlError::invalid_sql(
                "Invalid pool slots_per_worker or target bytes",
            )));
        }
        Ok(())
    }

    pub(crate) fn runs_locally_when_cold(&self, bytes: u64) -> bool {
        !self.requires_workers(bytes)
    }

    pub(crate) fn requires_workers(&self, bytes: u64) -> bool {
        self.max_local_scan_bytes.is_some_and(|limit| bytes > limit)
    }

    pub fn needed(&self, distributed: bool, bytes: u64, splits: Option<usize>) -> usize {
        if !distributed || (bytes < self.scale_out_threshold_bytes && !self.requires_workers(bytes))
        {
            return 0;
        }
        usize::try_from(bytes.div_ceil(self.target_bytes_per_worker))
            .unwrap_or(usize::MAX)
            .max(1)
            .min(splits.unwrap_or(usize::MAX).max(1))
    }

    pub fn retry(
        &self,
        read_only: bool,
        used: usize,
        available: usize,
        code: ErrorCode,
    ) -> Option<usize> {
        let retryable = code == ErrorCode::MemoryLimitExceeded;
        (read_only && self.oom_retry_enabled && used > 0 && used < available && retryable)
            .then(|| used.saturating_mul(2).min(available))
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
                .estimated_split_count(goose_vector::ScanPlanRequest::new(
                    scan.projection.as_deref(),
                    &scan.filters,
                    size,
                ))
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
    pub bytes: u64,
    pub since_ns: u64,
}

impl Waiting {
    pub fn priority_at(&self, now_ns: u64) -> (bool, u64) {
        let old = now_ns.saturating_sub(self.since_ns) >= AGING_THRESHOLD_NS;
        (!old, if old { 0 } else { self.bytes })
    }
}

struct ActiveLease {
    tenant: goose_ir::TenantTag,
    width: usize,
}

pub struct State {
    pub clock: goose_ir::WfqClock,
    pub pending: BTreeMap<String, Waiting>,
    tenant_queues: BTreeMap<String, BTreeSet<(u64, String)>>,
    since_order: BTreeSet<(u64, String)>,
    waiters: BTreeMap<String, Arc<Condvar>>,
    active_leases: BTreeMap<String, ActiveLease>,
    leased_slots: BTreeMap<String, usize>,
    leased_memory: BTreeMap<String, u64>,
    stopped: bool,
    epoch: u64,
}

impl Default for State {
    fn default() -> Self {
        Self {
            clock: goose_ir::WfqClock::new(1000),
            pending: Default::default(),
            tenant_queues: Default::default(),
            since_order: Default::default(),
            waiters: Default::default(),
            active_leases: Default::default(),
            leased_slots: Default::default(),
            leased_memory: Default::default(),
            stopped: false,
            epoch: 0,
        }
    }
}

impl State {
    fn enqueue_waiter(&mut self, id: String, waiting: Waiting, wake: Arc<Condvar>) {
        self.tenant_queues
            .entry(waiting.tenant.id().to_owned())
            .or_default()
            .insert((waiting.bytes, id.clone()));
        self.since_order.insert((waiting.since_ns, id.clone()));
        self.waiters.insert(id.clone(), wake);
        self.pending.insert(id, waiting);
    }

    fn dequeue_waiter(&mut self, id: &str) {
        self.waiters.remove(id);
        if let Some(waiting) = self.pending.remove(id) {
            let tenant_id = waiting.tenant.id();
            if let Some(queue) = self.tenant_queues.get_mut(tenant_id) {
                queue.remove(&(waiting.bytes, id.to_owned()));
                if queue.is_empty() {
                    self.tenant_queues.remove(tenant_id);
                }
            }
            self.since_order.remove(&(waiting.since_ns, id.to_owned()));
        }
    }

    pub fn head_at(&self, now_ns: u64) -> Option<&str> {
        if self.waiters.len() == self.pending.len() {
            let mut aged_head: Option<&str> = None;
            for (since_ns, id) in &self.since_order {
                if now_ns.saturating_sub(*since_ns) < AGING_THRESHOLD_NS {
                    break;
                }
                if aged_head.is_none_or(|cur| id.as_str() < cur) {
                    aged_head = Some(id.as_str());
                }
            }
            if aged_head.is_some() {
                return aged_head;
            }
            return self
                .tenant_queues
                .iter()
                .filter_map(|(tenant_id, queue)| {
                    let (bytes, id) = queue.first()?;
                    Some((
                        self.clock.vruntime(tenant_id),
                        tenant_id.as_str(),
                        *bytes,
                        id.as_str(),
                    ))
                })
                .min()
                .map(|(_, _, _, id)| id);
        }
        self.pending
            .iter()
            .min_by_key(|(id, waiting)| {
                let (young, bytes) = waiting.priority_at(now_ns);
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

    fn release_worker_leases(&mut self, leases: &[(String, u64)]) {
        for (id, mem) in leases {
            if let Some(count) = self.leased_slots.get_mut(id) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    self.leased_slots.remove(id);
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
    }
}

pub struct Pool {
    global: parking_lot::RwLock<Arc<goose_ir::GlobalContext>>,
    pub cfg: PoolConfig,
    pub state: Mutex<State>,
    changed: Condvar,
}

pub struct PoolGuard {
    pool: Arc<Pool>,
}

impl Drop for PoolGuard {
    fn drop(&mut self) {
        let mut state = self.pool.state.lock();
        state.stopped = true;
        self.pool.notify(&mut state);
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
        s.dequeue_waiter(&self.job_id);
        s.clock.deactivate(self.tenant);
        self.pool.notify(&mut s);
    }
}

pub struct Lease<'a> {
    tenant: goose_ir::TenantTag,
    granted_ns: u64,
    pool: &'a Pool,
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
        let elapsed_ms = self.pool.monotonic_now_ns().saturating_sub(self.granted_ns) / 1_000_000;
        let mut state = self.pool.state.lock();
        state.active_leases.remove(&self.job_id);
        state.clock.charge(
            &self.tenant,
            (self.leases.len() as u64).saturating_mul(elapsed_ms),
        );
        state.clock.deactivate(&self.tenant);
        state.release_worker_leases(&self.leases);
        self.pool.notify(&mut state);
    }
}

pub enum AcquireOutcome<'a> {
    Leased(Lease<'a>),
    NoWorkers,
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

pub struct PoolMetrics {
    pub queued: usize,
}

impl Pool {
    pub fn start(
        cluster: &Arc<ClusterState>,
        cfg: PoolConfig,
    ) -> exn::Result<PoolGuard, ControlError> {
        cfg.validate()?;
        let pool = Arc::new(Self {
            global: parking_lot::RwLock::new(cluster.global_context()),
            cfg,
            state: Mutex::default(),
            changed: Condvar::new(),
        });
        cluster
            .pool
            .set(pool.clone())
            .map_err(|_| ControlError::cas_conflict("Pool already enabled"))?;
        cluster.set_scale_out_threshold_bytes(pool.cfg.scale_out_threshold_bytes);
        Ok(PoolGuard { pool })
    }

    pub(crate) fn set_global_context(&self, global: Arc<goose_ir::GlobalContext>) {
        *self.global.write() = global;
    }

    fn monotonic_now_ns(&self) -> u64 {
        self.global.read().monotonic_ns()
    }

    fn notify(&self, state: &mut State) {
        state.epoch = state.epoch.wrapping_add(1);
        if state.stopped || state.waiters.len() != state.pending.len() {
            for wake in state.waiters.values() {
                wake.notify_all();
            }
            self.changed.notify_all();
            return;
        }
        if let Some(head_id) = state.head_at(self.monotonic_now_ns())
            && let Some(wake) = state.waiters.get(head_id)
        {
            wake.notify_one();
        }
    }

    pub fn wake(&self) {
        self.notify(&mut self.state.lock())
    }

    pub fn metrics(&self) -> PoolMetrics {
        let state = self.state.lock();
        PoolMetrics {
            queued: state.pending.len(),
        }
    }

    pub fn is_worker_idle(&self, worker: &WorkerEntry) -> bool {
        worker.idle_for_extra_work() && self.state.lock().slots_on(&worker.worker_id) == 0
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

    fn worker_exclusion_reason(
        &self,
        state: &State,
        worker: &WorkerEntry,
        req_mem: u64,
    ) -> Option<&'static str> {
        let limit = self.cfg.effective_worker_slots(worker);
        match worker.state {
            crate::cluster::WorkerLifecycleState::Offline => {
                worker.offline_reason.or(Some("offline"))
            }
            crate::cluster::WorkerLifecycleState::Joining => Some("joining"),
            crate::cluster::WorkerLifecycleState::Draining => Some("draining"),
            _ if state.slots_on(&worker.worker_id) >= limit => Some("slots_leased"),
            _ if limit == 1 && worker.active_tasks > 0 => Some("active_tasks"),
            _ if !self.worker_fits_memory(state, worker, req_mem) => Some("memory_budget"),
            _ => None,
        }
    }

    fn worker_eligible(&self, state: &State, worker: &WorkerEntry, req_mem: u64) -> bool {
        self.worker_exclusion_reason(state, worker, req_mem)
            .is_none()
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
            let slots_full = matches!(
                self.worker_exclusion_reason(state, w, 0),
                Some("slots_leased" | "active_tasks")
            );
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
            .filter(|w| self.worker_eligible(&state, w, req_mem))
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
            0
        } else {
            demand.warm_width(&self.cfg, &workers, idle, demand.cold)
        }
    }

    fn healthy_slot_room(&self, state: &State, healthy: &[WorkerEntry]) -> usize {
        healthy
            .iter()
            .map(|w| {
                self.cfg
                    .effective_worker_slots(w)
                    .saturating_sub(state.slots_on(&w.worker_id))
            })
            .sum()
    }

    #[cfg(feature = "test-utils")]
    pub fn try_publish_warm<'a>(
        &'a self,
        cluster: &'a ClusterState,
        id: &str,
        demand: &WorkerDemand,
        required: usize,
        retry: bool,
    ) -> WarmAdmission<'a> {
        self.try_publish_warm_for(&Default::default(), cluster, id, demand, required, retry)
    }

    pub(crate) fn try_publish_warm_for<'a>(
        &'a self,
        tenant: &goose_ir::TenantTag,
        cluster: &'a ClusterState,
        id: &str,
        demand: &WorkerDemand,
        required: usize,
        retry: bool,
    ) -> WarmAdmission<'a> {
        let mut state = self.state.lock();
        let snapshot = cluster.active_workers();
        let healthy: Vec<_> = snapshot
            .iter()
            .filter(|w| w.state == crate::cluster::WorkerLifecycleState::Healthy)
            .cloned()
            .collect();
        let healthy_count = healthy.len();
        let effective_required = required.min(healthy_count);
        let req_mem = per_worker_memory_bytes(demand.estimated_memory_bytes, effective_required);
        goose_io::execution_log::event("admission_candidates", || {
            serde_json::json!({
                "job_id": id,
                "requested_workers": required,
                "retry": retry,
                "estimated_memory_per_worker": req_mem,
                "candidates": snapshot.iter().map(|w| {
                    let limit = self.cfg.effective_worker_slots(w);
                    serde_json::json!({
                        "worker_id": w.worker_id,
                        "state": w.state,
                        "excluded_reason": self.worker_exclusion_reason(&state, w, req_mem),
                        "rpc_addr": w.rpc_addr,
                        "instance_id": w.instance_id,
                        "leased_slots": state.slots_on(&w.worker_id),
                        "active_tasks": w.active_tasks,
                        "slot_limit": limit,
                        "reserved_memory_bytes": state.memory_on(&w.worker_id),
                        "memory_budget_bytes": self.worker_memory_budget(w)
                    })
                }).collect::<Vec<_>>()
            })
        });
        let (workers, idle) = self.ranked_workers(&state, healthy, &demand.affinity_keys, req_mem);
        let minimum = if retry { required } else { effective_required };
        let room = self.healthy_slot_room(&state, &workers);
        let workers: Vec<_> = workers
            .into_iter()
            .filter(|w| self.worker_eligible(&state, w, req_mem))
            .collect();
        if state.stopped || !state.pending.is_empty() || minimum == 0 || workers.len() < minimum {
            return WarmAdmission::Unavailable;
        }
        if room < minimum {
            return WarmAdmission::Unavailable;
        }
        let width = demand.warm_width(&self.cfg, &workers, idle.min(room), effective_required);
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
                    "job_id": id,
                    "requested_workers": required,
                    "needed_workers": width,
                    "available_workers": chosen.len(),
                    "reason": "partial_warm_grant"
                })
            });
        }
        state.clock.activate(tenant);
        let lease = self.grant(
            &mut state,
            id,
            tenant.clone(),
            final_mem,
            chosen.into_iter(),
        );
        self.notify(&mut state);
        WarmAdmission::Published(lease)
    }

    fn grant<'a>(
        &'a self,
        state: &mut State,
        id: &str,
        tenant: goose_ir::TenantTag,
        req_mem_per_worker: u64,
        workers: impl Iterator<Item = WorkerEntry>,
    ) -> Lease<'a> {
        let mut leases = Vec::new();
        let mut addrs = Vec::new();
        for w in workers {
            let reserved = self.effective_worker_reservation(&w, req_mem_per_worker);
            *state.leased_slots.entry(w.worker_id.clone()).or_insert(0) += 1;
            if reserved > 0 {
                let entry = state.leased_memory.entry(w.worker_id.clone()).or_insert(0);
                *entry = entry.saturating_add(reserved);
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
            },
        );
        Lease {
            tenant,
            granted_ns: self.monotonic_now_ns(),
            pool: self,
            job_id: id.into(),
            leases,
            addrs,
        }
    }

    /// Acquires `need` worker slots without locality hints for pool unit tests.
    #[cfg(feature = "test-utils")]
    pub fn acquire<'a>(
        &'a self,
        cluster: &'a ClusterState,
        id: &str,
        need: usize,
        bytes: u64,
        cancel: Option<&AtomicBool>,
        status: impl FnMut(JobState) -> exn::Result<(), ControlError>,
    ) -> exn::Result<Lease<'a>, ControlError> {
        self.acquire_with_demand(
            cluster,
            id,
            PoolAcquireRequest {
                need,
                bytes,
                affinity_keys: &[],
                estimated_memory_bytes: 0,
            },
            cancel,
            status,
        )
    }

    /// Acquires worker slots for `req` against `cluster` for pool admission tests.
    #[cfg(feature = "test-utils")]
    pub fn acquire_with_demand<'a>(
        &'a self,
        cluster: &'a ClusterState,
        id: &str,
        req: PoolAcquireRequest<'_>,
        cancel: Option<&AtomicBool>,
        status: impl FnMut(JobState) -> exn::Result<(), ControlError>,
    ) -> exn::Result<Lease<'a>, ControlError> {
        match self.acquire_outcome_with_demand(
            Default::default(),
            cluster,
            id,
            req,
            cancel,
            status,
        )? {
            AcquireOutcome::Leased(lease) => Ok(lease),
            AcquireOutcome::NoWorkers => Err(exn::Exn::new(ControlError::transport(
                "No healthy workers available in static cluster",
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
        self.acquire_outcome_with_demand(
            Default::default(),
            cluster,
            id,
            PoolAcquireRequest {
                need,
                bytes,
                affinity_keys: &[],
                estimated_memory_bytes: 0,
            },
            cancel,
            status,
        )
    }

    pub fn acquire_outcome_with_demand<'a>(
        &'a self,
        tenant: goose_ir::TenantTag,
        cluster: &'a ClusterState,
        id: &str,
        req: PoolAcquireRequest<'_>,
        cancel: Option<&AtomicBool>,
        mut status: impl FnMut(JobState) -> exn::Result<(), ControlError>,
    ) -> exn::Result<AcquireOutcome<'a>, ControlError> {
        let mut registration = Registration {
            pool: self,
            tenant: &tenant,
            job_id: id.into(),
            armed: false,
        };
        let my_wake = Arc::new(Condvar::new());
        let mut state = self.state.lock();
        state.clock.activate(&tenant);
        registration.armed = true;
        state.enqueue_waiter(
            id.into(),
            Waiting {
                tenant: tenant.clone(),
                bytes: req.bytes,
                since_ns: self.monotonic_now_ns(),
            },
            Arc::clone(&my_wake),
        );
        self.notify(&mut state);
        let mut previous_status = None;
        let result = loop {
            if state.stopped || cancel.is_some_and(|f| f.load(Ordering::Acquire)) {
                break Err(exn::Exn::new(ControlError::cancelled("Job cancelled")));
            }
            if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
                break Err(exn::Exn::new(ControlError::timeout(
                    "Query timed out waiting for cluster capacity",
                )));
            }
            let healthy = cluster.healthy_workers();
            let healthy_count = healthy.len();
            if healthy_count == 0 {
                break Ok(AcquireOutcome::NoWorkers);
            }
            let head = state.head_at(self.monotonic_now_ns());
            let room = self.healthy_slot_room(&state, &healthy);
            let effective_need = req.need.min(healthy_count);
            if head == Some(id) && room > 0 {
                let req_mem = per_worker_memory_bytes(req.estimated_memory_bytes, effective_need);
                let (ranked, _) =
                    self.ranked_workers(&state, healthy.clone(), req.affinity_keys, req_mem);
                let mut free: Vec<_> = ranked
                    .into_iter()
                    .filter(|w| self.worker_eligible(&state, w, req_mem))
                    .collect();
                if free.len() >= effective_need {
                    free.truncate(effective_need);
                    break Ok(AcquireOutcome::Leased(self.grant(
                        &mut state,
                        id,
                        tenant.clone(),
                        req_mem,
                        free.into_iter(),
                    )));
                }
                if !free.is_empty() {
                    let mut partial = free;
                    let partial_mem = loop {
                        let mem =
                            per_worker_memory_bytes(req.estimated_memory_bytes, partial.len());
                        let before = partial.len();
                        partial.retain(|w| self.worker_fits_memory(&state, w, mem));
                        if partial.is_empty() || partial.len() == before {
                            break mem;
                        }
                    };
                    if !partial.is_empty() {
                        break Ok(AcquireOutcome::Leased(self.grant(
                            &mut state,
                            id,
                            tenant.clone(),
                            partial_mem,
                            partial.into_iter(),
                        )));
                    }
                }
                if state.active_leases.is_empty() && healthy.iter().all(|w| w.idle_for_extra_work())
                {
                    break Ok(AcquireOutcome::NoWorkers);
                }
            }
            if previous_status != Some(JobState::Queued) {
                if let Err(e) = status(JobState::Queued) {
                    break Err(e);
                }
                previous_status = Some(JobState::Queued);
            }
            my_wake.wait_for(&mut state, Duration::from_millis(100));
        };
        if !matches!(result, Ok(AcquireOutcome::Leased(_))) {
            state.clock.deactivate(&tenant);
        }
        state.dequeue_waiter(id);
        self.notify(&mut state);
        registration.armed = false;
        result
    }
}

#[cfg(feature = "test-utils")]
impl PoolGuard {
    /// Exposes the underlying shared worker [`Pool`] for admission unit tests.
    pub fn pool_for_test(&self) -> &Arc<Pool> {
        &self.pool
    }
}
