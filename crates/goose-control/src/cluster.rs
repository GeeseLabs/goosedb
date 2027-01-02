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

mod registry;
mod types;

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

#[cfg(feature = "test-utils")]
use goose_exec::PhysicalPlan;
use goose_io::TableSource;
use goose_ir::LogicalPlan;
use parking_lot::RwLock;

pub use self::types::*;
use crate::ControlError;
use crate::history::now_epoch_ms_for_host;
use crate::metrics::metric;

#[derive(Default)]
struct WorkerRegistry {
    active: BTreeMap<String, WorkerEntry>,
    retired: HashMap<String, WorkerEntry>,
    retirement_order: VecDeque<(String, u64)>,
}

impl WorkerRegistry {
    fn active_snapshot(&self, now_ns: u64, timeout: std::time::Duration) -> Vec<WorkerEntry> {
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
    global: RwLock<Arc<goose_ir::GlobalContext>>,
    pub(crate) pool: std::sync::OnceLock<Arc<crate::pool::Pool>>,
    pub(crate) generation: RwLock<crate::ServerGeneration>,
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
        Self::with_global_context(
            scale_out_threshold_bytes,
            goose_ir::GlobalContext::builder_from_host().build(),
        )
    }

    pub fn with_global_context(
        scale_out_threshold_bytes: u64,
        global: Arc<goose_ir::GlobalContext>,
    ) -> Self {
        let seed = global.entropy_u64(goose_ir::runtime::EntropyDomain::Ids);
        let now_ms = now_epoch_ms_for_host(&global);
        Self {
            global: RwLock::new(global),
            pool: Default::default(),
            generation: RwLock::default(),
            workers: RwLock::default(),
            coordinator_id: RwLock::new(String::new()),
            shuffle_uri: RwLock::new(None),
            scale_out_threshold_bytes: AtomicU64::new(scale_out_threshold_bytes),
            stale_timeout_ms: AtomicU64::new(DEFAULT_STALE_TIMEOUT_MS),
            worker_generation: AtomicU64::new(seed),
            active_queries: AtomicUsize::new(0),
            tenant_queries: parking_lot::Mutex::new(goose_ir::WfqClock::new(0)),
            last_activity_ms: AtomicU64::new(now_ms),
        }
    }

    pub(crate) fn global_context(&self) -> Arc<goose_ir::GlobalContext> {
        Arc::clone(&self.global.read())
    }

    pub(crate) fn set_global_context(&self, global: Arc<goose_ir::GlobalContext>) {
        if let Some(pool) = self.pool.get() {
            pool.set_global_context(Arc::clone(&global));
        }
        let now_ms = now_epoch_ms_for_host(&global);
        self.last_activity_ms.store(now_ms, Ordering::Relaxed);
        *self.global.write() = global;
    }

    pub(crate) fn now_epoch_ms(&self) -> u64 {
        now_epoch_ms_for_host(&self.global.read())
    }

    pub(crate) fn monotonic_now_ns(&self) -> u64 {
        monotonic_now_ns(&self.global.read())
    }

    pub fn touch_activity(&self) {
        self.last_activity_ms
            .store(self.now_epoch_ms(), Ordering::Relaxed);
    }

    pub fn idle_elapsed_ms(&self) -> u64 {
        self.now_epoch_ms()
            .saturating_sub(self.last_activity_ms.load(Ordering::Relaxed))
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

    pub fn active_queries(&self) -> usize {
        self.active_queries.load(Ordering::Relaxed)
    }

    pub fn begin_query(self: &Arc<Self>) -> ActiveQueryGuard {
        self.begin_query_for(Default::default())
    }

    pub fn begin_query_for(self: &Arc<Self>, tenant: goose_ir::TenantTag) -> ActiveQueryGuard {
        self.active_queries.fetch_add(1, Ordering::Relaxed);
        self.last_activity_ms
            .store(self.now_epoch_ms(), Ordering::Relaxed);
        self.tenant_queries.lock().activate(&tenant);
        ActiveQueryGuard {
            tenant,
            cluster: Arc::clone(self),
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
        let now = self.now_epoch_ms();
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
            .store(self.cluster.now_epoch_ms(), Ordering::Relaxed);
    }
}

#[cfg(feature = "test-utils")]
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
        if let LogicalPlan::TableScan(scan) = node
            && !goose_session::context::is_builtin_metadata_table(&scan.table_name)
        {
            bytes = bytes.saturating_add(goose_exec::planner::estimate_scan_work_with_stats(
                scan, catalog, stats,
            ));
        }
        Ok::<_, std::convert::Infallible>(())
    });
    bytes
}

#[cfg(feature = "test-utils")]
pub fn estimate_physical_scan_bytes(
    plan: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> u64 {
    let mut bytes = 0u64;
    plan.visit(&mut |node| {
        if let PhysicalPlan::Scan { spec } = node
            && !goose_session::context::is_builtin_metadata_table(&spec.table_name)
        {
            bytes = bytes.saturating_add(goose_exec::planner::estimate_scan_work(spec, catalog));
        }
    });
    bytes
}

/// Reads the host monotonic clock in nanoseconds for cluster timing tests.
#[cfg(feature = "test-utils")]
pub fn monotonic_now_ns_for_test() -> u64 {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    monotonic_now_ns(&host)
}

/// Converts `duration` to saturating nanoseconds for cluster timing tests.
#[cfg(feature = "test-utils")]
pub fn duration_ns_for_test(duration: std::time::Duration) -> u64 {
    duration_ns(duration)
}
