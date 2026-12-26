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
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_exec::PhysicalPlan;
use goose_io::TableSource;
use goose_ir::LogicalPlan;
use parking_lot::RwLock;

pub use self::types::*;
use crate::ControlError;
use crate::history::now_epoch_ms;
use crate::metrics::metric;

/// Manages registered workers, heartbeats, graceful drain, stale eviction,
/// adaptive scale-up-first routing, and cluster metrics.
pub struct ClusterState {
    pub(crate) pool: std::sync::OnceLock<Arc<crate::pool::Pool>>,
    pub(super) generation: RwLock<crate::ServerGeneration>,
    workers: RwLock<BTreeMap<String, WorkerEntry>>,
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
            workers: RwLock::new(BTreeMap::new()),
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

    pub fn cluster_metrics(&self) -> ClusterMetrics {
        let workers = self.list_workers();
        self.cluster_metrics_for(&workers)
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
