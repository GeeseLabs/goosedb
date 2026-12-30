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

mod prometheus;
mod query;

use std::collections::BTreeMap;

pub(crate) use prometheus::metric;
#[cfg(feature = "test-utils")]
pub use prometheus::write_object_cache_metrics;
pub use query::PlanningPhase;
pub(crate) use query::PlanningPhases;
pub(crate) use query::QueryMetrics;
use serde_json::Value;

use crate::ControlPlane;

impl ControlPlane {
    pub fn cache_stats(&self) -> Value {
        let workers = self
            .cluster
            .list_workers()
            .into_iter()
            .filter_map(|w| w.cache.map(|s| (w.worker_id, s)))
            .collect::<BTreeMap<_, _>>();
        let io = goose_io::IoGlobalContext::of(&self.global);
        serde_json::json!({
            "coordinator": goose_io::caching::process_stats_in(&io),
            "workers": workers,
        })
    }
}

#[derive(Default)]
pub struct TenantUtilization {
    pub tenant_id: String,
    pub weight: u64,
    pub active_queries: u64,
    pub queued_jobs: u64,
    pub leased_slots: u64,
    pub active_cpu_tasks: u64,
    pub active_io_permits: u64,
    pub effective_share_pct: f64,
    pub cumulative_cpu_ms: f64,
    pub cumulative_io_bytes: u64,
    pub cumulative_queries: u64,
}

impl TenantUtilization {
    fn active(&self) -> bool {
        self.active_queries > 0
            || self.queued_jobs > 0
            || self.leased_slots > 0
            || self.active_cpu_tasks > 0
            || self.active_io_permits > 0
    }
}

// Keep the same bounded idle-tenant retention as the local driver counters,
// independently of the clock used for scheduling.
struct WorkerCpu(parking_lot::Mutex<goose_ir::WfqClock>);

impl goose_ir::runtime::Service for WorkerCpu {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.worker_cpu;
}

impl goose_ir::runtime::Service for query::PlanningTotals {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.planning_totals;
}

impl goose_ir::runtime::Service for crate::local_admission::LocalAdmission {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.admission;
}

pub(crate) fn record_worker_cpu(
    host: &goose_ir::GlobalContext,
    tenant: &goose_ir::TenantTag,
    ns: u64,
) {
    let cpu =
        host.extension_or_init(|_| WorkerCpu(parking_lot::Mutex::new(goose_ir::WfqClock::new(0))));
    let mut clock = cpu.0.lock();
    clock.activate(tenant);
    clock.charge(tenant, ns);
    clock.deactivate(tenant);
}

pub fn tenant_utilizations(cluster: &crate::ClusterState) -> Vec<TenantUtilization> {
    let mut rows = BTreeMap::<String, (TenantUtilization, bool)>::new();
    // Fold internal `<tenant>:<class>` WFQ scheduling lanes back onto their external `<tenant>`
    // identity, preferring authoritative external tenant weights over lane-scaled fallbacks.
    fn row<'a>(
        rows: &'a mut BTreeMap<String, (TenantUtilization, bool)>,
        s: &goose_ir::TenantWfqSnapshot,
    ) -> &'a mut TenantUtilization {
        let (base_id, lane_class) = crate::WorkloadClass::strip_lane_suffix(&s.tenant_id);
        let (r, has_external_weight) = rows.entry(base_id.to_owned()).or_insert_with(|| {
            (
                TenantUtilization {
                    tenant_id: base_id.to_owned(),
                    ..Default::default()
                },
                false,
            )
        });
        if let Some(class) = lane_class {
            if !*has_external_weight && r.weight == 0 {
                let class_w = u64::from(class.weight());
                let approx = (u64::from(s.weight)
                    .saturating_mul(u64::from(goose_ir::tenant::DEFAULT_TENANT_WEIGHT))
                    .saturating_add(class_w / 2))
                    / class_w;
                r.weight = approx.clamp(
                    u64::from(goose_ir::tenant::MIN_TENANT_WEIGHT),
                    u64::from(goose_ir::tenant::MAX_TENANT_WEIGHT),
                );
            }
        } else if !*has_external_weight || s.active_refs > 0 || !r.active() {
            r.weight = u64::from(s.weight);
            *has_external_weight = true;
        }
        r
    }
    let host = cluster.global_context();
    for s in goose_io::IoGlobalContext::of(&host).weighted_io.snapshot() {
        let r = row(&mut rows, &s);
        r.active_io_permits = r.active_io_permits.saturating_add(s.active_refs as u64);
        r.cumulative_io_bytes = r.cumulative_io_bytes.saturating_add(s.total_cost);
    }
    for s in goose_exec::pool::MorselThreadPool::for_host(&host).snapshot() {
        let r = row(&mut rows, &s);
        r.active_cpu_tasks = r.active_cpu_tasks.saturating_add(s.active_refs as u64);
        r.cumulative_cpu_ms += s.total_cost as f64 / 1_000_000.0;
    }
    if let Some(cpu) = host.extension::<WorkerCpu>() {
        for s in cpu.0.lock().snapshot() {
            row(&mut rows, &s).cumulative_cpu_ms += s.total_cost as f64 / 1_000_000.0;
        }
    }
    if let Some(pool) = cluster.pool.get() {
        for (s, queued, leased) in pool.tenant_slots() {
            let r = row(&mut rows, &s);
            r.queued_jobs = r.queued_jobs.saturating_add(queued as u64);
            r.leased_slots = r.leased_slots.saturating_add(leased as u64);
        }
    }
    for s in cluster.tenant_queries.lock().snapshot() {
        let r = row(&mut rows, &s);
        r.active_queries = r.active_queries.saturating_add(s.active_refs as u64);
        r.cumulative_queries = r.cumulative_queries.saturating_add(s.completed_ops);
    }
    let mut out: Vec<TenantUtilization> = rows.into_values().map(|(r, _)| r).collect();
    let weights = out
        .iter()
        .filter(|r| r.active())
        .map(|r| r.weight)
        .sum::<u64>();
    for r in out.iter_mut().filter(|r| r.active()) {
        r.effective_share_pct = r.weight as f64 * 100.0 / weights as f64;
    }
    out
}
