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

use std::cell::Cell;
use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use serde_json::Value;

use crate::ControlPlane;

pub(crate) fn escape_prometheus_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

pub(crate) fn metric_header(out: &mut String, name: &str, kind: &str, help: &str) {
    writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}").unwrap();
}

pub(crate) fn metric(
    out: &mut String,
    name: &str,
    kind: &str,
    help: &str,
    value: impl std::fmt::Display,
) {
    metric_header(out, name, kind, help);
    writeln!(out, "{name} {value}").unwrap();
}

pub fn write_object_cache_metrics(
    out: &mut String,
    caches: &[(&str, String, goose_io::caching::CacheStats)],
) {
    use std::fmt::Write;

    use goose_io::caching::CacheStats;
    type Family = (
        &'static str,
        &'static str,
        &'static str,
        fn(&CacheStats) -> u64,
    );
    let families: [Family; 15] = [
        (
            "goose_object_cache_l1_hits",
            "counter",
            "Object reads served by the in-memory cache.",
            |s| s.l1_hits,
        ),
        (
            "goose_object_cache_l2_hits",
            "counter",
            "Object reads served by the disk cache.",
            |s| s.l2_hits,
        ),
        (
            "goose_object_cache_l2_misses",
            "counter",
            "Object reads that missed the disk cache.",
            |s| s.l2_misses,
        ),
        (
            "goose_object_cache_l2_read_overloads",
            "counter",
            "Disk cache read overloads.",
            |s| s.l2_read_overloads,
        ),
        (
            "goose_object_cache_metadata_read_admission_fallbacks",
            "counter",
            "Backing-store reads started after metadata cache read admission was rejected.",
            |s| s.metadata_read_admission_fallbacks,
        ),
        (
            "goose_object_cache_scan_read_admission_fallbacks",
            "counter",
            "Backing-store reads started after scan cache read admission was rejected.",
            |s| s.scan_read_admission_fallbacks,
        ),
        (
            "goose_object_cache_l2_read_busy_misses",
            "counter",
            "Disk cache misses while the reader was busy.",
            |s| s.l2_read_busy_misses,
        ),
        (
            "goose_object_cache_l2_read_memory_misses",
            "counter",
            "Disk cache misses while read memory was exhausted.",
            |s| s.l2_read_memory_misses,
        ),
        (
            "goose_object_cache_write_rejections",
            "counter",
            "Object cache writes rejected.",
            |s| s.write_rejections,
        ),
        (
            "goose_object_cache_bypasses",
            "counter",
            "Object reads that bypassed the cache.",
            |s| s.bypasses,
        ),
        (
            "goose_object_cache_managed_memory_bytes",
            "gauge",
            "Bytes currently managed by the object cache.",
            |s| s.managed_memory_bytes as u64,
        ),
        (
            "goose_object_cache_managed_memory_limit_bytes",
            "gauge",
            "Configured managed object cache memory limit in bytes.",
            |s| s.managed_memory_limit_bytes as u64,
        ),
        (
            "goose_object_cache_peak_disk_bytes",
            "gauge",
            "Peak observed object cache disk usage in bytes.",
            |s| s.peak_disk_bytes,
        ),
        (
            "goose_object_cache_inner_get_requests",
            "counter",
            "GET requests sent to the backing object store.",
            |s| s.inner_get_requests,
        ),
        (
            "goose_object_cache_inner_bytes_transferred",
            "counter",
            "Bytes downloaded from the backing object store.",
            |s| s.inner_bytes_transferred,
        ),
    ];
    let labeled: Vec<_> = caches
        .iter()
        .map(|(role, id, stats)| {
            let worker = escape_prometheus_label(id);
            (format!("role=\"{role}\",worker=\"{worker}\""), stats)
        })
        .collect();
    for (name, kind, help, sample) in families {
        metric_header(out, name, kind, help);
        for (labels, stats) in &labeled {
            writeln!(out, "{name}{{{labels}}} {}", sample(stats)).unwrap();
        }
    }
    let name = "goose_object_cache_startup_info";
    metric_header(out, name, "gauge", "Object cache startup mode.");
    for (labels, stats) in labeled {
        let mode = match stats.startup_mode.as_str() {
            "Warm" => "warm",
            "Mixed" => "mixed",
            _ => "cold",
        };
        writeln!(out, "{name}{{{labels},mode=\"{mode}\"}} 1").unwrap();
    }
}

impl ControlPlane {
    pub fn cache_stats(&self) -> Value {
        let workers = self
            .cluster
            .list_workers()
            .into_iter()
            .filter_map(|w| w.cache.map(|s| (w.worker_id, s)))
            .collect::<BTreeMap<_, _>>();
        serde_json::json!({"coordinator":goose_io::caching::process_stats(),"workers":workers})
    }
    pub fn prometheus_metrics(&self) -> String {
        use std::fmt::Write;
        let _context = self.global.enter();
        let mut out = self.cluster.prometheus_metrics();
        metric_header(
            &mut out,
            "goose_build_info",
            "gauge",
            "Coordinator build version.",
        );
        let _ = writeln!(
            out,
            r#"goose_build_info{{version="{}"}} 1"#,
            env!("CARGO_PKG_VERSION")
        );
        let shuffle = goose_io::IoGlobalContext::current()
            .shuffle_metrics
            .snapshot();
        let speculation = goose_exec::ExecGlobalContext::current().speculation();
        let result_cache = self.result_cache.stats();
        for (name, help, value) in [
            (
                "goose_speculative_tasks_launched_total",
                "Backup executions started for straggling stage fragments.",
                speculation.speculative_tasks_launched,
            ),
            (
                "goose_speculative_tasks_won_total",
                "Backup executions that finished before the straggler.",
                speculation.speculative_tasks_won,
            ),
            (
                "goose_result_cache_hits_total",
                "Queries answered from the coordinator result cache.",
                result_cache.hits,
            ),
            (
                "goose_result_cache_misses_total",
                "Cacheable queries without a matching result cache entry.",
                result_cache.misses,
            ),
            (
                "goose_object_shuffle_coalesced_frames_total",
                "Additional committed frames served by an existing segment range read.",
                shuffle.coalesced_ranges,
            ),
            (
                "goose_object_shuffle_read_bytes_total",
                "Shuffle data returned by the object backend on this host.",
                shuffle.bytes_transferred,
            ),
            (
                "goose_object_shuffle_segments_total",
                "Packed map attempts durably sealed on this host.",
                shuffle.sealed_segments,
            ),
            (
                "goose_object_shuffle_aborts_total",
                "Open shuffle writers aborted on this host.",
                shuffle.aborted_uploads,
            ),
            (
                "goose_object_shuffle_429_total",
                "Object shuffle HTTP 429 responses.",
                shuffle.too_many_requests,
            ),
            (
                "goose_object_shuffle_429_retries_total",
                "Object reads retried after HTTP 429.",
                shuffle.retries_after_429,
            ),
            (
                "goose_object_shuffle_range_reads_total",
                "Logical remote segment range reads.",
                shuffle.range_reads,
            ),
            (
                "goose_object_shuffle_503_total",
                "Object shuffle HTTP 503 responses.",
                shuffle.service_unavailable,
            ),
            (
                "goose_object_shuffle_read_retries_total",
                "Object shuffle reads retried after HTTP 503.",
                shuffle.retries_after_503,
            ),
            (
                "goose_object_shuffle_hedges_total",
                "Duplicate reads issued after the observed p95 latency.",
                shuffle.hedged_reads,
            ),
            (
                "goose_object_shuffle_hedge_wins_total",
                "Hedged reads completed first.",
                shuffle.hedge_wins,
            ),
            (
                "goose_queries_total",
                "Query jobs accepted by this coordinator.",
                self.jobs
                    .submitted_jobs
                    .load(std::sync::atomic::Ordering::Relaxed),
            ),
            (
                "goose_spill_bytes_total",
                "Physical spill bytes across successful, failed and cancelled executions.",
                self.spilled_bytes
                    .load(std::sync::atomic::Ordering::Relaxed),
            ),
        ] {
            metric_header(&mut out, name, "counter", help);
            let _ = writeln!(out, "{name} {value}");
        }
        let phases = PlanningTotals::current();
        for phase in PlanningPhase::ALL {
            let (name, help) = phase.family();
            metric(&mut out, name, "counter", help, phases.seconds(phase));
        }
        metric(
            &mut out,
            "goose_result_cache_bytes",
            "gauge",
            "Bytes retained by the coordinator result cache.",
            result_cache.bytes,
        );
        let reads = goose_io::IoGlobalContext::current().wire_reads.snapshot();
        for (name, help, value) in [
            (
                "goose_object_read_inflight",
                "Physical HTTP GET attempts from dispatch until release.",
                u128::from(reads.active),
            ),
            (
                "goose_object_read_peak_inflight",
                "Peak concurrent physical GET attempts on this host.",
                u128::from(reads.peak_active),
            ),
            (
                "goose_object_read_inflight_bytes",
                "Requested range bytes held by physical GET attempts with a known size.",
                reads.requested_bytes,
            ),
            (
                "goose_object_read_peak_inflight_bytes",
                "Peak outstanding requested range bytes on this host.",
                reads.peak_requested_bytes,
            ),
            (
                "goose_object_read_inflight_unknown_size",
                "Outstanding GET attempts without a bounded range.",
                u128::from(reads.active_unknown_size),
            ),
        ] {
            metric(&mut out, name, "gauge", help, value);
        }
        if let Some(p99) = reads.attempt_p99_us {
            metric(
                &mut out,
                "goose_object_read_attempt_p99_microseconds",
                "gauge",
                "Nearest-rank p99 of the last 256 retired GET attempts, including errors and cancellations, excluding admission wait.",
                p99,
            );
        }
        let queues = goose_io::IoGlobalContext::queue_snapshots();
        type QueueValue = fn(&goose_vector::io_scheduler::IoQueueSnapshot) -> u64;
        let queue_metrics: &[(&str, &str, QueueValue)] = &[
            (
                "capacity",
                "Maximum parallel transfers for this resource.",
                |q| q.capacity as u64,
            ),
            (
                "in_flight",
                "Granted slots including grants awaiting their next poll.",
                |q| q.in_flight as u64,
            ),
            (
                "peak_in_flight",
                "Highest concurrent grants since this resource queue was opened.",
                |q| q.peak_in_flight as u64,
            ),
            (
                "waiting",
                "Requests currently waiting in this resource queue.",
                |q| q.queued as u64,
            ),
            (
                "wait_microseconds",
                "Cumulative microseconds spent waiting by completed and cancelled waiters.",
                |q| q.wait_micros,
            ),
        ];
        for (name, help, value) in queue_metrics {
            let _ = writeln!(out, "# HELP goose_io_queue_{name} {help}");
            let _ = writeln!(out, "# TYPE goose_io_queue_{name} gauge");
            for (resource, queue) in &queues {
                let _ = writeln!(
                    out,
                    "goose_io_queue_{name}{{resource=\"{resource}\"}} {}",
                    value(queue)
                );
            }
        }
        let tenants = tenant_utilizations(&self.cluster);
        type Sample = fn(&TenantUtilization) -> String;
        let families: &[(&str, &str, &str, Sample)] = &[
            (
                "goose_tenant_weight",
                "gauge",
                "Current tenant scheduling weight.",
                |r| r.weight.to_string(),
            ),
            (
                "goose_tenant_active_queries",
                "gauge",
                "Queries executing for this tenant.",
                |r| r.active_queries.to_string(),
            ),
            (
                "goose_tenant_leased_slots",
                "gauge",
                "Distributed worker slots leased by this tenant.",
                |r| r.leased_slots.to_string(),
            ),
            (
                "goose_tenant_cpu_seconds_total",
                "counter",
                "Cumulative local driver and distributed worker CPU seconds.",
                |r| (r.cumulative_cpu_ms / 1000.0).to_string(),
            ),
            (
                "goose_tenant_io_bytes_total",
                "counter",
                "Cumulative charged object I/O bytes.",
                |r| r.cumulative_io_bytes.to_string(),
            ),
            (
                "goose_tenant_queries_total",
                "counter",
                "Completed queries for this tenant.",
                |r| r.cumulative_queries.to_string(),
            ),
        ];
        for (name, kind, help, sample) in families {
            metric_header(&mut out, name, kind, help);
            for tenant in &tenants {
                let _ = writeln!(
                    out,
                    r#"{name}{{tenant="{}"}} {}"#,
                    escape_prometheus_label(&tenant.tenant_id),
                    sample(tenant)
                );
            }
        }
        let _ = writeln!(
            out,
            "# HELP goose_draining Whether this coordinator is draining before shutdown (1=draining, 0=active).\n\
             # TYPE goose_draining gauge\n\
             goose_draining {}",
            usize::from(self.is_draining()),
        );
        let mut caches = Vec::new();
        if let Some(coord) = goose_io::caching::process_stats() {
            caches.push(("coordinator", String::new(), coord));
        }
        caches.extend(
            self.cluster
                .list_workers()
                .into_iter()
                .filter_map(|w| w.cache.map(|stats| ("worker", w.worker_id, stats))),
        );
        write_object_cache_metrics(&mut out, &caches);
        out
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

/// Steps between accepting a statement and starting its execution. They run one after another on
/// the statement's thread within `QueryTiming::planning_ns`, which also covers locks, routing
/// and local admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanningPhase {
    /// Elapsed time spent checking and reopening the tables a statement reads.
    SourceRefresh,
    /// Elapsed time until the pool grants workers or settles on local execution.
    WorkerLease,
    /// CPU time of the statement's thread in binding, optimization and physical planning. Hosts
    /// without a thread CPU clock report elapsed time.
    PlannerCpu,
}

impl PlanningPhase {
    pub const ALL: [Self; 3] = [Self::SourceRefresh, Self::WorkerLease, Self::PlannerCpu];

    pub(crate) fn profile_key(self) -> &'static str {
        match self {
            Self::SourceRefresh => "source_refresh_ns",
            Self::WorkerLease => "worker_lease_ns",
            Self::PlannerCpu => "planner_cpu_ns",
        }
    }

    fn family(self) -> (&'static str, &'static str) {
        match self {
            Self::SourceRefresh => (
                "goose_query_source_refresh_seconds_total",
                "Elapsed seconds spent refreshing the tables read by queries.",
            ),
            Self::WorkerLease => (
                "goose_query_worker_lease_seconds_total",
                "Elapsed seconds queries waited for worker leases.",
            ),
            Self::PlannerCpu => (
                "goose_query_planner_cpu_seconds_total",
                "CPU seconds spent binding, optimizing and planning queries.",
            ),
        }
    }

    fn now_ns(self) -> u64 {
        let host = goose_ir::GlobalContext::current();
        match self {
            Self::PlannerCpu => host.thread_cpu_time_ns(),
            Self::SourceRefresh | Self::WorkerLease => None,
        }
        .unwrap_or_else(|| host.monotonic_ns())
    }
}

/// Time one statement spent in each [`PlanningPhase`], summed over its attempts.
#[derive(Default)]
pub(crate) struct PlanningPhases([Cell<u64>; PlanningPhase::ALL.len()]);

impl PlanningPhases {
    /// Charges the time until the guard drops to `phase`, on failure too.
    #[must_use]
    pub(crate) fn enter(&self, phase: PlanningPhase) -> PhaseTimer<'_> {
        PhaseTimer {
            total: &self.0[phase as usize],
            phase,
            started: phase.now_ns(),
        }
    }

    pub(crate) fn total_ns(&self, phase: PlanningPhase) -> u64 {
        self.0[phase as usize].get()
    }

    /// Adds the statement to the totals of this host.
    pub(crate) fn publish(&self) {
        let totals = PlanningTotals::current();
        for (total, phase) in totals.0.iter().zip(&self.0) {
            total.fetch_add(phase.get(), Ordering::Relaxed);
        }
    }
}

pub(crate) struct PhaseTimer<'a> {
    total: &'a Cell<u64>,
    phase: PlanningPhase,
    started: u64,
}

impl Drop for PhaseTimer<'_> {
    fn drop(&mut self) {
        let elapsed = self.phase.now_ns().saturating_sub(self.started);
        self.total.set(self.total.get().saturating_add(elapsed));
    }
}

#[derive(Default)]
struct PlanningTotals([AtomicU64; PlanningPhase::ALL.len()]);

impl PlanningTotals {
    fn current() -> std::sync::Arc<Self> {
        goose_ir::GlobalContext::current().extension_or_init(|_| Self::default())
    }

    fn seconds(&self, phase: PlanningPhase) -> f64 {
        self.0[phase as usize].load(Ordering::Relaxed) as f64 / 1e9
    }
}

// Keep the same bounded idle-tenant retention as the local driver counters,
// independently of the clock used for scheduling.
struct WorkerCpu(parking_lot::Mutex<goose_ir::WfqClock>);

pub(super) fn record_worker_cpu(ns: u64) {
    let tenant = goose_ir::TenantTag::current();
    let cpu = goose_ir::GlobalContext::current()
        .extension_or_init(|_| WorkerCpu(parking_lot::Mutex::new(goose_ir::WfqClock::new(0))));
    let mut clock = cpu.0.lock();
    clock.activate(&tenant);
    clock.charge(&tenant, ns);
    clock.deactivate(&tenant);
}

pub fn tenant_utilizations(cluster: &crate::ClusterState) -> Vec<TenantUtilization> {
    let mut rows = BTreeMap::<String, TenantUtilization>::new();
    // An active layer takes precedence over an idle observation of an earlier weight.
    fn row<'a>(
        rows: &'a mut BTreeMap<String, TenantUtilization>,
        s: &goose_ir::TenantWfqSnapshot,
    ) -> &'a mut TenantUtilization {
        let r = rows
            .entry(s.tenant_id.clone())
            .or_insert_with(|| TenantUtilization {
                tenant_id: s.tenant_id.clone(),
                ..Default::default()
            });
        if s.active_refs > 0 || !r.active() {
            r.weight = u64::from(s.weight);
        }
        r
    }
    for s in goose_io::IoGlobalContext::current().weighted_io.snapshot() {
        let r = row(&mut rows, &s);
        r.active_io_permits = s.active_refs as u64;
        r.cumulative_io_bytes = s.total_cost;
    }
    for s in goose_exec::pool::MorselThreadPool::global().snapshot() {
        let r = row(&mut rows, &s);
        r.active_cpu_tasks = s.active_refs as u64;
        r.cumulative_cpu_ms = s.total_cost as f64 / 1_000_000.0;
    }
    if let Some(cpu) = goose_ir::GlobalContext::current().extension::<WorkerCpu>() {
        for s in cpu.0.lock().snapshot() {
            row(&mut rows, &s).cumulative_cpu_ms += s.total_cost as f64 / 1_000_000.0;
        }
    }
    if let Some(pool) = cluster.pool.get() {
        for (s, queued, leased) in pool.tenant_slots() {
            let r = row(&mut rows, &s);
            r.queued_jobs = queued as u64;
            r.leased_slots = leased as u64;
        }
    }
    for s in cluster.tenant_queries.lock().snapshot() {
        let r = row(&mut rows, &s);
        r.active_queries = s.active_refs as u64;
        r.cumulative_queries = s.completed_ops;
    }
    let weights = rows
        .values()
        .filter(|r| r.active())
        .map(|r| r.weight)
        .sum::<u64>();
    for r in rows.values_mut().filter(|r| r.active()) {
        r.effective_share_pct = r.weight as f64 * 100.0 / weights as f64;
    }
    rows.into_values().collect()
}
