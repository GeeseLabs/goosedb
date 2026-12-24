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

use parking_lot::Mutex;
use serde_json::Value;

use crate::ControlPlane;
use crate::QueryStatus;

const QUERY_DURATION_BUCKETS: [f64; 14] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0,
];

/// Coordinator-level query completion, error-code, slow-query, and latency histogram metrics.
pub(crate) struct QueryMetrics {
    buckets: [AtomicU64; QUERY_DURATION_BUCKETS.len() + 1],
    duration_count: AtomicU64,
    duration_sum_us: AtomicU64,
    succeeded: AtomicU64,
    failed: AtomicU64,
    cancelled: AtomicU64,
    slow_queries: AtomicU64,
    errors_by_code: Mutex<BTreeMap<&'static str, u64>>,
}

impl Default for QueryMetrics {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            duration_count: AtomicU64::new(0),
            duration_sum_us: AtomicU64::new(0),
            succeeded: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            cancelled: AtomicU64::new(0),
            slow_queries: AtomicU64::new(0),
            errors_by_code: Mutex::default(),
        }
    }
}

impl QueryMetrics {
    pub(crate) fn record(
        &self,
        duration_secs: f64,
        status: QueryStatus,
        error_code: Option<goose_ir::ErrorCode>,
        slow: bool,
    ) {
        let secs = if duration_secs.is_finite() && duration_secs >= 0.0 {
            duration_secs
        } else {
            0.0
        };
        let us = (secs * 1_000_000.0) as u64;
        self.duration_count.fetch_add(1, Ordering::Relaxed);
        self.duration_sum_us.fetch_add(us, Ordering::Relaxed);
        for (idx, bound) in QUERY_DURATION_BUCKETS.iter().enumerate() {
            if secs <= *bound {
                self.buckets[idx].fetch_add(1, Ordering::Relaxed);
            }
        }
        self.buckets[QUERY_DURATION_BUCKETS.len()].fetch_add(1, Ordering::Relaxed);
        match status {
            QueryStatus::Succeeded => {
                self.succeeded.fetch_add(1, Ordering::Relaxed);
            }
            QueryStatus::Failed => {
                self.failed.fetch_add(1, Ordering::Relaxed);
            }
            QueryStatus::Cancelled => {
                self.cancelled.fetch_add(1, Ordering::Relaxed);
            }
        }
        if slow {
            self.slow_queries.fetch_add(1, Ordering::Relaxed);
        }
        if let Some(code) = error_code {
            let mut errors = self.errors_by_code.lock();
            *errors.entry(code.as_str()).or_insert(0) += 1;
        }
    }

    fn write_prometheus(&self, out: &mut String) {
        metric_header(
            out,
            "goose_query_duration_seconds",
            "histogram",
            "End-to-end SQL query wall duration in seconds.",
        );
        for (idx, bound) in QUERY_DURATION_BUCKETS.iter().enumerate() {
            let count = self.buckets[idx].load(Ordering::Relaxed);
            let _ = writeln!(
                out,
                "goose_query_duration_seconds_bucket{{le=\"{bound}\"}} {count}"
            );
        }
        let inf = self.buckets[QUERY_DURATION_BUCKETS.len()].load(Ordering::Relaxed);
        let _ = writeln!(
            out,
            "goose_query_duration_seconds_bucket{{le=\"+Inf\"}} {inf}"
        );
        let sum_secs = self.duration_sum_us.load(Ordering::Relaxed) as f64 / 1_000_000.0;
        let _ = writeln!(out, "goose_query_duration_seconds_sum {sum_secs}");
        let _ = writeln!(
            out,
            "goose_query_duration_seconds_count {}",
            self.duration_count.load(Ordering::Relaxed)
        );

        metric_header(
            out,
            "goose_queries_completed_total",
            "counter",
            "Completed SQL queries partitioned by terminal status.",
        );
        let _ = writeln!(
            out,
            "goose_queries_completed_total{{status=\"succeeded\"}} {}",
            self.succeeded.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "goose_queries_completed_total{{status=\"failed\"}} {}",
            self.failed.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "goose_queries_completed_total{{status=\"cancelled\"}} {}",
            self.cancelled.load(Ordering::Relaxed)
        );

        metric(
            out,
            "goose_slow_queries_total",
            "counter",
            "Queries exceeding the configured slow-query threshold.",
            self.slow_queries.load(Ordering::Relaxed),
        );

        let errors = self.errors_by_code.lock().clone();
        metric_header(
            out,
            "goose_query_errors_total",
            "counter",
            "Failed or cancelled SQL queries partitioned by typed error code.",
        );
        for (code, count) in errors {
            let _ = writeln!(
                out,
                "goose_query_errors_total{{code=\"{}\"}} {count}",
                escape_prometheus_label(code)
            );
        }
    }
}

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
    let families: [Family; 19] = [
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
            "goose_object_cache_disk_errors",
            "counter",
            "Non-transient disk/cache errors observed during open, read, write, or drain.",
            |s| s.disk_errors,
        ),
        (
            "goose_object_cache_circuit_breaker_trips",
            "counter",
            "Number of times the object cache disk-error circuit breaker tripped open.",
            |s| s.circuit_breaker_trips,
        ),
        (
            "goose_object_cache_circuit_breaker_open",
            "gauge",
            "Whether the object cache disk-error circuit breaker is currently open (1=open, 0=closed).",
            |s| u64::from(s.circuit_breaker_open),
        ),
        (
            "goose_object_cache_fills_suspended",
            "gauge",
            "Whether object cache fills are currently suspended due to spill pressure (1=suspended, 0=active).",
            |s| u64::from(s.fills_suspended),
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
        let queued = self.jobs.queued_job_count();
        let mut out = self.cluster.prometheus_metrics_with_queue(queued);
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
        let mut reservoir = goose_exec::ExecGlobalContext::current().shuffle_reservoir_snapshot();
        reservoir.merge_add(&self.cluster.aggregate_worker_shuffle_reservoir());
        let speculation = goose_exec::ExecGlobalContext::current().speculation();
        let result_cache = self.result_cache.stats();
        for (name, help, value) in [
            (
                "goose_shuffle_reservoir_mem_bytes",
                "Current hot and in-flight shuffle reservoir buffer bytes on this host.",
                reservoir.mem_bytes as u64,
            ),
            (
                "goose_shuffle_reservoir_inflight_local_slots",
                "Current in-flight local spill write slots held by the shuffle reservoir.",
                reservoir.inflight_local_slots as u64,
            ),
            (
                "goose_shuffle_reservoir_inflight_s3_slots",
                "Current in-flight object-store overflow upload slots held by the shuffle reservoir.",
                reservoir.inflight_s3_slots as u64,
            ),
            (
                "goose_shuffle_pending_cleanup_jobs",
                "Remote shuffle job prefixes queued for background idempotent cleanup reconciliation.",
                reservoir.pending_cleanup_jobs as u64,
            ),
        ] {
            metric_header(&mut out, name, "gauge", help);
            let _ = writeln!(out, "{name} {value}");
        }
        for (name, help, value) in [
            (
                "goose_shuffle_reservoir_local_spill_bytes_total",
                "Total shuffle bytes drained from memory to local spill disk.",
                reservoir.local_spill_bytes_total,
            ),
            (
                "goose_shuffle_reservoir_s3_overflow_bytes_total",
                "Total shuffle bytes overflowed from memory or saturated local disk to object storage.",
                reservoir.s3_overflow_bytes_total,
            ),
            (
                "goose_shuffle_reservoir_s3_overflow_blocks_total",
                "Total shuffle blocks overflowed to object storage.",
                reservoir.s3_overflow_blocks_total,
            ),
            (
                "goose_shuffle_reservoir_gate_opens_total",
                "Total dual-watermark high-gate drain activations in the shuffle reservoir.",
                reservoir.gate_opens_total,
            ),
            (
                "goose_shuffle_reservoir_backpressure_waits_total",
                "Total producer backpressure waits when all local and S3 shuffle write slots were full.",
                reservoir.backpressure_waits_total,
            ),
            (
                "goose_shuffle_reconciled_cleanups_total",
                "Total deferred remote shuffle cleanups resolved by background reconciliation.",
                reservoir.reconciled_cleanups_total,
            ),
            (
                "goose_shuffle_coalesce_retries_total",
                "Total single-group retries performed during object-store shuffle coalescing.",
                reservoir.coalesce_retries_total,
            ),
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
                "goose_jobs_rejected_total",
                "Query job submissions rejected due to global concurrency or queue limits.",
                self.jobs.rejected_job_count(),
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
        self.query_metrics.write_prometheus(&mut out);
        for (name, help, value) in [
            (
                "goose_jobs_active",
                "Currently active (running + queued) admitted jobs on this coordinator.",
                self.jobs.active_job_count(),
            ),
            (
                "goose_jobs_running",
                "Jobs currently executing in the isolated coordinator query pool.",
                self.jobs.running_job_count(),
            ),
            (
                "goose_jobs_queued",
                "Admitted jobs currently queued waiting for a query execution slot.",
                queued,
            ),
            (
                "goose_jobs_max_concurrent",
                "Configured or auto-scaled concurrent query execution limit.",
                self.jobs.max_concurrent_jobs(),
            ),
            (
                "goose_jobs_max_queued",
                "Configured or auto-scaled maximum queued jobs before 429 rejection.",
                self.jobs.max_queued_jobs(),
            ),
        ] {
            metric(&mut out, name, "gauge", help, value);
        }
        if let Some(rss) = goose_ir::GlobalContext::current().process_rss_bytes() {
            metric(
                &mut out,
                "goose_process_rss_bytes",
                "gauge",
                "Anonymous resident set size of this process in bytes.",
                rss,
            );
        }
        if let Some(mem) = goose_vector::ContainerMemory::current() {
            let ws = mem.spill_workspace();
            let ws_used = ws.writer_bytes().saturating_add(ws.active_scratch_bytes());
            for (name, help, value) in [
                (
                    "goose_memory_pool_used_bytes",
                    "Current operator and managed cache bytes charged to the shared memory pool.",
                    mem.data_active(),
                ),
                (
                    "goose_memory_pool_limit_bytes",
                    "Shared operator and managed cache memory pool limit in bytes.",
                    mem.data_limit(),
                ),
                (
                    "goose_spill_workspace_used_bytes",
                    "Bytes currently occupied in the dedicated FIFO spill workspace.",
                    ws_used,
                ),
                (
                    "goose_spill_workspace_limit_bytes",
                    "Capacity of the dedicated FIFO spill workspace in bytes.",
                    mem.spill_limit(),
                ),
                (
                    "goose_spill_workspace_waiters",
                    "Current waiters queued for spill workspace permits.",
                    ws.waiter_count(),
                ),
            ] {
                metric(&mut out, name, "gauge", help, value);
            }
        }
        let spill_devices = goose_io::IoGlobalContext::current()
            .spill_governor()
            .all_device_snapshots();
        let spill_pressure_code = |state: goose_io::SpillPressureState| match state {
            goose_io::SpillPressureState::Normal => 0u64,
            goose_io::SpillPressureState::Guarded => 1,
            goose_io::SpillPressureState::Reclaim => 2,
            goose_io::SpillPressureState::Overflow => 3,
            goose_io::SpillPressureState::Critical => 4,
        };
        metric_header(
            &mut out,
            "goose_spill_governor_live_bytes",
            "gauge",
            "Committed live spill bytes accounted per device by the spill governor.",
        );
        for d in &spill_devices {
            let _ = writeln!(
                out,
                "goose_spill_governor_live_bytes{{device=\"{}\"}} {}",
                d.device_id, d.committed_live_bytes
            );
        }
        metric_header(
            &mut out,
            "goose_spill_governor_reserved_bytes",
            "gauge",
            "Pending reserved spill bytes accounted per device by the spill governor.",
        );
        for d in &spill_devices {
            let _ = writeln!(
                out,
                "goose_spill_governor_reserved_bytes{{device=\"{}\"}} {}",
                d.device_id, d.reserved_pending_bytes
            );
        }
        metric_header(
            &mut out,
            "goose_spill_governor_cleanup_pending_bytes",
            "gauge",
            "Deferred spill unlink bytes awaiting reconciliation per device.",
        );
        for d in &spill_devices {
            let _ = writeln!(
                out,
                "goose_spill_governor_cleanup_pending_bytes{{device=\"{}\"}} {}",
                d.device_id, d.cleanup_pending_bytes
            );
        }
        metric_header(
            &mut out,
            "goose_spill_governor_pressure_state",
            "gauge",
            "Spill governor pressure level per device (0=normal, 1=guarded, 2=reclaim, 3=overflow, 4=critical).",
        );
        for d in &spill_devices {
            let _ = writeln!(
                out,
                "goose_spill_governor_pressure_state{{device=\"{}\"}} {}",
                d.device_id,
                spill_pressure_code(d.pressure)
            );
        }
        metric_header(
            &mut out,
            "goose_spill_governor_fills_suspended",
            "gauge",
            "Whether spill pressure has suspended local cache fills on this device (1=suspended, 0=active).",
        );
        for d in &spill_devices {
            let _ = writeln!(
                out,
                "goose_spill_governor_fills_suspended{{device=\"{}\"}} {}",
                d.device_id,
                u64::from(d.fills_suspended)
            );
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
