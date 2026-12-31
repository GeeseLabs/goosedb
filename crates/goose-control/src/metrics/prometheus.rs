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

//! Sectioned Prometheus text-format writers for coordinator metrics.

use std::fmt::Write;
use std::sync::atomic::Ordering;

use crate::ControlPlane;
use crate::metrics::TenantUtilization;
use crate::metrics::query::PlanningPhase;
use crate::metrics::query::PlanningTotals;
use crate::metrics::tenant_utilizations;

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
    pub fn prometheus_metrics(&self) -> String {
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
        let result_cache = self.result_cache.stats();
        self.write_shuffle_and_query_counters(&mut out, &result_cache);
        self.query_metrics.write_prometheus(&mut out);
        self.write_jobs_and_memory_gauges(&mut out, queued);
        write_spill_governor_metrics(&mut out, &self.global);
        write_planning_and_io_metrics(&mut out, &self.global, &result_cache);
        write_tenant_metrics(&mut out, &self.cluster);
        let _ = writeln!(
            out,
            "# HELP goose_draining Whether this coordinator is draining before shutdown (1=draining, 0=active).\n\
             # TYPE goose_draining gauge\n\
             goose_draining {}",
            usize::from(self.is_draining()),
        );
        let io = goose_io::IoGlobalContext::of(&self.global);
        let mut caches = Vec::new();
        if let Some(coord) = goose_io::caching::process_stats_in(&io) {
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

    fn write_shuffle_and_query_counters(
        &self,
        out: &mut String,
        result_cache: &crate::ResultCacheStats,
    ) {
        let shuffle = goose_io::IoGlobalContext::of(&self.global)
            .shuffle_metrics
            .snapshot();
        let dist = self
            .global
            .service_or_init(goose_distributed::DistributedGlobalContext::for_host);
        let mut reservoir = dist.shuffle_reservoir_snapshot();
        reservoir.merge_add(&self.cluster.aggregate_worker_shuffle_reservoir());
        let speculation = dist.speculation();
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
            metric_header(out, name, "gauge", help);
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
                self.jobs.submitted_jobs.load(Ordering::Relaxed),
            ),
            (
                "goose_jobs_rejected_total",
                "Query job submissions rejected due to global concurrency or queue limits.",
                self.jobs.rejected_job_count(),
            ),
            (
                "goose_spill_bytes_total",
                "Physical spill bytes across successful, failed and cancelled executions.",
                self.spilled_bytes.load(Ordering::Relaxed),
            ),
        ] {
            metric_header(out, name, "counter", help);
            let _ = writeln!(out, "{name} {value}");
        }
    }

    fn write_jobs_and_memory_gauges(&self, out: &mut String, queued: usize) {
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
            metric(out, name, "gauge", help, value);
        }
        if let Some(rss) = self.global.process_rss_bytes() {
            metric(
                out,
                "goose_process_rss_bytes",
                "gauge",
                "Anonymous resident set size of this process in bytes.",
                rss,
            );
        }
        if let Some(mem) = goose_vector::ContainerMemory::current_for_host(&self.global) {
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
                metric(out, name, "gauge", help, value);
            }
        }
    }
}

fn write_spill_governor_metrics(out: &mut String, host: &goose_ir::GlobalContext) {
    let spill_devices = goose_io::IoGlobalContext::of(host)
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
        out,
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
        out,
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
        out,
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
        out,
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
        out,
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
}

fn write_planning_and_io_metrics(
    out: &mut String,
    host: &goose_ir::GlobalContext,
    result_cache: &crate::ResultCacheStats,
) {
    let phases = PlanningTotals::for_host(host);
    for phase in PlanningPhase::ALL {
        let (name, help) = phase.family();
        metric(out, name, "counter", help, phases.seconds(phase));
    }
    metric(
        out,
        "goose_result_cache_bytes",
        "gauge",
        "Bytes retained by the coordinator result cache.",
        result_cache.bytes,
    );
    let reads = goose_io::IoGlobalContext::of(host).wire_reads.snapshot();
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
        metric(out, name, "gauge", help, value);
    }
    if let Some(p99) = reads.attempt_p99_us {
        metric(
            out,
            "goose_object_read_attempt_p99_microseconds",
            "gauge",
            "Nearest-rank p99 of the last 256 retired GET attempts, including errors and cancellations, excluding admission wait.",
            p99,
        );
    }
    let queues = goose_io::IoGlobalContext::queue_snapshots_for_host(host);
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
}

fn write_tenant_metrics(out: &mut String, cluster: &crate::ClusterState) {
    let tenants = tenant_utilizations(cluster);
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
        metric_header(out, name, kind, help);
        for tenant in &tenants {
            let _ = writeln!(
                out,
                r#"{name}{{tenant="{}"}} {}"#,
                escape_prometheus_label(&tenant.tenant_id),
                sample(tenant)
            );
        }
    }
}
