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

//! Query latency histogram, terminal status counters, and planning-phase timers.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use parking_lot::Mutex;

use crate::QueryStatus;
use crate::metrics::prometheus::escape_prometheus_label;
use crate::metrics::prometheus::metric;
use crate::metrics::prometheus::metric_header;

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

    pub(crate) fn write_prometheus(&self, out: &mut String) {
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

    pub(crate) fn family(self) -> (&'static str, &'static str) {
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

    fn now_ns(self, host: &goose_ir::GlobalContext) -> u64 {
        match self {
            Self::PlannerCpu => host.thread_cpu_time_ns(),
            Self::SourceRefresh | Self::WorkerLease => None,
        }
        .unwrap_or_else(|| host.monotonic_ns())
    }
}

/// Time one statement spent in each [`PlanningPhase`], summed over its attempts.
pub(crate) struct PlanningPhases {
    host: std::sync::Arc<goose_ir::GlobalContext>,
    totals: [Cell<u64>; PlanningPhase::ALL.len()],
}

impl PlanningPhases {
    pub(crate) fn new(host: std::sync::Arc<goose_ir::GlobalContext>) -> Self {
        Self {
            host,
            totals: Default::default(),
        }
    }

    /// Charges the time until the guard drops to `phase`, on failure too.
    #[must_use]
    pub(crate) fn enter(&self, phase: PlanningPhase) -> PhaseTimer<'_> {
        PhaseTimer {
            host: &self.host,
            total: &self.totals[phase as usize],
            phase,
            started: phase.now_ns(&self.host),
        }
    }

    pub(crate) fn total_ns(&self, phase: PlanningPhase) -> u64 {
        self.totals[phase as usize].get()
    }

    /// Adds the statement to the totals of this host.
    pub(crate) fn publish(&self) {
        let totals = PlanningTotals::for_host(&self.host);
        for (total, phase) in totals.0.iter().zip(&self.totals) {
            total.fetch_add(phase.get(), Ordering::Relaxed);
        }
    }
}

pub(crate) struct PhaseTimer<'a> {
    host: &'a goose_ir::GlobalContext,
    total: &'a Cell<u64>,
    phase: PlanningPhase,
    started: u64,
}

impl Drop for PhaseTimer<'_> {
    fn drop(&mut self) {
        let elapsed = self.phase.now_ns(self.host).saturating_sub(self.started);
        self.total.set(self.total.get().saturating_add(elapsed));
    }
}

#[derive(Default)]
pub(crate) struct PlanningTotals([AtomicU64; PlanningPhase::ALL.len()]);

impl PlanningTotals {
    pub(crate) fn for_host(host: &goose_ir::GlobalContext) -> std::sync::Arc<Self> {
        host.extension_or_init(|_| Self::default())
    }

    pub(crate) fn seconds(&self, phase: PlanningPhase) -> f64 {
        self.0[phase as usize].load(Ordering::Relaxed) as f64 / 1e9
    }
}
