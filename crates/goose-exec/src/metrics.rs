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

//! Operator counters, execution profiles and optional dataflow samples.
//! [`ExecutionProfile`] combines local measurements with worker stage metrics.

pub(crate) mod analysis_tree;
pub(crate) mod cardinality;
pub mod flow;
pub(crate) mod phase;
pub(crate) mod pipeline;
pub(crate) mod position;
pub mod shuffle;
pub mod tails;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

pub use cardinality::CardinalityProfile;
pub use cardinality::CardinalitySummary;
use goose_ir::PlanId;
use goose_ir::display::ExplainFormat;
use goose_ir::display::ExplainNode;
pub use phase::PhaseTimes;
pub use pipeline::PipelineId;
pub use pipeline::PipelineProfile;

/// Aggregate source-read samples and scheduling time for a local scan.
/// CPU and wall durations cover exactly the intervals with two usable CPU readings.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScanTiming {
    pub read_intervals: u64,
    pub cpu_samples: u64,
    pub unavailable_samples: u64,
    pub sampled_cpu_ns: u64,
    pub sampled_wall_ns: u64,
    pub claim_calls: u64,
    pub claim_ns: u64,
}

impl ScanTiming {
    fn merge(&mut self, other: &Self) {
        self.read_intervals += other.read_intervals;
        self.cpu_samples += other.cpu_samples;
        self.unavailable_samples += other.unavailable_samples;
        self.sampled_cpu_ns += other.sampled_cpu_ns;
        self.sampled_wall_ns += other.sampled_wall_ns;
        self.claim_calls += other.claim_calls;
        self.claim_ns += other.claim_ns;
    }

    pub fn recorded(&self) -> bool {
        self.read_intervals != 0 || self.claim_calls != 0
    }

    pub fn summary(&self) -> String {
        self.fields()
            .into_iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn fields(&self) -> [(&'static str, String); 6] {
        let cpu = if self.cpu_samples != 0 {
            format!("{:.3}", self.sampled_cpu_ns as f64 / 1e6)
        } else {
            "unavailable".to_owned()
        };
        [
            ("sampled_source_cpu_ms", cpu),
            (
                "sampled_source_wall_ms",
                format!("{:.3}", self.sampled_wall_ns as f64 / 1e6),
            ),
            (
                "cpu_samples",
                format!("{}/{}", self.cpu_samples, self.read_intervals),
            ),
            ("unavailable_samples", self.unavailable_samples.to_string()),
            ("claim_ms", format!("{:.3}", self.claim_ns as f64 / 1e6)),
            ("claims", self.claim_calls.to_string()),
        ]
    }
}

/// Work done by a global TopN, also carried in distributed profiles.
///
/// Ingest time sums every driver's ingestion calls, including a switch to the spill
/// fallback. Merge time covers combining the driver candidates and preparing any spilled
/// merge. Both are part of the operator's wall time.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct TopNCounters {
    pub ingest_ns: u64,
    pub merge_ns: u64,
    /// Sort-key comparisons that decide which rows are kept: one per threshold an input row is
    /// tested against (the shared cutoff and the retained `fetch`-th row count separately), one
    /// per comparator call while ranking a batch's survivors, one per survivor tested
    /// against the heap root, and one per candidate tested during the cross-driver merge.
    /// Comparisons that only maintain heap order, sort the final candidates or run inside a
    /// spilled sort are not counted.
    pub comparisons: u64,
    /// Retained candidates evicted by a better row, during ingestion or the merge. A batch
    /// whose memory charge is refused evicts none.
    pub replacements: u64,
    /// Input rows whose keys and output values were copied into a driver's candidate set,
    /// including copies discarded when a later charge of the same batch is refused. The
    /// merge moves candidates without copying them.
    pub payload_copies: u64,
    /// Scan splits skipped because no row in them can reach the result.
    pub pruned_splits: u64,
}

impl TopNCounters {
    pub(crate) fn merge(&mut self, other: &Self) {
        self.ingest_ns = self.ingest_ns.saturating_add(other.ingest_ns);
        self.merge_ns = self.merge_ns.saturating_add(other.merge_ns);
        self.comparisons = self.comparisons.saturating_add(other.comparisons);
        self.replacements = self.replacements.saturating_add(other.replacements);
        self.payload_copies = self.payload_copies.saturating_add(other.payload_copies);
        self.pruned_splits = self.pruned_splits.saturating_add(other.pruned_splits);
    }

    pub fn recorded(&self) -> bool {
        *self != Self::default()
    }

    pub fn summary(&self) -> String {
        self.fields()
            .into_iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(", ")
    }

    pub fn fields(&self) -> [(&'static str, String); 6] {
        [
            (
                "topn_ingest_ms",
                format!("{:.3}", self.ingest_ns as f64 / 1e6),
            ),
            (
                "topn_merge_ms",
                format!("{:.3}", self.merge_ns as f64 / 1e6),
            ),
            ("comparisons", self.comparisons.to_string()),
            ("replacements", self.replacements.to_string()),
            ("payload_copies", self.payload_copies.to_string()),
            ("topn_pruned_splits", self.pruned_splits.to_string()),
        ]
    }
}

/// Combined RAII guard for timeline profiling and flow thread-heat tracking.
#[must_use]
pub(crate) struct OperatorSpan {
    _timeline: goose_ir::timeline::Span,
    _flow: Option<goose_vector::ThreadFlowOpGuard>,
}

#[derive(Debug, Default)]
pub struct OperatorMetrics {
    pub(crate) join_id: u64,
    plan_id: std::sync::OnceLock<PlanId>,
    phases: parking_lot::Mutex<Option<Box<PhaseTimes>>>,
    pipeline: std::sync::OnceLock<Arc<pipeline::PipelineCounters>>,
    profile_id: std::sync::OnceLock<u64>,
    flow_op: AtomicU32,
    scan_timing: parking_lot::Mutex<ScanTiming>,
    topn: parking_lot::Mutex<TopNCounters>,
    /// Outstanding pool credits across every driver of this operator.
    pub active_reserved_bytes: AtomicU64,
    /// Highest simultaneous credit, including quantum slack and owned slabs.
    pub peak_reserved_bytes: AtomicU64,
    pub wall_time_ns: AtomicU64,
    pub rows_in: AtomicU64,
    pub rows_out: AtomicU64,
    pub batches_in: AtomicU64,
    pub batches_out: AtomicU64,
    pub morsels_processed: AtomicU64,
    pub bytes_in: AtomicU64,
    pub output_bytes: AtomicU64,
    pub bytes_scanned: AtomicU64,
    pub pruned_row_groups: AtomicU64,
    pub pruned_files: AtomicU64,
    file_counts_incomplete: AtomicBool,
    pub spilled_bytes: AtomicU64,
    pub spill_files: AtomicU64,
}

impl OperatorMetrics {
    pub(crate) fn set_plan_id(&self, id: PlanId) {
        let existing = self.plan_id.get_or_init(|| id);
        debug_assert_eq!(*existing, id);
    }

    pub(crate) fn plan_id(&self) -> Option<PlanId> {
        self.plan_id.get().copied()
    }

    /// Identifies this operator across drivers without exposing an address or reusing an ID.
    pub(crate) fn profile_id(&self) -> u64 {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        *self
            .profile_id
            .get_or_init(|| NEXT.fetch_add(1, Ordering::Relaxed))
    }

    /// Record this operator's 0-based `FlowPlanNode` index (stored as `idx + 1`; `0` = unset).
    #[inline]
    pub(crate) fn set_flow_op(&self, idx: usize) {
        if let Ok(encoded) = u32::try_from(idx.saturating_add(1)) {
            self.flow_op.store(encoded, Ordering::Relaxed);
        }
    }

    /// Encoded `FlowPlanNode` identifier (`0` = unset, `idx + 1` = node `idx`).
    #[inline]
    pub(crate) fn flow_op(&self) -> u32 {
        self.flow_op.load(Ordering::Relaxed)
    }

    /// Enter both timeline profiling and flow thread-heat tracking for a compute boundary
    /// under a single RAII guard. Both probes are zero-cost when their collectors are inactive.
    #[inline]
    pub(crate) fn enter_compute(
        &self,
        operator: &'static str,
        rows: impl FnOnce() -> usize,
    ) -> OperatorSpan {
        let _timeline = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Compute {
            operator,
            instance: Some(self.profile_id()),
            rows: rows(),
        });
        let _flow = crate::flow::enter_op(self);
        OperatorSpan { _timeline, _flow }
    }

    pub(crate) fn new_join() -> Arc<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Arc::new(Self {
            join_id: NEXT.fetch_add(1, Ordering::Relaxed),
            ..Self::default()
        })
    }

    pub fn new_arc() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub(crate) fn record_scan_timing(&self, timing: &ScanTiming) {
        self.scan_timing.lock().merge(timing);
    }

    pub(crate) fn record_topn(&self, counters: &TopNCounters) {
        self.topn.lock().merge(counters);
    }

    pub(crate) fn record_claim_ns(&self, ns: u64) {
        let mut timing = self.scan_timing.lock();
        timing.claim_calls += 1;
        timing.claim_ns += ns;
    }

    #[inline]
    pub fn add_wall_ns(&self, ns: u64) {
        self.wall_time_ns.fetch_add(ns, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_rows_in(&self, n: u64) {
        self.rows_in.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_rows_out(&self, n: u64) {
        self.rows_out.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_batches_in(&self, n: u64) {
        self.batches_in.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_batches_out(&self, n: u64) {
        self.batches_out.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_morsels(&self, n: u64) {
        self.morsels_processed.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_bytes_in(&self, n: u64) {
        self.bytes_in.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_output_bytes(&self, n: u64) {
        self.output_bytes.fetch_add(n, Ordering::Relaxed);
    }
    pub fn add_bytes_scanned(&self, n: u64) {
        self.bytes_scanned.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_pruned_row_groups(&self, n: u64) {
        self.pruned_row_groups.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_pruned_files(&self, n: u64) {
        self.pruned_files.fetch_add(n, Ordering::Relaxed);
    }

    pub(crate) fn add_scan_stats(&self, stats: &goose_vector::ScanPlanStats) {
        self.add_bytes_scanned(stats.bytes_scanned);
        self.add_pruned_row_groups(stats.pruned_row_groups as u64);
        self.add_pruned_files(stats.pruned_files as u64);
        if stats.file_counts_incomplete {
            self.file_counts_incomplete.store(true, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn add_spilled_bytes(&self, n: u64) {
        self.spilled_bytes.fetch_add(n, Ordering::Relaxed);
    }

    #[inline]
    pub fn add_spill_files(&self, n: u64) {
        self.spill_files.fetch_add(n, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            plan_id: self.plan_id(),
            phases: self.phases.lock().clone(),
            pipeline: self.pipeline.get().map(|c| c.snapshot()),
            pipeline_id: None,
            sampled_fused_cpu_ns: None,
            output_schedule: None,
            incomplete_local_cost: false,
            local_operator_ids: self.profile_id.get().copied().into_iter().collect(),
            scan_timing: *self.scan_timing.lock(),
            topn: *self.topn.lock(),
            active_reserved_bytes: self.active_reserved_bytes.load(Ordering::Relaxed),
            peak_reserved_bytes: self.peak_reserved_bytes.load(Ordering::Relaxed),
            wall_time_ns: self.wall_time_ns.load(Ordering::Relaxed),
            rows_in: self.rows_in.load(Ordering::Relaxed),
            rows_out: self.rows_out.load(Ordering::Relaxed),
            batches_in: self.batches_in.load(Ordering::Relaxed),
            batches_out: self.batches_out.load(Ordering::Relaxed),
            morsels_processed: self.morsels_processed.load(Ordering::Relaxed),
            bytes_in: self.bytes_in.load(Ordering::Relaxed),
            output_bytes: self.output_bytes.load(Ordering::Relaxed),
            bytes_scanned: self.bytes_scanned.load(Ordering::Relaxed),
            pruned_row_groups: self.pruned_row_groups.load(Ordering::Relaxed),
            pruned_files: self.pruned_files.load(Ordering::Relaxed),
            file_counts_incomplete: self.file_counts_incomplete.load(Ordering::Relaxed),
            spilled_bytes: self.spilled_bytes.load(Ordering::Relaxed),
            spill_files: self.spill_files.load(Ordering::Relaxed),
        }
    }
}

/// Totals over output phases. Wall time sums worker intervals, finish wall time
/// sums individual calls (which may overlap). CPU samples cover complete drivers.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct OutputSchedule {
    pub runs: u64,
    pub finish_only_runs: u64,
    pub ordered_runs: u64,
    pub exchange_limited_runs: u64,
    pub memory_limited_runs: u64,
    pub requested: u64,
    pub admitted: u64,
    pub active: u64,
    pub batches: u64,
    pub finishes: u64,
    pub wall_ns: u64,
    pub finish_wall_ns: u64,
    pub cpu_samples: u64,
    pub cpu_ns: u64,
    pub finish_cpu_ns: u64,
}

impl OutputSchedule {
    pub(crate) fn merge(&mut self, other: &Self) {
        self.runs = self.runs.saturating_add(other.runs);
        self.finish_only_runs = self.finish_only_runs.saturating_add(other.finish_only_runs);
        self.ordered_runs = self.ordered_runs.saturating_add(other.ordered_runs);
        self.exchange_limited_runs = self
            .exchange_limited_runs
            .saturating_add(other.exchange_limited_runs);
        self.memory_limited_runs = self
            .memory_limited_runs
            .saturating_add(other.memory_limited_runs);
        self.requested = self.requested.saturating_add(other.requested);
        self.admitted = self.admitted.saturating_add(other.admitted);
        self.active = self.active.saturating_add(other.active);
        self.batches = self.batches.saturating_add(other.batches);
        self.finishes = self.finishes.saturating_add(other.finishes);
        self.wall_ns = self.wall_ns.saturating_add(other.wall_ns);
        self.finish_wall_ns = self.finish_wall_ns.saturating_add(other.finish_wall_ns);
        self.cpu_samples = self.cpu_samples.saturating_add(other.cpu_samples);
        self.cpu_ns = self.cpu_ns.saturating_add(other.cpu_ns);
        self.finish_cpu_ns = self.finish_cpu_ns.saturating_add(other.finish_cpu_ns);
    }
}

impl std::fmt::Display for OutputSchedule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let cpu = |ns: u64| {
            if self.cpu_samples == self.admitted && self.cpu_samples > 0 {
                format!("{:.3}", ns as f64 / 1e6)
            } else {
                "unavailable".to_owned()
            }
        };
        write!(
            f,
            "output runs={} finish_only={} drivers(active/admitted/requested)={}/{}/{} batches={} finishes={} worker_ms={:.3} finish_driver_ms={:.3} cpu_samples={} cpu_ms={} finish_cpu_ms={} limited(order/exchange/memory)={}/{}/{}",
            self.runs,
            self.finish_only_runs,
            self.active,
            self.admitted,
            self.requested,
            self.batches,
            self.finishes,
            self.wall_ns as f64 / 1e6,
            self.finish_wall_ns as f64 / 1e6,
            self.cpu_samples,
            cpu(self.cpu_ns),
            cpu(self.finish_cpu_ns),
            self.ordered_runs,
            self.exchange_limited_runs,
            self.memory_limited_runs
        )
    }
}

#[derive(Debug, Clone, Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct MetricsSnapshot {
    /// Occurrence in the physical plan. Extra execution work such as a
    /// delivery buffer has no relational identity of its own.
    pub plan_id: Option<PlanId>,
    /// Present only on the terminal operator during transport.
    #[doc(hidden)]
    pub pipeline: Option<Box<PipelineProfile>>,
    pub pipeline_id: Option<PipelineId>,
    pub sampled_fused_cpu_ns: Option<u64>,
    pub phases: Option<Box<PhaseTimes>>,
    pub output_schedule: Option<Box<OutputSchedule>>,
    /// Locally observed physical instances contributing to this execution node.
    #[rkyv(with = rkyv::with::Skip)]
    pub local_operator_ids: Vec<u64>,
    /// Some work contributing to this snapshot has no process-local cost identity.
    #[rkyv(with = goose_ir::rkyv_ext::SkipTrue)]
    pub incomplete_local_cost: bool,
    #[rkyv(with = rkyv::with::Skip)]
    pub scan_timing: ScanTiming,
    pub topn: TopNCounters,
    /// Outstanding reservations at the local snapshot boundary.
    pub active_reserved_bytes: u64,
    /// Largest high-water mark on any one worker.
    pub peak_reserved_bytes: u64,
    pub wall_time_ns: u64,
    pub rows_in: u64,
    pub rows_out: u64,
    pub batches_in: u64,
    pub batches_out: u64,
    pub morsels_processed: u64,
    #[rkyv(with = rkyv::with::Skip)]
    pub bytes_in: u64,
    pub output_bytes: u64,
    pub bytes_scanned: u64,
    pub pruned_row_groups: u64,
    pub pruned_files: u64,
    /// At least one skipped manifest had an unknown number of live data files.
    pub file_counts_incomplete: bool,
    pub spilled_bytes: u64,
    pub spill_files: u64,
}

impl MetricsSnapshot {
    pub(crate) fn merge_spills_from(&mut self, other: &Self) {
        // A materialized source can grow a new replay buffer after it was
        // first profiled. Its input rows already belong to the original scan.
        self.peak_reserved_bytes = self.peak_reserved_bytes.max(other.peak_reserved_bytes);
        self.active_reserved_bytes = other.active_reserved_bytes;
        self.spilled_bytes = self.spilled_bytes.saturating_add(other.spilled_bytes);
        self.spill_files = self.spill_files.saturating_add(other.spill_files);
    }

    pub fn merge_from(&mut self, other: &MetricsSnapshot) {
        fn missing_cost(m: &MetricsSnapshot) -> bool {
            m.incomplete_local_cost
                || (m.local_operator_ids.is_empty()
                    && (m.rows_in != 0 || m.rows_out != 0 || m.wall_time_ns != 0))
        }
        self.plan_id = self.plan_id.or(other.plan_id);
        if let Some(intervals) = &other.phases {
            self.phases.get_or_insert_default().merge_from(intervals);
        }
        if let Some(profile) = &other.pipeline {
            match &mut self.pipeline {
                Some(own) => own.merge_from(profile),
                None => self.pipeline = Some(profile.clone()),
            }
        }
        self.incomplete_local_cost = missing_cost(self) || missing_cost(other);
        for id in &other.local_operator_ids {
            if !self.local_operator_ids.contains(id) {
                self.local_operator_ids.push(*id);
            }
        }
        if let Some(output) = &other.output_schedule {
            self.output_schedule
                .get_or_insert_with(Default::default)
                .merge(output);
        }
        self.scan_timing.merge(&other.scan_timing);
        self.topn.merge(&other.topn);
        self.active_reserved_bytes = self
            .active_reserved_bytes
            .saturating_add(other.active_reserved_bytes);
        // Peaks on separate workers need not have occurred at the same time.
        self.peak_reserved_bytes = self.peak_reserved_bytes.max(other.peak_reserved_bytes);
        self.wall_time_ns += other.wall_time_ns;
        self.rows_in += other.rows_in;
        self.rows_out += other.rows_out;
        self.batches_in += other.batches_in;
        self.batches_out += other.batches_out;
        self.morsels_processed += other.morsels_processed;
        self.output_bytes += other.output_bytes;
        self.bytes_scanned += other.bytes_scanned;
        self.pruned_row_groups += other.pruned_row_groups;
        self.pruned_files += other.pruned_files;
        self.file_counts_incomplete |= other.file_counts_incomplete;
        self.spilled_bytes += other.spilled_bytes;
        self.spill_files += other.spill_files;
    }
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum ProfileHashAggMode {
    Single,
    Partial,
    Final,

    CascadingRollup,
}

/// Profile entries use declaration order for their archived tags.
#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum ProfileOperatorKind {
    Scan { table_name: String },
    Filter,
    Project,

    HashJoin,
    AsofJoin,

    HashAgg(ProfileHashAggMode),
    Distinct { partial: bool },

    Sort,
    TopN,
    Limit,

    Window,
    Expand,
    Unnest,

    Union,
    Intersect,
    Except,

    ExchangeSource { exchange_id: u64 },
    ShuffleExchange,
    RuntimeFilter,

    MaterializeCte { id: Option<u64> },
    CteScan { id: Option<u64> },

    Sink,

    Values,
    EmptyRelation,

    Other,

    SortMergeJoin,
}

#[derive(
    Debug, Clone, Default, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct ProfileRuntimeFilterMeta {
    pub join_id: u64,
    pub elided_exact_rf: bool,
    pub applied_producer_join_ids: Vec<u64>,
}

impl ProfileRuntimeFilterMeta {
    pub(crate) fn applied(filters: &[goose_vector::RuntimeFilter]) -> Self {
        let mut ids: Vec<_> = filters
            .iter()
            .filter_map(|filter| filter.producer_join_id)
            .collect();
        ids.sort_unstable();
        ids.dedup();
        Self {
            applied_producer_join_ids: ids,
            ..Default::default()
        }
    }
}

#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[rkyv(
    serialize_bounds(
        __S: rkyv::ser::Writer + rkyv::ser::Allocator,
        __S::Error: rkyv::rancor::Source,
    ),
    deserialize_bounds(
        __D::Error: rkyv::rancor::Source,
    ),
    bytecheck(bounds(
        __C: rkyv::validation::ArchiveContext,
        __C::Error: rkyv::rancor::Source,
    ))
)]
pub struct ExecutionProfileNode {
    pub kind: ProfileOperatorKind,
    pub rf_meta: ProfileRuntimeFilterMeta,
    pub operator: String,
    pub metrics: MetricsSnapshot,
    #[rkyv(omit_bounds)]
    pub children: Vec<ExecutionProfileNode>,
}

impl ExecutionProfileNode {
    pub fn sum_metric(&self, field: impl Fn(&Self) -> u64 + Copy) -> u64 {
        self.children.iter().fold(field(self), |sum, child| {
            sum.saturating_add(child.sum_metric(field))
        })
    }

    pub fn sum_scan_metric(&self, field: fn(&MetricsSnapshot) -> u64) -> u64 {
        self.sum_metric(|node| match node.kind {
            ProfileOperatorKind::Scan { .. } => field(&node.metrics),
            _ => 0,
        })
    }
}

/// Merges two structurally aligned operator profile trees in place.
pub fn merge_profile_trees(dst: &mut ExecutionProfileNode, src: &ExecutionProfileNode) {
    fn merge(
        dst: &mut ExecutionProfileNode,
        src: &ExecutionProfileNode,
        joins: &mut Vec<(u64, u64)>,
    ) {
        if dst.kind != src.kind {
            return;
        }
        dst.metrics.merge_from(&src.metrics);
        let local = &mut dst.rf_meta;
        let remote = &src.rf_meta;
        local.elided_exact_rf |= remote.elided_exact_rf;
        for producer in &remote.applied_producer_join_ids {
            if let Some((_, id)) = joins.iter().rev().find(|(remote, _)| remote == producer)
                && !local.applied_producer_join_ids.contains(id)
            {
                local.applied_producer_join_ids.push(*id);
            }
        }
        let join = remote.join_id != 0 && local.join_id != 0;
        if join {
            joins.push((remote.join_id, local.join_id));
        }
        for (dc, sc) in dst.children.iter_mut().zip(&src.children) {
            merge(dc, sc, joins);
        }
        if join {
            joins.pop();
        }
    }
    merge(dst, src, &mut Vec::new());
}

/// Memory request sent to a remote worker and its reported stage pool ceiling.
#[derive(Debug, Clone, Copy)]
pub struct RemoteStageMemory {
    pub dispatched_bytes: Option<u64>,
    pub effective_bytes: Option<u64>,
}

/// Per-worker execution sample recorded by the distributed coordinator for one stage.
#[derive(Debug, Clone, Default)]
pub struct WorkerStageSample {
    /// Output boundary before cross-worker aggregation, if scheduled on this worker.
    pub output_schedule: Option<Box<OutputSchedule>>,
    pub remote_memory: Option<RemoteStageMemory>,
    pub worker_addr: String,
    pub wall_ms: f64,
    /// Contribution to the stage-wide estimate of projected source bytes.
    pub bytes_scanned: u64,
    /// Bytes emitted in decoded batches by this worker’s table scans.
    pub decoded_scan_bytes: u64,
    pub morsels_processed: u64,
    pub rows_out: u64,
    pub peak_memory_bytes: u64,
    pub spilled_bytes: u64,
    pub spill_files: u64,
}

/// Aggregated stage-level execution telemetry used for utilization resource accounting.
#[derive(Debug, Clone, Default)]
pub struct StageExecutionSummary {
    pub stage_id: u64,
    pub wall_ms: f64,
    pub worker_samples: Vec<WorkerStageSample>,
}

/// Query-level coordinator/control timing breakdown for comparing single-node vs cluster overhead.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueryTiming {
    /// SQL parse, logical/RBO/CBO optimization, routing, physical planning, and local admission.
    pub planning_ns: u64,
    /// Distributed OpenJob RPC fan-out prior to first stage dispatch.
    pub open_job_ns: u64,
    /// Coordinator wall duration of the root/final stage (`outgoing.is_none()`).
    pub final_stage_ns: u64,
    /// Root stage result decoding / collection outside worker execution.
    pub result_collect_ns: u64,
    /// Distributed ClearJob RPC fan-out and shuffle counter merge.
    pub clear_job_ns: u64,
    /// Post-execution profile finalization and plan string rendering inside query wall_ms.
    pub post_exec_ns: u64,
}

/// Decisions taken by distributed adaptive stage planning for one query. Each counter is
/// incremented by the coordinator when the decision changes a dispatched stage.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AqeCounters {
    /// Committed hash exchanges replicated so their probe stage runs inline without a shuffle.
    pub broadcast_promotions: u64,
    /// Runtime broadcast candidates that stayed hash partitioned after observing their size.
    pub broadcast_declines: u64,
    /// Join stages whose hot probe buckets were split across workers.
    pub skew_splits: u64,
    /// Probe buckets split across those stages.
    pub skew_hot_buckets: u64,
    /// Stages that ran on fewer workers after coalescing small hash buckets.
    pub bucket_coalesces: u64,
    /// Worker fragments those coalesced stages did not dispatch.
    pub coalesced_workers_released: u64,
    /// Small replicated leaf stages that ran as one fragment.
    pub small_leaf_collapses: u64,
    /// Hash joins over committed inputs whose build and probe inputs were swapped.
    pub build_swaps: u64,
    /// Pipeline or direct-push edges materialized in `Auto` stage mode for memory isolation or
    /// AQE.
    pub auto_materialization_barriers: u64,
}

/// Backup executions of straggling stage fragments during one query.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpeculationCounters {
    /// Backup executions sent to a worker.
    pub speculative_tasks_launched: u64,
    /// Backup executions whose output was used in place of the original's.
    pub speculative_tasks_won: u64,
}

#[derive(Debug, Clone, Default)]
pub struct ExecutionProfile {
    pub pipelines: Vec<PipelineProfile>,
    /// None if the query did not request a distributed shuffle profile.
    pub shuffle: Option<shuffle::ShuffleProfile>,
    pub task_tails: Option<tails::TaskTails>,
    pub missing_shuffle_workers: Vec<String>,
    pub total_wall_ns: u64,
    pub query_timing: Option<QueryTiming>,
    pub root: Option<ExecutionProfileNode>,
    pub sink_summary: Option<goose_vector::SinkCommitInfo>,
    pub peak_memory_bytes: u64,
    pub spilled_bytes: u64,
    pub spill_files: u64,
    pub stage_telemetry: Vec<StageExecutionSummary>,
    pub exchange_profiles: HashMap<u64, ExecutionProfileNode>,
    pub aqe: AqeCounters,
    pub speculation: SpeculationCounters,
}

impl ExecutionProfile {
    /// Exchange stages are compiled independently. Give each producer a
    /// stable, disjoint range in ascending exchange order after the final
    /// stage. Normalize each stage relative to its first occurrence so
    /// reindexing an assembled profile leaves every ID unchanged.
    pub fn index_exchange_profiles(&mut self) {
        #[stacksafe::stacksafe]
        fn first(node: &ExecutionProfileNode) -> Option<u32> {
            node.metrics
                .plan_id
                .map(PlanId::as_u32)
                .into_iter()
                .chain(node.children.iter().filter_map(first))
                .min()
        }
        #[stacksafe::stacksafe]
        fn rebase(node: &mut ExecutionProfileNode, start: u32, base: u32, end: &mut u32) {
            if let Some(id) = node.metrics.plan_id {
                let raw = base.saturating_add(id.as_u32() - start);
                node.metrics.plan_id = Some(PlanId::new(raw));
                if let Some(profile) = &mut node.metrics.pipeline {
                    for member in &mut profile.operator_ids {
                        *member =
                            PlanId::new(member.as_u32().saturating_sub(start).saturating_add(base));
                    }
                }
                *end = (*end).max(raw.saturating_add(1));
            }
            for child in &mut node.children {
                rebase(child, start, base, end);
            }
        }
        let mut next = 0;
        if let Some(root) = &mut self.root {
            rebase(root, 0, 0, &mut next);
        }
        let mut stages = self.exchange_profiles.iter_mut().collect::<Vec<_>>();
        stages.sort_unstable_by_key(|(exchange, _)| **exchange);
        for (_, root) in stages {
            rebase(root, first(root).unwrap_or_default(), next, &mut next);
        }
        self.collect_pipelines();
    }

    /// Look up one physical operator without depending on the shape of the
    /// execution tree or the order in which drivers opened their operators.
    pub fn operator(&self, id: PlanId) -> Option<&ExecutionProfileNode> {
        #[stacksafe::stacksafe]
        fn find(node: &ExecutionProfileNode, id: PlanId) -> Option<&ExecutionProfileNode> {
            if node.metrics.plan_id == Some(id) {
                return Some(node);
            }
            node.children.iter().find_map(|child| find(child, id))
        }
        self.root
            .as_ref()
            .and_then(|root| find(root, id))
            .or_else(|| {
                self.exchange_profiles
                    .values()
                    .find_map(|stage| find(stage, id))
            })
    }

    pub fn format_tree(&self) -> String {
        if self.shuffle.is_some() {
            return analysis_tree::build(
                self,
                &Default::default(),
                false,
                &mut HashMap::new(),
                None,
            )
            .render(ExplainFormat::Text);
        }
        let mut out = format!(
            "Execution Profile (total_wall_ms={:.3}, peak_reserved_bytes={}, spilled_bytes={}, spill_files={}):\n",
            self.total_wall_ns as f64 / 1_000_000.0,
            self.peak_memory_bytes,
            self.spilled_bytes,
            self.spill_files
        );
        if let Some(root) = &self.root {
            Self::compact_node(root).write_tree(&mut out, &|node, pad, out| {
                let metrics = node
                    .metrics
                    .as_ref()
                    .unwrap()
                    .iter()
                    .map(|(key, value)| match key.as_str() {
                        "output_schedule" => value.clone(),
                        "spilled" => format!("spilled={value} bytes"),
                        _ => format!("{key}={value}"),
                    })
                    .collect::<Vec<_>>();
                out.push_str(&format!(
                    "{pad}{} [{}]\n",
                    node.operator,
                    metrics.join(", ")
                ));
            });
        }
        self.write_pipelines(&mut out);
        self.format_sink(&mut out);
        out
    }

    fn format_sink(&self, out: &mut String) {
        if let Some(ref sink) = self.sink_summary {
            out.push_str(&format!(
                "Sink Commit Summary [format={:?}, mode={:?}, rows={}, files={}, bytes={}, target={}",
                sink.format,
                sink.write_mode,
                sink.rows_written,
                sink.files_written,
                sink.bytes_written,
                sink.target_path
            ));
            if let Some(v) = sink.format_version {
                out.push_str(&format!(", format_version=v{v}"));
            }
            if let Some(sid) = sink.snapshot_id {
                out.push_str(&format!(", snapshot_id={sid}"));
            }
            out.push_str("]\n");
            if let Some(detail) = &sink.detail_summary {
                out.push_str(detail);
            }
        }
    }

    #[stacksafe::stacksafe]
    fn compact_node(node: &ExecutionProfileNode) -> ExplainNode {
        let m = &node.metrics;
        let mut result = ExplainNode::new(&node.operator);
        result.metric("rows_in", m.rows_in);
        result.metric("rows_out", m.rows_out);
        result.metric("batches_in", m.batches_in);
        result.metric("batches_out", m.batches_out);
        if let Some(id) = m.plan_id {
            result.metric("plan_id", id);
        }
        if let Some(id) = m.pipeline_id {
            result.metric("pipeline_id", id.0);
        }
        if let Some(ns) = m.sampled_fused_cpu_ns {
            result.metric("sampled_fused_cpu_ms", format!("{:.3}", ns as f64 / 1e6));
        }
        if let Some(phases) = &m.phases {
            phases.render(
                &mut result,
                if node.children.is_empty() {
                    m.rows_out
                } else {
                    m.rows_in
                },
            );
        } else if m.wall_time_ns != 0 || m.pipeline_id.is_none() {
            result.metric("wall_ms", format!("{:.3}", m.wall_time_ns as f64 / 1e6));
        }
        if m.scan_timing.recorded() {
            for (key, value) in m.scan_timing.fields() {
                result.metric(key, value);
            }
        }
        if let Some(t) = &m.output_schedule {
            result.metric("output_schedule", t);
        }
        if m.topn.recorded() {
            for (key, value) in m.topn.fields() {
                result.metric(key, value);
            }
        }
        for (key, value) in [
            ("peak_reserved_bytes", m.peak_reserved_bytes),
            ("morsels", m.morsels_processed),
            ("bytes", m.bytes_scanned),
            ("pruned_rgs", m.pruned_row_groups),
        ] {
            if value > 0 {
                result.metric(key, value);
            }
        }
        if m.file_counts_incomplete {
            result.metric("pruned_files", "unknown");
        } else if m.pruned_files > 0 {
            result.metric("pruned_files", m.pruned_files);
        }
        if m.spilled_bytes > 0 || m.spill_files > 0 {
            result.metric("spilled", m.spilled_bytes);
            result.metric("files", m.spill_files);
        }
        result.children = node.children.iter().map(Self::compact_node).collect();
        result
    }

    fn root_metric(&self, field: fn(&ExecutionProfileNode) -> u64) -> u64 {
        self.root.as_ref().map_or(0, |root| root.sum_metric(field))
    }

    // Producers below an exchange have separate trees, outside the final stage.
    fn stage_metric(&self, field: fn(&ExecutionProfileNode) -> u64) -> u64 {
        self.exchange_profiles
            .values()
            .fold(self.root_metric(field), |sum, node| {
                sum.saturating_add(node.sum_metric(field))
            })
    }

    pub fn aggregate_pruned_row_groups(&self) -> u64 {
        self.stage_metric(|n| n.metrics.pruned_row_groups)
    }

    /// Known exclusions, a lower bound when [`Self::aggregate_file_counts_incomplete`] is true.
    pub fn aggregate_pruned_files(&self) -> u64 {
        self.stage_metric(|n| n.metrics.pruned_files)
    }

    /// Whether any scan in the final stage or an exchange producer has incomplete file counts.
    pub fn aggregate_file_counts_incomplete(&self) -> bool {
        self.stage_metric(|n| u64::from(n.metrics.file_counts_incomplete)) != 0
    }

    pub fn aggregate_bytes_scanned(&self) -> u64 {
        self.root_metric(|n| n.metrics.bytes_scanned)
    }

    pub fn aggregate_spilled_bytes(&self) -> u64 {
        self.spilled_bytes
            .max(self.stage_metric(|n| n.metrics.spilled_bytes))
    }

    pub fn aggregate_spill_files(&self) -> u64 {
        self.spill_files
            .max(self.stage_metric(|n| n.metrics.spill_files))
    }
}
