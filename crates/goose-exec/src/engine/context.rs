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

//! Execution context, cancellation, CTE result cache, virtual/host profile clocks,
//! and sink staging cleanup guards.

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::SinkSpec;
use goose_vector::RowVector;
use goose_vector::SinkCommitInfo;
use goose_vector::SinkRuntime;
use goose_vector::TableSource;
use goose_vector::Vector;
use parking_lot::Mutex;

use crate::config::ExecutionConfig;
use crate::engine::recursive_union::OutputFilter;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::metrics::OperatorMetrics;
use crate::metrics::position::Position;
use crate::operators::subquery_join::BuildDomainFacts;
use crate::planner::PhysicalPlan;
use crate::spill_buffer::ReplayableBatches;

/// Incremental pull stream over incoming shuffle batches (in-memory hot chunks, spilled runs,
/// packed object-store segments, or live credit-windowed stream chunks).
pub trait ExchangeBatchStream: Send + Sync {
    fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError>;

    /// A live stream may return Pending after a bounded wait so producer drivers
    /// sharing the pool can run. Finished and buffered streams return Ready.
    fn poll_batch(&self) -> exn::Result<std::task::Poll<Option<RowVector>>, ExecError> {
        self.next_batch().map(std::task::Poll::Ready)
    }

    /// An input-ready generation, when the source supports notified driver suspension.
    fn input_signal(&self) -> Option<&Arc<crate::pool::DriverSignal>> {
        None
    }

    /// Returns `(spilled_bytes, spill_files)` recorded by this stream since the previous call.
    fn take_spill_stats(&self) -> (u64, u64) {
        (0, 0)
    }
}

pub type ExchangeStreamOverride = Arc<
    dyn Fn(&PhysicalPlan) -> exn::Result<Option<Arc<dyn ExchangeBatchStream>>, ExecError>
        + Send
        + Sync,
>;

pub struct SinkStagingCleanup {
    pub runtime: Arc<dyn SinkRuntime>,
    pub staging_dir: PathBuf,
}

impl Drop for SinkStagingCleanup {
    fn drop(&mut self) {
        self.runtime.cleanup_staging_dir(&self.staging_dir);
    }
}

pub struct RemoteSinkAbortCleanup<'a> {
    runtime: &'a dyn SinkRuntime,
    spec: &'a SinkSpec,
    run_id: &'a str,
    armed: bool,
}

impl<'a> RemoteSinkAbortCleanup<'a> {
    pub fn new(runtime: &'a dyn SinkRuntime, spec: &'a SinkSpec, run_id: &'a str) -> Self {
        Self {
            runtime,
            spec,
            run_id,
            armed: true,
        }
    }

    pub fn observe_commit<T>(&mut self, result: &exn::Result<T, goose_vector::IoError>) {
        if result.is_ok()
            || result
                .as_ref()
                .is_err_and(goose_vector::IoError::sink_output_published)
        {
            self.armed = false;
        }
    }
}

impl Drop for RemoteSinkAbortCleanup<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.runtime
                .cleanup_aborted_remote_sink(self.spec, self.run_id);
        }
    }
}

type CteResultCell = Arc<CteResult>;

#[derive(Default)]
pub(crate) struct CteResult {
    pub(crate) position: Option<Position>,
    pub(crate) rows: std::sync::OnceLock<Result<ReplayableBatches, ExecError>>,
    pub(crate) output_filter: Option<Box<OutputFilter>>,
}

#[derive(Default)]
pub(crate) struct CteResults {
    pub(crate) defs: Mutex<HashMap<u64, Arc<PhysicalPlan>>>,
    pub(crate) results: Mutex<HashMap<u64, CteResultCell>>,
}

impl CteResults {
    /// Creates a scoped CTE cache inheriting outer definitions and shared `OnceLock` result cells
    /// from `parent`, excluding any `excluded` IDs (such as a recursive CTE's own working table or
    /// iteration-dependent local CTEs). Evaluating a shared upstream CTE in a child scope writes
    /// into the parent's `OnceLock`, guaranteeing each shared dependency materializes strictly
    /// once.
    pub(crate) fn scoped_from(parent: Option<&Self>, excluded: &HashSet<u64>) -> Self {
        let Some(parent) = parent else {
            return Self::default();
        };
        let defs = parent
            .defs
            .lock()
            .iter()
            .filter(|(id, _)| !excluded.contains(id))
            .map(|(&id, def)| (id, Arc::clone(def)))
            .collect();
        let results = parent
            .results
            .lock()
            .iter()
            .filter(|(id, _)| !excluded.contains(id))
            .map(|(&id, cell)| (id, Arc::clone(cell)))
            .collect();
        Self {
            defs: Mutex::new(defs),
            results: Mutex::new(results),
        }
    }

    /// Starts an iteration of recursive CTE `id` over `rows`, forgetting the results in `stale`.
    pub(crate) fn begin_iteration(&self, id: u64, rows: ReplayableBatches, stale: &HashSet<u64>) {
        let mut results = self.results.lock();
        results.retain(|cte, _| !stale.contains(cte));
        results.insert(
            id,
            Arc::new(CteResult {
                position: None,
                rows: std::sync::OnceLock::from(Ok(rows)),
                output_filter: None,
            }),
        );
    }

    pub(crate) fn materialized_rows(&self, id: u64) -> Option<u64> {
        let cell = self.results.lock().get(&id).cloned()?;
        cell.rows
            .get()
            .and_then(|res| res.as_ref().ok())
            .map(|batches| batches.num_rows() as u64)
    }

    pub(crate) fn register_root_ctes<'a, 'c>(
        &self,
        mut plan: &'a PhysicalPlan,
        ctx: &ExecutionContext<'c>,
    ) -> (&'a PhysicalPlan, ExecutionContext<'c>) {
        let mut ctx = ctx.clone();
        if matches!(plan, PhysicalPlan::WithCtes { .. }) {
            let mut defs = self.defs.lock();
            let mut results = self.results.lock();
            while let PhysicalPlan::WithCtes { ctes, body } = plan {
                for (i, cte) in ctes.iter().enumerate() {
                    defs.insert(cte.id, Arc::new(cte.plan.clone()));
                    // Pre-create a shared cell so child scopes (e.g. RecursiveUnion base/step)
                    // populate and reuse the exact same OnceLock upon first demand.
                    results.insert(
                        cte.id,
                        Arc::new(CteResult {
                            position: ctx.position.as_ref().and_then(|p| p.child(i)),
                            output_filter: OutputFilter::for_cte(cte, ctes, body).map(Box::new),
                            ..Default::default()
                        }),
                    );
                }
                ctx = ctx.child(ctes.len());
                plan = body;
            }
        }
        (plan, ctx)
    }
}

/// Primary cancellation flag for an [`ExecutionContext`], supporting either a stack-borrowed
/// atomic (local execution/tests) or a shared `Arc` (streaming, sinks, distributed workers).
#[derive(Clone)]
pub enum CancelFlag<'a> {
    Borrowed(&'a std::sync::atomic::AtomicBool),
    Shared(Arc<std::sync::atomic::AtomicBool>),
}

impl<'a> CancelFlag<'a> {
    pub fn as_atomic(&self) -> &std::sync::atomic::AtomicBool {
        match self {
            Self::Borrowed(flag) => flag,
            Self::Shared(flag) => flag,
        }
    }

    pub fn to_shared(&self) -> Option<Arc<std::sync::atomic::AtomicBool>> {
        match self {
            Self::Borrowed(_) => None,
            Self::Shared(flag) => Some(Arc::clone(flag)),
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.as_atomic().load(std::sync::atomic::Ordering::Acquire)
    }
}

impl AsRef<std::sync::atomic::AtomicBool> for CancelFlag<'_> {
    fn as_ref(&self) -> &std::sync::atomic::AtomicBool {
        self.as_atomic()
    }
}

/// Coordinates staged distributed sink execution where worker shards write under a shared
/// `run_id` and return opaque driver outcomes instead of committing locally.
#[derive(Clone)]
pub struct StagedSinkContext {
    pub run_id: String,
    pub attempt_dir: Option<PathBuf>,
    pub outcomes: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl StagedSinkContext {
    pub fn new(run_id: String) -> Self {
        Self {
            run_id,
            attempt_dir: None,
            outcomes: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

#[derive(Clone)]
pub struct ExecutionContext<'a> {
    pub(crate) position: Option<Position>,
    /// Boxed physical scan addresses distinguish occurrences, including self-joins.
    pub(crate) scan_occurrences: Option<Arc<goose_vector::ScanOccurrences>>,
    pub cancel: Option<CancelFlag<'a>>,
    pub parent_cancelled: Option<&'a std::sync::atomic::AtomicBool>,
    pub(crate) cte_results: Option<&'a CteResults>,
    pub config: &'a ExecutionConfig,
    pub catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    /// Pluggable sink runtime injected by the storage layer (`goose-io`) when executing
    /// `PhysicalPlan::Sink`.
    pub sink_runtime: Option<Arc<dyn SinkRuntime>>,
    /// Optional per-query memory pool enforcing `ExecutionConfig::memory_limit_bytes`.
    pub memory_pool: Option<Arc<MemoryPool>>,
    /// Optional opt-in local-disk spill runtime (`None` by default for zero-disk execution).
    pub spill_runtime: Option<Arc<dyn goose_vector::SpillRuntime>>,
    /// Optional worker shard `(worker_id, num_workers)` for partitioned distributed table scans.
    pub worker_shard: Option<(usize, usize)>,
    /// `(num_virtual_buckets, assigned_buckets)` of each non-broadcast incoming exchange, keyed
    /// by exchange ID (used to synthesize missing `GROUPING SETS` default rows on exact owners).
    pub virtual_bucket_assignments: Arc<HashMap<u64, (usize, Vec<u16>)>>,
    /// Two sealed inputs with the same virtual bucket ownership and no skew slices.
    pub paired_exchanges: Option<[u64; 2]>,
    /// Every worker derives this from the common stage plan, before a join can spill.
    pub stage_can_subdivide_scan_ranges: bool,
    /// Shared split enumeration policy for distributed scans.
    pub stage_split_policy: Option<crate::stage::StageSplitPolicy>,
    /// Pluggable dynamic work-lease RPC opener injected by the distributed worker runtime.
    pub work_lease_opener: Option<Arc<dyn crate::stage::StageWorkLeaseOpener>>,
    /// Streaming exchange pull provider allowing morsel drivers to consume shuffle batches
    /// incrementally with `O(num_drivers)` memory.
    pub exchange_stream_override: Option<ExchangeStreamOverride>,
    /// Globally reduced empty/NULL facts for hash-partitioned uncorrelated `LeftMarkIn` exchanges.
    pub exchange_membership_facts: Arc<HashMap<u64, BuildDomainFacts>>,
    /// When `Some`, `PhysicalPlan::Sink` writes staged shards under a shared run ID and stores
    /// opaque driver outcomes instead of committing locally.
    pub staged_sink: Option<StagedSinkContext>,
    /// Optional per-query live operator metrics registry for `GOOSE_FLOW_SAMPLE_MS`.
    pub(crate) flow_registry: Option<Arc<crate::flow::FlowRegistry>>,
    /// Set by downstream order-consuming operators (`Sort` bypass, `OrderedAgg`, outer
    /// `SortMergeJoin`) so a `SortMergeJoin`-eligible `HashJoin` preserves output ordering even
    /// under multi-driver wide-memory execution.
    pub(crate) require_merge_join_order: bool,
}

impl<'a> ExecutionContext<'a> {
    pub(crate) fn host(&self) -> Option<Arc<goose_ir::GlobalContext>> {
        self.memory_pool
            .as_ref()
            .and_then(|pool| pool.host().cloned())
            .or_else(|| self.config.host.clone())
            .or_else(crate::pool::try_active_driver_host)
    }

    pub(crate) fn resolve_or_build_host(&self) -> Arc<goose_ir::GlobalContext> {
        self.host()
            .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build())
    }

    pub(crate) fn effective_cancelled(&self) -> Option<&std::sync::atomic::AtomicBool> {
        self.cancel.as_ref().map(CancelFlag::as_atomic)
    }

    pub(crate) fn shared_cancelled(&self) -> Option<Arc<std::sync::atomic::AtomicBool>> {
        self.cancel.as_ref().and_then(CancelFlag::to_shared)
    }

    pub(crate) fn check_cancelled(&self) -> exn::Result<(), ExecError> {
        if self.config.query_deadline.remaining_ms() == Some(0)
            || goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
        {
            exn::bail!(ExecError::cancelled("Query deadline expired"));
        }
        if self
            .parent_cancelled
            .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
        {
            return Err(exn::Exn::new(ExecError::cancelled("Job cancelled")));
        }
        if let Some(flag) = &self.cancel
            && flag.is_cancelled()
        {
            let msg = match flag {
                CancelFlag::Shared(_) => "Job cancelled",
                CancelFlag::Borrowed(_) => "Worker job cancelled",
            };
            return Err(exn::Exn::new(ExecError::cancelled(msg)));
        }
        goose_vector::maybe_flush_active_query_cpu();
        Ok(())
    }

    pub fn local(
        config: &'a ExecutionConfig,
        catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    ) -> Self {
        Self {
            position: None,
            scan_occurrences: config.scan_byte_budget.is_tracked().then(Arc::default),
            config,
            catalog,
            sink_runtime: None,
            memory_pool: config.memory_pool.clone(),
            spill_runtime: None,
            cancel: None,
            parent_cancelled: None,
            cte_results: None,
            worker_shard: None,
            virtual_bucket_assignments: Arc::default(),
            paired_exchanges: None,

            stage_can_subdivide_scan_ranges: false,
            stage_split_policy: None,
            work_lease_opener: None,
            exchange_stream_override: None,
            exchange_membership_facts: Arc::default(),
            staged_sink: None,
            flow_registry: None,
            require_merge_join_order: false,
        }
    }

    pub(crate) fn with_require_merge_join_order(&self, require: bool) -> Self {
        let mut cloned = self.clone();
        cloned.require_merge_join_order = require;
        cloned
    }

    #[inline]
    pub(crate) fn flow_sampling_active(&self) -> bool {
        self.flow_registry.is_some()
    }

    /// Pipeline steps are stored leaf first. Index zero is the source,
    /// then one position per step. Build and replay can visit steps out
    /// of order without walking the entire prefix again for each one.
    pub(crate) fn spine(
        &self,
        steps: &[crate::engine::steps::SpineStep],
    ) -> impl Fn(usize) -> Self + use<'a> {
        let mut positions = Vec::with_capacity(steps.len() + 1);
        let mut cursor = self.position.clone();
        for step in steps.iter().rev() {
            positions.push(cursor.clone());
            cursor = cursor.and_then(|p| p.child(0));
            if !matches!(step, crate::engine::steps::SpineStep::Single) {
                cursor = cursor.and_then(|p| p.child(0));
            }
        }
        positions.push(cursor);
        positions.reverse();
        let base = self.clone();
        move |step| Self {
            position: positions[step].clone(),
            ..base.clone()
        }
    }

    pub(crate) fn child(&self, index: usize) -> Self {
        Self {
            position: self.position.as_ref().and_then(|p| p.child(index)),
            ..self.clone()
        }
    }

    pub(crate) fn register_operator(&self, metrics: &Arc<OperatorMetrics>) {
        if let Some(position) = &self.position {
            metrics.set_plan_id(position.id);
            if let Some(reg) = &self.flow_registry {
                reg.register_plan(position.id, metrics);
            }
        }
    }

    pub fn with_sink_runtime(mut self, runtime: Arc<dyn SinkRuntime>) -> Self {
        self.sink_runtime = Some(runtime);
        self
    }

    /// Nested buffers and spill workers keep the same account while the
    /// current operator owns their private credits.
    pub(crate) fn for_operator(&self, metrics: &Arc<OperatorMetrics>) -> Self {
        Self {
            memory_pool: self
                .memory_pool
                .as_ref()
                .map(|pool| pool.for_operator(metrics)),
            ..self.clone()
        }
    }

    pub fn with_memory_pool(mut self, pool: Arc<MemoryPool>) -> Self {
        self.memory_pool = Some(pool);
        self
    }

    pub fn with_spill_runtime(mut self, runtime: Arc<dyn goose_vector::SpillRuntime>) -> Self {
        self.spill_runtime = Some(runtime);
        self
    }

    pub fn with_cancelled(mut self, flag: &'a std::sync::atomic::AtomicBool) -> Self {
        self.cancel = Some(CancelFlag::Borrowed(flag));
        self
    }

    pub fn with_shared_cancelled(mut self, flag: Arc<std::sync::atomic::AtomicBool>) -> Self {
        self.cancel = Some(CancelFlag::Shared(flag));
        self
    }
}

/// Builds the canonical 1-row ETL summary `RowVector` emitted by `PhysicalPlan::Sink`.
pub fn sink_summary_to_batch(summary: &SinkCommitInfo) -> exn::Result<RowVector, ExecError> {
    let schema = Arc::new(SinkSpec::output_schema());
    let cols = [
        (
            DataType::Int64,
            ScalarValue::Int64(summary.rows_written as i64),
        ),
        (
            DataType::Int64,
            ScalarValue::Int64(summary.files_written as i64),
        ),
        (
            DataType::Int64,
            ScalarValue::Int64(summary.bytes_written as i64),
        ),
        (
            DataType::Utf8,
            ScalarValue::Utf8(summary.target_path.clone()),
        ),
    ]
    .into_iter()
    .map(|(dt, sv)| Vector::from_scalars(&dt, &[sv]))
    .collect::<Result<Vec<_>, _>>()
    .map_err(ExecError::from_vector)?;
    RowVector::new(schema, cols).map_err(ExecError::from_vector)
}

pub(crate) fn spill_guidance(
    err: exn::Exn<ExecError>,
    ctx: &ExecutionContext<'_>,
) -> exn::Exn<ExecError> {
    if err.code == goose_ir::ErrorCode::MemoryLimitExceeded
        && ctx.spill_runtime.is_none()
        && !err.message.contains("--scratch-dir")
    {
        let message = format!(
            "{}; pass --scratch-dir <DIR> to enable external disk spill",
            err.message
        );
        return err.raise(ExecError::memory_limit_exceeded(message));
    }
    err
}

/// Whether a local execution may start a flow sampler. The sampler is a host thread
/// that reads host time, so no execution under a simulation runtime starts one.
pub(crate) fn flow_sampling_enabled() -> bool {
    !crate::pool::simulation_active() && crate::flow::resolve_config().is_some()
}

/// The start of a profiled interval. The clock is chosen before any timestamp is
/// read: under a simulation runtime a profile reads and reports only virtual time,
/// and the host clock is never consulted.
#[derive(Clone, Copy)]
pub enum ProfileStart {
    Host(Instant),
    Virtual(u64),
}

impl ProfileStart {
    pub fn now() -> Self {
        match virtual_now_ns() {
            Some(start) => Self::Virtual(start),
            None => Self::Host(Instant::now()),
        }
    }

    pub fn elapsed_ns(self) -> u64 {
        match self {
            Self::Virtual(start) => virtual_now_ns().unwrap_or(start).saturating_sub(start),
            Self::Host(start) => start.elapsed().as_nanos() as u64,
        }
    }
}
fn virtual_now_ns() -> Option<u64> {
    goose_ir::runtime::simulation_installed()
        .then(crate::pool::try_active_driver_host)
        .flatten()
        .and_then(|context| context.simulation().map(|runtime| runtime.now_ns()))
}

/// Manages an optional local [`crate::flow::FlowSampler`] alongside its scan-budget and
/// query-CPU tracking guards so all local execution entry points share one lifecycle.
pub(crate) struct LocalFlowScope {
    sampler: Option<crate::flow::FlowSampler>,
    _scan_guard: Option<goose_vector::ScanBudgetScope>,
    _cpu_scope: Option<goose_vector::QueryCpuScope>,
    registry: Option<Arc<crate::flow::FlowRegistry>>,
}

impl LocalFlowScope {
    pub(crate) fn start(
        plan: &PhysicalPlan,
        ctx: &ExecutionContext<'_>,
        memory_pool: &Arc<MemoryPool>,
        enter_fallback_cpu: bool,
    ) -> Self {
        if ctx.flow_registry.is_none() && ctx.worker_shard.is_none() && flow_sampling_enabled() {
            let budget = ensure_tracked_flow_budget(
                ctx.host().as_ref(),
                &ctx.config.scan_byte_budget,
                ctx.config.num_drivers,
            );
            // Enter query CPU tracking on the caller thread before spawning the sampler so the
            // coordinator thread is already visible on the t_ms=0 baseline sample.
            let cpu_scope = budget.enter_query_cpu();
            if let Some(sampler) = crate::flow::FlowSampler::start_local(
                plan,
                Arc::clone(memory_pool),
                ctx.spill_runtime.clone(),
                budget.clone(),
                ctx.config.query_hash.as_deref(),
                ctx.config.build_commit.as_deref(),
            ) {
                let registry = Some(sampler.registry());
                let scan_guard = Some(budget.enter());
                return Self {
                    sampler: Some(sampler),
                    _scan_guard: scan_guard,
                    _cpu_scope: Some(cpu_scope),
                    registry,
                };
            }
        }
        Self {
            sampler: None,
            _scan_guard: None,
            _cpu_scope: enter_fallback_cpu.then(|| ctx.config.scan_byte_budget.enter_query_cpu()),
            registry: ctx.flow_registry.clone(),
        }
    }

    pub(crate) fn registry(&self) -> Option<Arc<crate::flow::FlowRegistry>> {
        self.registry.clone()
    }

    pub(crate) fn finish(&mut self) {
        if let Some(sampler) = &mut self.sampler {
            sampler.finish();
        }
    }
}

pub(crate) fn ensure_tracked_flow_budget(
    host: Option<&Arc<goose_ir::GlobalContext>>,
    budget: &goose_vector::ScanByteBudget,
    num_drivers: usize,
) -> goose_vector::ScanByteBudget {
    let tracked = if budget.is_tracked() {
        budget.clone()
    } else if let Some(host) = host.cloned().or_else(crate::pool::try_active_driver_host) {
        goose_vector::ScanByteBudget::tracked_for_host(host, budget.remaining())
    } else {
        budget.clone()
    };
    if tracked.query_cpu().is_none() {
        tracked.set_cpu_capacity(num_drivers.max(1));
    }
    tracked
}
