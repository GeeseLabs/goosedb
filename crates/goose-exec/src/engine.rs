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

pub(crate) mod affinity;
pub(crate) mod grouping;
mod not_in;
pub(crate) mod pipeline;
pub(crate) mod pull;
pub(crate) mod result_worker;
pub use pull::RootOutput;
pub(crate) use pull::execute_to_output;
mod recursive_union;
mod semi;
mod set_op_dedup;
pub(crate) mod steps;
mod variant_projection;
pub(crate) mod witness;

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SetOp;
use goose_ir::SinkSpec;
use goose_ir::SortExpr;
use goose_ir::WindowExpr;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::SinkCommitInfo;
use goose_vector::SinkRuntime;
use goose_vector::TableSource;
use goose_vector::Vector;
use grouping::GroupingRequest;
use grouping::bare_column_index;
use grouping::execute_grouping;
use grouping::partial::PartialSink;
use grouping::partial::try_streaming_partial;
use parking_lot::Mutex;
use pipeline::PipelineSinkKind;
use pipeline::decompose_pipeline;
use pipeline::run_decomposed_pipeline;
use pipeline::run_pipeline_with_filters;
use pipeline::run_streaming_pipeline;
pub use pull::BoundedBatchCollector;
pub use pull::LocalStreamContext;
pub use pull::PhysicalPlanStream;
pub use pull::StreamCancelHandle;
pub use pull::execute_physical_plan_stream;
use steps::GlobalSinkResult;
use steps::PipelineSource;
use steps::StreamStep;

use crate::ProfileHashAggMode as AggProfile;
use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;
use crate::config::ExecutionConfig;
use crate::config::FastPath;
use crate::distributed::shuffle::StreamingShuffle;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfile;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::OperatorMetrics;
use crate::operators::distinct::SetOperation;
use crate::operators::distinct::SetResources;
use crate::operators::exchange::CompiledPartitioning;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_agg::rollup;
use crate::operators::hash_join;
use crate::operators::limit::LimitOp;
use crate::operators::ordering::concat_batches;
use crate::operators::sort::FinishSortParams;
use crate::operators::sort::SortOutput;
use crate::operators::sort::SortPrograms;
use crate::operators::sort::finish_sort_states_for_output;
use crate::operators::sort::merge_topn_states;
use crate::operators::sort::split_row_vector;
use crate::operators::subquery_join;
use crate::operators::window;
use crate::planner::PhysicalPlan;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::ReplayableBatches;
use crate::spill_buffer::SpillableBatchBuffer;
use crate::spill_buffer::charge_batch;

pub type ExchangeOverride = Arc<dyn Fn(&PhysicalPlan) -> Option<Vec<RowVector>> + Send + Sync>;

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

pub(crate) struct SinkStagingCleanup {
    pub(crate) runtime: Arc<dyn SinkRuntime>,
    pub(crate) staging_dir: PathBuf,
}

impl Drop for SinkStagingCleanup {
    fn drop(&mut self) {
        self.runtime.cleanup_staging_dir(&self.staging_dir);
    }
}

pub(crate) struct RemoteSinkAbortCleanup<'a> {
    runtime: &'a dyn SinkRuntime,
    spec: &'a SinkSpec,
    run_id: &'a str,
    armed: bool,
}

impl<'a> RemoteSinkAbortCleanup<'a> {
    pub(crate) fn new(runtime: &'a dyn SinkRuntime, spec: &'a SinkSpec, run_id: &'a str) -> Self {
        Self {
            runtime,
            spec,
            run_id,
            armed: true,
        }
    }

    pub(crate) fn observe_commit<T>(&mut self, result: &exn::Result<T, goose_vector::IoError>) {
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

type CteResultCell = Arc<std::sync::OnceLock<Result<ReplayableBatches, ExecError>>>;

#[derive(Default)]
pub(crate) struct CteResults {
    defs: Mutex<HashMap<u64, Arc<PhysicalPlan>>>,
    results: Mutex<HashMap<u64, CteResultCell>>,
}

impl CteResults {
    /// Starts an iteration of recursive CTE `id` over `rows`, forgetting the results in `stale`.
    fn begin_iteration(&self, id: u64, rows: ReplayableBatches, stale: &HashSet<u64>) {
        let mut results = self.results.lock();
        results.retain(|cte, _| !stale.contains(cte));
        results.insert(id, Arc::new(std::sync::OnceLock::from(Ok(rows))));
    }

    pub(super) fn materialized_rows(&self, id: u64) -> Option<u64> {
        let cell = self.results.lock().get(&id).cloned()?;
        cell.get()
            .and_then(|res| res.as_ref().ok())
            .map(|batches| batches.num_rows() as u64)
    }

    fn register_root_ctes<'a>(
        &self,
        mut plan: &'a PhysicalPlan,
        flow_registry: Option<&crate::flow::FlowRegistry>,
    ) -> &'a PhysicalPlan {
        if matches!(plan, PhysicalPlan::WithCtes { .. }) {
            let mut defs = self.defs.lock();
            while let PhysicalPlan::WithCtes { ctes, body } = plan {
                for cte in ctes {
                    let cloned = Arc::new(cte.plan.clone());
                    if let Some(reg) = flow_registry {
                        reg.register_cloned_subtree(&cte.plan, &cloned);
                    }
                    defs.insert(cte.id, cloned);
                }
                plan = body;
            }
        }
        plan
    }
}

#[derive(Clone)]
pub struct ExecutionContext<'a> {
    /// Boxed physical scan addresses distinguish occurrences, including self-joins.
    pub(crate) scan_occurrences: Option<Arc<goose_vector::ScanOccurrences>>,
    pub(crate) cancelled: Option<&'a std::sync::atomic::AtomicBool>,
    pub(crate) parent_cancelled: Option<&'a std::sync::atomic::AtomicBool>,
    pub(crate) shared_cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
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
    pub(crate) paired_exchanges: Option<[u64; 2]>,
    /// Every worker derives this from the common stage plan, before a join can spill.
    pub(crate) stage_can_subdivide_scan_ranges: bool,
    /// Shared split enumeration policy for distributed scans.
    pub stage_split_policy: Option<crate::config::StageSplitPolicy>,
    /// Pre-materialized exchange inputs keyed by an explicit identifier if provided by a
    /// distributed worker.
    pub exchange_override: Option<ExchangeOverride>,
    /// Streaming exchange pull provider allowing morsel drivers to consume shuffle batches
    /// incrementally with `O(num_drivers)` memory.
    pub exchange_stream_override: Option<ExchangeStreamOverride>,
    /// Globally reduced empty/NULL facts for hash-partitioned uncorrelated `LeftMarkIn` exchanges.
    pub exchange_membership_facts:
        Arc<HashMap<u64, crate::operators::subquery_join::MembershipFacts>>,
    /// When `Some(run_id)`, `PhysicalPlan::Sink` writes staged shards under this shared run ID
    /// and stores opaque driver outcomes in `staged_sink_outcomes` instead of committing locally.
    pub(crate) staged_sink_run_id: Option<String>,
    pub(crate) staged_sink_outcomes: Option<Arc<Mutex<Vec<Vec<u8>>>>>,
    /// Optional per-query live operator metrics registry for `GOOSE_FLOW_SAMPLE_MS`.
    pub(crate) flow_registry: Option<Arc<crate::flow::FlowRegistry>>,
    /// Set by downstream order-consuming operators (`Sort` bypass, `OrderedAgg`, outer
    /// `SortMergeJoin`) so a `SortMergeJoin`-eligible `HashJoin` preserves output ordering even
    /// under multi-driver wide-memory execution.
    pub(crate) require_merge_join_order: bool,
}

impl<'a> ExecutionContext<'a> {
    fn effective_cancelled(&self) -> Option<&std::sync::atomic::AtomicBool> {
        self.cancelled.or(self.shared_cancelled.as_deref())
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
            || self
                .shared_cancelled
                .as_ref()
                .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
        {
            return Err(exn::Exn::new(ExecError::cancelled("Job cancelled")));
        }
        if self
            .cancelled
            .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
        {
            return Err(exn::Exn::new(ExecError::cancelled("Worker job cancelled")));
        }
        goose_vector::maybe_flush_active_query_cpu();
        Ok(())
    }

    pub fn local(
        config: &'a ExecutionConfig,
        catalog: &'a HashMap<String, Arc<dyn TableSource>>,
    ) -> Self {
        Self {
            scan_occurrences: config.scan_byte_budget.tracks_progress().then(Arc::default),
            config,
            catalog,
            sink_runtime: None,
            memory_pool: None,
            spill_runtime: None,
            cancelled: None,
            parent_cancelled: None,
            shared_cancelled: None,
            cte_results: None,
            worker_shard: None,
            virtual_bucket_assignments: Arc::default(),
            paired_exchanges: None,

            stage_can_subdivide_scan_ranges: false,
            stage_split_policy: None,
            exchange_override: None,
            exchange_stream_override: None,
            exchange_membership_facts: Arc::default(),
            staged_sink_run_id: None,
            staged_sink_outcomes: None,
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

    pub(crate) fn register_flow_plan(&self, plan: &PhysicalPlan, metrics: &Arc<OperatorMetrics>) {
        if let Some(reg) = &self.flow_registry {
            reg.register_plan(plan, metrics);
        }
    }

    pub(crate) fn register_flow_scan(
        &self,
        spec: &goose_ir::TableScanSpec,
        metrics: &Arc<OperatorMetrics>,
    ) {
        if let Some(reg) = &self.flow_registry {
            reg.register_scan(spec, metrics);
        }
    }

    pub fn with_sink_runtime(mut self, runtime: Arc<dyn SinkRuntime>) -> Self {
        self.sink_runtime = Some(runtime);
        self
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
        self.cancelled = Some(flag);
        self
    }

    pub fn with_shared_cancelled(mut self, flag: Arc<std::sync::atomic::AtomicBool>) -> Self {
        self.shared_cancelled = Some(flag);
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

fn spill_guidance(err: exn::Exn<ExecError>, ctx: &ExecutionContext<'_>) -> exn::Exn<ExecError> {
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

pub(crate) mod profile_time {
    use super::*;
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
}
pub(crate) use profile_time::ProfileStart;
fn virtual_now_ns() -> Option<u64> {
    goose_ir::runtime::simulation_installed()
        .then(goose_ir::GlobalContext::current)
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
            let budget =
                ensure_tracked_flow_budget(&ctx.config.scan_byte_budget, ctx.config.num_drivers);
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
    budget: &goose_vector::ScanByteBudget,
    num_drivers: usize,
) -> goose_vector::ScanByteBudget {
    let tracked = if budget.tracks_progress() {
        budget.clone()
    } else {
        goose_vector::ScanByteBudget::tracked(budget.remaining())
    };
    if tracked.query_cpu().is_none() {
        tracked.set_cpu_capacity(num_drivers.max(1));
    }
    tracked
}

pub fn execute_physical_plan(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(Vec<RowVector>, ExecutionProfile), ExecError> {
    let started = ProfileStart::now();
    // The configured deadline covers the whole execution, merged with any tighter one
    // already active, so a driver parked on I/O still wakes when it expires.
    let _deadline = ctx.config.query_deadline.enter();
    let mut sink_summary = None;
    let cache = CteResults::default();
    let memory_pool =
        MemoryPool::for_execution(ctx.memory_pool.as_ref(), ctx.config.memory_limit_bytes);
    let mut flow = LocalFlowScope::start(plan, ctx, &memory_pool, true);
    let ctx = ExecutionContext {
        cte_results: Some(&cache),
        memory_pool: Some(Arc::clone(&memory_pool)),
        flow_registry: flow.registry(),
        ..ctx.clone()
    };
    let (stream, profile_node) =
        execute_node_stream(plan, &ctx, &mut sink_summary).map_err(|e| spill_guidance(e, &ctx))?;
    let batches = BoundedBatchCollector::collect(&stream, &memory_pool, &|| ctx.check_cancelled())
        .map_err(|e| spill_guidance(e, &ctx))?;
    let profile = finish_physical_profile(started, profile_node, sink_summary, &ctx, &memory_pool);
    flow.finish();
    Ok((batches, profile))
}

fn finish_physical_profile(
    started: ProfileStart,
    profile_node: ExecutionProfileNode,
    sink_summary: Option<SinkCommitInfo>,
    ctx: &ExecutionContext<'_>,
    memory_pool: &MemoryPool,
) -> ExecutionProfile {
    let (spilled_bytes, spill_files) = ctx
        .spill_runtime
        .as_ref()
        .map(|rt| (rt.bytes_spilled(), rt.files_created()))
        .unwrap_or((0, 0));
    let mut profile = ExecutionProfile {
        shuffle: None,
        task_tails: None,
        missing_shuffle_workers: Vec::new(),
        total_wall_ns: started.elapsed_ns(),
        query_timing: None,
        root: Some(profile_node),
        sink_summary,
        peak_memory_bytes: memory_pool.peak_bytes() as u64,
        spilled_bytes,
        spill_files,
        stage_telemetry: Vec::new(),
        exchange_profiles: HashMap::new(),
        aqe: Default::default(),
        speculation: Default::default(),
    };
    profile.spilled_bytes = profile.aggregate_spilled_bytes();
    profile.spill_files = profile.aggregate_spill_files();
    profile
}

/// Direct pipeline morsels into per-driver writers. A blocking root keeps its
/// own result ordering and releases each finished batch to the shuffle.
pub(crate) fn execute_streaming_stage(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    stream: &StreamingShuffle<'_>,
) -> exn::Result<ExecutionProfileNode, ExecError> {
    execute_streaming_stage_inner(plan, ctx, stream).map_err(|err| spill_guidance(err, ctx))
}

fn execute_streaming_stage_inner(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    stream: &StreamingShuffle<'_>,
) -> exn::Result<ExecutionProfileNode, ExecError> {
    if let PhysicalPlan::OrderedProducer { input } = plan {
        return with_ordered_producer(ctx, |ctx| execute_streaming_stage_inner(input, ctx, stream));
    }
    let cache = CteResults::default();
    let memory_pool =
        MemoryPool::for_execution(ctx.memory_pool.as_ref(), ctx.config.memory_limit_bytes);
    let ctx = ExecutionContext {
        cte_results: Some(&cache),
        memory_pool: Some(memory_pool),
        ..ctx.clone()
    };
    ctx.check_cancelled()?;
    if let Some(profile) = try_streaming_partial(plan, PartialSink::Shuffle(stream), &ctx)? {
        return Ok(profile);
    }
    if let Some(profile) = grouping::try_execute_partial_for_shuffle(plan, stream, &ctx)? {
        return Ok(profile);
    }
    if root_streams_through_pipeline(plan) {
        return Ok(run_streaming_pipeline(plan, PipelineSinkKind::Stream(stream), &ctx)?.profile);
    }
    let result = RootBatches::open(plan, &ctx, &mut None)?;
    let ordered = plan.produces_ordered_rows()
        && (!plan.order_depends_on_merge_join() || ctx.require_merge_join_order);
    let schedule = pipeline::output::drain(&result.rows, ordered, stream, &ctx)?;
    let mut profile = result.finish();
    profile.metrics.output_schedule = Some(Box::new(schedule));
    Ok(profile)
}

fn union_streams(plan: &PhysicalPlan) -> bool {
    let mut read_only = true;
    plan.visit(&mut |p| read_only &= !matches!(p, PhysicalPlan::Sink { .. }));
    read_only
}

fn root_streams_through_pipeline(plan: &PhysicalPlan) -> bool {
    match plan {
        PhysicalPlan::Union { .. } => union_streams(plan),
        PhysicalPlan::HashAgg {
            mode: crate::HashAggMode::Final,
            input,
            default_groups,
            ..
        } => default_groups.is_empty() && grouping::partial_agg_group_count(input).is_some(),
        PhysicalPlan::Window { .. } => steps::streams_row_numbers(plan),
        PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::ExchangeSource { .. }
        | PhysicalPlan::Filter { .. }
        | PhysicalPlan::Unnest { .. }
        | PhysicalPlan::Expand { .. }
        | PhysicalPlan::Project { .. }
        | PhysicalPlan::Limit { .. }
        | PhysicalPlan::AsofJoin { .. } => true,
        PhysicalPlan::HashJoin { join_type, .. } => !join_type.appends_subquery_value(),
        _ => false,
    }
}

/// Convenience helper that executes a `PhysicalPlan::Sink` and returns the committed
/// [`SinkCommitInfo`] alongside [`ExecutionProfile`].
pub fn execute_sink_plan(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(SinkCommitInfo, ExecutionProfile), ExecError> {
    let (_, profile) = execute_physical_plan(plan, ctx)?;
    let summary = profile
        .sink_summary
        .clone()
        .ok_or_else(|| ExecError::internal("PhysicalPlan did not produce a SinkCommitInfo"))?;
    Ok((summary, profile))
}

pub fn split_batches_for_output(batches: Vec<RowVector>, batch_size: usize) -> Vec<RowVector> {
    let mut out = Vec::new();
    for b in batches {
        out.extend(split_row_vector(b, batch_size));
    }
    out
}

fn can_append_streaming_limit(plan: &PhysicalPlan) -> bool {
    if ordered_range(plan) {
        return false;
    }
    match plan {
        PhysicalPlan::Window { .. } => steps::streams_row_numbers(plan),
        PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::ExchangeSource { .. }
        | PhysicalPlan::Filter { .. }
        | PhysicalPlan::Unnest { .. }
        | PhysicalPlan::Expand { .. }
        | PhysicalPlan::Project { .. }
        | PhysicalPlan::Limit { .. }
        | PhysicalPlan::AsofJoin { .. } => true,
        PhysicalPlan::HashJoin { join_type, .. } => !join_type.appends_subquery_value(),
        _ => false,
    }
}

fn execute_uncorrelated_single_build(
    right: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    if matches!(
        right,
        PhysicalPlan::Limit {
            skip: 0,
            fetch: Some(fetch),
            ..
        } if *fetch <= 2
    ) || !can_append_streaming_limit(right)
    {
        return execute_node_stream(right, ctx, sink_summary);
    }
    let (source, mut steps) = decompose_pipeline(right, ctx, vec![])?;
    let ordered = right.produces_ordered_rows()
        && !steps.iter().any(|s| {
            matches!(
                s,
                StreamStep::HashJoinProbe { .. } | StreamStep::CandidateJoin(_)
            )
        });
    steps.push(StreamStep::Limit {
        ordered_input: ordered,
        op: LimitOp::new(0, Some(2), OperatorMetrics::new_arc()),
        name: "LimitExec (skip=0, fetch=Some(2))".to_string(),
    });
    let pipe_res = run_decomposed_pipeline(source, steps, ordered, PipelineSinkKind::Collect, ctx)?;
    let GlobalSinkResult::Batches(batches) = pipe_res.sink_result else {
        unreachable!()
    };
    Ok((batches, pipe_res.profile))
}

fn subquery_key_vector_has_null(vec: &goose_vector::Vector) -> bool {
    match vec {
        goose_vector::Vector::Flat(f) => f.nulls().is_some_and(|bm| bm.count_ones() < f.len()),
        goose_vector::Vector::Constant(c) => c.len > 0 && c.value().is_null(),
        goose_vector::Vector::Dictionary(d) => {
            if d.nulls
                .as_ref()
                .is_some_and(|bm| bm.count_ones() < d.indices.len())
            {
                return true;
            }
            if let Some(vnulls) = d.values.nulls() {
                for (i, &idx) in d.indices.iter().enumerate() {
                    if d.nulls.as_ref().is_none_or(|bm| bm.is_set(i))
                        && !vnulls.is_set(idx as usize)
                    {
                        return true;
                    }
                }
            }
            false
        }
    }
}

struct SubqueryFactTracker<'a> {
    track_uncorrelated_mark_in: bool,
    key_col_index: Option<usize>,
    key_expr: Option<&'a Expr>,
    key_programs: Option<crate::operators::exchange::KeyPrograms>,
    total_rows: usize,
    saw_null_key: bool,
}

impl<'a> SubqueryFactTracker<'a> {
    fn new(
        join_type: JoinType,
        build_keys: &'a [Expr],
        right_schema: &Arc<Schema>,
        pool: Option<&Arc<MemoryPool>>,
    ) -> Self {
        let track_uncorrelated_mark_in = join_type == JoinType::LeftMarkIn && build_keys.len() == 1;
        let key_expr = track_uncorrelated_mark_in.then(|| &build_keys[0]);
        let key_col_index = key_expr.and_then(|e| match e {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => right_schema.resolve_column(*id, qualifier.as_deref(), name),
            _ => None,
        });
        let key_programs = key_expr.filter(|_| key_col_index.is_none()).map(|e| {
            crate::operators::exchange::KeyPrograms::new(std::slice::from_ref(e), right_schema)
                .with_pool(pool)
        });
        Self {
            track_uncorrelated_mark_in,
            key_col_index,
            key_expr,
            key_programs,
            total_rows: 0,
            saw_null_key: false,
        }
    }

    fn observe_batch(&mut self, batch: &RowVector) -> exn::Result<(), ExecError> {
        let active = batch.active_rows();
        if active == 0 {
            return Ok(());
        }
        self.total_rows = self.total_rows.saturating_add(active);
        if !self.track_uncorrelated_mark_in || self.saw_null_key {
            return Ok(());
        }
        let compact = batch.compact();
        if let Some(col_idx) = self.key_col_index {
            if let Some(col) = compact.columns.get(col_idx)
                && subquery_key_vector_has_null(col)
            {
                self.saw_null_key = true;
            }
        } else if let (Some(expr), Some(progs)) = (self.key_expr, &self.key_programs) {
            let key_vec = progs.eval_one(0, expr, &compact)?;
            if subquery_key_vector_has_null(&key_vec) {
                self.saw_null_key = true;
            }
        }
        Ok(())
    }

    fn finish(
        &self,
        global_facts: Option<crate::operators::subquery_join::MembershipFacts>,
    ) -> Option<hash_join::spill::SubqueryGraceFacts> {
        if !self.track_uncorrelated_mark_in {
            return None;
        }
        Some(match global_facts {
            Some(gf) => hash_join::spill::SubqueryGraceFacts {
                build_is_empty: gf.right_is_empty,
                build_has_null: gf.right_has_null,
            },
            None => hash_join::spill::SubqueryGraceFacts {
                build_is_empty: self.total_rows == 0,
                build_has_null: self.saw_null_key,
            },
        })
    }
}

struct SpilledSubqueryBuild {
    build_readers: Vec<Option<Box<dyn goose_vector::SpillFileReader>>>,
    subquery_facts: Option<hash_join::spill::SubqueryGraceFacts>,
}

enum SubqueryBuildOutcome {
    InMemory(RowVector, MemoryReservation),
    Spilled(SpilledSubqueryBuild),
}

fn collect_subquery_build(
    build: BatchStream,
    right_schema: Arc<Schema>,
    max_rows: Option<usize>,
    metrics: &Arc<OperatorMetrics>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(RowVector, MemoryReservation), ExecError> {
    match collect_subquery_build_or_spill(
        build,
        right_schema,
        JoinType::LeftMark,
        &[],
        max_rows,
        false,
        None,
        metrics,
        ctx,
    )? {
        SubqueryBuildOutcome::InMemory(batch, charge) => Ok((batch, charge)),
        SubqueryBuildOutcome::Spilled(_) => {
            unreachable!("collect_subquery_build disables spill")
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Streams buffered and remaining subquery build batches into Grace spill partitions"
)]
fn spill_subquery_build_batches(
    buffered: Vec<RowVector>,
    remaining: Option<&BatchStream>,
    join_type: JoinType,
    build_keys: &[Expr],
    right_schema: &Arc<Schema>,
    global_facts: Option<crate::operators::subquery_join::MembershipFacts>,
    metrics: &Arc<OperatorMetrics>,
    spill_rt: Arc<dyn goose_vector::SpillRuntime>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<SpilledSubqueryBuild, ExecError> {
    let buffered_bytes: usize = buffered.iter().map(RowVector::approx_memory_bytes).sum();
    let num_parts = crate::primitives::radix_scatter::choose_level1_fanout(
        buffered_bytes,
        ctx.memory_pool.as_deref(),
        ctx.config.num_drivers,
    );
    let part_keys = hash_join::spill::grace_partition_keys(join_type, build_keys).to_vec();
    let writers = hash_join::spill::GracePartitionWriters::new(
        "grace_subquery_build",
        part_keys,
        spill_rt,
        Arc::clone(metrics),
        0,
        num_parts,
    )
    .with_memory_pool(ctx.memory_pool.clone())
    .with_drivers(ctx.config.num_drivers);

    let mut tracker = SubqueryFactTracker::new(
        join_type,
        build_keys,
        right_schema,
        ctx.memory_pool.as_ref(),
    );
    let check = || ctx.check_cancelled();
    for batch in buffered {
        if batch.active_rows() == 0 {
            continue;
        }
        tracker.observe_batch(&batch)?;
        writers.write_batch_checking(batch, &check)?;
    }
    if let Some(stream) = remaining {
        while let Some((batch, existing_charge)) = stream.next_batch_preserving_charge(&check)? {
            drop(existing_charge);
            let rows = batch.active_rows();
            if rows == 0 {
                continue;
            }
            metrics.add_batches_in(1);
            metrics.add_rows_in(rows as u64);
            tracker.observe_batch(&batch)?;
            writers.write_batch_checking(batch, &check)?;
        }
    }
    let build_readers = writers.finish()?;
    let subquery_facts = tracker.finish(global_facts);
    Ok(SpilledSubqueryBuild {
        build_readers,
        subquery_facts,
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "Coordinates in-memory subquery build collection with optional Grace spill fallback"
)]
fn collect_subquery_build_or_spill(
    build: BatchStream,
    right_schema: Arc<Schema>,
    join_type: JoinType,
    build_keys: &[Expr],
    max_rows: Option<usize>,
    can_spill: bool,
    global_facts: Option<crate::operators::subquery_join::MembershipFacts>,
    metrics: &Arc<OperatorMetrics>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<SubqueryBuildOutcome, ExecError> {
    let mut batches = Vec::new();
    let mut charges = Vec::new();
    let mut collected = 0usize;
    let check = || ctx.check_cancelled();
    while let Some((mut batch, existing_charge)) = build.next_batch_preserving_charge(&check)? {
        let active = batch.active_rows();
        if active == 0 {
            continue;
        }
        if let Some(limit) = max_rows {
            let remaining = limit.saturating_sub(collected);
            if remaining == 0 {
                break;
            }
            if active > remaining {
                batch = batch.compact().slice(0, remaining);
            }
        }
        let rows = batch.active_rows();
        metrics.add_batches_in(1);
        metrics.add_rows_in(rows as u64);
        collected = collected.saturating_add(rows);
        let same_pool = existing_charge.as_ref().is_some_and(|c| {
            c.pool().is_some_and(|p| {
                ctx.memory_pool
                    .as_ref()
                    .is_some_and(|cur| Arc::ptr_eq(p, cur))
            })
        });
        let charge_res = if same_pool {
            Ok(existing_charge.expect("checked is_some"))
        } else {
            drop(existing_charge);
            charge_batch(&batch, ctx.memory_pool.clone(), "SubqueryJoinBuild", None)
        };
        match charge_res {
            Ok(charge) => {
                batches.push(batch);
                charges.push(charge);
            }
            Err(err) if can_spill && err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                drop(charges);
                batches.push(batch);
                let spill_rt = Arc::clone(
                    ctx.spill_runtime
                        .as_ref()
                        .expect("can_spill requires SpillRuntime"),
                );
                let spilled = spill_subquery_build_batches(
                    batches,
                    Some(&build),
                    join_type,
                    build_keys,
                    &right_schema,
                    global_facts,
                    metrics,
                    spill_rt,
                    ctx,
                )?;
                return Ok(SubqueryBuildOutcome::Spilled(spilled));
            }
            Err(err) => return Err(err),
        }
        if max_rows.is_some_and(|limit| collected >= limit) {
            break;
        }
    }
    let mut concat_charge = MemoryReservation::new(ctx.memory_pool.clone(), "SubqueryJoinConcat");
    if batches.len() > 1 {
        // Concatenation shares string payloads but allocates fresh flat columns.
        let rows = batches.iter().map(RowVector::active_rows).sum::<usize>();
        let bytes = right_schema
            .fields
            .iter()
            .map(|field| match field.data_type {
                DataType::Boolean => rows.div_ceil(8),
                DataType::Null => 0,
                DataType::Utf8 | DataType::Binary => {
                    rows.saturating_mul(size_of::<goose_vector::StringView>())
                }
                DataType::Variant => rows.saturating_mul(size_of::<goose_vector::VariantSlice>()),
                ref dtype => rows.saturating_mul(dtype.nominal_byte_width()),
            })
            .fold(0usize, usize::saturating_add);
        if let Err(err) = concat_charge.try_grow(bytes) {
            if can_spill && err.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                drop(charges);
                drop(concat_charge);
                let spill_rt = Arc::clone(
                    ctx.spill_runtime
                        .as_ref()
                        .expect("can_spill requires SpillRuntime"),
                );
                let spilled = spill_subquery_build_batches(
                    batches,
                    None,
                    join_type,
                    build_keys,
                    &right_schema,
                    global_facts,
                    metrics,
                    spill_rt,
                    ctx,
                )?;
                return Ok(SubqueryBuildOutcome::Spilled(spilled));
            }
            return Err(err);
        }
    }
    let batch = concat_batches(Arc::clone(&right_schema), &batches, ctx.config.num_drivers)?;
    match charge_batch(
        &batch,
        ctx.memory_pool.clone(),
        "SubqueryJoinBuild",
        Some(&mut concat_charge),
    ) {
        Ok(charge) => Ok(SubqueryBuildOutcome::InMemory(batch, charge)),
        Err(err) if can_spill && err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
            drop(charges);
            drop(concat_charge);
            drop(batches);
            let spill_rt = Arc::clone(
                ctx.spill_runtime
                    .as_ref()
                    .expect("can_spill requires SpillRuntime"),
            );
            let spilled = spill_subquery_build_batches(
                vec![batch],
                None,
                join_type,
                build_keys,
                &right_schema,
                global_facts,
                metrics,
                spill_rt,
                ctx,
            )?;
            Ok(SubqueryBuildOutcome::Spilled(spilled))
        }
        Err(err) => Err(err),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Executes spilled subquery Grace join across probe partitioning and partition probing"
)]
fn execute_subquery_grace_spill(
    initial_probe: Vec<RowVector>,
    probe: BatchStream,
    build_readers: Vec<Option<Box<dyn goose_vector::SpillFileReader>>>,
    subquery_facts: Option<hash_join::spill::SubqueryGraceFacts>,
    prior_output: Option<SpillableBatchBuffer>,
    left_schema: Arc<Schema>,
    right_schema: Arc<Schema>,
    output_schema: Arc<Schema>,
    join_type: JoinType,
    probe_keys: Vec<Expr>,
    build_keys: Vec<Expr>,
    null_equals_null: Vec<bool>,
    filter: Option<Expr>,
    output_projection: Option<(Vec<usize>, Vec<usize>)>,
    metrics: Arc<OperatorMetrics>,
    lp: ExecutionProfileNode,
    rp: ExecutionProfileNode,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let spill_rt = Arc::clone(
        ctx.spill_runtime
            .as_ref()
            .expect("Grace subquery spill requires SpillRuntime"),
    );
    let probe_part_keys = hash_join::spill::grace_partition_keys(join_type, &probe_keys).to_vec();
    let probe_writers = hash_join::spill::GracePartitionWriters::new(
        "grace_subquery_probe",
        probe_part_keys,
        Arc::clone(&spill_rt),
        Arc::clone(&metrics),
        0,
        build_readers.len(),
    )
    .with_memory_pool(ctx.memory_pool.clone())
    .with_drivers(ctx.config.num_drivers);

    let check = || ctx.check_cancelled();
    for batch in initial_probe {
        if batch.active_rows() == 0 {
            continue;
        }
        probe_writers.write_batch_checking(batch, &check)?;
    }
    while let Some((batch, existing_charge)) = probe.next_batch_preserving_charge(&check)? {
        drop(existing_charge);
        let rows = batch.active_rows();
        if rows == 0 {
            continue;
        }
        metrics.add_batches_in(1);
        metrics.add_rows_in(rows as u64);
        probe_writers.write_batch_checking(batch, &check)?;
    }
    let probe_readers = probe_writers.finish()?;

    let partitions: Vec<_> = build_readers
        .into_iter()
        .zip(probe_readers)
        .filter(|(b, p)| b.is_some() || p.is_some())
        .collect();
    let grace = hash_join::spill::GraceSource {
        partitions: Vec::new(),
        join_type,
        probe_schema: left_schema,
        build_schema: right_schema,
        output_schema,
        probe_keys: probe_keys.into(),
        build_keys: build_keys.into(),
        null_equals_null,
        residual_filter: filter,
        output_projection,
        subquery_facts,
        metrics: Arc::clone(&metrics),
        spill_runtime: spill_rt,
    };
    let part_ctx = hash_join::spill::GracePartitionContext {
        batch_size: ctx.config.batch_size,
        num_drivers: ctx.config.num_drivers,
        memory_pool: ctx.memory_pool.clone(),
        cancelled: ctx.effective_cancelled(),
        parent_cancelled: ctx.parent_cancelled,
        fast_paths: &ctx.config.fast_paths,
    };
    let mut output = prior_output.unwrap_or_else(|| {
        SpillableBatchBuffer::new(
            ctx.memory_pool.clone(),
            ctx.spill_runtime.clone(),
            Arc::clone(&metrics),
            "SubqueryJoinOutput",
        )
    });
    let mut emit = |batch: RowVector| -> exn::Result<(), ExecError> {
        if batch.active_rows() == 0 {
            return Ok(());
        }
        output.extend(vec![batch])
    };
    for partition in partitions {
        let _ = grace.push_partition(partition, &part_ctx, false, &mut emit)?;
    }
    let result = output.finish()?;
    Ok((
        result,
        ExecutionProfileNode {
            kind: Kind::HashJoin,
            rf_meta: RfMeta {
                join_id: metrics.join_id,
                ..Default::default()
            },
            operator: format!("{join_type} (grace-spill)"),
            metrics: metrics.snapshot(),
            children: vec![lp, rp],
        },
    ))
}

fn flush_subquery_output_for_grace(
    output: SpillableBatchBuffer,
    prior_batches_out: u64,
    metrics: &Arc<OperatorMetrics>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<SpillableBatchBuffer, ExecError> {
    if prior_batches_out == 0 || output.is_spilling() {
        return Ok(output);
    }
    // Spill already-emitted in-memory probe batches to disk before Grace partitioning so they
    // do not pin `MemoryPool` headroom during build/probe spill writers.
    let prior_stream = output.finish()?;
    let mut spilled = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        Arc::clone(metrics),
        "SubqueryJoinOutput",
    )
    .spill_output(true);
    let check = || ctx.check_cancelled();
    while let Some((batch, charge)) = prior_stream.next_batch_preserving_charge(&check)? {
        drop(charge);
        spilled.push(batch)?;
    }
    Ok(spilled)
}

fn execute_subquery_join(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type,
        on,
        null_equals_null,
        filter,
        output_projection,
        schema,
        ..
    } = plan
    else {
        unreachable!()
    };
    let (probe, lp) = execute_node_stream(left, ctx, sink_summary)?;
    let uncorrelated_single = *join_type == JoinType::Single && on.is_empty() && filter.is_none();
    let (build, rp) = if uncorrelated_single {
        execute_uncorrelated_single_build(right, ctx, sink_summary)?
    } else {
        execute_node_stream(right, ctx, sink_summary)?
    };
    let metrics = OperatorMetrics::new_join();
    ctx.register_flow_plan(plan, &metrics);
    let start = Instant::now();
    let left_schema = Arc::new(left.schema());
    let right_schema = Arc::new(right.schema());
    let (probe_keys, build_keys): (Vec<Expr>, Vec<Expr>) = on.iter().cloned().unzip();
    let global_facts = crate::planner::can_partition_uncorrelated_mark_in(
        *join_type,
        on,
        filter.as_ref(),
        null_equals_null,
    )
    .then(|| match right.as_ref() {
        PhysicalPlan::ExchangeSource { exchange_id, .. } => {
            ctx.exchange_membership_facts.get(exchange_id).copied()
        }
        _ => None,
    })
    .flatten();
    let can_spill = !uncorrelated_single
        && ctx.spill_runtime.is_some()
        && hash_join::spill::can_grace_spill(
            *join_type,
            on,
            filter.as_ref(),
            &left_schema,
            &right_schema,
            &probe_keys,
            &build_keys,
        );

    let (build, build_charge) = match collect_subquery_build_or_spill(
        build,
        Arc::clone(&right_schema),
        *join_type,
        &build_keys,
        uncorrelated_single.then_some(2),
        can_spill,
        global_facts,
        &metrics,
        ctx,
    )? {
        SubqueryBuildOutcome::InMemory(batch, charge) => (batch, charge),
        SubqueryBuildOutcome::Spilled(SpilledSubqueryBuild {
            build_readers,
            subquery_facts,
        }) => {
            return execute_subquery_grace_spill(
                Vec::new(),
                probe,
                build_readers,
                subquery_facts,
                None,
                left_schema,
                right_schema,
                Arc::new(schema.clone()),
                *join_type,
                probe_keys,
                build_keys,
                null_equals_null.clone(),
                filter.clone(),
                output_projection.clone(),
                metrics,
                lp,
                rp,
                ctx,
            );
        }
    };
    if *join_type == JoinType::Single
        && on.is_empty()
        && filter.is_none()
        && !probe.has_pull_segments()
        && schema
            .fields
            .last()
            .is_some_and(|f| subquery_join::is_fixed_width_scalar_type(&f.data_type))
        && ctx.config.fast_paths.select(FastPath::JoinScalarConstant)
    {
        let build_rows = build.active_rows();
        if build_rows > 1 && probe.num_rows() > 0 {
            exn::bail!(ExecError::invalid_sql(
                "Scalar subquery returned more than one row"
            ));
        }
        let scalar = subquery_join::single_scalar_value(&build, schema)?;
        let result =
            probe.with_appended_constant(Arc::new(schema.clone()), scalar, Some(build_charge));
        metrics.add_batches_in(result.num_batches() as u64);
        metrics.add_rows_in(result.num_rows() as u64);
        metrics.add_batches_out(result.num_batches() as u64);
        metrics.add_rows_out(result.num_rows() as u64);
        metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
        return Ok((
            result,
            ExecutionProfileNode {
                kind: Kind::HashJoin,
                rf_meta: RfMeta {
                    join_id: metrics.join_id,
                    ..Default::default()
                },
                operator: join_type.to_string(),
                metrics: metrics.snapshot(),
                children: vec![lp, rp],
            },
        ));
    }
    let join = match subquery_join::SubqueryJoin::build(
        &left_schema,
        &build,
        *join_type,
        on,
        filter.as_ref(),
        Arc::new(schema.clone()),
        ctx.config.num_drivers,
        ctx.config.batch_size,
        ctx.memory_pool.clone(),
        &ctx.config.fast_paths,
        global_facts,
    ) {
        Ok(join) => join,
        Err(err)
            if can_spill
                && matches!(
                    err.code,
                    goose_ir::ErrorCode::MemoryLimitExceeded | goose_ir::ErrorCode::Overflow
                ) =>
        {
            drop(build_charge);
            let spill_rt = Arc::clone(
                ctx.spill_runtime
                    .as_ref()
                    .expect("can_spill requires SpillRuntime"),
            );
            let SpilledSubqueryBuild {
                build_readers,
                subquery_facts,
            } = spill_subquery_build_batches(
                vec![build],
                None,
                *join_type,
                &build_keys,
                &right_schema,
                global_facts,
                &metrics,
                spill_rt,
                ctx,
            )?;
            return execute_subquery_grace_spill(
                Vec::new(),
                probe,
                build_readers,
                subquery_facts,
                None,
                left_schema,
                right_schema,
                Arc::new(schema.clone()),
                *join_type,
                probe_keys,
                build_keys,
                null_equals_null.clone(),
                filter.clone(),
                output_projection.clone(),
                metrics,
                lp,
                rp,
                ctx,
            );
        }
        Err(err) => return Err(err),
    };
    let mut output = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        metrics.clone(),
        "SubqueryJoinOutput",
    );
    let mut prior_batches_out = 0u64;
    let mut prior_rows_out = 0u64;
    loop {
        let mut batches = Vec::new();
        let mut charges = Vec::new();
        let mut probe_oom = false;
        for _ in 0..ctx.config.num_drivers.max(1) {
            let Some((batch, existing_charge)) =
                probe.next_batch_preserving_charge(&|| ctx.check_cancelled())?
            else {
                break;
            };
            metrics.add_batches_in(1);
            metrics.add_rows_in(batch.active_rows() as u64);
            let same_pool = existing_charge.as_ref().is_some_and(|c| {
                c.pool().is_some_and(|p| {
                    ctx.memory_pool
                        .as_ref()
                        .is_some_and(|cur| Arc::ptr_eq(p, cur))
                })
            });
            let charge_res = if same_pool {
                Ok(existing_charge.expect("checked is_some"))
            } else {
                drop(existing_charge);
                charge_batch(&batch, ctx.memory_pool.clone(), "SubqueryJoinProbe", None)
            };
            match charge_res {
                Ok(charge) => {
                    batches.push(batch);
                    charges.push(charge);
                }
                Err(err) if can_spill && err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                    batches.push(batch);
                    probe_oom = true;
                    break;
                }
                Err(err) => return Err(err),
            }
        }
        if probe_oom {
            drop(charges);
            drop(join);
            drop(build_charge);
            let prior_output =
                flush_subquery_output_for_grace(output, prior_batches_out, &metrics, ctx)?;
            if prior_batches_out > 0 {
                metrics.add_batches_out(prior_batches_out);
                metrics.add_rows_out(prior_rows_out);
            }
            let spill_rt = Arc::clone(
                ctx.spill_runtime
                    .as_ref()
                    .expect("can_spill requires SpillRuntime"),
            );
            let SpilledSubqueryBuild {
                build_readers,
                subquery_facts,
            } = spill_subquery_build_batches(
                vec![build],
                None,
                *join_type,
                &build_keys,
                &right_schema,
                global_facts,
                &metrics,
                spill_rt,
                ctx,
            )?;
            return execute_subquery_grace_spill(
                batches,
                probe,
                build_readers,
                subquery_facts,
                Some(prior_output),
                left_schema,
                right_schema,
                Arc::new(schema.clone()),
                *join_type,
                probe_keys,
                build_keys,
                null_equals_null.clone(),
                filter.clone(),
                output_projection.clone(),
                metrics,
                lp,
                rp,
                ctx,
            );
        }
        if batches.is_empty() {
            break;
        }
        match join.probe(&batches) {
            Ok(out) => {
                for b in &out {
                    if b.active_rows() > 0 {
                        prior_batches_out += 1;
                        prior_rows_out += b.active_rows() as u64;
                    }
                }
                output.extend(out)?;
            }
            Err(err) if can_spill && err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
                drop(charges);
                drop(join);
                drop(build_charge);
                let prior_output =
                    flush_subquery_output_for_grace(output, prior_batches_out, &metrics, ctx)?;
                if prior_batches_out > 0 {
                    metrics.add_batches_out(prior_batches_out);
                    metrics.add_rows_out(prior_rows_out);
                }
                let spill_rt = Arc::clone(
                    ctx.spill_runtime
                        .as_ref()
                        .expect("can_spill requires SpillRuntime"),
                );
                let SpilledSubqueryBuild {
                    build_readers,
                    subquery_facts,
                } = spill_subquery_build_batches(
                    vec![build],
                    None,
                    *join_type,
                    &build_keys,
                    &right_schema,
                    global_facts,
                    &metrics,
                    spill_rt,
                    ctx,
                )?;
                return execute_subquery_grace_spill(
                    batches,
                    probe,
                    build_readers,
                    subquery_facts,
                    Some(prior_output),
                    left_schema,
                    right_schema,
                    Arc::new(schema.clone()),
                    *join_type,
                    probe_keys,
                    build_keys,
                    null_equals_null.clone(),
                    filter.clone(),
                    output_projection.clone(),
                    metrics,
                    lp,
                    rp,
                    ctx,
                );
            }
            Err(err) => return Err(err),
        }
    }
    let result = output.finish()?;
    metrics.add_batches_out(result.num_batches() as u64);
    metrics.add_rows_out(result.num_rows() as u64);
    metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
    Ok((
        result,
        ExecutionProfileNode {
            kind: Kind::HashJoin,
            rf_meta: RfMeta {
                join_id: metrics.join_id,
                ..Default::default()
            },
            operator: join_type.to_string(),
            metrics: metrics.snapshot(),
            children: vec![lp, rp],
        },
    ))
}

fn execute_window(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    window_exprs: &[WindowExpr],
    partition_limit: Option<usize>,
    schema: &Schema,
    post_filter: Option<(crate::operators::filter::FilterOp, String)>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let metrics = OperatorMetrics::new_arc();
    ctx.register_flow_plan(plan, &metrics);
    let pipe = run_streaming_pipeline(
        input,
        PipelineSinkKind::WindowInput(
            Arc::clone(&metrics),
            window::RankPrefix::new(window_exprs, partition_limit),
        ),
        ctx,
    )?;
    let GlobalSinkResult::Batches(batches) = pipe.sink_result else {
        return Err(ExecError::internal("Window input did not produce batches").into());
    };
    let start = Instant::now();
    let result = window::execute_stream_filtered(
        batches,
        Arc::new(input.schema()),
        window_exprs,
        partition_limit,
        Arc::new(schema.clone()),
        ctx.config,
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        metrics.clone(),
        post_filter.as_ref().map(|(op, _)| op),
        ctx.effective_cancelled(),
        ctx.parent_cancelled,
        &|| ctx.check_cancelled(),
    )?;
    metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
    let operator = match plan {
        PhysicalPlan::Window { partial: true, .. } => "WindowExec (Partial)".into(),
        _ => "WindowExec".into(),
    };
    let window_profile = ExecutionProfileNode {
        kind: Kind::Window,
        rf_meta: Default::default(),
        operator,
        metrics: metrics.snapshot(),
        children: vec![pipe.profile],
    };
    let profile = match post_filter {
        Some((op, name)) => ExecutionProfileNode {
            kind: Kind::Filter,
            rf_meta: Default::default(),
            operator: name,
            metrics: op.metrics.snapshot(),
            children: vec![window_profile],
        },
        None => window_profile,
    };
    Ok((result, profile))
}

fn execute_cte_ref(
    plan: &PhysicalPlan,
    id: u64,
    schema: &Schema,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let cache = ctx
        .cte_results
        .ok_or_else(|| ExecError::internal("Missing query-scoped CTE cache"))?;
    let cell = cache.results.lock().entry(id).or_default().clone();
    let mut children = Vec::new();
    let metrics = OperatorMetrics::new_arc();
    ctx.register_flow_plan(plan, &metrics);
    let batches = cell
        .get_or_init(|| {
            let def = cache.defs.lock().get(&id).cloned();
            let def =
                def.ok_or_else(|| ExecError::internal(format!("Missing CTE definition {id}")))?;
            let (stream, profile) =
                execute_node_stream(&def, ctx, sink_summary).map_err(|error| (*error).clone())?;
            let start = Instant::now();
            let buffer = SpillableBatchBuffer::new(
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                metrics.clone(),
                "MaterializeCte",
            );
            let batches = stream
                .into_replayable(buffer, &|| ctx.check_cancelled())
                .map_err(|error| (*error).clone())?;
            metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
            children.push(profile);
            Ok(batches)
        })
        .as_ref()
        .map_err(|error| exn::Exn::new(error.clone()))?
        .reader(Arc::new(schema.clone()));
    ctx.check_cancelled()?;
    metrics.add_rows_out(batches.num_rows() as u64);
    metrics.add_batches_out(batches.num_batches() as u64);
    let (kind, operator) = if children.is_empty() {
        (Kind::CteScan { id: Some(id) }, format!("CteScan {id}"))
    } else {
        metrics.add_rows_in(batches.num_rows() as u64);
        metrics.add_batches_in(batches.num_batches() as u64);
        (
            Kind::MaterializeCte { id: Some(id) },
            format!("MaterializeCte {id}"),
        )
    };
    Ok((
        batches,
        ExecutionProfileNode {
            kind,
            rf_meta: Default::default(),
            operator,
            metrics: metrics.snapshot(),
            children,
        },
    ))
}

#[expect(
    clippy::too_many_arguments,
    reason = "Cascading rollup requires input plan, expressions, default groups, mode, schema, and context"
)]
fn execute_cascading_rollup(
    plan: &PhysicalPlan,
    expand_input: &PhysicalPlan,
    group_exprs: &[Expr],
    aggr_exprs: &[Expr],
    mode: &HashAggMode,
    default_groups: &[Vec<ScalarValue>],
    schema: &Schema,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let PhysicalPlan::Expand {
        input, projections, ..
    } = expand_input
    else {
        return Err(exn::Exn::new(ExecError::internal(
            "Cascading rollup needs an Expand layout",
        )));
    };
    let level0_grouped = match input.as_ref() {
        PhysicalPlan::HashAgg {
            mode: HashAggMode::Partial | HashAggMode::Single | HashAggMode::Final,
            group_exprs: child_groups,
            default_groups: child_defaults,
            schema: child_schema,
            ..
        } if child_defaults.is_empty() && !projections.is_empty() => {
            let level0_keys: Vec<_> = projections[0][..group_exprs.len()]
                .iter()
                .filter(|e| matches!(e, Expr::Column { .. }))
                .collect();
            let mut seen = HashSet::new();
            level0_keys.len() == child_groups.len()
                && level0_keys.iter().all(|e| {
                    bare_column_index(e, child_schema)
                        .is_some_and(|idx| idx < child_groups.len() && seen.insert(idx))
                })
                && ctx
                    .config
                    .fast_paths
                    .select(FastPath::AggRollupGroupedInput)
        }
        _ => false,
    };
    let (mut source, profile, child_dicts) = match input.as_ref() {
        PhysicalPlan::HashAgg {
            default_key_positions,
            default_groups: child_defaults,
            input: child_in,
            group_exprs: child_groups,
            aggr_exprs: child_aggs,
            mode: child_mode @ (HashAggMode::Partial | HashAggMode::Single),
            schema: child_schema,
        } if level0_grouped && child_defaults.is_empty() => grouping::execute_grouping_keep_dicts(
            GroupingRequest {
                plan: Some(input.as_ref()),
                input: child_in,
                group_exprs: child_groups.clone(),
                aggr_exprs: child_aggs,
                mode: child_mode.clone(),
                schema: child_schema,
                default_groups: child_defaults,
                default_key_positions,
                operator: format!("HashAggExec ({child_mode:?})"),
                needed_output_cols: None,
                positional_input: None,
            },
            ctx,
        )?,
        _ => {
            let (s, p) = execute_node_stream(input, ctx, sink_summary)?;
            (s, p, Vec::new())
        }
    };
    let metrics = OperatorMetrics::new_arc();
    ctx.register_flow_plan(plan, &metrics);
    let _flow_op = crate::flow::enter_op(&metrics);
    let start = Instant::now();

    let mut rollup_input_schema = input.schema();
    let mut kept_dicts = Vec::new();
    let mut unified_reservations = Vec::new();
    let mut decode_slots: Vec<Option<Vector>> = vec![None; group_exprs.len()];
    let input = if !child_dicts.is_empty() {
        let orig_child_schema = input.schema();
        let n = group_exprs.len();
        let mut decode_now = Vec::new();
        for mut dict in child_dicts {
            let child_slot = dict.group_slot;
            let mut matching = projections[0][..n]
                .iter()
                .enumerate()
                .filter(|(_, e)| bare_column_index(e, &orig_child_schema) == Some(child_slot))
                .map(|(j, _)| j);
            let rollup_slot = matching.next().filter(|_| matching.next().is_none());
            let used_in_states = projections[0][n..]
                .iter()
                .any(|e| bare_column_index(e, &orig_child_schema) == Some(child_slot));
            let passthrough_ok = rollup_slot.is_some_and(|slot| {
                !used_in_states
                    && projections.iter().all(|set| {
                        bare_column_index(&set[slot], &orig_child_schema) == Some(child_slot)
                            || matches!(&set[slot], Expr::Literal(v) if v.is_null())
                    })
                    && default_groups.iter().all(|row| row[slot].is_null())
            });
            if passthrough_ok {
                let slot = rollup_slot.unwrap();
                rollup_input_schema.fields[child_slot].data_type = dict.code_type.clone();
                decode_slots[slot] = Some(dict.labels().clone());
                dict.group_slot = slot;
                kept_dicts.push(dict);
            } else {
                decode_now.push(dict);
            }
        }
        if !decode_now.is_empty() {
            source = grouping::dictionary::decode_all(
                &mut decode_now,
                source,
                &rollup_input_schema,
                ctx,
                &metrics,
            )?;
        }
        // Drain the child on this thread into a spillable buffer. Rollup drivers then claim
        // charged batches from it and release each one after ingestion.
        source.into_buffer(
            SpillableBatchBuffer::new(
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                metrics.clone(),
                "CascadingRollupInput",
            ),
            &|| ctx.check_cancelled(),
        )?
    } else {
        let unified = grouping::dictionary::drain_and_unify_rollup_input(
            source,
            &rollup_input_schema,
            projections,
            group_exprs.len(),
            default_groups,
            ctx,
            &metrics,
        )?;
        rollup_input_schema = unified.schema;
        decode_slots = unified.decode_slots;
        unified_reservations = unified.reservations;
        unified.stream
    };
    metrics.add_rows_in(input.num_rows() as u64);
    let mut output = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        metrics.clone(),
        "RollupOutput",
    );
    let (partial_types_buf, prune_spec) = match mode {
        HashAggMode::RollupPartial(types) => (Some(types.as_slice()), None),
        HashAggMode::RollupPrunedPartial(spec) => (None, Some(spec.as_ref())),
        _ => (None, None),
    };
    let pruned_types: Vec<DataType> = prune_spec
        .map(|s| {
            s.final_schema.fields[group_exprs.len().min(s.final_schema.len())..]
                .iter()
                .map(|f| f.data_type.clone())
                .collect()
        })
        .unwrap_or_default();
    let partial_result_types =
        partial_types_buf.or_else(|| prune_spec.map(|_| pruned_types.as_slice()));
    rollup::execute(
        input,
        rollup_input_schema,
        projections,
        group_exprs,
        aggr_exprs,
        schema,
        default_groups,
        partial_result_types,
        prune_spec,
        &decode_slots,
        level0_grouped,
        ctx.config,
        ctx.worker_shard,
        ctx.memory_pool.as_ref(),
        ctx.spill_runtime.as_ref(),
        rollup::RollupCancel {
            cancelled: ctx.effective_cancelled(),
            parent_cancelled: ctx.parent_cancelled,
        },
        &mut output,
    )?;
    // Keep dictionary label reservations alive while `output` acquires shared slab leases.
    drop(kept_dicts);
    drop(unified_reservations);
    let out = output.finish()?;
    metrics.add_rows_out(out.num_rows() as u64);
    metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
    Ok((
        out,
        ExecutionProfileNode {
            kind: Kind::HashAgg(AggProfile::CascadingRollup),
            rf_meta: Default::default(),
            operator: "CascadingRollupExec".into(),
            metrics: metrics.snapshot(),
            children: vec![profile],
        },
    ))
}

fn execute_distinct(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    partial: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let schema = input.schema();
    let (rows, mut profile) = if schema.fields.is_empty() {
        let (source, mut steps) = decompose_pipeline(input, ctx, vec![])?;
        let metrics = OperatorMetrics::new_arc();
        ctx.register_flow_plan(plan, &metrics);
        steps.push(StreamStep::Limit {
            ordered_input: false,
            op: LimitOp::new(0, Some(1), metrics),
            name: "DistinctExec".into(),
        });
        let pipe = run_decomposed_pipeline(source, steps, false, PipelineSinkKind::Collect, ctx)?;
        let GlobalSinkResult::Batches(rows) = pipe.sink_result else {
            unreachable!()
        };
        (rows, pipe.profile)
    } else {
        let positional = schema.with_global_ids();
        execute_grouping(
            GroupingRequest {
                plan: Some(plan),
                input,
                group_exprs: positional.fields.iter().map(goose_ir::col_ref).collect(),
                aggr_exprs: &[],
                mode: HashAggMode::Single,
                schema: &schema,
                default_groups: &[],
                default_key_positions: &[],
                operator: "DistinctExec".into(),
                needed_output_cols: None,
                positional_input: Some(&positional),
            },
            ctx,
        )?
    };
    profile.kind = Kind::Distinct { partial };
    Ok((rows, profile))
}

fn execute_set_operation(
    plan: &PhysicalPlan,
    inputs: &[PhysicalPlan],
    op: SetOp,
    all: bool,
    schema: &Schema,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    if inputs.len() < 2 {
        return Err(exn::Exn::new(ExecError::internal(
            "Set operation needs at least two inputs",
        )));
    }
    let t0 = Instant::now();
    let metrics = OperatorMetrics::new_arc();
    ctx.register_flow_plan(plan, &metrics);
    let resources = SetResources {
        pool: ctx.memory_pool.clone(),
        spill: ctx.spill_runtime.clone(),
        metrics: metrics.clone(),
    };
    let operation = SetOperation {
        resources,
        schema: Arc::new(schema.clone()),
        op,
        all,
        cancelled: ctx.effective_cancelled(),
        parent_cancelled: ctx.parent_cancelled,
        batch_size: ctx.config.batch_size,
    };
    let mut children = Vec::with_capacity(inputs.len());
    let mut accumulated = None;
    for input in inputs {
        let pipe = run_streaming_pipeline(
            input,
            PipelineSinkKind::SetInput(operation.resources.clone(), None),
            ctx,
        )?;
        metrics.add_rows_in(pipe.profile.metrics.rows_out);
        children.push(pipe.profile);
        let GlobalSinkResult::SetInput(current) = pipe.sink_result else {
            unreachable!()
        };
        accumulated = Some(match accumulated {
            None => current,
            Some(left) => operation.evaluate(left, current, 0)?,
        });
    }
    let batches = accumulated.expect("nonempty inputs");
    metrics.add_rows_out(batches.num_rows() as u64);
    metrics.add_batches_out(batches.num_batches() as u64);
    metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
    Ok((
        batches,
        ExecutionProfileNode {
            kind: match op {
                SetOp::Intersect => Kind::Intersect,
                SetOp::Except => Kind::Except,
            },
            rf_meta: Default::default(),
            operator: format!("{op:?}Exec"),
            metrics: metrics.snapshot(),
            children,
        },
    ))
}

/// A terminal sorted result can leave its final merge paused between batches. Interior
/// operators can require replay or retain memory and keep their spillable output.
struct RootBatches {
    rows: BatchStream,
    profile: ExecutionProfileNode,
    sort_metrics: Option<Arc<OperatorMetrics>>,
}

impl RootBatches {
    fn open(
        plan: &PhysicalPlan,
        ctx: &ExecutionContext<'_>,
        summary: &mut Option<SinkCommitInfo>,
    ) -> exn::Result<Self, ExecError> {
        if let PhysicalPlan::Sort { input, exprs } = plan {
            if input.ordered_on(exprs) {
                return open_ordered_sort_bypass(input, ctx, summary);
            }
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(plan, &metrics);
            let (rows, profile) = run_sort(
                input,
                exprs,
                ctx,
                SortOutput::Pull,
                false,
                0..usize::MAX,
                metrics.clone(),
            )?;
            Ok(Self {
                rows,
                profile,
                sort_metrics: Some(metrics),
            })
        } else {
            let (rows, profile) = execute_node_stream(plan, ctx, summary)?;
            Ok(Self {
                rows,
                profile,
                sort_metrics: None,
            })
        }
    }

    fn finish(mut self) -> ExecutionProfileNode {
        if let Some(metrics) = self.sort_metrics {
            self.profile.metrics = metrics.snapshot();
        }
        self.profile
    }
}

fn execute_sort_node(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    exprs: &[SortExpr],
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    execute_ordered_sort(Some(plan), input, exprs, ctx, false, 0, None)
}

fn execute_sort_node_with_spill_output(
    input: &PhysicalPlan,
    exprs: &[SortExpr],
    ctx: &ExecutionContext<'_>,
    spill_output: bool,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    execute_ordered_sort(None, input, exprs, ctx, spill_output, 0, None)
}

fn execute_ordered_sort(
    plan: Option<&PhysicalPlan>,
    input: &PhysicalPlan,
    exprs: &[SortExpr],
    ctx: &ExecutionContext<'_>,
    spill_output: bool,
    skip: usize,
    fetch: Option<usize>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let output = if spill_output {
        SortOutput::Spill
    } else {
        SortOutput::Buffer
    };
    let metrics = OperatorMetrics::new_arc();
    if let Some(plan) = plan {
        ctx.register_flow_plan(plan, &metrics);
    }
    run_sort(
        input,
        exprs,
        ctx,
        output,
        false,
        skip..fetch.unwrap_or(usize::MAX),
        metrics,
    )
}

#[inline(never)]
fn open_ordered_sort_bypass(
    input: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<RootBatches, ExecError> {
    let ordered_ctx = ctx.with_require_merge_join_order(true);
    let (rows, profile) = execute_node_stream(input, &ordered_ctx, summary)?;
    Ok(RootBatches {
        rows,
        profile,
        sort_metrics: None,
    })
}

#[inline(never)]
fn execute_ordered_sort_bypass(
    input: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let ordered_ctx = ctx.with_require_merge_join_order(true);
    execute_node_stream(input, &ordered_ctx, &mut None)
}

fn run_sort(
    input: &PhysicalPlan,
    exprs: &[SortExpr],
    ctx: &ExecutionContext<'_>,
    output: SortOutput,
    stable_ties: bool,
    rows: std::ops::Range<usize>,
    metrics: Arc<OperatorMetrics>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    if !stable_ties && rows.start == 0 && rows.end == usize::MAX && input.ordered_on(exprs) {
        return execute_ordered_sort_bypass(input, ctx);
    }
    let programs = SortPrograms::new(Arc::new(exprs.to_vec()));
    let schema = Arc::new(input.schema());
    let sink = PipelineSinkKind::Sort(Arc::clone(&schema), programs, Arc::clone(&metrics));
    let (source, steps) = pipeline::decompose_pipeline(input, ctx, vec![])?;
    let pipe_res = pipeline::run_decomposed_pipeline(source, steps, stable_ties, sink, ctx)?;
    let GlobalSinkResult::SortStates(states) = pipe_res.sink_result else {
        unreachable!()
    };
    let _flow_op = crate::flow::enter_op(&metrics);
    let out = finish_sort_states_for_output(
        states,
        FinishSortParams {
            schema,
            sort_exprs: exprs,
            batch_size: ctx.config.batch_size,
            drivers: ctx.config.num_drivers,
            fetch: (rows.end != usize::MAX).then_some(rows.end),
            skip: rows.start,
            memory_pool: ctx.memory_pool.clone(),
            spill_runtime: ctx.spill_runtime.clone(),
            cancelled: ctx.effective_cancelled(),
            parent_cancelled: ctx.parent_cancelled,
            metrics: &metrics,
        },
        output,
    )?;
    let node_prof = ExecutionProfileNode {
        kind: Kind::Sort,
        rf_meta: Default::default(),
        operator: "SortExec".to_string(),
        metrics: metrics.snapshot(),
        children: vec![pipe_res.profile],
    };
    Ok((out, node_prof))
}

fn execute_ordered_topn(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    exprs: &[SortExpr],
    fetch: usize,
    skip: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    // A heap that covers the entire scan cannot discard candidates. With
    // external sorting available, merge the requested page directly instead.
    if skip > 0
        && fetch > ctx.config.batch_size
        && ctx.spill_runtime.is_some()
        && matches!(input, PhysicalPlan::Scan { spec } if ctx.catalog.get(&spec.table_name)
            .and_then(|src| src.row_count_upper_bound()).is_some_and(|rows| rows <= fetch as u64))
    {
        return execute_ordered_sort(Some(plan), input, exprs, ctx, false, skip, Some(fetch));
    }
    let metrics = OperatorMetrics::new_arc();
    ctx.register_flow_plan(plan, &metrics);
    let programs = SortPrograms::new(Arc::new(exprs.to_vec()));
    let schema = Arc::new(input.schema());
    let cutoff = crate::operators::sort::TopNCutoff::new(exprs, fetch, ctx.memory_pool.clone());
    let pipe_res = run_streaming_pipeline(
        input,
        PipelineSinkKind::TopN(
            fetch,
            Arc::clone(&schema),
            programs,
            Arc::clone(&metrics),
            cutoff.clone(),
        ),
        ctx,
    )?;
    // Ingestion is over. Release the published cutoff before the merge, which may need its
    // memory; the drivers drop their own handles as the merge starts.
    if let Some(cutoff) = cutoff {
        metrics.record_topn(&crate::metrics::TopNCounters {
            pruned_splits: cutoff.pruned_splits(),
            ..Default::default()
        });
        cutoff.retire();
    }
    let GlobalSinkResult::TopNStates(states) = pipe_res.sink_result else {
        unreachable!()
    };
    let _flow_op = crate::flow::enter_op(&metrics);
    let out_batches = merge_topn_states(
        states,
        FinishSortParams {
            schema,
            sort_exprs: exprs,
            batch_size: ctx.config.batch_size,
            drivers: ctx.config.num_drivers,
            fetch: Some(fetch),
            skip,
            memory_pool: ctx.memory_pool.clone(),
            spill_runtime: ctx.spill_runtime.clone(),
            cancelled: ctx.effective_cancelled(),
            parent_cancelled: ctx.parent_cancelled,
            metrics: &metrics,
        },
    )?;
    let node_prof = ExecutionProfileNode {
        kind: Kind::TopN,
        rf_meta: Default::default(),
        operator: format!("TopNExec (fetch={fetch})"),
        metrics: metrics.snapshot(),
        children: vec![pipe_res.profile],
    };
    Ok((out_batches, node_prof))
}

fn ordered_range(plan: &PhysicalPlan) -> bool {
    let PhysicalPlan::Limit { input, skip, fetch } = plan else {
        return false;
    };
    match input.as_ref() {
        PhysicalPlan::Sort { .. } => *skip > 0 || fetch.is_some_and(|n| n > 0),
        PhysicalPlan::TopN { .. } if *skip > 0 => true,
        _ => false,
    }
}

fn configure_sink_writer(
    writer: &mut dyn goose_vector::SinkDriverWriter,
    ctx: &ExecutionContext<'_>,
) {
    writer.set_cancelled(ctx.shared_cancelled.clone());
    writer.set_io_wait(|signal, observed| {
        let block = crate::pool::DriverBlock::SinkIo(Some(crate::pool::DriverTicket::from_io(
            signal, observed,
        )));
        if crate::pool::credit::in_continuation() {
            crate::pool::credit::checkpoint(Some(block)).map_err(|e| {
                let error = goose_vector::IoError::new(e.code, e.message.clone());
                e.raise(error)
            })
        } else {
            block.wait_local();
            Ok(())
        }
    });
    if let Some(pool) = ctx.memory_pool.as_ref().filter(|p| p.is_bounded()) {
        let pool = pool.clone();
        let target_work_bytes = (pool.limit_bytes() / ctx.config.num_drivers.max(1) / 4)
            .max((pool.limit_bytes() / 2).min(64 * 1024))
            .max(1);
        writer.set_memory_reservations(goose_vector::SinkMemoryReservations {
            target_work_bytes,
            create: Arc::new(move || {
                let mut reservation = MemoryReservation::new(Some(pool.clone()), "Parquet COPY");
                Box::new(move |bytes| {
                    reservation.try_resize(bytes).map_err(|e| {
                        let error = goose_vector::IoError::new(e.code, e.message.clone());
                        e.raise(error)
                    })
                })
            }),
        });
    }
}

fn execute_sink_node(
    plan: &PhysicalPlan,
    input: &PhysicalPlan,
    spec: &SinkSpec,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<(Vec<RowVector>, ExecutionProfileNode), ExecError> {
    let _deadline = ctx.config.query_deadline.enter();
    ctx.check_cancelled()?;
    let runtime = ctx.sink_runtime.as_ref().ok_or_else(|| {
        ExecError::internal(
            "PhysicalPlan::Sink requires a SinkRuntime configured on ExecutionContext",
        )
    })?;
    let input_schema = Arc::new(input.schema());
    let spec_arc = Arc::new(spec.clone());
    let metrics = OperatorMetrics::new_arc();
    ctx.register_flow_plan(plan, &metrics);
    let worker_id = ctx.worker_shard.map_or(0, |(w, _)| w);
    let is_staged = ctx.staged_sink_run_id.is_some();
    if !is_staged {
        runtime
            .prepare_remote_sink(spec, &input_schema)
            .map_err(ExecError::from_io)?;
    }
    let run_id = ctx
        .staged_sink_run_id
        .clone()
        .unwrap_or_else(|| runtime.new_run_id());
    let staging_dir = runtime.staging_dir_for(&spec.target_path, &run_id);
    let _staging_cleanup = (!is_staged).then(|| SinkStagingCleanup {
        runtime: Arc::clone(runtime),
        staging_dir: staging_dir.clone(),
    });
    let mut remote_abort_cleanup =
        (!is_staged).then(|| RemoteSinkAbortCleanup::new(runtime.as_ref(), spec, &run_id));
    let shared_writer = if runtime.is_single_file_target(spec) {
        let mut w = runtime
            .open_driver_writer(spec, &input_schema, &staging_dir, worker_id, 0)
            .map_err(ExecError::from_io)?;
        configure_sink_writer(w.as_mut(), ctx);
        Some(Arc::new(Mutex::new(w)))
    } else {
        None
    };

    let pipe_res = run_streaming_pipeline(
        input,
        PipelineSinkKind::TableSink {
            runtime: Arc::clone(runtime),
            spec: Arc::clone(&spec_arc),
            input_schema: Arc::clone(&input_schema),
            staging_dir: staging_dir.clone(),
            worker_id,
            shared_writer,
            metrics: Arc::clone(&metrics),
        },
        ctx,
    )?;
    let GlobalSinkResult::SinkOutcomes(outcomes) = pipe_res.sink_result else {
        unreachable!()
    };

    let op_name = format!(
        "SinkExec ({}, {}, {})",
        spec.format.as_str(),
        spec.write_mode.as_str(),
        spec.options.profile.as_str()
    );
    if is_staged {
        if let Some(ref collector) = ctx.staged_sink_outcomes {
            collector.lock().extend(outcomes);
        }
        return Ok((
            vec![],
            ExecutionProfileNode {
                kind: Kind::Sink,
                rf_meta: Default::default(),
                operator: op_name,
                metrics: metrics.snapshot(),
                children: vec![pipe_res.profile],
            },
        ));
    }

    ctx.check_cancelled()?;
    let t_commit = Instant::now();
    let result = runtime.commit_sink_local(spec, &input_schema, &outcomes);
    if let Some(cleanup) = &mut remote_abort_cleanup {
        cleanup.observe_commit(&result);
    }
    let summary = result.map_err(ExecError::from_io)?;
    metrics.add_rows_out(1);
    metrics.add_batches_out(1);
    metrics.add_wall_ns(t_commit.elapsed().as_nanos() as u64);

    let batch = sink_summary_to_batch(&summary)?;
    *sink_summary = Some(summary);

    Ok((
        vec![batch],
        ExecutionProfileNode {
            kind: Kind::Sink,
            rf_meta: Default::default(),
            operator: op_name,
            metrics: metrics.snapshot(),
            children: vec![pipe_res.profile],
        },
    ))
}

pub(crate) fn execute_node(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<(Vec<RowVector>, ExecutionProfileNode), ExecError> {
    let (batches, profile) = execute_node_stream(plan, ctx, sink_summary)?;
    Ok((batches.into_batches()?, profile))
}

fn buffer_batches(
    batches: Vec<RowVector>,
    ctx: &ExecutionContext<'_>,
    metrics: &Arc<OperatorMetrics>,
    label: &'static str,
) -> exn::Result<BatchStream, ExecError> {
    let mut buffer = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        Arc::clone(metrics),
        label,
    );
    buffer.extend(batches)?;
    buffer.finish()
}

fn buffer_profiled_batches(
    batches: Vec<RowVector>,
    mut profile: ExecutionProfileNode,
    ctx: &ExecutionContext<'_>,
    label: &'static str,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    let metrics = OperatorMetrics::new_arc();
    let batches = buffer_batches(batches, ctx, &metrics, label)?;
    profile.metrics.merge_spills_from(&metrics.snapshot());
    Ok((batches, profile))
}

fn with_ordered_producer<T>(
    ctx: &ExecutionContext<'_>,
    run: impl FnOnce(&ExecutionContext<'_>) -> exn::Result<T, ExecError>,
) -> exn::Result<T, ExecError> {
    if ctx.worker_shard.is_some_and(|(_, n)| n != 1) {
        return Err(ExecError::internal("Ordered producer requires a single worker").into());
    }
    let config = ctx.config.clone().with_num_drivers(1);
    run(&ExecutionContext {
        config: &config,
        ..ctx.clone()
    })
}

fn execute_node_stream(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    sink_summary: &mut Option<SinkCommitInfo>,
) -> exn::Result<(BatchStream, ExecutionProfileNode), ExecError> {
    ctx.check_cancelled()?;
    match plan {
        PhysicalPlan::OrderedProducer { input } => {
            with_ordered_producer(ctx, |ctx| execute_node_stream(input, ctx, sink_summary))
        }
        PhysicalPlan::HashJoin { join_type, .. } if join_type.appends_subquery_value() => {
            execute_subquery_join(plan, ctx, sink_summary)
        }
        PhysicalPlan::Window {
            input,
            window_exprs,
            partition_limit,
            schema,
            ..
        } if !steps::streams_row_numbers(plan) => execute_window(
            plan,
            input,
            window_exprs,
            *partition_limit,
            schema,
            None,
            ctx,
        ),
        PhysicalPlan::WithCtes { .. } => {
            let cache = ctx
                .cte_results
                .ok_or_else(|| ExecError::internal("Missing query-scoped CTE cache"))?;
            execute_node_stream(
                cache.register_root_ctes(plan, ctx.flow_registry.as_deref()),
                ctx,
                sink_summary,
            )
        }
        PhysicalPlan::CteRef { id, schema, .. } => {
            execute_cte_ref(plan, *id, schema, ctx, sink_summary)
        }
        PhysicalPlan::RecursiveUnion { .. } => recursive_union::execute(plan, ctx, sink_summary),
        PhysicalPlan::Limit { input, skip, fetch } if ordered_range(plan) => {
            let end = fetch.map(|n| skip.saturating_add(n));
            let (out, child) = match &**input {
                PhysicalPlan::Sort {
                    input: sort_in,
                    exprs,
                } => execute_ordered_sort(Some(input), sort_in, exprs, ctx, false, *skip, end)?,
                PhysicalPlan::TopN {
                    input: topn_in,
                    exprs,
                    fetch: top,
                } => execute_ordered_topn(
                    input,
                    topn_in,
                    exprs,
                    (*top).min(end.unwrap_or(usize::MAX)),
                    *skip,
                    ctx,
                )?,
                _ => unreachable!(),
            };
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(plan, &metrics);
            metrics.add_rows_out(out.num_rows() as u64);
            metrics.add_batches_out(out.num_batches() as u64);
            Ok((
                out,
                ExecutionProfileNode {
                    kind: Kind::Limit,
                    operator: format!("LimitExec (skip={skip}, fetch={fetch:?})"),
                    rf_meta: Default::default(),
                    metrics: metrics.snapshot(),
                    children: vec![child],
                },
            ))
        }
        // Streaming sink -> Collect
        PhysicalPlan::Window { .. }
        | PhysicalPlan::Scan { .. }
        | PhysicalPlan::Values { .. }
        | PhysicalPlan::EmptyRelation { .. }
        | PhysicalPlan::ExchangeSource { .. }
        | PhysicalPlan::Filter { .. }
        | PhysicalPlan::Unnest { .. }
        | PhysicalPlan::Expand { .. }
        | PhysicalPlan::Project { .. }
        | PhysicalPlan::HashJoin { .. }
        | PhysicalPlan::AsofJoin { .. }
        | PhysicalPlan::Limit { .. } => {
            let pipe_res = run_streaming_pipeline(plan, PipelineSinkKind::Collect, ctx)?;
            let GlobalSinkResult::Batches(batches) = pipe_res.sink_result else {
                unreachable!()
            };
            Ok((batches, pipe_res.profile))
        }
        PhysicalPlan::HashAgg {
            input,
            group_exprs,
            aggr_exprs,
            mode:
                mode @ (HashAggMode::Rollup
                | HashAggMode::RollupPartial(_)
                | HashAggMode::RollupPrunedPartial(_)),
            default_groups,
            schema,
            ..
        } => execute_cascading_rollup(
            plan,
            input,
            group_exprs,
            aggr_exprs,
            mode,
            default_groups,
            schema,
            ctx,
            sink_summary,
        ),
        PhysicalPlan::HashAgg {
            default_key_positions,
            default_groups,
            input,
            group_exprs,
            aggr_exprs,
            mode,
            schema,
        } => {
            if let Some((left_plan, fused)) = set_op_dedup::SetOpDedup::try_build(plan, ctx)? {
                let (source, mut steps) = pipeline::decompose_pipeline(left_plan, ctx, vec![])?;
                steps.push(StreamStep::SetOpDedup(Box::new(fused)));
                let pipe_res = pipeline::run_decomposed_pipeline(
                    source,
                    steps,
                    false,
                    PipelineSinkKind::Collect,
                    ctx,
                )?;
                let GlobalSinkResult::Batches(batches) = pipe_res.sink_result else {
                    unreachable!()
                };
                return Ok((batches, pipe_res.profile));
            }
            execute_grouping(
                GroupingRequest {
                    plan: Some(plan),
                    input,
                    group_exprs: group_exprs.clone(),
                    aggr_exprs,
                    mode: mode.clone(),
                    schema,
                    default_groups,
                    default_key_positions,
                    operator: format!("HashAggExec ({mode:?})"),
                    needed_output_cols: None,
                    positional_input: None,
                },
                ctx,
            )
        }
        PhysicalPlan::TopN {
            input,
            exprs,
            fetch,
        } => execute_ordered_topn(plan, input, exprs, *fetch, 0, ctx),
        PhysicalPlan::Sort { input, exprs } => execute_sort_node(plan, input, exprs, ctx),
        PhysicalPlan::Distinct { input, partial } => execute_distinct(plan, input, *partial, ctx),
        PhysicalPlan::SetOperation {
            inputs,
            op,
            all,
            schema,
        } => execute_set_operation(plan, inputs, *op, *all, schema, ctx),
        PhysicalPlan::Union { inputs, schema } => {
            pipeline::execute_filtered_union(inputs, schema, &[], ctx, sink_summary)
        }
        PhysicalPlan::Exchange {
            input,
            partitioning,
        } => {
            let metrics = OperatorMetrics::new_arc();
            ctx.register_flow_plan(plan, &metrics);
            let t0 = Instant::now();
            let (in_batches, child_prof) = execute_node_stream(input, ctx, sink_summary)?;
            let rr = AtomicUsize::new(0);
            let mut out = SpillableBatchBuffer::new(
                ctx.memory_pool.clone(),
                ctx.spill_runtime.clone(),
                Arc::clone(&metrics),
                "ShuffleExchangeOutput",
            );
            let compiled =
                CompiledPartitioning::new(partitioning).with_pool(ctx.memory_pool.as_ref());
            let mut in_rows = 0u64;
            while let Some(b) = in_batches.next_batch()? {
                in_rows += b.active_rows() as u64;
                compiled.scatter_batch_compiled(
                    b,
                    ctx.config.hash_partitions,
                    &rr,
                    0,
                    &|| ctx.check_cancelled(),
                    |_, pb| out.push(pb),
                )?;
            }
            metrics.add_rows_in(in_rows);
            metrics.add_rows_out(in_rows);
            metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            Ok((
                out.finish()?,
                ExecutionProfileNode {
                    kind: Kind::ShuffleExchange,
                    rf_meta: Default::default(),
                    operator: format!("ShuffleExchangeExec ({partitioning})"),
                    metrics: metrics.snapshot(),
                    children: vec![child_prof],
                },
            ))
        }
        PhysicalPlan::Sink { input, spec } => {
            let (batches, profile) = execute_sink_node(plan, input, spec, ctx, sink_summary)?;
            buffer_profiled_batches(batches, profile, ctx, "SinkOutput")
        }
    }
}
