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

use std::borrow::Cow;
use std::sync::mpsc::RecvTimeoutError;
use std::time::Duration;

use crate::cluster::coordinator::local::LocalStages;
use crate::cluster::coordinator::rpc::build_stage_outgoing_exchange;
use crate::cluster::coordinator::rpc::key_words;
use crate::cluster::coordinator::rpc::object_store_coalesce_groups;
mod dispatch;
pub(crate) mod local;
mod overlap;
#[cfg(feature = "test-utils")]
mod paged;
pub(crate) mod rpc;
mod work_lease;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use exn::Exn;
use fastant::Instant;
use goose_exec::config::ExecutionConfig;
use goose_exec::config::ExecutionMode;
use goose_exec::config::StageExecutionMode;
use goose_exec::engine::ExecutionContext;
use goose_exec::engine::RemoteSinkAbortCleanup;
use goose_exec::engine::SinkStagingCleanup;
use goose_exec::engine::execute_physical_plan;
use goose_exec::engine::sink_summary_to_batch;
use goose_exec::metrics::ExecutionProfile;
use goose_exec::metrics::ExecutionProfileNode;
use goose_exec::metrics::StageExecutionSummary;
use goose_exec::metrics::WorkerStageSample;
use goose_exec::planner::PhysicalPlan;
use goose_ir::ErrorCode;
use goose_ir::Partitioning;
use goose_vector::RowVector;
use goose_vector::SinkCommitInfo;
use goose_vector::SinkRuntime;
use goose_vector::TableSource;
use parking_lot::Mutex;

#[cfg(feature = "test-utils")]
pub use self::paged::PagedQueryResult;
pub(crate) use self::rpc::run_workers;
pub(crate) use self::rpc::send_tracked_stage;
use self::work_lease::maybe_build_stage_work_lease;
use self::work_lease::replace_exchange_source;
use crate::DistributedError;
use crate::cluster::NEXT_DISTRIBUTED_ID;
use crate::cluster::TcpExecEnv;
use crate::cluster::broadcast_job_control;
use crate::cluster::exchange_stream::CompletedExchange;
use crate::cluster::exchange_stream::StageExchanges;
use crate::cluster::merge_optional_profile;
use crate::dispatch::StageScanBloom;
use crate::protocol::BucketStat;
use crate::protocol::EncodedStageScan;
use crate::protocol::KeyRange;
use crate::protocol::ObjectStoreShuffleSpec;
use crate::protocol::OutgoingExchange;
use crate::protocol::WireMessage;
use crate::transport::RpcAuthToken;
use crate::transport::send_rpc_with_auth;
use crate::transport::spawn_rpc;
use crate::work_lease::WorkLeaseServer;

pub(crate) type WorkerSinkOutcomes = Vec<(usize, Vec<u8>)>;
pub(crate) type StageRows<T = BucketStat> = (Vec<RowVector>, ExecutionProfileNode, Vec<T>);
pub(crate) type PullTables = Vec<(String, crate::partition_store::CompactPartitionTable)>;
pub(crate) type QueryRows = (Vec<RowVector>, ExecutionProfileNode, Option<SinkCommitInfo>);
pub(crate) type TcpStageResult = (StageRows, WorkerSinkOutcomes, PullTables);

#[derive(Clone, Copy)]
pub(crate) struct TcpSink<'a> {
    run_id: &'a str,
    credentials: &'a [goose_vector::WireGrantEntry],
    single_file: bool,
}

/// Workers eligible at a materialized stage boundary, in admission order.
#[derive(Clone, Copy)]
pub struct StageMembership<'a> {
    pub capacity: usize,
    pub discover: &'a (dyn Fn() -> Vec<(String, u64, String)> + Sync),
}

/// Optional per-execution overrides for [`Coordinator::execute_plan_with_options`].
#[derive(Default)]
pub struct ExecuteOptions<'a> {
    pub cancel: Option<Arc<AtomicBool>>,
    pub sink_runtime: Option<Arc<dyn SinkRuntime>>,
    pub membership: Option<StageMembership<'a>>,
    pub output: Option<&'a goose_exec::engine::RootOutput>,
}

/// Parameters for executing and recording a materialized distributed exchange stage.
pub(crate) struct ExchangeRunSpec<'a> {
    pub(crate) eid: u64,
    pub(crate) part: Partitioning,
    pub(crate) filter_keys: &'a [(u32, bool)],
    pub(crate) composite_keys: &'a [Vec<u32>],
    pub(crate) sort_sample_exprs: &'a [goose_ir::SortExpr],
    pub(crate) track_null_key: bool,
}

impl ExchangeRunSpec<'_> {
    pub(crate) fn plain(eid: u64, part: Partitioning, track_null_key: bool) -> Self {
        Self {
            eid,
            part,
            filter_keys: &[],
            composite_keys: &[],
            sort_sample_exprs: &[],
            track_null_key,
        }
    }
}

pub(crate) struct FragmentDispatchSpec<'a> {
    outgoing: Option<&'a mut OutgoingExchange>,
    sink: Option<TcpSink<'a>>,
    scan_blooms: &'a [StageScanBloom],
    parallel_sort: Option<&'a crate::cluster::stage_dag::ParallelGlobalSortSpec>,
    drain_paged_root: bool,
}

pub(crate) struct TcpDispatchSpec<'a> {
    outgoing: Option<OutgoingExchange>,
    stage_scans: Option<Vec<EncodedStageScan>>,
    sink: Option<TcpSink<'a>>,
    scan_blooms: &'a [StageScanBloom],
    drain_paged_root: bool,
    ordered_workers: bool,
}

/// Undelivered `ClearJob` messages to remember. Workers that never return use them up.
const MAX_UNCLEARED_JOBS: usize = 4096;

/// Jobs that ended while a worker was unreachable. The worker keeps their partitions, and the
/// memory of those, until it hears `ClearJob`. The coordinator repeats the message once the
/// worker accepts another job.
#[derive(Default)]
struct UnclearedJobs(Mutex<std::collections::VecDeque<(String, u64)>>);

impl UnclearedJobs {
    fn record(&self, addr: &str, job_id: u64) {
        let mut jobs = self.0.lock();
        if jobs.len() == MAX_UNCLEARED_JOBS {
            jobs.pop_front();
        }
        jobs.push_back((addr.to_owned(), job_id));
    }

    fn clear(&self, addr: &str, auth: Option<&RpcAuthToken>) {
        let mut due = Vec::new();
        self.0.lock().retain(|(worker, job_id)| {
            let keep = worker != addr;
            if !keep {
                due.push(*job_id);
            }
            keep
        });
        for job_id in due {
            if send_rpc_with_auth(addr, &WireMessage::ClearJob { job_id }, auth).is_err() {
                self.record(addr, job_id);
            }
        }
    }
}

/// Distributed query coordinator supporting both `DistributedInProcess` and `DistributedTcp`.
#[derive(Default)]
pub struct Coordinator {
    pub(crate) host: Option<Arc<goose_ir::GlobalContext>>,
    #[cfg(feature = "test-utils")]
    observed_pools: Option<std::sync::mpsc::Sender<Arc<goose_exec::MemoryPool>>>,
    worker_activity: Option<Arc<dyn crate::cluster::WorkerActivityObserver>>,
    uncleared: Arc<UnclearedJobs>,
    pub(crate) advertise_host: Option<String>,
    pub(crate) auth: Mutex<Option<RpcAuthToken>>,
    pub(crate) credit_servers:
        Mutex<HashMap<String, Arc<crate::cluster::scan_credit::CreditServer>>>,
    pub(crate) lease_servers: Mutex<HashMap<String, Arc<WorkLeaseServer>>>,
    pub(crate) sink_runtime: Option<Arc<dyn SinkRuntime>>,
}

/// Retain the TCP attempts' pools beyond teardown for reservation checks.
#[cfg(feature = "test-utils")]
pub fn observe_pools(
    coordinator: &mut Coordinator,
) -> std::sync::mpsc::Receiver<Arc<goose_exec::MemoryPool>> {
    let (tx, rx) = std::sync::mpsc::channel();
    coordinator.observed_pools = Some(tx);
    rx
}

#[derive(Default)]
struct WorkerProfiles {
    profile: Option<ExecutionProfileNode>,
    samples: Vec<WorkerStageSample>,
    peak: u64,
}
impl WorkerProfiles {
    fn merge(&mut self, profile: ExecutionProfileNode, sample: WorkerStageSample) {
        self.peak = self.peak.saturating_add(sample.peak_memory_bytes);
        self.samples.push(sample);
        merge_optional_profile(&mut self.profile, profile);
    }
    fn finish(
        self,
        state: &StageExchanges<'_>,
        id: u64,
        start: Instant,
    ) -> Result<ExecutionProfileNode, DistributedError> {
        record_stage_telemetry(state, id, start, self.peak, self.samples);
        self.profile
            .ok_or_else(|| DistributedError::internal("Distributed stage returned no profile"))
    }
}

struct ShuffleJobCleanupGuard {
    host: Arc<goose_ir::GlobalContext>,
    distributed: Arc<crate::DistributedGlobalContext>,
    store: Option<Arc<dyn goose_vector::ShuffleStore>>,
    job_id: u64,
    used: Arc<AtomicBool>,
    overflow_dispatched: Arc<AtomicBool>,
    completed_cleanly: Arc<AtomicBool>,
}

impl Drop for ShuffleJobCleanupGuard {
    fn drop(&mut self) {
        let needs_cleanup = self.used.load(Ordering::Acquire)
            || (self.overflow_dispatched.load(Ordering::Acquire)
                && !self.completed_cleanly.load(Ordering::Acquire));
        if needs_cleanup
            && let Some(ref store) = self.store
            && store.cleanup_job(self.job_id).is_err()
        {
            self.distributed.defer_shuffle_cleanup_for_host(
                &self.host,
                Arc::clone(store),
                self.job_id,
            );
        }
    }
}

enum ResolvedShuffleSpec {
    None,
    Always(ObjectStoreShuffleSpec),
    AutoMemoryOffload(ObjectStoreShuffleSpec),
}

impl ResolvedShuffleSpec {
    fn spec(&self) -> Option<&ObjectStoreShuffleSpec> {
        match self {
            Self::None => None,
            Self::Always(spec) | Self::AutoMemoryOffload(spec) => Some(spec),
        }
    }

    fn always(&self) -> Option<&ObjectStoreShuffleSpec> {
        match self {
            Self::Always(spec) => Some(spec),
            Self::None | Self::AutoMemoryOffload(_) => None,
        }
    }

    fn auto_offload(&self) -> Option<&ObjectStoreShuffleSpec> {
        match self {
            Self::AutoMemoryOffload(spec) => Some(spec),
            Self::None | Self::Always(_) => None,
        }
    }
}

fn open_shuffle_cleanup_store(
    resolved: &ResolvedShuffleSpec,
    sink_runtime: Option<&Arc<dyn SinkRuntime>>,
    cancel: Option<Arc<AtomicBool>>,
) -> exn::Result<Option<Arc<dyn goose_vector::ShuffleStore>>, DistributedError> {
    let Some(spec) = resolved.spec() else {
        return Ok(None);
    };
    let Some(rt) = sink_runtime else {
        exn::bail!(DistributedError::new(
            ErrorCode::Internal,
            "Object-store shuffle requires a coordinator SinkRuntime with ShuffleStore cleanup support",
        ));
    };
    let store = rt
        .open_shuffle_store(&spec.shuffle_uri, spec.credentials.clone(), cancel)
        .map_err(DistributedError::from_io)?;
    if store.is_none() {
        exn::bail!(DistributedError::new(
            ErrorCode::Internal,
            "Object-store shuffle requires a SinkRuntime that provides a ShuffleStore for cleanup",
        ));
    }
    Ok(store)
}

fn resolve_object_store_shuffle(
    config: &ExecutionConfig,
    worker_addrs: &[String],
) -> exn::Result<ResolvedShuffleSpec, DistributedError> {
    let any_tunnel = worker_addrs
        .iter()
        .any(|addr| crate::transport::is_tunnel_addr(addr));
    let tunnel_only_multi = worker_addrs.len() > 1 && any_tunnel;
    let configured_uri = config
        .shuffle_uri
        .as_deref()
        .filter(|uri| !uri.trim().is_empty());
    match config.shuffle_mode {
        goose_exec::ShuffleMode::ObjectStore => {
            let uri = configured_uri.ok_or_else(|| {
                Exn::new(DistributedError::new(
                    ErrorCode::InvalidSql,
                    "ShuffleMode::ObjectStore requires an explicit shuffle_uri (--shuffle-uri <s3://...>, GOOSE_SHUFFLE_URI, or [server].shuffle_uri), or use direct-tcp",
                ))
            })?;
            Ok(ResolvedShuffleSpec::Always(ObjectStoreShuffleSpec {
                shuffle_uri: uri.to_owned(),
                credentials: config.shuffle_credentials.clone(),
            }))
        }
        goose_exec::ShuffleMode::Auto => {
            if any_tunnel && let Some(uri) = configured_uri {
                Ok(ResolvedShuffleSpec::Always(ObjectStoreShuffleSpec {
                    shuffle_uri: uri.to_owned(),
                    credentials: config.shuffle_credentials.clone(),
                }))
            } else if tunnel_only_multi {
                exn::bail!(DistributedError::new(
                    ErrorCode::InvalidSql,
                    "Multi-worker queries on tunnel-only workers require an explicit --shuffle-uri <s3://...> (GOOSE_SHUFFLE_URI or [server].shuffle_uri) for object-store shuffle, or use direct-tcp",
                ));
            } else if let Some(uri) = configured_uri {
                Ok(ResolvedShuffleSpec::AutoMemoryOffload(
                    ObjectStoreShuffleSpec {
                        shuffle_uri: uri.to_owned(),
                        credentials: config.shuffle_credentials.clone(),
                    },
                ))
            } else {
                Ok(ResolvedShuffleSpec::None)
            }
        }
        goose_exec::ShuffleMode::DirectTcp => {
            if tunnel_only_multi {
                exn::bail!(DistributedError::new(
                    ErrorCode::InvalidSql,
                    "DirectTcp shuffle cannot be used with tunnel-only workers; use --shuffle-mode auto or object_store with --shuffle-uri"
                ));
            }
            Ok(ResolvedShuffleSpec::None)
        }
    }
}

pub(crate) fn finalize_execution_profile_fields(profile: &mut ExecutionProfile) {
    profile.spilled_bytes = profile.aggregate_spilled_bytes();
    profile.spill_files = profile.aggregate_spill_files();
}

fn finalize_execution_profile(
    t0: Instant,
    root: ExecutionProfileNode,
    sink_summary: Option<SinkCommitInfo>,
    stages: StageExchanges<'_>,
) -> ExecutionProfile {
    finalize_execution_profile_ns(t0.elapsed().as_nanos() as u64, root, sink_summary, stages)
}

fn finalize_execution_profile_ns(
    total_wall_ns: u64,
    root: ExecutionProfileNode,
    sink_summary: Option<SinkCommitInfo>,
    stages: StageExchanges<'_>,
) -> ExecutionProfile {
    let task_tails = stages.task_tails.map(|tails| {
        let mut tails = tails.into_inner();
        let completed = stages.completed_exchanges.lock();
        for id in tails.stages.values().filter_map(|stage| stage.exchange) {
            if let Some(edge) = completed.get(&id) {
                tails.buckets.entry(id).or_insert_with(|| {
                    goose_exec::metrics::tails::BucketSummary::new(
                        &edge.per_bucket_rows,
                        &edge.per_bucket_bytes,
                    )
                });
            }
        }
        tails
    });
    let mut profile = ExecutionProfile {
        pipelines: Vec::new(),
        task_tails,
        shuffle: None,
        missing_shuffle_workers: Vec::new(),
        total_wall_ns,
        query_timing: None,
        root: Some(root),
        sink_summary,
        peak_memory_bytes: stages.peak_memory_bytes.load(Ordering::Relaxed),
        spilled_bytes: 0,
        spill_files: 0,
        stage_telemetry: stages.stage_telemetry.into_inner(),
        exchange_profiles: stages.exchange_profiles.into_inner(),
        aqe: stages.aqe.into_inner(),
        speculation: stages.speculation.into_inner(),
    };
    profile.index_exchange_profiles();
    finalize_execution_profile_fields(&mut profile);
    profile
}

fn record_stage_telemetry(
    stages: &StageExchanges<'_>,
    stage_id: u64,
    stage_t0: Instant,
    stage_peak: u64,
    samples: Vec<WorkerStageSample>,
) {
    stages.record_stage_peak(stage_peak);
    stages.record_stage_summary(StageExecutionSummary {
        stage_id,
        wall_ms: stage_t0.elapsed().as_secs_f64() * 1000.0,
        worker_samples: samples,
    });
}

enum StagedOutcomes {
    Local(Vec<Vec<u8>>),
    Remote(WorkerSinkOutcomes),
}

fn runtime_for_sink<'a>(
    plan: &PhysicalPlan,
    runtime: Option<&'a Arc<dyn SinkRuntime>>,
) -> Result<Option<&'a Arc<dyn SinkRuntime>>, DistributedError> {
    if matches!(plan, PhysicalPlan::Sink { .. }) && runtime.is_none() {
        return Err(DistributedError::internal(
            "Distributed sink execution requires a SinkRuntime configured on Coordinator",
        ));
    }
    Ok(runtime.filter(|_| matches!(plan, PhysicalPlan::Sink { .. })))
}

fn run_staged_sink(
    plan: &PhysicalPlan,
    runtime: &Arc<dyn SinkRuntime>,
    stages: &StageExchanges<'_>,
    run: impl FnOnce(
        &goose_ir::SinkSpec,
        &str,
    ) -> Result<(ExecutionProfileNode, StagedOutcomes), DistributedError>,
) -> Result<QueryRows, DistributedError> {
    let PhysicalPlan::Sink { input, spec } = plan else {
        unreachable!("stage extraction preserves the sink root")
    };
    let schema = input.schema();
    runtime
        .prepare_remote_sink(spec, &schema)
        .map_err(|e| DistributedError::from_io_value(&e))?;
    let run_id = runtime.new_run_id();
    let cleanup = SinkStagingCleanup {
        runtime: runtime.clone(),
        staging_dir: runtime.staging_dir_for(&spec.target_path, &run_id),
    };
    let mut abort = RemoteSinkAbortCleanup::new(runtime.as_ref(), spec, &run_id);
    let (mut profile, outcomes) = run(spec, &run_id)?;
    stages.check_aborted()?;
    let start = Instant::now();
    let result = match outcomes {
        StagedOutcomes::Local(outcomes) => runtime.commit_sink_local(spec, &schema, &outcomes),
        StagedOutcomes::Remote(outcomes) => {
            runtime.commit_sink_distributed(spec, &schema, &cleanup.staging_dir, &outcomes)
        }
    };
    abort.observe_commit(&result);
    let summary = result.map_err(|e| DistributedError::from_io_value(&e))?;
    let commit_ns = start.elapsed().as_nanos() as u64;
    let batch = sink_summary_to_batch(&summary).map_err(|e| (*e).clone())?;
    profile.metrics.rows_out = 1;
    profile.metrics.batches_out = 1;
    profile.metrics.wall_time_ns += commit_ns;
    Ok((vec![batch], profile, Some(summary)))
}

fn constrain_custom_sink_stage<'a>(
    plan: &'a PhysicalPlan,
    runtime: &dyn SinkRuntime,
    workers: usize,
) -> Cow<'a, PhysicalPlan> {
    let PhysicalPlan::Sink { input, spec } = plan else {
        return Cow::Borrowed(plan);
    };
    if workers <= 1 || spec.format.custom_driver().is_none() || !runtime.is_single_file_target(spec)
    {
        return Cow::Borrowed(plan);
    }
    // The planner cannot resolve a custom driver's layout. Gather before the sink so any
    // existing upstream exchanges can retain their original worker topology.
    Cow::Owned(PhysicalPlan::Sink {
        input: Box::new(goose_exec::planner::wrap_single_exchange(
            input.as_ref().clone(),
            workers,
        )),
        spec: spec.clone(),
    })
}

// Without a remote stage request, use the coordinator's execution budget
// as a sizing hint. Each worker can decline words against its actual pool,
// and the coordinator separately reserves the overlapping RPC responses.
pub fn filter_summary_budget(config: &ExecutionConfig) -> usize {
    config
        .remote_stage_memory_limit_bytes
        .or(config.memory_limit_bytes)
        .unwrap_or(usize::MAX)
        / 4
}

/// How often a coordinator checks the leases of the workers it waits for.
const LEASE_POLL: std::time::Duration = std::time::Duration::from_millis(250);

/// Runs `run` while forwarding cooperative cancellation to `CancelJob` RPCs on opened workers
/// and giving up on workers whose lease in `membership` expires.
fn run_with_watchers<T>(
    job_id: u64,
    cancel: Option<&AtomicBool>,
    membership: Option<StageMembership<'_>>,
    stages: &StageExchanges<'_>,
    roster: &crate::cluster::stage_recovery::StageRoster<'_>,
    run: impl FnOnce() -> Result<T, DistributedError>,
) -> Result<T, DistributedError> {
    if cancel.is_none() && membership.is_none() {
        return run();
    }
    let is_cancelled = || cancel.is_some_and(|flag| flag.load(Ordering::Acquire));
    std::thread::scope(|scope| {
        let (done, finished) = std::sync::mpsc::channel::<()>();
        // OpenJob has completed. A cancellation cannot arrive before
        // the workers have installed their per-job flags.
        if cancel.is_some() {
            spawn_rpc(scope, move || {
                loop {
                    if is_cancelled() {
                        stages.record_failure(DistributedError::cancelled("Job cancelled"));
                        broadcast_job_control(
                            &roster.opened(),
                            &WireMessage::CancelJob { job_id },
                            roster.auth(),
                        );
                        // Every reachable worker has stopped. The others may never reply.
                        roster.abandon_stages();
                        break;
                    }
                    if finished.recv_timeout(std::time::Duration::from_millis(10))
                        != Err(RecvTimeoutError::Timeout)
                    {
                        break;
                    }
                }
            });
        }
        let (done_leases, finished) = std::sync::mpsc::channel::<()>();
        if let Some(membership) = membership {
            spawn_rpc(scope, move || {
                while finished.recv_timeout(LEASE_POLL) == Err(RecvTimeoutError::Timeout) {
                    roster.expire_stages(membership);
                }
            });
        }
        let result = run();
        roster.abandon_stages();
        drop((done, done_leases));
        result.map_err(|e| {
            if is_cancelled() {
                DistributedError::cancelled("Job cancelled")
            } else {
                e
            }
        })
    })
}

pub(crate) type StageFilterSummaries = (Vec<(u32, KeyRange)>, Vec<(Vec<u32>, KeyRange)>);

impl Coordinator {
    pub fn for_host(host: Arc<goose_ir::GlobalContext>) -> Self {
        Self {
            host: Some(host),
            ..Self::default()
        }
    }

    pub(crate) fn resolve_host(&self) -> Arc<goose_ir::GlobalContext> {
        self.host
            .clone()
            .or_else(goose_exec::pool::try_active_driver_host)
            .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build())
    }

    pub fn with_worker_activity(
        mut self,
        observer: Arc<dyn crate::cluster::WorkerActivityObserver>,
    ) -> Self {
        self.worker_activity = Some(observer);
        self
    }

    /// Sets the host advertised to direct workers for coordinator-owned split jobs.
    pub fn with_advertise_host(mut self, host: Option<String>) -> Self {
        self.advertise_host = host
            .as_deref()
            .map(str::trim)
            .filter(|host| !host.is_empty())
            .map(str::to_owned);
        self
    }

    pub fn set_rpc_auth(&self, auth: Option<RpcAuthToken>) {
        let mut servers = self.credit_servers.lock();
        let mut leases = self.lease_servers.lock();
        let mut current = self.auth.lock();
        if *current != auth {
            *current = auth;
            servers.clear();
            leases.clear();
        }
    }

    pub fn with_sink_runtime(sink_runtime: Arc<dyn SinkRuntime>) -> Self {
        Self {
            sink_runtime: Some(sink_runtime),
            ..Self::default()
        }
    }

    pub fn with_sink_runtime_for_host(
        host: Arc<goose_ir::GlobalContext>,
        sink_runtime: Arc<dyn SinkRuntime>,
    ) -> Self {
        Self {
            host: Some(host),
            sink_runtime: Some(sink_runtime),
            ..Self::default()
        }
    }

    pub fn execute(
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        Self::default().execute_plan(plan, config, catalog)
    }

    pub fn execute_with_sink_runtime(
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        sink_runtime: Arc<dyn SinkRuntime>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        Self::with_sink_runtime(sink_runtime).execute_plan(plan, config, catalog)
    }

    /// Keep scan credit listeners and their pooled connections across independent jobs.
    pub fn execute_plan(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        self.execute_plan_cancellable(plan, config, catalog, None)
    }

    /// Cancel an active local pipeline or signal every participant of this TCP job.
    pub fn execute_plan_cancellable(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        self.execute_plan_with_options(
            plan,
            config,
            catalog,
            ExecuteOptions {
                cancel,
                ..Default::default()
            },
        )
    }

    /// Rediscover replacements while keeping stages within the admitted capacity.
    pub fn execute_plan_with_stage_membership(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
        sink_runtime_override: Option<Arc<dyn SinkRuntime>>,
        membership: Option<StageMembership<'_>>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        self.execute_plan_with_options(
            plan,
            config,
            catalog,
            ExecuteOptions {
                cancel,
                sink_runtime: sink_runtime_override,
                membership,
                output: None,
            },
        )
    }

    /// Execute a physical plan with optional cancellation, sink runtime override,
    /// dynamic stage membership discovery, and streaming root output callback.
    pub fn execute_plan_with_options(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        options: ExecuteOptions<'_>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        self.execute_plan_attempt(plan, config, catalog, options, 4)
    }

    fn execute_plan_attempt(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        options: ExecuteOptions<'_>,
        retries_remaining: usize,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        let ExecuteOptions {
            cancel,
            sink_runtime: sink_runtime_override,
            membership,
            output,
        } = options;
        let auth_snapshot = self.auth.lock().clone();
        let effective_sink_runtime = sink_runtime_override.or_else(|| self.sink_runtime.clone());
        let is_cancelled = || {
            cancel
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
        };
        if is_cancelled() {
            exn::bail!(DistributedError::cancelled("Job cancelled"));
        }
        let t0 = Instant::now();
        let job_id = NEXT_DISTRIBUTED_ID.fetch_add(1, Ordering::Relaxed);
        // Internal spill uses the coordinator runtime even when a sink override
        // denies access to internal storage.
        let open_local_spill = || {
            self.sink_runtime
                .as_ref()
                .or(effective_sink_runtime.as_ref())
                .map(|rt| rt.open_spill_runtime())
                .transpose()
                .map(Option::flatten)
                .map_err(DistributedError::from_io)
        };
        let job_error = |error| {
            if is_cancelled() {
                Exn::new(DistributedError::cancelled("Job cancelled"))
            } else {
                error
            }
        };
        match &config.execution_mode {
            ExecutionMode::Local => {
                let query_spill = open_local_spill()?;
                let mut ctx = ExecutionContext::local(config, catalog);
                ctx.sink_runtime = effective_sink_runtime;
                ctx.spill_runtime = query_spill;
                ctx.cancel = cancel.clone().map(goose_exec::engine::CancelFlag::Shared);
                match output.filter(|_| !matches!(plan, PhysicalPlan::Sink { .. })) {
                    Some(sink) => goose_exec::engine::execute_to_output(plan, &ctx, sink),
                    None => execute_physical_plan(plan, &ctx),
                }
                .map_err(job_error)
            }
            ExecutionMode::DistributedInProcess { num_workers } => {
                let host = self.resolve_host();
                let _driver_host = goose_exec::pool::enter_driver_host(Arc::clone(&host));
                let nw = (*num_workers).max(1);
                let mut stages = StageExchanges::with_workers_for_host(
                    host,
                    catalog,
                    config.memory_limit_bytes,
                    nw,
                );
                stages.local_spill = open_local_spill()?;
                stages.parent_cancelled = cancel.as_deref();
                stages.local_parent = cancel.clone();
                let local = LocalStages {
                    execution: job_id,
                    workers: nw,
                    state: &stages,
                    config,
                    inboxes: Default::default(),
                    output,
                };
                let (batches, root, summary) = local
                    .execute(
                        plan,
                        &crate::cluster::stage_layout::Layouts::new(
                            config.dispatch_observer.clone(),
                            job_id,
                        ),
                        effective_sink_runtime.as_ref(),
                    )
                    .map_err(Exn::new)
                    .map_err(job_error)?;
                Ok((
                    batches,
                    finalize_execution_profile(t0, root, summary, stages),
                ))
            }
            ExecutionMode::DistributedTcp { worker_addrs } => {
                goose_vector::ScanByteBudget::current().set_cpu_workers(worker_addrs);
                goose_vector::ScanByteBudget::current().set_distributed_execution_id(job_id);
                if let Some(observer) = &config.dispatch_observer {
                    (observer.emit)(
                        &observer.job,
                        job_id,
                        goose_exec::config::DispatchEvent::Started,
                    );
                }
                if worker_addrs.is_empty() {
                    exn::bail!(DistributedError::internal(
                        "DistributedTcp requires at least one worker address"
                    ));
                }
                let host = self.resolve_host();
                let _driver_host = goose_exec::pool::enter_driver_host(Arc::clone(&host));
                let resolved_shuffle = resolve_object_store_shuffle(config, worker_addrs)?;
                let shuffle_used = Arc::new(AtomicBool::new(resolved_shuffle.always().is_some()));
                let overflow_dispatched = Arc::new(AtomicBool::new(false));
                let completed_cleanly = Arc::new(AtomicBool::new(false));
                let internal_runtime = self
                    .sink_runtime
                    .as_ref()
                    .or(effective_sink_runtime.as_ref());
                let shuffle_cleanup_store = open_shuffle_cleanup_store(
                    &resolved_shuffle,
                    internal_runtime,
                    cancel.clone(),
                )?;
                let mut stages = StageExchanges::with_workers_for_host(
                    Arc::clone(&host),
                    catalog,
                    config.memory_limit_bytes,
                    worker_addrs.len(),
                );
                let _shuffle_cleanup = ShuffleJobCleanupGuard {
                    host: Arc::clone(&host),
                    distributed: Arc::clone(&stages.distributed),
                    store: shuffle_cleanup_store,
                    job_id,
                    used: shuffle_used.clone(),
                    overflow_dispatched: overflow_dispatched.clone(),
                    completed_cleanly: completed_cleanly.clone(),
                };
                #[cfg(feature = "test-utils")]
                if let Some(pools) = &self.observed_pools {
                    let _ = pools.send(stages.coordinator_pool.clone());
                }
                stages.auto_shuffle_spec = resolved_shuffle.auto_offload().cloned();
                stages.shuffle_used = shuffle_used.clone();
                stages.overflow_dispatched = overflow_dispatched;
                stages.parent_cancelled = cancel.as_deref();

                let credit_server =
                    if goose_vector::ScanByteBudget::current().requires_scan_credit() {
                        self.register_credit_job_for_host(&host, job_id, worker_addrs)?
                    } else {
                        None
                    };
                let lease_server = self.lease_server(worker_addrs)?;
                let open_job_t0 = Instant::now();
                let start = run_workers(
                    &stages.failure,
                    job_id,
                    worker_addrs,
                    worker_addrs.len(),
                    auth_snapshot.as_ref(),
                    |_, addr| match send_rpc_with_auth(
                        addr,
                        &crate::cluster::scan_credit::CreditJob::open_message(
                            job_id,
                            credit_server.as_ref(),
                            addr,
                        )?,
                        auth_snapshot.as_ref(),
                    )
                    .map_err(|e| (*e).clone())?
                    {
                        WireMessage::Ack => {
                            self.uncleared.clear(addr, auth_snapshot.as_ref());
                            Ok(())
                        }
                        _ => Err(DistributedError::transport("Unexpected OpenJob response")),
                    },
                );
                let open_job_ns = open_job_t0.elapsed().as_nanos() as u64;
                let memory_limit_bytes = config.memory_limit_bytes.map(|n| n as u64);
                // Pushed inbox partitions and stream credit belong to these physical workers.
                // Moving a downstream fragment to a different worker loses those rows.
                let fixed = config.stage_execution_mode == StageExecutionMode::Interactive;
                let roster = crate::cluster::stage_recovery::StageRoster::with_auth(
                    worker_addrs,
                    membership.filter(|_| !fixed),
                    auth_snapshot.as_ref(),
                );
                let output_started = Arc::new(AtomicBool::new(false));
                let guarded_output = output.map(|sink| {
                    let started = output_started.clone();
                    let sink = sink.clone();
                    Arc::new(move |batch| {
                        started.store(true, Ordering::Release);
                        sink(batch)
                    }) as goose_exec::engine::RootOutput
                });
                let mut read_only = true;
                plan.visit(&mut |node| read_only &= !matches!(node, PhysicalPlan::Sink { .. }));
                let checkpoint = (retries_remaining > 0 && read_only)
                    .then(|| goose_vector::ScanByteBudget::current().checkpoint());
                let live_pair = AtomicBool::new(false);
                let mark_live_query = || live_pair.store(true, Ordering::Release);
                let tcp_env = TcpExecEnv {
                    mark_live_query: &mark_live_query,
                    output: guarded_output.as_ref(),
                    output_started: &output_started,
                    roster: &roster,
                    job_id,
                    worker_addrs,
                    stages: &stages,
                    config,
                    credit_job: credit_server.as_ref(),
                    lease_server: lease_server.as_deref(),
                    auth: auth_snapshot.as_ref(),
                    shuffle_spec: resolved_shuffle.always(),
                    shuffle_store: _shuffle_cleanup.store.as_ref(),
                    memory_limit_bytes,
                };
                let run = || {
                    start?;
                    if let Some(members) = membership.filter(|_| fixed) {
                        roster.freeze_identities(members)?;
                    }
                    if is_cancelled() {
                        return Err(DistributedError::cancelled("Job cancelled"));
                    }
                    if let Some(runtime) = runtime_for_sink(plan, effective_sink_runtime.as_ref())?
                    {
                        Self::exec_tcp_sink_stage(plan, &tcp_env, runtime)
                    } else {
                        let root = crate::cluster::stage_dag::StageDag::resolve_tcp(
                            plan,
                            &tcp_env,
                            Self::can_overlap_pipeline(&tcp_env),
                        )?;
                        Self::run_tcp_fragment_raw(
                            &root.plan,
                            root.pipeline,
                            &tcp_env,
                            FragmentDispatchSpec {
                                outgoing: None,
                                sink: None,
                                scan_blooms: &root.scan_blooms,
                                parallel_sort: root.parallel_sort.as_ref(),
                                drain_paged_root: true,
                            },
                        )
                        .map(|((rows, profile, _), _, _)| (rows, profile, None))
                    }
                };
                // A static partition has no split-claim RPC. Sample its cumulative counters
                // over the existing worker transport while a tracked query is running.
                let flow_workers = goose_exec::flow::resolve_config_for_host(&host)
                    .map(|_| goose_exec::flow::DistributedFlowWorkers::new(worker_addrs));
                let mut flow_sampler = flow_workers.as_ref().and_then(|workers| {
                    goose_exec::flow::FlowSampler::start_distributed_for_host(
                        Arc::clone(&host),
                        plan,
                        Arc::clone(workers),
                        config.query_hash.as_deref(),
                        config.build_commit.as_deref(),
                    )
                });
                let run = || {
                    let budget = goose_vector::ScanByteBudget::current();
                    if budget.progress().is_none() && flow_workers.is_none() {
                        return run();
                    }
                    std::thread::scope(|scope| {
                        let (done, finished) = std::sync::mpsc::channel::<()>();
                        let stages = &stages;
                        let flow_workers = flow_workers.clone();
                        let auth_ref = auth_snapshot.as_ref();
                        spawn_rpc(scope, move || {
                            while finished.recv_timeout(Duration::from_millis(150))
                                == Err(RecvTimeoutError::Timeout)
                            {
                                let mut workers = worker_addrs.clone();
                                for addr in stages.static_progress.lock().keys() {
                                    if !workers.contains(addr) {
                                        workers.push(addr.clone());
                                    }
                                }
                                for addr in workers {
                                    if finished.try_recv().is_err_and(|e| {
                                        e == std::sync::mpsc::TryRecvError::Disconnected
                                    }) {
                                        return;
                                    }
                                    if let Ok(WireMessage::StaticProgress { sample }) =
                                        crate::transport::read_static_progress(
                                            &addr, job_id, auth_ref,
                                        )
                                    {
                                        if let Some(flow) = &flow_workers {
                                            flow.update(&addr, sample.clone());
                                        }
                                        let mut seen = stages.static_progress.lock();
                                        budget.observe_worker_cpu(&addr, sample.cpu);
                                        budget.merge_static_snapshot(
                                            seen.entry(addr).or_default(),
                                            job_id,
                                            &sample,
                                        );
                                    } else {
                                        budget.observe_worker_cpu(&addr, None);
                                    }
                                }
                            }
                        });
                        let result = run();
                        drop(done);
                        result
                    })
                };
                let res =
                    run_with_watchers(job_id, cancel.as_deref(), membership, &stages, &roster, run);
                if let Some(sampler) = &mut flow_sampler {
                    sampler.finish();
                }
                let collect_shuffle = res.is_ok() && goose_exec::metrics::shuffle::enabled();
                let totals = parking_lot::Mutex::new(
                    goose_exec::metrics::shuffle::ShuffleProfile::default(),
                );
                let missing = parking_lot::Mutex::new(Vec::new());
                // Clear every live opened worker, even after a CancelJob broadcast: a worker
                // recruited while the cancellation was in flight never received it, and
                // the ClearJob reply refreshes each worker's activity. Skip workers already
                // marked lost so query teardown never stalls waiting for dead peers; record
                // them in `uncleared` so cleanup runs automatically if they rejoin later.
                let clear_job_t0 = Instant::now();
                let (live_opened, lost_opened) = roster.opened_partitioned();
                for addr in lost_opened {
                    self.uncleared.record(&addr, job_id);
                    if collect_shuffle {
                        missing.lock().push(addr);
                    }
                }
                if !live_opened.is_empty() {
                    crate::cluster::broadcast_job_control_observed(
                        &live_opened,
                        &WireMessage::ClearJob { job_id },
                        auth_snapshot.as_ref(),
                        self.worker_activity.as_deref(),
                        |addr, cleared, edges| {
                            if !cleared {
                                self.uncleared.record(addr, job_id);
                            }
                            if collect_shuffle {
                                match edges {
                                    Some(edges) => goose_exec::metrics::shuffle::merge(
                                        &mut totals.lock(),
                                        edges,
                                    ),
                                    None => missing.lock().push(addr.to_owned()),
                                }
                            }
                        },
                    );
                }
                let clear_job_ns = clear_job_t0.elapsed().as_nanos() as u64;
                // ClearJob returns unused leases before acknowledging cleanup.
                drop(credit_server);
                // Workers have stopped and the first execution's exchange state was cleared.
                let lost_fragment = roster.restart_required.load(Ordering::Acquire);
                if let (Some(checkpoint), Err(error)) = (&checkpoint, &res) {
                    let live_failure = live_pair.load(Ordering::Acquire)
                        && matches!(
                            error.code,
                            ErrorCode::Transport
                                | ErrorCode::MemoryLimitExceeded
                                | ErrorCode::QuotaExceeded
                        );
                    if (live_failure
                        || (lost_fragment
                            && matches!(error.code, ErrorCode::Transport | ErrorCode::CasConflict)))
                        && !output_started.load(Ordering::Acquire)
                        && !is_cancelled()
                        && config.query_deadline.remaining_ms() != Some(0)
                    {
                        let candidates = membership.map_or_else(
                            || worker_addrs.clone(),
                            |members| {
                                (members.discover)()
                                    .into_iter()
                                    .map(|(addr, _, _)| addr)
                                    .collect()
                            },
                        );
                        let workers: Vec<_> = candidates
                            .into_iter()
                            .filter(|addr| {
                                crate::transport::probe_worker_in_with_auth(
                                    &host,
                                    addr,
                                    auth_snapshot.as_ref(),
                                )
                                .is_ok()
                            })
                            .take(membership.map_or(worker_addrs.len(), |members| members.capacity))
                            .collect();
                        if !workers.is_empty() {
                            if let Some(observer) = &config.dispatch_observer {
                                (observer.emit)(
                                    &observer.job,
                                    job_id,
                                    goose_exec::config::DispatchEvent::Restart {
                                        reason: if lost_fragment {
                                            "lost_fragment"
                                        } else {
                                            "live_pipeline_failed"
                                        },
                                        error: error.code,
                                        remaining_workers: workers.len(),
                                    },
                                );
                            }
                            let mut retry =
                                config
                                    .clone()
                                    .with_execution_mode(ExecutionMode::DistributedTcp {
                                        worker_addrs: workers,
                                    });
                            retry.pipeline_overlap_enabled = false;
                            retry.stage_execution_mode = StageExecutionMode::Batch;
                            drop(roster);
                            drop(stages);
                            drop(_shuffle_cleanup);
                            goose_vector::ScanByteBudget::current().restore_checkpoint(checkpoint);
                            let (rows, mut profile) = self.execute_plan_attempt(
                                plan,
                                &retry,
                                catalog,
                                ExecuteOptions {
                                    cancel,
                                    sink_runtime: effective_sink_runtime,
                                    membership,
                                    output,
                                },
                                retries_remaining.saturating_sub(1),
                            )?;
                            if let Some(shuffle) = &mut profile.shuffle {
                                shuffle.prior_attempt_missing = true;
                            }
                            return Ok((rows, profile));
                        }
                    }
                }
                let (batches, prof_root, sink_summary) = res.map_err(Exn::new)?;
                completed_cleanly.store(true, Ordering::Release);
                let final_stage_ns = stages.final_stage_ns.load(Ordering::Relaxed);
                let result_collect_ns = stages.result_collect_ns.load(Ordering::Relaxed);
                let finalize_t0 = Instant::now();
                let mut profile = finalize_execution_profile(t0, prof_root, sink_summary, stages);
                if collect_shuffle {
                    profile.shuffle = Some(totals.into_inner());
                    profile.missing_shuffle_workers = missing.into_inner();
                    profile.missing_shuffle_workers.sort();
                }
                profile.query_timing = Some(goose_exec::metrics::QueryTiming {
                    planning_ns: 0,
                    open_job_ns,
                    final_stage_ns,
                    result_collect_ns,
                    clear_job_ns,
                    post_exec_ns: finalize_t0.elapsed().as_nanos() as u64,
                });
                Ok((batches, profile))
            }
        }
    }

    fn maybe_coalesce_object_store_exchange(
        eid: u64,
        part: &Partitioning,
        out: &OutgoingExchange,
        completed: &mut CompletedExchange,
        prof: &mut ExecutionProfileNode,
        env: &TcpExecEnv<'_>,
    ) -> Result<(), DistributedError> {
        let Some(ref object_store) = out.object_store else {
            return Ok(());
        };
        if matches!(part, Partitioning::Single) || completed.committed.is_empty() {
            return Ok(());
        }
        let mut unique_producers: Vec<(u64, u32)> = completed
            .committed
            .iter()
            .map(|r| (r.attempt, r.fragment))
            .collect();
        unique_producers.sort_unstable();
        unique_producers.dedup();
        let num_producers = unique_producers.len();
        let workers = env.roster.workers(env.job_id, env.credit_job)?;
        if workers.len() < 2 {
            return Ok(());
        }
        let num_consumers = workers.len();
        let Some(groups) = object_store_coalesce_groups(
            num_producers,
            num_consumers,
            completed.total_bytes,
            env.config.object_store_coalesce_min_producers,
            env.config.object_store_coalesce_max_cell_bytes,
        ) else {
            return Ok(());
        };
        let groups = groups.min(workers.len());
        let mut group_runs: Vec<Vec<crate::protocol::ChunkRun>> = vec![Vec::new(); groups];
        for (idx, &(attempt, fragment)) in unique_producers.iter().enumerate() {
            let g = (idx * groups) / num_producers;
            for &run in &completed.committed {
                if run.attempt == attempt && run.fragment == fragment {
                    group_runs[g].push(run);
                }
            }
        }
        let coalesce_attempt = crate::cluster::next_distributed_job_id();
        if let Some(store) = env.shuffle_store {
            for g in 0..groups {
                store.register_attempt(goose_vector::ShuffleSegmentId {
                    job: env.job_id,
                    attempt: coalesce_attempt,
                    fragment: g as u32,
                });
            }
        }
        let num_buckets = out.num_buckets;
        let bucket_owners = &out.bucket_owners;
        let memory_limit_bytes = env.effective_worker_memory_limit_bytes();
        let deadline = env.config.query_deadline;
        const MAX_COALESCE_GROUP_ATTEMPTS: usize = 3;
        let per_group = run_workers(
            &env.stages.failure,
            env.job_id,
            &workers,
            groups,
            env.auth,
            |g, initial_addr| {
                let mut current_addr = initial_addr.to_owned();
                let mut group_attempt = coalesce_attempt;
                let mut tried_transport = std::collections::HashSet::new();
                let mut last_err = None;
                for try_idx in 0..MAX_COALESCE_GROUP_ATTEMPTS {
                    env.stages.check_aborted()?;
                    if try_idx > 0 {
                        env.stages.distributed.record_coalesce_retry();
                        group_attempt = crate::cluster::next_distributed_job_id();
                        if let Some(store) = env.shuffle_store {
                            store.register_attempt(goose_vector::ShuffleSegmentId {
                                job: env.job_id,
                                attempt: group_attempt,
                                fragment: g as u32,
                            });
                        }
                    }
                    let msg = WireMessage::CoalesceShuffleSegments {
                        job_id: env.job_id,
                        exchange_id: eid,
                        output_attempt: group_attempt,
                        output_fragment: g as u32,
                        num_buckets,
                        bucket_owners: bucket_owners.clone(),
                        input_runs: group_runs[g].clone(),
                        object_store: object_store.clone(),
                        memory_limit_bytes,
                        deadline,
                    };
                    let res = match send_rpc_with_auth(&current_addr, &msg, env.auth)
                        .map_err(|e| (*e).clone())
                    {
                        Ok(WireMessage::CoalescedShuffleResult { runs }) => Ok(runs),
                        Ok(WireMessage::Error {
                            code,
                            message,
                            report,
                        }) => Err(DistributedError {
                            code,
                            message,
                            report,
                        }),
                        Ok(_) => Err(DistributedError::transport(
                            "Unexpected shuffle coalescing response",
                        )),
                        Err(e) => Err(e),
                    };
                    match res {
                        Ok(runs) => return Ok(runs),
                        Err(err) => {
                            let retryable =
                                matches!(err.code, ErrorCode::Transport | ErrorCode::Timeout)
                                    && deadline.remaining_ms() != Some(0);
                            if !retryable || try_idx + 1 == MAX_COALESCE_GROUP_ATTEMPTS {
                                return Err(err);
                            }
                            tried_transport.insert(current_addr.clone());
                            if let Ok(live) = env.roster.workers(env.job_id, env.credit_job)
                                && let Some(alt) =
                                    live.into_iter().find(|a| !tried_transport.contains(a))
                            {
                                current_addr = alt;
                            }
                            last_err = Some(err);
                        }
                    }
                }
                Err(last_err.unwrap_or_else(|| {
                    DistributedError::transport("Shuffle coalescing group failed after retries")
                }))
            },
        )?;
        let mut coalesced: Vec<_> = per_group.into_iter().flatten().collect();
        coalesced.sort_by_key(|r| (r.bucket, r.fragment));
        completed.committed = coalesced;
        prof.operator
            .push_str(&format!(" [coalesced {num_producers}->{groups} segments]"));
        Ok(())
    }

    fn finalize_exchange(
        eid: u64,
        part: &Partitioning,
        out: &OutgoingExchange,
        stats: &[BucketStat],
        pull_tables: PullTables,
        mut profile: ExecutionProfileNode,
        env: &TcpExecEnv<'_>,
    ) -> Result<(), DistributedError> {
        let pull_directory =
            if out.object_store.is_none() && !env.stages.is_object_store_exchange(eid) {
                let num_parts = if matches!(part, Partitioning::Broadcast) {
                    1
                } else {
                    out.num_buckets.max(1)
                };
                Some(
                    crate::partition_store::ExchangeDirectory::from_tables(
                        eid,
                        num_parts,
                        pull_tables,
                    )?
                    .freeze(),
                )
            } else {
                None
            };
        let mut completed = CompletedExchange::from_stage_result(part, out, stats, pull_directory);
        if env.config.shuffle_mode == goose_exec::ShuffleMode::Auto
            && (out.object_store.is_some() || completed.has_remote_overflow)
        {
            profile.operator.push_str(" [auto object-store offload]");
        }
        Self::maybe_coalesce_object_store_exchange(
            eid,
            part,
            out,
            &mut completed,
            &mut profile,
            env,
        )?;
        env.stages.record_exchange_profile(eid, profile);
        env.stages.record_completed_exchange(eid, completed);
        Ok(())
    }

    pub(crate) fn run_and_record_exchange(
        input: &PhysicalPlan,
        spec: ExchangeRunSpec<'_>,
        pipeline: Option<crate::cluster::stage_dag::PipelineEdge>,
        scan_blooms: &[StageScanBloom],
        env: &TcpExecEnv<'_>,
    ) -> Result<StageFilterSummaries, DistributedError> {
        let ExchangeRunSpec {
            eid,
            part,
            filter_keys,
            composite_keys,
            sort_sample_exprs,
            track_null_key,
        } = spec;
        let mut out =
            build_stage_outgoing_exchange(eid, part.clone(), env.worker_addrs.to_vec(), env, false);
        out.track_null_key = track_null_key;
        out.sort_sample_exprs = sort_sample_exprs.to_vec();
        if out.object_store.is_some() {
            env.stages.shuffle_used.store(true, Ordering::Release);
            env.stages.record_object_store_exchange(eid);
        }
        let est_rows = (!filter_keys.is_empty() || !composite_keys.is_empty())
            .then(|| {
                goose_exec::planner::cardinality::estimated_filter_rows(input, env.stages.catalog)
            })
            .flatten();
        if !filter_keys.is_empty() {
            out.filter_keys = filter_keys
                .iter()
                .map(|&(slot, want_membership)| {
                    let words = if want_membership {
                        key_words(input, slot, est_rows, env.stages.catalog)
                    } else {
                        0
                    };
                    (slot, words)
                })
                .collect();
        }
        if !composite_keys.is_empty() {
            let cap = KeyRange::capacity(est_rows) as u32;
            out.composite_filter_keys = composite_keys
                .iter()
                .map(|slots| (slots.clone(), cap))
                .collect();
        }
        let ((_, prof, mut bucket_stats), _, pull_tables) =
            Self::run_tcp_fragment(input, pipeline, env, Some(&mut out), None, scan_blooms)?;
        let key_ranges = bucket_stats
            .iter_mut()
            .find_map(|s| (!s.key_ranges.is_empty()).then(|| std::mem::take(&mut s.key_ranges)))
            .unwrap_or_else(|| {
                filter_keys
                    .iter()
                    .map(|&(slot, _)| (slot, KeyRange::default()))
                    .collect()
            });
        let composite_blooms = bucket_stats
            .iter_mut()
            .find_map(|s| {
                (!s.composite_key_blooms.is_empty())
                    .then(|| std::mem::take(&mut s.composite_key_blooms))
            })
            .unwrap_or_else(|| {
                composite_keys
                    .iter()
                    .map(|slots| (slots.clone(), KeyRange::default()))
                    .collect()
            });
        Self::finalize_exchange(eid, &part, &out, &bucket_stats, pull_tables, prof, env)?;
        Ok((key_ranges, composite_blooms))
    }
}
