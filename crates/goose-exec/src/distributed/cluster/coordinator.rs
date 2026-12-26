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
pub(crate) mod local;
pub(crate) mod rpc;

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use exn::Exn;
use fastant::Instant;
use goose_ir::ErrorCode;
use goose_ir::Partitioning;
use goose_vector::RowVector;
use goose_vector::SinkCommitInfo;
use goose_vector::SinkRuntime;
use goose_vector::TableSource;
use goose_vector::decode_row_vector_chunk;
use parking_lot::Mutex;

use self::local::*;
pub(super) use self::rpc::run_workers;
pub(super) use self::rpc::send_tracked_stage;
use self::rpc::*;
use super::FragmentSources;
use super::NEXT_DISTRIBUTED_ID;
use super::SHARED_EXCHANGE;
use super::StageInputPlan;
use super::TcpExecEnv;
use super::aqe::plan_stage_inputs;
use super::broadcast_job_control;
use super::encode_stage_scans_for_plan;
use super::exchange_stream::CompletedExchange;
use super::exchange_stream::StageExchanges;
use super::exchange_stream::StageInboxes;
use super::exchange_stream::read_exchange;
use super::merge_optional_profile;
use super::speculation::StageRace;
use super::worker_stage_sample;
use crate::config::ExecutionConfig;
use crate::config::ExecutionMode;
use crate::config::StageExecutionMode;
use crate::distributed::DistributedError;
use crate::distributed::dispatch::StageScanBloom;
use crate::distributed::dispatch::WorkLeaseSpec;
use crate::distributed::dispatch::WorkLeaseUnitKind;
use crate::distributed::partition_store::ExchangeDirectory;
use crate::distributed::protocol::BucketStat;
use crate::distributed::protocol::ChunkPayload;
use crate::distributed::protocol::EncodedStageScan;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::KeyRange;
use crate::distributed::protocol::ObjectStoreShuffleSpec;
use crate::distributed::protocol::OutgoingExchange;
use crate::distributed::protocol::WireMessage;
use crate::distributed::pull_stream::PullShuffleConfig;
use crate::distributed::pull_stream::PullShuffleStats;
use crate::distributed::shuffle::DIRECT_BLOOM_MIN_WORDS;
use crate::distributed::transport::DataLaneShuffleFetcher;
use crate::distributed::transport::RpcAuthScope;
use crate::distributed::transport::RpcAuthToken;
use crate::distributed::transport::is_tunnel_addr;
use crate::distributed::transport::send_rpc_typed;
use crate::distributed::transport::send_rpc_typed_in_pool;
use crate::distributed::transport::spawn_rpc;
use crate::distributed::work_lease::LeaseConfig;
use crate::distributed::work_lease::ResultPartitionPager;
use crate::distributed::work_lease::WorkLeaseGuard;
use crate::distributed::work_lease::WorkLeaseQueue;
use crate::distributed::work_lease::WorkLeaseServer;
use crate::engine::BoundedBatchCollector;
use crate::engine::ExchangeOverride;
use crate::engine::ExecutionContext;
use crate::engine::RemoteSinkAbortCleanup;
use crate::engine::SinkStagingCleanup;
use crate::engine::execute_physical_plan;
use crate::engine::sink_summary_to_batch;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfile;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::StageExecutionSummary;
use crate::metrics::WorkerStageSample;
use crate::planner::PhysicalPlan;

pub(super) type WorkerSinkOutcomes = Vec<(usize, Vec<u8>)>;
type StageRows<T = BucketStat> = (Vec<RowVector>, ExecutionProfileNode, Vec<T>);
type PullTables = Vec<(
    String,
    crate::distributed::partition_store::CompactPartitionTable,
)>;
type QueryRows = (Vec<RowVector>, ExecutionProfileNode, Option<SinkCommitInfo>);
type TcpStageResult = (StageRows, WorkerSinkOutcomes, PullTables);

#[derive(Clone, Copy)]
struct TcpSink<'a> {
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

    fn clear(&self, addr: &str) {
        let mut due = Vec::new();
        self.0.lock().retain(|(worker, job_id)| {
            let keep = worker != addr;
            if !keep {
                due.push(*job_id);
            }
            keep
        });
        for job_id in due {
            if send_rpc_typed(addr, &WireMessage::ClearJob { job_id }).is_err() {
                self.record(addr, job_id);
            }
        }
    }
}

/// Distributed query coordinator supporting both `DistributedInProcess` and `DistributedTcp`.
#[derive(Default)]
pub struct Coordinator {
    #[cfg(feature = "test-utils")]
    observed_pools: Option<std::sync::mpsc::Sender<Arc<crate::MemoryPool>>>,
    worker_activity: Option<Arc<dyn super::WorkerActivityObserver>>,
    uncleared: Arc<UnclearedJobs>,
    pub(super) advertise_host: Option<String>,
    pub(super) auth: Mutex<Option<RpcAuthToken>>,
    pub(super) credit_servers: Mutex<HashMap<String, Arc<super::scan_credit::CreditServer>>>,
    pub(super) lease_servers: Mutex<HashMap<String, Arc<WorkLeaseServer>>>,
    pub(super) sink_runtime: Option<Arc<dyn SinkRuntime>>,
}

/// Retain the TCP attempts' pools beyond teardown for reservation checks.
#[cfg(feature = "test-utils")]
pub fn observe_pools(
    coordinator: &mut Coordinator,
) -> std::sync::mpsc::Receiver<Arc<crate::MemoryPool>> {
    let (tx, rx) = std::sync::mpsc::channel();
    coordinator.observed_pools = Some(tx);
    rx
}

struct PagedTcpJobGuard {
    job_id: u64,
    workers: Vec<String>,
    auth: Option<RpcAuthToken>,
    worker_activity: Option<Arc<dyn super::WorkerActivityObserver>>,
    uncleared: Arc<UnclearedJobs>,
    _credit_server: Option<super::scan_credit::CreditJob>,
    _shuffle_cleanup: ShuffleJobCleanupGuard,
}

impl Drop for PagedTcpJobGuard {
    fn drop(&mut self) {
        let _auth = RpcAuthScope::enter(self.auth.as_ref());
        super::broadcast_job_control_observed(
            &self.workers,
            &WireMessage::ClearJob {
                job_id: self.job_id,
            },
            self.worker_activity.as_deref(),
            |addr, cleared, _| {
                if !cleared {
                    self.uncleared.record(addr, self.job_id);
                }
            },
        );
    }
}

enum PagedResultInner {
    Local {
        batches: Mutex<std::collections::VecDeque<RowVector>>,
        carry: Mutex<Option<RowVector>>,
    },
    Distributed {
        pager: Box<ResultPartitionPager>,
        inline_batches: Mutex<std::collections::VecDeque<RowVector>>,
        inline_carry: Mutex<Option<RowVector>>,
        _guard: Box<PagedTcpJobGuard>,
    },
}

/// Lazy, bounded-memory paged handle over a distributed (or local) query's terminal result.
///
/// For `DistributedTcp` queries, terminal result chunks remain stored in worker
/// `ShufflePartitionStore`s and are pulled on demand via [`ResultPartitionPager`] under a
/// strictly bounded coordinator memory budget. Dropping the handle automatically sends
/// `ClearJob` to release worker partition buffers.
pub struct PagedQueryResult {
    inner: PagedResultInner,
    profile: ExecutionProfile,
}

impl PagedQueryResult {
    /// Returns the execution profile recorded when the root stage completed.
    pub fn profile(&self) -> &ExecutionProfile {
        &self.profile
    }

    /// Returns pull-shuffle diagnostics (including peak in-flight bytes) when backed by
    /// [`ResultPartitionPager`].
    pub fn pull_stats(&self) -> Option<PullShuffleStats> {
        match &self.inner {
            PagedResultInner::Distributed { pager, .. } => Some(pager.stats()),
            PagedResultInner::Local { .. } => None,
        }
    }

    /// Reads the next page containing at most `max_rows` rows (`Ok(Vec::new())` at EOF).
    pub fn next_page(&self, max_rows: usize) -> exn::Result<Vec<RowVector>, ExecError> {
        if max_rows == 0 {
            return Ok(Vec::new());
        }
        fn drain_local(
            batches: &Mutex<std::collections::VecDeque<RowVector>>,
            carry: &Mutex<Option<RowVector>>,
            max_rows: usize,
        ) -> (Vec<RowVector>, usize) {
            let mut carry_guard = carry.lock();
            let mut out = Vec::new();
            let mut remaining = max_rows;
            while remaining > 0 {
                let batch = if let Some(pending) = carry_guard.take() {
                    pending
                } else {
                    let Some(next) = batches.lock().pop_front() else {
                        break;
                    };
                    next
                };
                let active = batch.active_rows();
                if active == 0 {
                    continue;
                }
                if active <= remaining {
                    remaining -= active;
                    out.push(batch);
                } else {
                    let compact = batch.into_compact();
                    let head = compact.slice(0, remaining);
                    let tail = compact.slice(remaining, compact.num_rows - remaining);
                    *carry_guard = Some(tail);
                    out.push(head);
                    remaining = 0;
                    break;
                }
            }
            (out, remaining)
        }
        match &self.inner {
            PagedResultInner::Local { batches, carry } => {
                Ok(drain_local(batches, carry, max_rows).0)
            }
            PagedResultInner::Distributed {
                pager,
                inline_batches,
                inline_carry,
                ..
            } => {
                let (mut out, remaining) = drain_local(inline_batches, inline_carry, max_rows);
                if remaining > 0 {
                    out.extend(pager.next_page(remaining)?);
                }
                Ok(out)
            }
        }
    }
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

fn overlap_producer_panicked() -> DistributedError {
    DistributedError::internal("Overlap producer stage panicked")
}

struct OverlapStageGuard<'a> {
    job_id: u64,
    workers: &'a [String],
    roster: &'a super::stage_recovery::StageRoster<'a>,
    finished: bool,
}

impl OverlapStageGuard<'_> {
    fn run<T>(
        env: &TcpExecEnv<'_>,
        f: impl FnOnce() -> Result<T, DistributedError>,
    ) -> Result<T, DistributedError> {
        let mut guard = OverlapStageGuard {
            job_id: env.job_id,
            workers: env.worker_addrs,
            roster: env.roster,
            finished: false,
        };
        let result = f().map_err(|error| env.stages.record_failure(error));
        guard.finished = result.is_ok();
        result
    }
}

impl Drop for OverlapStageGuard<'_> {
    fn drop(&mut self) {
        if !self.finished {
            broadcast_job_control(
                self.workers,
                &WireMessage::CancelJob {
                    job_id: self.job_id,
                },
            );
            self.roster.abandon_stages();
        }
    }
}

struct ShuffleJobCleanupGuard {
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
            crate::ExecGlobalContext::current()
                .defer_shuffle_cleanup(Arc::clone(store), self.job_id);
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
        .any(|addr| crate::distributed::transport::is_tunnel_addr(addr));
    let tunnel_only_multi = worker_addrs.len() > 1 && any_tunnel;
    let configured_uri = config
        .shuffle_uri
        .as_deref()
        .filter(|uri| !uri.trim().is_empty());
    match config.shuffle_mode {
        crate::ShuffleMode::ObjectStore => {
            let uri = configured_uri.ok_or_else(|| {
                Exn::new(DistributedError::new(
                    ErrorCode::InvalidSql,
                    "ShuffleMode::ObjectStore requires shuffle_uri (--shuffle-uri or remote warehouse)",
                ))
            })?;
            Ok(ResolvedShuffleSpec::Always(ObjectStoreShuffleSpec {
                shuffle_uri: uri.to_owned(),
                credentials: config.shuffle_credentials.clone(),
            }))
        }
        crate::ShuffleMode::Auto => {
            if any_tunnel && let Some(uri) = configured_uri {
                Ok(ResolvedShuffleSpec::Always(ObjectStoreShuffleSpec {
                    shuffle_uri: uri.to_owned(),
                    credentials: config.shuffle_credentials.clone(),
                }))
            } else if tunnel_only_multi {
                exn::bail!(DistributedError::new(
                    ErrorCode::InvalidSql,
                    "Multi-worker queries on tunnel-only workers require --shuffle-uri (or a remote warehouse) for object-store shuffle",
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
        crate::ShuffleMode::DirectTcp => {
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

pub(super) fn finalize_execution_profile_fields(profile: &mut ExecutionProfile) {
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
                    crate::metrics::tails::BucketSummary::new(
                        &edge.per_bucket_rows,
                        &edge.per_bucket_bytes,
                    )
                });
            }
        }
        tails
    });
    let mut profile = ExecutionProfile {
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
    let batch =
        sink_summary_to_batch(&summary).map_err(|e| DistributedError::from_exec_value(&e))?;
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
        input: Box::new(crate::planner::wrap_single_exchange(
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
    roster: &super::stage_recovery::StageRoster<'_>,
    run: impl FnOnce() -> Result<T, DistributedError>,
) -> Result<T, DistributedError> {
    use std::sync::mpsc::RecvTimeoutError;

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
                        broadcast_job_control(&roster.opened(), &WireMessage::CancelJob { job_id });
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

type StageFilterSummaries = (Vec<(u32, KeyRange)>, Vec<(Vec<u32>, KeyRange)>);

impl Coordinator {
    pub fn with_worker_activity(
        mut self,
        observer: Arc<dyn super::WorkerActivityObserver>,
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

    fn lease_server(
        &self,
        worker_addrs: &[String],
    ) -> exn::Result<Option<Arc<WorkLeaseServer>>, DistributedError> {
        if worker_addrs.len() <= 1 || worker_addrs.iter().any(|a| is_tunnel_addr(a)) {
            return Ok(None);
        }
        let is_loopback = |addr: &str| {
            addr.starts_with("127.0.0.1:")
                || addr.starts_with("localhost:")
                || addr.starts_with("[::1]:")
        };
        let needs_advertise = worker_addrs.iter().any(|a| !is_loopback(a));
        let host = if !needs_advertise {
            "127.0.0.1"
        } else {
            let Some(host) = self.advertise_host.as_deref() else {
                return Ok(None);
            };
            host
        };
        let bind = if !needs_advertise {
            "127.0.0.1:0"
        } else if host
            .trim_matches(['[', ']'])
            .parse::<std::net::Ipv6Addr>()
            .is_ok()
        {
            "[::]:0"
        } else {
            "0.0.0.0:0"
        };
        let auth = self.auth.lock().clone();
        let mut servers = self.lease_servers.lock();
        let key = format!("{bind}|{host}");
        let server = match servers.entry(key) {
            std::collections::hash_map::Entry::Occupied(e) => Arc::clone(e.get()),
            std::collections::hash_map::Entry::Vacant(e) => {
                let created = WorkLeaseServer::start_advertised(bind, host, auth)?;
                Arc::clone(e.insert(Arc::new(created)))
            }
        };
        Ok(Some(server))
    }

    /// Executes `plan` and returns a bounded-memory [`PagedQueryResult`] backed by
    /// [`ResultPartitionPager`] for `DistributedTcp` queries, avoiding full result
    /// materialization on the coordinator.
    pub fn execute_plan_paged(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
        pull_config: Option<PullShuffleConfig>,
    ) -> exn::Result<PagedQueryResult, DistributedError> {
        if !matches!(config.execution_mode, ExecutionMode::DistributedTcp { .. })
            || matches!(plan, PhysicalPlan::Sink { .. })
        {
            let (batches, profile) =
                self.execute_plan_cancellable(plan, config, catalog, cancel)?;
            return Ok(PagedQueryResult {
                inner: PagedResultInner::Local {
                    batches: Mutex::new(batches.into()),
                    carry: Mutex::new(None),
                },
                profile,
            });
        }
        let auth_snapshot = self.auth.lock().clone();
        let _auth = RpcAuthScope::enter(auth_snapshot.as_ref());
        let is_cancelled = || {
            cancel
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
        };
        if is_cancelled() {
            exn::bail!(DistributedError::cancelled("Job cancelled"));
        }
        let start_ns = goose_ir::GlobalContext::current().monotonic_ns();
        let job_id = NEXT_DISTRIBUTED_ID.fetch_add(1, Ordering::Relaxed);
        let ExecutionMode::DistributedTcp { worker_addrs } = &config.execution_mode else {
            unreachable!()
        };
        if worker_addrs.is_empty() {
            exn::bail!(DistributedError::internal(
                "DistributedTcp requires at least one worker address"
            ));
        }
        let mut paged_cfg = config.clone();
        paged_cfg.result_page_inline_threshold_bytes = Some(0);
        let resolved_shuffle = resolve_object_store_shuffle(&paged_cfg, worker_addrs)?;
        let shuffle_used = Arc::new(AtomicBool::new(resolved_shuffle.always().is_some()));
        let overflow_dispatched = Arc::new(AtomicBool::new(false));
        let completed_cleanly = Arc::new(AtomicBool::new(false));
        let shuffle_cleanup_store = open_shuffle_cleanup_store(
            &resolved_shuffle,
            self.sink_runtime.as_ref(),
            cancel.clone(),
        )?;
        let shuffle_cleanup = ShuffleJobCleanupGuard {
            store: shuffle_cleanup_store,
            job_id,
            used: shuffle_used.clone(),
            overflow_dispatched: overflow_dispatched.clone(),
            completed_cleanly: completed_cleanly.clone(),
        };
        let mut stages =
            StageExchanges::with_workers(catalog, paged_cfg.memory_limit_bytes, worker_addrs.len());
        stages.auto_shuffle_spec = resolved_shuffle.auto_offload().cloned();
        stages.shuffle_used = shuffle_used;
        stages.overflow_dispatched = overflow_dispatched;
        stages.parent_cancelled = cancel.as_deref();

        let credit_server = if goose_vector::ScanByteBudget::current().requires_scan_credit() {
            self.register_credit_job(job_id, worker_addrs)?
        } else {
            None
        };
        let lease_server = self.lease_server(worker_addrs)?;
        let start = run_workers(
            &stages.failure,
            job_id,
            worker_addrs,
            worker_addrs.len(),
            |_, addr| match send_rpc_typed(
                addr,
                &super::scan_credit::CreditJob::open_message(job_id, credit_server.as_ref(), addr)?,
            )
            .map_err(|e| (*e).clone())?
            {
                WireMessage::Ack => {
                    self.uncleared.clear(addr);
                    Ok(())
                }
                _ => Err(DistributedError::transport("Unexpected OpenJob response")),
            },
        );
        let roster = super::stage_recovery::StageRoster::new(worker_addrs, None);
        // Install `PagedTcpJobGuard` immediately so any error or unwind during stage execution
        // or directory construction always broadcasts `ClearJob` to every opened worker.
        let mut guard = PagedTcpJobGuard {
            job_id,
            workers: Vec::new(),
            auth: auth_snapshot.clone(),
            worker_activity: self.worker_activity.clone(),
            uncleared: self.uncleared.clone(),
            _credit_server: credit_server,
            _shuffle_cleanup: shuffle_cleanup,
        };
        struct SyncOpenedOnDrop<'a, 'b> {
            workers: &'a mut Vec<String>,
            uncleared: &'a UnclearedJobs,
            job_id: u64,
            roster: &'a super::stage_recovery::StageRoster<'b>,
        }
        impl Drop for SyncOpenedOnDrop<'_, '_> {
            fn drop(&mut self) {
                let (live, lost) = self.roster.opened_partitioned();
                for addr in lost {
                    self.uncleared.record(&addr, self.job_id);
                }
                *self.workers = live;
            }
        }
        let run_res = {
            let _sync_opened = SyncOpenedOnDrop {
                workers: &mut guard.workers,
                uncleared: &guard.uncleared,
                job_id,
                roster: &roster,
            };
            let output_started = AtomicBool::new(false);
            let live_pair = AtomicBool::new(false);
            let mark_live_query = || live_pair.store(true, Ordering::Release);
            let tcp_env = TcpExecEnv {
                mark_live_query: &mark_live_query,
                output: None,
                output_started: &output_started,
                roster: &roster,
                job_id,
                worker_addrs,
                stages: &stages,
                config: &paged_cfg,
                credit_job: guard._credit_server.as_ref(),
                lease_server: lease_server.as_deref(),
                auth: auth_snapshot.as_ref(),
                shuffle_spec: resolved_shuffle.always(),
                shuffle_store: guard._shuffle_cleanup.store.as_ref(),
                memory_limit_bytes: paged_cfg.memory_limit_bytes.map(|n| n as u64),
            };
            run_with_watchers(job_id, cancel.as_deref(), None, &stages, &roster, || {
                start?;
                let root = super::stage_dag::StageDag::resolve_tcp(
                    plan,
                    &tcp_env,
                    Self::can_overlap_pipeline(&tcp_env),
                )?;
                let ordered_paged = root.parallel_sort.is_some();
                let ((rows, prof, _), _, pull_tables) = Self::run_tcp_fragment_raw(
                    &root.plan,
                    root.pipeline,
                    &tcp_env,
                    None,
                    None,
                    &root.scan_blooms,
                    root.parallel_sort.as_ref(),
                    false,
                )?;
                Ok((rows, prof, pull_tables, ordered_paged))
            })
        };
        let (inline_batches, prof_root, pull_tables, ordered_paged) = run_res.map_err(Exn::new)?;
        completed_cleanly.store(true, Ordering::Release);
        let pool = stages.coordinator_pool.clone();
        let cancelled_arc = cancel
            .as_ref()
            .cloned()
            .unwrap_or_else(|| stages.cancelled.clone());
        let dir = ExchangeDirectory::from_tables(0, 1, pull_tables).map_err(Exn::new)?;
        let pull_cfg = pull_config.unwrap_or_else(|| PullShuffleConfig::for_pool(&pool, 2, false));
        let pager = if ordered_paged {
            ResultPartitionPager::open_ordered(
                job_id,
                &dir,
                pool.clone(),
                DataLaneShuffleFetcher::new(auth_snapshot, Some(pool)),
                None,
                cancelled_arc,
                pull_cfg,
            )
        } else {
            ResultPartitionPager::open(
                job_id,
                &dir,
                pool.clone(),
                DataLaneShuffleFetcher::new(auth_snapshot, Some(pool)),
                None,
                cancelled_arc,
                pull_cfg,
            )
        };
        let wall_ns = goose_ir::GlobalContext::current()
            .monotonic_ns()
            .saturating_sub(start_ns);
        let profile = finalize_execution_profile_ns(wall_ns, prof_root, None, stages);
        Ok(PagedQueryResult {
            inner: PagedResultInner::Distributed {
                pager: Box::new(pager),
                inline_batches: Mutex::new(inline_batches.into()),
                inline_carry: Mutex::new(None),
                _guard: Box::new(guard),
            },
            profile,
        })
    }

    pub fn with_sink_runtime(sink_runtime: Arc<dyn SinkRuntime>) -> Self {
        Self {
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
        self.execute_plan_typed(plan, config, catalog, cancel)
    }

    /// Execute a physical plan and preserve the typed `ErrorCode` across local and TCP boundaries.
    pub fn execute_plan_typed(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        self.execute_plan_with_sink_runtime(plan, config, catalog, cancel, None)
    }

    /// Execute a physical plan with an optional per-query [`SinkRuntime`] override (for per-table
    /// remote sink credentials) while reusing this coordinator's pooled split servers.
    pub fn execute_plan_with_sink_runtime(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
        sink_runtime_override: Option<Arc<dyn SinkRuntime>>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        self.execute_plan_with_membership(
            plan,
            config,
            catalog,
            cancel,
            sink_runtime_override,
            None,
        )
    }

    /// Discover eligible workers again at materialized stage boundaries.
    pub fn execute_plan_with_membership(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
        sink_runtime_override: Option<Arc<dyn SinkRuntime>>,
        membership: Option<&(dyn Fn() -> Vec<(String, u64)> + Sync)>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        let by_endpoint = || {
            membership
                .into_iter()
                .flat_map(|get| get())
                .map(|(addr, instance)| (addr.clone(), instance, addr))
                .collect()
        };

        self.execute_plan_with_stage_membership(
            plan,
            config,
            catalog,
            cancel,
            sink_runtime_override,
            membership.map(|_| StageMembership {
                capacity: usize::MAX,
                discover: &by_endpoint,
            }),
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
        self.execute_plan_with_output(
            plan,
            config,
            catalog,
            cancel,
            sink_runtime_override,
            membership,
            None,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Execution resources and optional output are independent"
    )]
    pub fn execute_plan_with_output(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
        sink_runtime_override: Option<Arc<dyn SinkRuntime>>,
        membership: Option<StageMembership<'_>>,
        output: Option<&crate::engine::RootOutput>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        self.execute_plan_attempt(
            plan,
            config,
            catalog,
            cancel,
            sink_runtime_override,
            membership,
            output,
            4,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Execution resources and optional output are independent"
    )]
    fn execute_plan_attempt(
        &self,
        plan: &PhysicalPlan,
        config: &ExecutionConfig,
        catalog: &HashMap<String, Arc<dyn TableSource>>,
        cancel: Option<Arc<AtomicBool>>,
        sink_runtime_override: Option<Arc<dyn SinkRuntime>>,
        membership: Option<StageMembership<'_>>,
        output: Option<&crate::engine::RootOutput>,
        retries_remaining: usize,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DistributedError> {
        let auth_snapshot = self.auth.lock().clone();
        let _auth = RpcAuthScope::enter(auth_snapshot.as_ref());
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
        match &config.execution_mode {
            ExecutionMode::Local => {
                // Open internal query spill with the operator-level coordinator runtime so user
                // internal-storage denials on `sink_runtime_override` never self-deny spill.
                let internal_runtime = self
                    .sink_runtime
                    .as_ref()
                    .or(effective_sink_runtime.as_ref());
                let query_spill = internal_runtime
                    .map(|rt| rt.open_spill_runtime())
                    .transpose()
                    .map_err(DistributedError::from_io)?
                    .flatten();
                let mut ctx = ExecutionContext::local(config, catalog);
                ctx.sink_runtime = effective_sink_runtime;
                ctx.spill_runtime = query_spill;
                ctx.cancelled = cancel.as_deref();
                ctx.shared_cancelled = cancel.clone();
                match output.filter(|_| !matches!(plan, PhysicalPlan::Sink { .. })) {
                    Some(sink) => crate::engine::execute_to_output(plan, &ctx, sink),
                    None => execute_physical_plan(plan, &ctx),
                }
                .map_err(|e| {
                    if is_cancelled() {
                        Exn::new(DistributedError::cancelled("Job cancelled"))
                    } else {
                        DistributedError::from_exec(e)
                    }
                })
            }
            ExecutionMode::DistributedInProcess { num_workers } => {
                let nw = (*num_workers).max(1);
                let mut stages =
                    StageExchanges::with_workers(catalog, config.memory_limit_bytes, nw);
                stages.parent_cancelled = cancel.as_deref();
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
                        &super::stage_layout::Layouts::new(
                            config.dispatch_observer.clone(),
                            job_id,
                        ),
                        effective_sink_runtime.as_ref(),
                    )
                    .map_err(Exn::new)?;
                Ok((
                    batches,
                    finalize_execution_profile(t0, root, summary, stages),
                ))
            }
            ExecutionMode::DistributedTcp { worker_addrs } => {
                goose_vector::ScanByteBudget::current().set_cpu_workers(worker_addrs);
                goose_vector::ScanByteBudget::current().set_distributed_execution_id(job_id);
                if let Some(observer) = &config.dispatch_observer {
                    (observer.emit)(&observer.job, job_id, crate::config::DispatchEvent::Started);
                }
                if worker_addrs.is_empty() {
                    exn::bail!(DistributedError::internal(
                        "DistributedTcp requires at least one worker address"
                    ));
                }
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
                let _shuffle_cleanup = ShuffleJobCleanupGuard {
                    store: shuffle_cleanup_store,
                    job_id,
                    used: shuffle_used.clone(),
                    overflow_dispatched: overflow_dispatched.clone(),
                    completed_cleanly: completed_cleanly.clone(),
                };
                let mut stages = StageExchanges::with_workers(
                    catalog,
                    config.memory_limit_bytes,
                    worker_addrs.len(),
                );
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
                        self.register_credit_job(job_id, worker_addrs)?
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
                    |_, addr| match send_rpc_typed(
                        addr,
                        &super::scan_credit::CreditJob::open_message(
                            job_id,
                            credit_server.as_ref(),
                            addr,
                        )?,
                    )
                    .map_err(|e| (*e).clone())?
                    {
                        WireMessage::Ack => {
                            self.uncleared.clear(addr);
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
                let roster = super::stage_recovery::StageRoster::new(
                    worker_addrs,
                    membership.filter(|_| !fixed),
                );
                let output_started = Arc::new(AtomicBool::new(false));
                let guarded_output = output.map(|sink| {
                    let started = output_started.clone();
                    let sink = sink.clone();
                    Arc::new(move |batch| {
                        started.store(true, Ordering::Release);
                        sink(batch)
                    }) as crate::engine::RootOutput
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
                        let root = super::stage_dag::StageDag::resolve_tcp(
                            plan,
                            &tcp_env,
                            Self::can_overlap_pipeline(&tcp_env),
                        )?;
                        Self::run_tcp_fragment_raw(
                            &root.plan,
                            root.pipeline,
                            &tcp_env,
                            None,
                            None,
                            &root.scan_blooms,
                            root.parallel_sort.as_ref(),
                            true,
                        )
                        .map(|((rows, profile, _), _, _)| (rows, profile, None))
                    }
                };
                // A static partition has no split-claim RPC. Sample its cumulative counters
                // over the existing worker transport while a tracked query is running.
                let flow_workers = crate::flow::resolve_config()
                    .map(|_| crate::flow::DistributedFlowWorkers::new(worker_addrs));
                let mut flow_sampler = flow_workers.as_ref().and_then(|workers| {
                    crate::flow::FlowSampler::start_distributed(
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
                        spawn_rpc(scope, move || {
                            use std::sync::mpsc::RecvTimeoutError;
                            use std::time::Duration;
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
                                        crate::distributed::transport::read_static_progress(
                                            &addr, job_id,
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
                let collect_shuffle = res.is_ok() && crate::metrics::shuffle::enabled();
                let totals =
                    parking_lot::Mutex::new(crate::metrics::shuffle::ShuffleProfile::default());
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
                    super::broadcast_job_control_observed(
                        &live_opened,
                        &WireMessage::ClearJob { job_id },
                        self.worker_activity.as_deref(),
                        |addr, cleared, edges| {
                            if !cleared {
                                self.uncleared.record(addr, job_id);
                            }
                            if collect_shuffle {
                                match edges {
                                    Some(edges) => {
                                        crate::metrics::shuffle::merge(&mut totals.lock(), edges)
                                    }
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
                                crate::distributed::transport::probe_worker(addr).is_ok()
                            })
                            .take(membership.map_or(worker_addrs.len(), |members| members.capacity))
                            .collect();
                        if !workers.is_empty() {
                            if let Some(observer) = &config.dispatch_observer {
                                (observer.emit)(
                                    &observer.job,
                                    job_id,
                                    crate::config::DispatchEvent::Restart {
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
                                cancel,
                                effective_sink_runtime,
                                membership,
                                output,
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
                profile.query_timing = Some(crate::metrics::QueryTiming {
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
        let mut group_runs: Vec<Vec<crate::distributed::protocol::ChunkRun>> =
            vec![Vec::new(); groups];
        for (idx, &(attempt, fragment)) in unique_producers.iter().enumerate() {
            let g = (idx * groups) / num_producers;
            for &run in &completed.committed {
                if run.attempt == attempt && run.fragment == fragment {
                    group_runs[g].push(run);
                }
            }
        }
        let coalesce_attempt = super::next_distributed_job_id();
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
            |g, initial_addr| {
                let mut current_addr = initial_addr.to_owned();
                let mut group_attempt = coalesce_attempt;
                let mut tried_transport = std::collections::HashSet::new();
                let mut last_err = None;
                for try_idx in 0..MAX_COALESCE_GROUP_ATTEMPTS {
                    env.stages.check_aborted()?;
                    if try_idx > 0 {
                        crate::ExecGlobalContext::current().record_coalesce_retry();
                        group_attempt = super::next_distributed_job_id();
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
                    let res = match send_rpc_typed(&current_addr, &msg).map_err(|e| (*e).clone()) {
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

    #[expect(
        clippy::too_many_arguments,
        reason = "Exchange execution carries partitioning, filter keys, composite keys, pipeline edge, and pushed scan blooms"
    )]
    pub(super) fn run_and_record_exchange(
        input: &PhysicalPlan,
        eid: u64,
        part: Partitioning,
        filter_keys: &[(u32, bool)],
        composite_keys: &[Vec<u32>],
        sort_sample_exprs: &[goose_ir::SortExpr],
        track_null_key: bool,
        pipeline: Option<super::stage_dag::PipelineEdge>,
        scan_blooms: &[StageScanBloom],
        env: &TcpExecEnv<'_>,
    ) -> Result<StageFilterSummaries, DistributedError> {
        let mut out =
            build_stage_outgoing_exchange(eid, part.clone(), env.worker_addrs.to_vec(), env, false);
        out.track_null_key = track_null_key;
        out.sort_sample_exprs = sort_sample_exprs.to_vec();
        if out.object_store.is_some() {
            env.stages.shuffle_used.store(true, Ordering::Release);
            env.stages.record_object_store_exchange(eid);
        }
        let est_rows = (!filter_keys.is_empty() || !composite_keys.is_empty())
            .then(|| crate::planner::cardinality::estimated_filter_rows(input, env.stages.catalog))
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
        let ((_, mut prof, mut bucket_stats), _, pull_tables) =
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
        let pull_directory =
            if out.object_store.is_none() && !env.stages.is_object_store_exchange(eid) {
                let num_parts = if matches!(part, Partitioning::Broadcast) {
                    1
                } else {
                    out.num_buckets.max(1)
                };
                Some(
                    crate::distributed::partition_store::ExchangeDirectory::from_tables(
                        eid,
                        num_parts,
                        pull_tables,
                    )?
                    .freeze(),
                )
            } else {
                None
            };
        let mut completed =
            CompletedExchange::from_stage_result(&part, &out, &bucket_stats, pull_directory);
        if env.config.shuffle_mode == crate::ShuffleMode::Auto
            && (out.object_store.is_some() || completed.has_remote_overflow)
        {
            prof.operator.push_str(" [auto object-store offload]");
        }
        Self::maybe_coalesce_object_store_exchange(
            eid,
            &part,
            &out,
            &mut completed,
            &mut prof,
            env,
        )?;
        env.stages.record_exchange_profile(eid, prof);
        env.stages.record_completed_exchange(eid, completed);
        Ok((key_ranges, composite_blooms))
    }

    fn can_overlap_pipeline(env: &TcpExecEnv<'_>) -> bool {
        (match env.config.stage_execution_mode {
            StageExecutionMode::Auto => env.config.pipeline_overlap_enabled,
            StageExecutionMode::Interactive => true,
            StageExecutionMode::Batch => false,
        }) && env.shuffle_spec.is_none()
            && env.worker_addrs.len() > 1
            && !env.worker_addrs.iter().any(|addr| is_tunnel_addr(addr))
    }

    fn run_with_overlap_producer(
        producer: super::stage_dag::PipelineEdge,
        cons_plan: &PhysicalPlan,
        outgoing: Option<OutgoingExchange>,
        env: &TcpExecEnv<'_>,
        sink: Option<TcpSink<'_>>,
        cons_scan_blooms: &[StageScanBloom],
        drain_paged_root: bool,
    ) -> Result<TcpStageResult, DistributedError> {
        let single_file_consumer = sink.is_some_and(|s| s.single_file);
        let terminal = outgoing.is_none();
        let super::stage_dag::PipelineEdge {
            plan: resolved_prod,
            partition: part,
            exchange: eid,
            scan_blooms: prod_scan_blooms,
        } = producer;
        // The live edge starts at this producer; its own inputs are already committed.
        let resolved_prod =
            super::aqe::swap_committed_build_sides(&resolved_prod, env).unwrap_or(resolved_prod);
        let consumer_workers = if matches!(part, Partitioning::Single) || single_file_consumer {
            1
        } else {
            env.worker_addrs.len()
        };
        let mut prod_inputs = plan_stage_inputs(
            &resolved_prod,
            false,
            false,
            matches!(part, Partitioning::Broadcast),
            env,
        )?;
        // Catalog encoding can fail without contacting a worker. Finish it before
        // claiming either seat and reuse these descriptors on the fallback path.
        let producer_scans = encode_stage_scans_for_plan(&resolved_prod, env.stages.catalog)?;
        let consumer_scans = encode_stage_scans_for_plan(cons_plan, env.stages.catalog)?;
        let consumer_broadcast = outgoing
            .as_ref()
            .is_some_and(|out| matches!(out.partitioning, Partitioning::Broadcast));
        let run_consumer = |inputs| {
            Self::dispatch_tcp(
                cons_plan,
                env,
                outgoing,
                inputs,
                Some(consumer_scans),
                sink,
                cons_scan_blooms,
                drain_paged_root,
                false,
            )
        };
        // Collect any committed build-barrier exchanges read by a multi-input consumer
        // (Build-Barrier + Pipelined-Probe) and verify they can align with the live probe.
        let mut other_eids: Vec<u64> = Vec::new();
        cons_plan.visit(&mut |n| {
            if let PhysicalPlan::ExchangeSource { exchange_id, .. } = n
                && *exchange_id != eid
                && !other_eids.contains(exchange_id)
            {
                other_eids.push(*exchange_id);
            }
        });
        let probe_buckets = build_stage_outgoing_exchange(
            eid,
            part.clone(),
            env.worker_addrs[..consumer_workers].to_vec(),
            env,
            true,
        );
        let mut build_barrier_specs: Option<Vec<Vec<IncomingExchangeSpec>>> =
            Some(vec![Vec::new(); consumer_workers]);
        if !other_eids.is_empty() {
            let completed = env.stages.completed_exchanges.lock();
            let mut per_worker = vec![Vec::with_capacity(other_eids.len()); consumer_workers];
            let mut compatible = true;
            for &other_eid in &other_eids {
                let Some(ce) = completed.get(&other_eid) else {
                    compatible = false;
                    break;
                };
                if ce.is_broadcast {
                    for specs in &mut per_worker {
                        specs.push(IncomingExchangeSpec::assigned(
                            other_eid,
                            1,
                            true,
                            ce.broadcast_buckets.clone(),
                        ));
                    }
                } else if ce.is_hash && ce.num_buckets == probe_buckets.num_buckets {
                    for (w, specs) in per_worker.iter_mut().enumerate() {
                        let owned: Vec<u16> = (0..probe_buckets.num_buckets)
                            .filter(|b| {
                                usize::from(probe_buckets.bucket_owners[usize::from(*b)]) == w
                            })
                            .collect();
                        specs.push(IncomingExchangeSpec::assigned(
                            other_eid,
                            ce.num_buckets,
                            false,
                            owned,
                        ));
                    }
                } else {
                    compatible = false;
                    break;
                }
            }
            if compatible {
                super::aqe::attach_committed_runs(&mut per_worker, &completed, env.worker_addrs);
            }
            drop(completed);
            if compatible {
                for specs in &mut per_worker {
                    env.roster.refresh_inputs(env, specs)?;
                }
                build_barrier_specs = Some(per_worker);
            } else {
                build_barrier_specs = None;
            }
        }
        // Repair lost committed predecessors before either half takes its seat. Replay
        // needs an ordinary worker slot and could otherwise wait behind both halves.
        for inputs in &mut prod_inputs.per_worker_specs {
            env.roster.refresh_inputs(env, inputs)?;
        }
        let producer_workers = prod_inputs.active_workers;
        let producer_stage = env.stages.next_stage.fetch_add(1, Ordering::Relaxed);
        let consumer_stage = env.stages.next_stage.fetch_add(1, Ordering::Relaxed);
        let participants = [
            (producer_stage, producer_workers),
            (consumer_stage, consumer_workers),
        ];
        let prepare = |reserve| {
            let ready = run_workers(
                &env.stages.failure,
                env.job_id,
                env.worker_addrs,
                producer_workers.max(consumer_workers),
                |wid, addr| {
                    let mut prepared_instance = None;
                    for &(stage_id, count) in &participants {
                        if wid >= count {
                            continue;
                        }
                        let request = WireMessage::PreparePipelineStage {
                            job_id: env.job_id,
                            stage_id: stage_id | super::PREPARED_STAGE,
                            reserve,
                            tenant: goose_ir::TenantTag::current(),
                            deadline: env.config.query_deadline,
                        };
                        match send_rpc_typed(addr, &request).map_err(|e| (*e).clone())? {
                            WireMessage::Pong { instance_id, .. } if reserve => {
                                if prepared_instance.is_some_and(|id| id != instance_id)
                                    || !env.roster.matches_instance(addr, instance_id)
                                {
                                    return Err(DistributedError::transport(
                                        "Pipeline worker instance changed",
                                    ));
                                }
                                prepared_instance = Some(instance_id);
                            }
                            // Earlier workers acknowledge the seat without enforcing it at
                            // dispatch. Release it and run the materialized stages instead.
                            WireMessage::Ack if reserve => return Ok(None),
                            WireMessage::Ack => {}
                            WireMessage::PipelineBusy if reserve => return Ok(None),
                            _ => {
                                return Err(DistributedError::transport(
                                    "Unexpected pipeline reservation response",
                                ));
                            }
                        }
                    }
                    Ok(prepared_instance)
                },
            )?;
            Ok::<Option<Arc<[u64]>>, DistributedError>(ready.into_iter().collect())
        };
        let direct_topology = !env.worker_addrs.iter().any(|addr| is_tunnel_addr(addr));
        // Neither side may wait while holding a seat needed by its peer. If a worker
        // cannot admit the whole pair immediately (including when memory is >= 45% low
        // watermark), or if topology includes a tunnel worker, run materialized in order.
        let overlap = if !direct_topology || build_barrier_specs.is_none() {
            None
        } else {
            OverlapStageGuard::run(env, || {
                let overlap = prepare(true)?;
                if overlap.is_none() {
                    prepare(false)?;
                }
                Ok(overlap)
            })?
        };
        if let Some(instances) = &overlap {
            prod_inputs.reserved_stage = Some((producer_stage, instances.clone()));
            if let Some(tails) = &env.stages.task_tails {
                let mut tails = tails.lock();
                if tails.pipelines.len() < crate::metrics::tails::MAX_STAGES {
                    tails.pipelines.insert(producer_stage, consumer_stage);
                } else {
                    tails.truncated = true;
                }
            }
        }
        let prod_out = build_stage_outgoing_exchange(
            eid,
            part.clone(),
            env.worker_addrs[..consumer_workers].to_vec(),
            env,
            overlap.is_some(),
        );
        if prod_out.object_store.is_some() {
            env.stages.shuffle_used.store(true, Ordering::Release);
            env.stages.record_object_store_exchange(eid);
        }
        let Some(instances) = overlap else {
            let ((_, mut profile, stats), _, pull_tables) = Self::dispatch_tcp(
                &resolved_prod,
                env,
                Some(prod_out.clone()),
                prod_inputs,
                Some(producer_scans),
                None,
                &prod_scan_blooms,
                true,
                false,
            )?;
            let pull_directory =
                if prod_out.object_store.is_none() && !env.stages.is_object_store_exchange(eid) {
                    let num_parts = if matches!(part, Partitioning::Broadcast) {
                        1
                    } else {
                        prod_out.num_buckets.max(1)
                    };
                    Some(
                        crate::distributed::partition_store::ExchangeDirectory::from_tables(
                            eid,
                            num_parts,
                            pull_tables,
                        )?
                        .freeze(),
                    )
                } else {
                    None
                };
            let mut completed =
                CompletedExchange::from_stage_result(&part, &prod_out, &stats, pull_directory);
            if env.config.shuffle_mode == crate::ShuffleMode::Auto
                && (prod_out.object_store.is_some() || completed.has_remote_overflow)
            {
                profile.operator.push_str(" [auto object-store offload]");
            }
            Self::maybe_coalesce_object_store_exchange(
                eid,
                &part,
                &prod_out,
                &mut completed,
                &mut profile,
                env,
            )?;
            env.stages.record_exchange_profile(eid, profile);
            env.stages.record_completed_exchange(eid, completed);
            let inputs = plan_stage_inputs(
                cons_plan,
                false,
                single_file_consumer,
                consumer_broadcast,
                env,
            )?;
            return run_consumer(inputs);
        };
        let attempt_ids: Vec<u64> = (0..producer_workers)
            .map(|_| super::next_distributed_job_id())
            .collect();
        let num_parts = if matches!(part, Partitioning::Broadcast) {
            1
        } else {
            prod_out.num_buckets.max(1)
        };
        let unsealed_tables: Vec<(
            String,
            crate::distributed::partition_store::CompactPartitionTable,
        )> = (0..producer_workers)
            .map(|w| {
                (
                    env.worker_addrs[w].clone(),
                    crate::distributed::partition_store::CompactPartitionTable {
                        attempt_id: attempt_ids[w],
                        producer_id: w as u32,
                        total_rows: 0,
                        partition_bytes: vec![0; usize::from(num_parts)],
                        has_local_chunks: true,
                        remote_extents: Vec::new(),
                    },
                )
            })
            .collect();
        let live_dir = crate::distributed::partition_store::ExchangeDirectory::from_tables(
            eid,
            num_parts,
            unsealed_tables,
        )?
        .freeze();
        prod_inputs.preallocated_attempts = Some(attempt_ids);
        env.stages.record_completed_exchange(
            eid,
            CompletedExchange::from_stage_result(&part, &prod_out, &[], Some(live_dir.clone())),
        );
        let mut barrier_specs = build_barrier_specs.expect("checked is_some before overlap");
        let cons_inputs = StageInputPlan {
            reserved_stage: Some((consumer_stage, instances)),
            preallocated_attempts: None,
            active_workers: consumer_workers,
            per_worker_specs: (0..consumer_workers)
                .map(|w| {
                    let mut spec = IncomingExchangeSpec::assigned(
                        eid,
                        prod_out.num_buckets,
                        false,
                        (0..prod_out.num_buckets)
                            .filter(|b| usize::from(prod_out.bucket_owners[usize::from(*b)]) == w)
                            .collect(),
                    );
                    spec.producer_addrs = env.worker_addrs[..producer_workers].to_vec();
                    spec.pull_directory = Some(live_dir.wire_arc());
                    spec.pipelined = true;
                    let mut specs = std::mem::take(&mut barrier_specs[w]);
                    specs.push(spec);
                    specs
                })
                .collect(),
        };
        let stops_gather = terminal
            && sink.is_none()
            && env.output.is_some()
            && consumer_workers == 1
            && matches!(cons_plan, PhysicalPlan::Limit { fetch: Some(_), .. });
        let (prod_res, cons_res, stopped) = std::thread::scope(|scope| {
            let prod_out_ref = &prod_out;
            let resolved_prod_ref = &resolved_prod;
            let prod_blooms_ref = &prod_scan_blooms;
            let h_prod = spawn_rpc(scope, move || {
                OverlapStageGuard::run(env, || {
                    // Record a panic as a stage failure so the consumer stops promptly.
                    catch_unwind(AssertUnwindSafe(|| {
                        Self::dispatch_tcp(
                            resolved_prod_ref,
                            env,
                            Some(prod_out_ref.clone()),
                            prod_inputs,
                            Some(producer_scans),
                            None,
                            prod_blooms_ref,
                            true,
                            false,
                        )
                    }))
                    .unwrap_or_else(|_| Err(overlap_producer_panicked()))
                })
            });
            let cons_res = OverlapStageGuard::run(env, || run_consumer(cons_inputs));
            // Fence a successful terminal LIMIT before CancelJob removes the remote
            // inbox. Late producer RPCs then observe this stop or an earlier failure.
            let stopped = stops_gather && cons_res.is_ok() && !h_prod.is_finished() && {
                let stop = DistributedError::cancelled("Root gather limit satisfied");
                env.stages.record_failure(stop.clone()) == stop
            };
            if stopped {
                // The final consumer has released the only live edge. Cancellation
                // wakes blocked remote credits and local scans before joining.
                broadcast_job_control(
                    env.worker_addrs,
                    &WireMessage::CancelJob { job_id: env.job_id },
                );
                env.roster.abandon_stages();
            }
            let prod_res = h_prod
                .join()
                .unwrap_or_else(|_| Err(env.stages.record_failure(overlap_producer_panicked())));
            (prod_res, cons_res, stopped)
        });
        if stopped
            && prod_res
                .as_ref()
                .is_err_and(|e| e.code == goose_ir::ErrorCode::Cancelled)
            && !env
                .stages
                .parent_cancelled
                .is_some_and(|f| f.load(Ordering::Acquire))
            && env.config.query_deadline.remaining_ms() != Some(0)
        {
            return cons_res;
        }
        // If the concurrent consumer failed with a root non-cancellation error (e.g. Transport)
        // and its OverlapStageGuard cancelled the producer, surface the consumer's root failure
        // rather than the producer's secondary cancellation so live-pipeline retry can run.
        if prod_res
            .as_ref()
            .is_err_and(|e| e.code == goose_ir::ErrorCode::Cancelled)
            && cons_res
                .as_ref()
                .is_err_and(|e| e.code != goose_ir::ErrorCode::Cancelled)
            && !env
                .stages
                .parent_cancelled
                .is_some_and(|f| f.load(Ordering::Acquire))
            && env.config.query_deadline.remaining_ms() != Some(0)
        {
            return cons_res;
        }
        let ((_, prod_prof, prod_stats), _, prod_tables) = prod_res?;
        let sealed_dir = crate::distributed::partition_store::ExchangeDirectory::from_tables(
            eid,
            num_parts,
            prod_tables,
        )?
        .freeze();
        env.stages.record_exchange_profile(eid, prod_prof);
        env.stages.record_completed_exchange(
            eid,
            CompletedExchange::from_stage_result(&part, &prod_out, &prod_stats, Some(sealed_dir)),
        );
        cons_res
    }

    fn run_tcp_fragment(
        plan: &PhysicalPlan,
        pipeline: Option<super::stage_dag::PipelineEdge>,
        env: &TcpExecEnv<'_>,
        outgoing: Option<&mut OutgoingExchange>,
        sink: Option<TcpSink<'_>>,
        scan_blooms: &[StageScanBloom],
    ) -> Result<TcpStageResult, DistributedError> {
        Self::run_tcp_fragment_raw(plan, pipeline, env, outgoing, sink, scan_blooms, None, true)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Fragment execution carries plan, pipeline, env, outgoing exchange, sink, scan blooms, optional parallel global sort spec, and paging mode"
    )]
    fn run_tcp_fragment_raw(
        plan: &PhysicalPlan,
        pipeline: Option<super::stage_dag::PipelineEdge>,
        env: &TcpExecEnv<'_>,
        mut outgoing: Option<&mut OutgoingExchange>,
        sink: Option<TcpSink<'_>>,
        scan_blooms: &[StageScanBloom],
        parallel_sort: Option<&super::stage_dag::ParallelGlobalSortSpec>,
        drain_paged_root: bool,
    ) -> Result<TcpStageResult, DistributedError> {
        let plan_requires_direct = |p: &PhysicalPlan| -> bool {
            let mut needs_direct = false;
            p.visit(&mut |node| {
                if let PhysicalPlan::ExchangeSource { exchange_id, .. } = node
                    && env.stages.exchange_has_local_chunks(*exchange_id)
                {
                    needs_direct = true;
                }
            });
            needs_direct
        };
        let single_worker_cluster = env.roster.is_single_worker();
        let has_remote_fallback =
            env.shuffle_spec.is_some() || env.stages.auto_shuffle_spec.is_some();
        let prod_requires_direct = pipeline
            .as_ref()
            .is_some_and(|p| plan_requires_direct(&p.plan));
        let cons_requires_direct = plan_requires_direct(plan);
        let require_direct = !single_worker_cluster
            && (prod_requires_direct || cons_requires_direct || !has_remote_fallback);
        let mut workers = env
            .roster
            .workers_for(env.job_id, env.credit_job, require_direct)?;
        let roster_has_tunnel = workers.iter().any(|addr| is_tunnel_addr(addr));
        if let Some(producer) = pipeline {
            if !roster_has_tunnel && workers == env.worker_addrs {
                return Self::run_with_overlap_producer(
                    producer,
                    plan,
                    outgoing.as_deref().cloned(),
                    env,
                    sink,
                    scan_blooms,
                    drain_paged_root,
                );
            }
            // A completed dependency may have replayed on a survivor, or a tunnel worker joined
            // the roster. Dispatch both stages at materialized boundaries.
            let live = TcpExecEnv {
                worker_addrs: &workers,
                ..*env
            };
            Self::run_and_record_exchange(
                &producer.plan,
                producer.exchange,
                producer.partition,
                &[],
                &[],
                &[],
                false,
                None,
                &producer.scan_blooms,
                &live,
            )?;
            let next_require_direct =
                !single_worker_cluster && (plan_requires_direct(plan) || !has_remote_fallback);
            workers = env
                .roster
                .workers_for(env.job_id, env.credit_job, next_require_direct)?;
        }
        let env = TcpExecEnv {
            worker_addrs: &workers,
            ..*env
        };
        // If this stage's discovered roster contains any tunnel-only worker and a remote shuffle
        // URI is configured (whether `workers.len() == 1` or `> 1`), force its outgoing exchange
        // onto remote object storage and propagate the promoted descriptor back to the caller so
        // downstream workers, Tier-1 coalescing, and `CompletedExchange` metadata stay consistent.
        if workers.iter().any(|addr| is_tunnel_addr(addr))
            && let Some(out) = outgoing.as_deref_mut()
            && out.object_store.is_none()
            && let Some(spec) = out
                .overflow_object_store
                .take()
                .or_else(|| env.stages.auto_shuffle_spec.clone())
        {
            out.object_store = Some(spec);
            out.stream_overlap = false;
            out.local_target_idx = None;
            out.wire_compression = crate::ShuffleWireCompression::Always;
            env.stages.shuffle_used.store(true, Ordering::Release);
            env.stages.record_object_store_exchange(out.exchange_id);
        }
        if let Some(sort_spec) = parallel_sort
            && outgoing.is_none()
            && sink.is_none()
        {
            return Self::run_sampled_range_global_sort(
                plan,
                sort_spec,
                &env,
                scan_blooms,
                drain_paged_root,
            );
        }
        let keep_ring = outgoing
            .as_ref()
            .is_some_and(|out| out.exchange_id & SHARED_EXCHANGE != 0);
        let single_reader = outgoing.as_ref().is_some_and(|out| {
            env.stages
                .single_reader_outputs
                .lock()
                .contains(&out.exchange_id)
        });
        // Every input of this stage is committed here, so observed sizes may reverse a join.
        let swapped = super::aqe::swap_committed_build_sides(plan, &env);
        let mut active_plan = swapped.as_ref().unwrap_or(plan);
        let agg_split_stage2;
        if let Some(agg_split) = super::aqe::try_plan_agg_skew_split(active_plan, &env) {
            let mid_out = build_stage_outgoing_exchange(
                agg_split.mid_eid,
                agg_split.mid_partitioning.clone(),
                env.worker_addrs.to_vec(),
                &env,
                false,
            );
            if mid_out.object_store.is_some() {
                env.stages.shuffle_used.store(true, Ordering::Release);
                env.stages.record_object_store_exchange(agg_split.mid_eid);
            }
            let ((_, mut mid_prof, mid_stats), _, mid_tables) = Self::dispatch_tcp(
                &agg_split.stage1_plan,
                &env,
                Some(mid_out.clone()),
                agg_split.stage1_inputs,
                None,
                None,
                &[],
                true,
                false,
            )?;
            let mid_dir = if mid_out.object_store.is_none()
                && !env.stages.is_object_store_exchange(agg_split.mid_eid)
            {
                Some(
                    crate::distributed::partition_store::ExchangeDirectory::from_tables(
                        agg_split.mid_eid,
                        mid_out.num_buckets.max(1),
                        mid_tables,
                    )?
                    .freeze(),
                )
            } else {
                None
            };
            let mut mid_completed = CompletedExchange::from_stage_result(
                &agg_split.mid_partitioning,
                &mid_out,
                &mid_stats,
                mid_dir,
            );
            if env.config.shuffle_mode == crate::ShuffleMode::Auto
                && (mid_out.object_store.is_some() || mid_completed.has_remote_overflow)
            {
                mid_prof.operator.push_str(" [auto object-store offload]");
            }
            Self::maybe_coalesce_object_store_exchange(
                agg_split.mid_eid,
                &agg_split.mid_partitioning,
                &mid_out,
                &mut mid_completed,
                &mut mid_prof,
                &env,
            )?;
            env.stages
                .record_exchange_profile(agg_split.mid_eid, mid_prof);
            env.stages
                .record_completed_exchange(agg_split.mid_eid, mid_completed);
            {
                let mut counters = env.stages.aqe.lock();
                counters.skew_splits += 1;
                counters.skew_hot_buckets += agg_split.hot_buckets;
            }
            agg_split_stage2 = agg_split.stage2_plan;
            active_plan = &agg_split_stage2;
        }
        let inputs = plan_stage_inputs(
            active_plan,
            keep_ring,
            single_reader || sink.is_some_and(|s| s.single_file),
            outgoing
                .as_ref()
                .is_some_and(|out| matches!(out.partitioning, Partitioning::Broadcast)),
            &env,
        )?;
        Self::dispatch_tcp(
            active_plan,
            &env,
            outgoing.as_deref().cloned(),
            inputs,
            None,
            sink,
            scan_blooms,
            drain_paged_root,
            false,
        )
    }

    fn run_sampled_range_global_sort(
        root_plan: &PhysicalPlan,
        spec: &super::stage_dag::ParallelGlobalSortSpec,
        env: &TcpExecEnv<'_>,
        scan_blooms: &[StageScanBloom],
        drain_paged_root: bool,
    ) -> Result<TcpStageResult, DistributedError> {
        let (total_rows, num_buckets, mut samples) = {
            let guard = env.stages.completed_exchanges.lock();
            let Some(ce) = guard.get(&spec.upstream_eid) else {
                return Err(DistributedError::internal(
                    "Missing upstream exchange for sampled parallel global sort",
                ));
            };
            (ce.total_rows, ce.num_buckets, ce.sort_samples.clone())
        };
        let workers = env.worker_addrs.len();
        let splitters = if env.output.is_none()
            && workers > 1
            && total_rows >= crate::distributed::range_sort::PARALLEL_SORT_MIN_ROWS
        {
            crate::distributed::range_sort::compute_range_splitters(
                &mut samples,
                &spec.sort_exprs,
                workers,
            )
        } else {
            Vec::new()
        };
        if splitters.is_empty() {
            // Small input, identical sort keys, single worker, or streaming callback:
            // gather all upstream buckets directly on worker 0 and run a single local sort.
            let mut single_inputs = StageInputPlan {
                reserved_stage: None,
                preallocated_attempts: None,
                active_workers: 1,
                per_worker_specs: vec![vec![IncomingExchangeSpec::assigned(
                    spec.upstream_eid,
                    num_buckets.max(1),
                    false,
                    (0..num_buckets.max(1)).collect(),
                )]],
            };
            super::aqe::attach_committed_runs(
                &mut single_inputs.per_worker_specs,
                &env.stages.completed_exchanges.lock(),
                env.worker_addrs,
            );
            return Self::dispatch_tcp(
                root_plan,
                env,
                None,
                single_inputs,
                None,
                None,
                scan_blooms,
                drain_paged_root,
                false,
            );
        }

        let num_parts = (splitters.len() + 1).min(workers);
        let range_eid = super::next_distributed_job_id();
        let range_part = Partitioning::RoundRobin(num_parts);
        let mut range_out = build_stage_outgoing_exchange(
            range_eid,
            range_part.clone(),
            env.worker_addrs[..num_parts].to_vec(),
            env,
            false,
        );
        range_out.num_buckets = num_parts as u16;
        range_out.bucket_owners = (0..num_parts as u16).collect();
        range_out.range_partition = Some(Box::new(
            crate::distributed::range_sort::RangePartitionSpec {
                exprs: spec.sort_exprs.clone(),
                splitters,
                num_partitions: num_parts as u16,
            },
        ));
        if range_out.object_store.is_some() {
            env.stages.shuffle_used.store(true, Ordering::Release);
            env.stages.record_object_store_exchange(range_eid);
        }
        let repart_plan = PhysicalPlan::ExchangeSource {
            exchange_id: spec.upstream_eid,
            schema: spec.upstream_schema.clone(),
            estimated_base_rows: None,
            has_filter_or_reduction: false,
        };
        let mut repart_inputs = {
            let guard = env.stages.completed_exchanges.lock();
            let mut plan =
                super::aqe::build_default_stage_inputs(&[spec.upstream_eid], workers, &guard);
            super::aqe::attach_committed_runs(&mut plan.per_worker_specs, &guard, env.worker_addrs);
            plan
        };
        for specs in &mut repart_inputs.per_worker_specs {
            env.roster.refresh_inputs(env, specs)?;
        }
        let ((_, mut repart_prof, repart_stats), _, repart_tables) = Self::dispatch_tcp(
            &repart_plan,
            env,
            Some(range_out.clone()),
            repart_inputs,
            None,
            None,
            &[],
            true,
            false,
        )?;
        let range_dir = if range_out.object_store.is_none()
            && !env.stages.is_object_store_exchange(range_eid)
        {
            Some(
                crate::distributed::partition_store::ExchangeDirectory::from_tables(
                    range_eid,
                    num_parts as u16,
                    repart_tables,
                )?
                .freeze(),
            )
        } else {
            None
        };
        let mut range_completed =
            CompletedExchange::from_stage_result(&range_part, &range_out, &repart_stats, range_dir);
        if env.config.shuffle_mode == crate::ShuffleMode::Auto
            && (range_out.object_store.is_some() || range_completed.has_remote_overflow)
        {
            repart_prof
                .operator
                .push_str(" [auto object-store offload]");
        }
        Self::maybe_coalesce_object_store_exchange(
            range_eid,
            &range_part,
            &range_out,
            &mut range_completed,
            &mut repart_prof,
            env,
        )?;
        repart_prof
            .operator
            .push_str(&format!(" [range-partitioned sort {num_parts}w]"));
        env.stages.record_exchange_profile(range_eid, repart_prof);
        env.stages
            .record_completed_exchange(range_eid, range_completed);

        let mut parallel_root = root_plan.clone();
        replace_exchange_source(&mut parallel_root, spec.upstream_eid, range_eid);
        let mut sort_inputs = StageInputPlan {
            reserved_stage: None,
            preallocated_attempts: None,
            active_workers: num_parts,
            per_worker_specs: (0..num_parts)
                .map(|w| {
                    vec![IncomingExchangeSpec::assigned(
                        range_eid,
                        num_parts as u16,
                        false,
                        vec![w as u16],
                    )]
                })
                .collect(),
        };
        super::aqe::attach_committed_runs(
            &mut sort_inputs.per_worker_specs,
            &env.stages.completed_exchanges.lock(),
            env.worker_addrs,
        );
        Self::dispatch_tcp(
            &parallel_root,
            env,
            None,
            sort_inputs,
            None,
            None,
            scan_blooms,
            drain_paged_root,
            true,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Stage dispatch carries plan, env, outgoing exchange, inputs, scans, sink, scan blooms, paging mode, and worker ordering"
    )]
    fn dispatch_tcp(
        stage_plan: &PhysicalPlan,
        env: &TcpExecEnv<'_>,
        mut outgoing: Option<OutgoingExchange>,
        input_plan: StageInputPlan,
        stage_scans: Option<Vec<EncodedStageScan>>,
        sink: Option<TcpSink<'_>>,
        scan_blooms: &[StageScanBloom],
        drain_paged_root: bool,
        ordered_workers: bool,
    ) -> Result<TcpStageResult, DistributedError> {
        let stage_scans = match stage_scans {
            Some(scans) => scans,
            None => encode_stage_scans_for_plan(stage_plan, env.stages.catalog)?,
        };
        // Every worker's request, and each request retained for replay, shares one plan and one
        // set of scan payloads.
        let shared_plan = Arc::new(stage_plan.clone());
        let _progress_stage = goose_vector::ScanByteBudget::current().enter_stage();
        let stage_id = input_plan
            .reserved_stage
            .as_ref()
            .map(|(id, _)| *id)
            .unwrap_or_else(|| env.stages.next_stage.fetch_add(1, Ordering::Relaxed));
        let active_workers = input_plan.active_workers;
        let mut split_policy = env.config.stage_split_policy(active_workers);
        if active_workers > 1 {
            split_policy.all_loopback = loopback_endpoints(&env.worker_addrs[..active_workers]);
            split_policy.worker_ring = env
                .roster
                .affinity_ring(&env.worker_addrs[..active_workers]);
        }
        split_policy.extended_scan_blooms = scan_blooms.to_vec();
        super::join_filter::cap_extended_scan_blooms(&mut split_policy.extended_scan_blooms);
        let stream_results =
            !ordered_workers && sink.is_none() && outgoing.is_none() && env.output.is_some();
        if outgoing.is_none() && sink.is_none() && !stream_results {
            split_policy.result_page_inline_threshold_bytes = if ordered_workers {
                // Keep all ordered range-sort workers on the uniform paged path so a smaller
                // later worker's inline batches can never overtake an earlier paged worker.
                Some(0)
            } else {
                env.config.result_page_inline_threshold_bytes
            };
        }
        let stage_work_lease = if active_workers > 1 && sink.is_none() {
            maybe_build_stage_work_lease(stage_plan, stage_id, active_workers, &split_policy, env)
        } else {
            None
        };

        let pool = env.stages.filter_state.lock().pool().cloned();
        let mut response_charge = MemoryReservation::new(pool, "Exchange filter responses");
        if let Some(out) = outgoing
            .as_mut()
            .filter(|out| !out.filter_keys.is_empty() || !out.composite_filter_keys.is_empty())
        {
            for (slot, words) in &mut out.filter_keys {
                if *words == 0 {
                    continue;
                }
                if let Some(eid) =
                    super::join_filter::key_source_exchange(stage_plan, *slot as usize)
                    && let Some(source) = env.stages.completed_exchanges.lock().get(&eid)
                {
                    let rows = Some(source.total_rows as f64);
                    *words = key_words(stage_plan, *slot, rows, env.stages.catalog);
                }
            }
            let total_words = |keys: &[(u32, u32)], comp: &[(Vec<u32>, u32)]| -> usize {
                keys.iter()
                    .map(|&(_, w)| w as usize)
                    .chain(comp.iter().map(|(_, w)| *w as usize))
                    .sum()
            };
            let shrink_largest = |keys: &mut [(u32, u32)], comp: &mut [(Vec<u32>, u32)]| -> bool {
                let best_single = keys
                    .iter()
                    .enumerate()
                    .filter(|(_, (_, w))| *w > 0)
                    .max_by_key(|(_, (_, w))| *w)
                    .map(|(i, (_, w))| (i, *w));
                let best_comp = comp
                    .iter()
                    .enumerate()
                    .filter(|(_, (_, w))| *w > 0)
                    .max_by_key(|(_, (_, w))| *w)
                    .map(|(i, (_, w))| (i, *w));
                match (best_single, best_comp) {
                    (Some((si, sw)), Some((ci, cw))) => {
                        if sw >= cw {
                            keys[si].1 /= 2;
                        } else {
                            comp[ci].1 /= 2;
                        }
                        true
                    }
                    (Some((si, _)), None) => {
                        keys[si].1 /= 2;
                        true
                    }
                    (None, Some((ci, _))) => {
                        comp[ci].1 /= 2;
                        true
                    }
                    (None, None) => false,
                }
            };
            while total_words(&out.filter_keys, &out.composite_filter_keys) > KeyRange::MAX_WORDS
                && shrink_largest(&mut out.filter_keys, &mut out.composite_filter_keys)
            {
            }
            // Filter summaries are allocated from the stage pool and returned
            // by RPC. Inbox credits bound queued data, not this allocation.
            let worker_budget = filter_summary_budget(env.config);
            // A large key is one Bloom shared by a worker's drivers. Each driver
            // keeps its own copy of a small exact ring.
            let drivers = env.config.num_drivers.max(1);
            let worker_bytes = |keys: &[(u32, u32)], comp: &[(Vec<u32>, u32)]| -> usize {
                keys.iter()
                    .map(|&(_, w)| w)
                    .chain(comp.iter().map(|(_, w)| *w))
                    .map(|w| {
                        let copies = if w as usize > DIRECT_BLOOM_MIN_WORDS {
                            1
                        } else {
                            drivers
                        };
                        (w as usize).saturating_mul(8).saturating_mul(copies)
                    })
                    .fold(0, usize::saturating_add)
            };
            while worker_bytes(&out.filter_keys, &out.composite_filter_keys) > worker_budget
                && shrink_largest(&mut out.filter_keys, &mut out.composite_filter_keys)
            {
            }
            // Each response can overlap its encoded frame. Merging two exact rings
            // may need a scratch ring to convert the observed keys to Bloom form.
            let copies = active_workers.saturating_mul(2).saturating_add(2);
            loop {
                let tw = total_words(&out.filter_keys, &out.composite_filter_keys);
                if tw == 0
                    || response_charge
                        .try_grow(tw.saturating_mul(8).saturating_mul(copies))
                        .is_ok()
                {
                    break;
                }
                if !shrink_largest(&mut out.filter_keys, &mut out.composite_filter_keys) {
                    break;
                }
            }
        }
        let stage_t0 = Instant::now();
        // Pipelined streams are consumed once. Stages with pipelined input cannot be
        // retried independently of their producers.
        let mut inputs = input_plan.per_worker_specs.iter().flatten();
        let materialized = sink.is_none()
            && outgoing.as_ref().is_none_or(|out| !out.stream_overlap)
            && (inputs.all(|spec| !spec.pipelined)
                // Keep the output of an interior live pair as immutable runs. Its
                // consumer cannot be re-executed separately against drained input.
                || (input_plan.reserved_stage.is_some() && outgoing.is_some()));
        let merged_keys = Mutex::new(
            outgoing
                .as_ref()
                .map(|out| {
                    out.filter_keys
                        .iter()
                        .map(|&(slot, _)| (slot, KeyRange::default()))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default(),
        );
        let merged_composites = Mutex::new(
            outgoing
                .as_ref()
                .map(|out| {
                    out.composite_filter_keys
                        .iter()
                        .map(|(slots, _)| (slots.clone(), KeyRange::default()))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default(),
        );
        // Only a stage that `run_fragment` could replay may run a fragment twice. Dynamically
        // leased scan units would differ between the copies, and a scan byte limit would be
        // charged for both.
        let race = (materialized
            && input_plan.reserved_stage.is_none()
            && env.credit_job.is_none()
            && stage_work_lease.as_ref().is_none_or(|l| l.is_static))
        .then(|| StageRace::new(env.config.speculation, active_workers))
        .flatten();
        let run = |wid: usize, addr: &str| {
            let _close = race.as_ref().map(|race| race.close_on_drop(wid));
            let wt0 = Instant::now();
            let mut out_opt = outgoing.clone();
            if let Some(out) = &mut out_opt {
                if let Some(pre) = input_plan
                    .preallocated_attempts
                    .as_ref()
                    .and_then(|ids| ids.get(wid))
                    .copied()
                {
                    out.attempt = Some(pre);
                } else if !materialized && out.attempt.is_none() {
                    let attempt = super::next_distributed_job_id();
                    if let Some(store) = env.shuffle_store {
                        store.register_attempt(goose_vector::ShuffleSegmentId {
                            job: env.job_id,
                            attempt,
                            fragment: wid as u32,
                        });
                    }
                    out.attempt = Some(attempt);
                }
                if out.object_store.is_some() {
                    out.local_target_idx = None;
                } else {
                    out.local_target_idx = out.target_addrs.iter().position(|a| a == addr);
                }
            }
            let mut incoming_exchanges: Vec<_> = input_plan
                .per_worker_specs
                .get(wid)
                .cloned()
                .unwrap_or_default();

            let pinned = input_plan
                .reserved_stage
                .as_ref()
                .map(|(_, instances)| instances[wid]);
            if !materialized && pinned.is_none() {
                env.roster.refresh_inputs(env, &mut incoming_exchanges)?;
            }
            let (incoming_shuffle, incoming_object_store_exchanges) =
                if let Some(spec) = env.shuffle_spec {
                    (Some(spec.clone()), Vec::new())
                } else if let Some(ref spec) = env.stages.auto_shuffle_spec {
                    let mut offloaded: Vec<u64> = incoming_exchanges
                        .iter()
                        .filter(|s| env.stages.is_object_store_exchange(s.exchange_id))
                        .map(|s| s.exchange_id)
                        .collect();
                    offloaded.sort_unstable();
                    offloaded.dedup();
                    let any_remote_overflow = incoming_exchanges
                        .iter()
                        .any(|s| env.stages.exchange_has_remote_overflow(s.exchange_id));
                    if offloaded.is_empty() && !any_remote_overflow {
                        (None, Vec::new())
                    } else if !offloaded.is_empty()
                        && incoming_exchanges
                            .iter()
                            .all(|s| env.stages.is_object_store_exchange(s.exchange_id))
                    {
                        (Some(spec.clone()), Vec::new())
                    } else {
                        (Some(spec.clone()), offloaded)
                    }
                } else {
                    (None, Vec::new())
                };
            let mut worker_split_policy = split_policy.clone();
            if let Some(lease) = &stage_work_lease {
                worker_split_policy.work_lease = Some(WorkLeaseSpec {
                    server_addr: lease.server_addr.clone(),
                    job_id: env.job_id,
                    stage_id,
                    unit_kind: lease.unit_kind,
                    initial_units: lease.initial_grants.get(wid).cloned().unwrap_or_default(),
                    total_units: lease.total_units,
                    is_static: lease.is_static,
                });
            }
            // These messages have the same stage envelope and distinct output
            // payloads. A write stage is always sent once to its assigned worker.
            macro_rules! request {
                ($kind:ident, $($name:ident : $value:expr),+) => { WireMessage::$kind {
                job_id: env.job_id,
                stage_id: if pinned.is_some() { stage_id | super::PREPARED_STAGE } else { stage_id },
                worker_id: wid,
                num_workers: active_workers,
                plan: Arc::clone(&shared_plan),
                stage_scans: stage_scans.clone(),
                $($name: $value),+,
                incoming_shuffle,
                incoming_object_store_exchanges,
                incoming_exchanges,
                split_policy: Some(worker_split_policy),
                deadline: env.config.query_deadline,
                tenant: goose_ir::TenantTag::current(),
                // Keep readers metered even when earlier stages leased the entire balance.
                max_scan_bytes: env.credit_job.and_then(|job| job.stage_limit),
                memory_limit_bytes: env.config.remote_stage_memory_limit_bytes.map(|n| n as u64),
                } };
            }
            let attempt_id = out_opt.as_ref().and_then(|out| out.attempt);
            let msg = if let Some(sink) = sink {
                request!(RunSinkStage,run_id:sink.run_id.to_owned(),sink_credentials:sink.credentials.to_vec())
            } else {
                request!(RunStage,outgoing:out_opt.map(Box::new),stream_results:stream_results,attempt:attempt_id,query_deadline:env.config.query_deadline)
            };

            let (actual, resp) = if materialized {
                let racing = race.as_ref().map(|race| (race, wid));
                env.roster
                    .run_fragment(env, stage_id, addr, msg, pinned, racing)?
            } else {
                (
                    addr.to_owned(),
                    env.roster.send_stage(env, addr, &msg, attempt_id, false)?,
                )
            };

            let (batches, mut stats, partition_table, outcome, profile, peak, effective_limit) =
                match resp {
                    WireMessage::StageResult {
                        batches_bytes,
                        profile,
                        peak_memory_bytes,
                        effective_memory_limit_bytes,
                        bucket_stats,
                        partition_table,
                        ..
                    } if sink.is_none() => {
                        let batches = if stream_results {
                            if !batches_bytes.is_empty() {
                                return Err(DistributedError::data_corruption(
                                    "Unexpected materialized rows after result stream",
                                ));
                            }
                            Vec::new()
                        } else if outgoing.is_none() && partition_table.is_some() {
                            Vec::new()
                        } else {
                            let decode_t0 = outgoing.is_none().then(Instant::now);
                            let decoded = decode_row_vector_chunk(&batches_bytes)
                                .map_err(|e| DistributedError::from_vector_value(&e))?;
                            if let Some(t0) = decode_t0 {
                                env.stages
                                    .result_collect_ns
                                    .fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
                            }
                            decoded
                        };
                        (
                            batches,
                            bucket_stats,
                            partition_table,
                            None,
                            profile,
                            peak_memory_bytes,
                            effective_memory_limit_bytes,
                        )
                    }
                    WireMessage::SinkStageResult {
                        outcomes_json,
                        effective_memory_limit_bytes,
                        profile,
                        peak_memory_bytes,
                        ..
                    } if sink.is_some() => (
                        Vec::new(),
                        Vec::new(),
                        None,
                        Some((wid, outcomes_json)),
                        profile,
                        peak_memory_bytes,
                        effective_memory_limit_bytes,
                    ),
                    other => {
                        return Err(DistributedError::transport(format!(
                            "Unexpected stage response: {other:?}"
                        )));
                    }
                };
            let mut worker_ranges = Vec::new();
            let mut worker_composites = Vec::new();
            for stat in &mut stats {
                if !stat.key_ranges.is_empty() {
                    worker_ranges.extend(std::mem::take(&mut stat.key_ranges));
                }
                if !stat.composite_key_blooms.is_empty() {
                    worker_composites.extend(std::mem::take(&mut stat.composite_key_blooms));
                }
            }
            if !worker_ranges.is_empty() {
                let mut merged = merged_keys.lock();
                for (slot, key) in worker_ranges {
                    if let Some((_, dst)) = merged.iter_mut().find(|(s, _)| *s == slot) {
                        dst.merge(key, None);
                    }
                }
            }
            if !worker_composites.is_empty() {
                let mut merged = merged_composites.lock();
                for (slots, key) in worker_composites {
                    if let Some((_, dst)) = merged.iter_mut().find(|(s, _)| *s == slots) {
                        dst.merge(key, None);
                    }
                }
            }
            if let Some(ref table) = partition_table
                && !table.remote_extents.is_empty()
            {
                env.stages.shuffle_used.store(true, Ordering::Release);
                if let Some(store) = env.shuffle_store {
                    for ext in &table.remote_extents {
                        store.register_attempt(goose_vector::ShuffleSegmentId {
                            job: env.job_id,
                            attempt: ext.segment_attempt,
                            fragment: ext.segment_fragment,
                        });
                    }
                }
            }
            let pull_table = partition_table.map(|t| (actual.clone(), t));
            let wall_ms = wt0.elapsed().as_secs_f64() * 1000.;
            let mut sample = worker_stage_sample(actual.clone(), wall_ms, &profile, peak);
            sample.remote_memory = Some(crate::metrics::RemoteStageMemory {
                dispatched_bytes: env.config.remote_stage_memory_limit_bytes.map(|n| n as u64),
                effective_bytes: effective_limit,
            });
            if let Some(race) = &race {
                env.roster.host_backups(env, stage_id, race, wid, &actual);
            }
            Ok((batches, stats, pull_table, outcome, profile, sample))
        };
        let responses = env.run_tasks(
            env.worker_addrs.iter().take(active_workers).enumerate(),
            |(wid, addr)| run(wid, addr),
        )?;
        drop(stage_work_lease);

        let collect_t0 = outgoing.is_none().then(Instant::now);
        let mut all_batches = BoundedBatchCollector::new(env.stages.coordinator_pool.clone());
        let mut profiles = WorkerProfiles::default();
        let mut all_bucket_stats = Vec::new();
        let mut pull_tables = Vec::new();
        let summary = merged_keys.into_inner();
        let composite_summary = merged_composites.into_inner();
        let mut outcomes = Vec::new();
        for (bs, bstats, ptable, outcome, p, sample) in responses {
            outcomes.extend(outcome);
            all_bucket_stats.extend(bstats);
            profiles.merge(p, sample);
            if outgoing.is_none() && sink.is_none() && drain_paged_root && ordered_workers {
                let mut emit_ordered = |batches: Vec<RowVector>| -> Result<(), DistributedError> {
                    if let Some(output) = env.output {
                        for batch in batches {
                            if batch.active_rows() == 0 {
                                continue;
                            }
                            env.output_started.store(true, Ordering::Release);
                            output(batch).map_err(|e| DistributedError::from_exec_value(&e))?;
                        }
                        Ok(())
                    } else {
                        all_batches
                            .extend(batches)
                            .map_err(|e| DistributedError::from_exec_value(&e))
                    }
                };
                emit_ordered(bs)?;
                if let Some(table) = ptable {
                    let dir = ExchangeDirectory::from_tables(0, 1, vec![table])?;
                    let pool = env.stages.coordinator_pool.clone();
                    let pull_cfg = PullShuffleConfig::for_pool(&pool, 2, false);
                    let pager = ResultPartitionPager::open_ordered(
                        env.job_id,
                        &dir,
                        pool.clone(),
                        DataLaneShuffleFetcher::new(env.auth.cloned(), Some(pool)),
                        None,
                        env.stages.cancelled.clone(),
                        pull_cfg,
                    );
                    let page_rows = env.config.batch_size.max(4_096);
                    loop {
                        let page = pager
                            .next_page(page_rows)
                            .map_err(|e| DistributedError::from_exec_value(&e))?;
                        if page.is_empty() {
                            break;
                        }
                        emit_ordered(page)?;
                    }
                }
            } else {
                pull_tables.extend(ptable);
                all_batches
                    .extend(bs)
                    .map_err(|e| DistributedError::from_exec_value(&e))?;
            }
        }
        if outgoing.is_none() && sink.is_none() && drain_paged_root && !pull_tables.is_empty() {
            let dir = ExchangeDirectory::from_tables(0, 1, std::mem::take(&mut pull_tables))?;
            let pool = env.stages.coordinator_pool.clone();
            let pull_cfg = PullShuffleConfig::for_pool(&pool, 2, false);
            let pager = if ordered_workers {
                ResultPartitionPager::open_ordered(
                    env.job_id,
                    &dir,
                    pool.clone(),
                    DataLaneShuffleFetcher::new(env.auth.cloned(), Some(pool)),
                    None,
                    env.stages.cancelled.clone(),
                    pull_cfg,
                )
            } else {
                ResultPartitionPager::open(
                    env.job_id,
                    &dir,
                    pool.clone(),
                    DataLaneShuffleFetcher::new(env.auth.cloned(), Some(pool)),
                    None,
                    env.stages.cancelled.clone(),
                    pull_cfg,
                )
            };
            let page_rows = env.config.batch_size.max(4_096);
            loop {
                let page = pager
                    .next_page(page_rows)
                    .map_err(|e| DistributedError::from_exec_value(&e))?;
                if page.is_empty() {
                    break;
                }
                all_batches
                    .extend(page)
                    .map_err(|e| DistributedError::from_exec_value(&e))?;
            }
        }
        if let Some(t0) = collect_t0 {
            env.stages
                .result_collect_ns
                .fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }
        if outgoing.is_none() {
            env.stages
                .final_stage_ns
                .store(stage_t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }
        if let Some(first) = all_bucket_stats.first_mut().filter(|_| {
            outgoing.as_ref().is_some_and(|out| {
                !out.filter_keys.is_empty() || !out.composite_filter_keys.is_empty()
            })
        }) {
            let bytes: usize = summary
                .iter()
                .map(|(_, k)| k.words.capacity() * 8)
                .chain(
                    composite_summary
                        .iter()
                        .map(|(_, k)| k.words.capacity() * 8),
                )
                .sum();
            let mut state = env.stages.filter_state.lock();
            state
                .take_charge(&mut response_charge, bytes)
                .map_err(|e| DistributedError::from_exec_value(&e))?;
            first.key_ranges = summary;
            first.composite_key_blooms = composite_summary;
        }
        Ok((
            (
                all_batches.into_batches(),
                profiles.finish(env.stages, stage_id, stage_t0)?,
                all_bucket_stats,
            ),
            outcomes,
            pull_tables,
        ))
    }

    fn exec_tcp_sink_stage(
        plan: &PhysicalPlan,
        env: &TcpExecEnv<'_>,
        sink_runtime: &Arc<dyn SinkRuntime>,
    ) -> Result<QueryRows, DistributedError> {
        let plan = constrain_custom_sink_stage(plan, sink_runtime.as_ref(), env.worker_addrs.len());
        let super::stage_dag::ResolvedRoot {
            plan: stage_plan,
            pipeline,
            scan_blooms,
            ..
        } = super::stage_dag::StageDag::resolve_tcp(&plan, env, Self::can_overlap_pipeline(env))?;
        run_staged_sink(&stage_plan, sink_runtime, env.stages, |spec, run_id| {
            let credentials = sink_runtime
                .sink_credentials_wire(spec)
                .map_err(|error| DistributedError::from_io_value(&error))?;
            let ((_, profile, _), outcomes, _) = Self::run_tcp_fragment(
                &stage_plan,
                pipeline,
                env,
                None,
                Some(TcpSink {
                    run_id,
                    credentials: &credentials,
                    single_file: sink_runtime.is_single_file_target(spec),
                }),
                &scan_blooms,
            )?;
            Ok((profile, StagedOutcomes::Remote(outcomes)))
        })
    }
}

struct ActiveStageWorkLease {
    _guard: WorkLeaseGuard,
    server_addr: String,
    unit_kind: WorkLeaseUnitKind,
    total_units: u32,
    initial_grants: Vec<Vec<u32>>,
    is_static: bool,
}

#[stacksafe::stacksafe]
fn replace_exchange_source(node: &mut PhysicalPlan, from_eid: u64, to_eid: u64) {
    match node {
        PhysicalPlan::ExchangeSource { exchange_id, .. } if *exchange_id == from_eid => {
            *exchange_id = to_eid;
        }
        other => other.for_each_child_mut(|c| replace_exchange_source(c, from_eid, to_eid)),
    }
}

fn maybe_build_stage_work_lease(
    stage_plan: &PhysicalPlan,
    stage_id: u64,
    active_workers: usize,
    split_policy: &crate::distributed::dispatch::StageSplitPolicy,
    env: &TcpExecEnv<'_>,
) -> Option<ActiveStageWorkLease> {
    let server = env.lease_server?;
    let threshold = env.config.dynamic_work_lease_threshold;
    if active_workers <= 1 || threshold == usize::MAX {
        return None;
    }
    let mut scan_count = 0usize;
    let mut single_scan: Option<&goose_ir::TableScanSpec> = None;
    let mut disallowed = false;
    stage_plan.visit(&mut |node| match node {
        PhysicalPlan::Scan { spec } => {
            scan_count += 1;
            single_scan = Some(spec);
        }
        PhysicalPlan::OrderedProducer { .. } | PhysicalPlan::TopN { .. } => {
            disallowed = true;
        }
        _ => {}
    });
    if disallowed || scan_count != 1 {
        return None;
    }
    let spec = single_scan?;
    if spec.limit.is_some() {
        return None;
    }
    let ts = env.stages.catalog.get(&spec.table_name)?;
    let visible = (ts.schema().len() != spec.schema.len())
        .then(|| (0..spec.schema.len()).collect::<Vec<_>>());
    let shared_projection = spec.projection.as_deref().or(visible.as_deref());

    let mut shared_filters: Vec<goose_vector::RuntimeFilter> = spec
        .key_sets
        .iter()
        .filter_map(|set| {
            crate::engine::pipeline::source::runtime_filter_from_scan_key_set(
                spec.schema.field(set.slot),
                set,
            )
            .map(|rf| rf.with_producer_join_id(0).advisory())
        })
        .collect();
    for bloom in &split_policy.extended_scan_blooms {
        if bloom.table_name == spec.table_name
            && bloom.col_slots.len() == 1
            && let Some(field) = spec.schema.fields.get(bloom.col_slots[0] as usize)
            && let Some(rf) =
                crate::engine::pipeline::source::utf8_runtime_filter_from_scan_bloom(field, bloom)
        {
            shared_filters.push(rf.with_producer_join_id(0).advisory());
        }
    }
    let morsel_size = ExecutionConfig::morsel_size_for_policy(
        split_policy,
        &spec.schema,
        shared_projection,
        !spec.filters.is_empty() || !shared_filters.is_empty(),
    );
    let target_drivers = split_policy.target_drivers.max(1);
    let ring = split_policy.worker_ring.as_ref();
    let shared_cache = split_policy.all_loopback && ts.host_page_cache();
    let lease_cfg = LeaseConfig {
        static_threshold: threshold,
        ..LeaseConfig::default()
    };

    // Mode A: zero-footer-IO file/stripe dynamic work leasing when `plan_worker_files` lists
    // more than `threshold` files/stripes.
    let mut mode_a_listed = false;
    let mut mode_a_stripe_level = false;
    let mut listed_files: Vec<(u64, u128)> = Vec::new();
    let _ = ts.plan_worker_files(
        goose_vector::ScanPlanRequest::new(shared_projection, &spec.filters, morsel_size)
            .with_runtime_filters(&shared_filters)
            .with_drivers(target_drivers),
        shared_filters.len(),
        &mut |files| {
            mode_a_listed = true;
            mode_a_stripe_level =
                !files.is_empty() && files.iter().all(|(name, _)| name.contains("#stripe="));
            listed_files.clear();
            listed_files.extend(files.iter().map(|&(name, bytes)| {
                (
                    crate::engine::affinity::path_hash(name),
                    u128::from(bytes.max(1)),
                )
            }));
            None
        },
    );
    if mode_a_listed && mode_a_stripe_level && listed_files.len() <= threshold {
        // When Mode A already enumerated fine-grained stripes, conservatively bound the worst-case
        // morsel count Mode B could produce even if Bloom pruning reduces surviving stripes below
        // `target_morsels = 2 * target_drivers` and triggers sub-stripe page splitting. Skip Mode B
        // only when that worst-case bound cannot exceed `threshold`, while keeping local multi-file
        // Parquet/Iceberg scans on Mode B so multi-row-group files can still lease row groups.
        let listed = listed_files.len();
        let target_morsels = target_drivers.saturating_mul(2);
        let max_stripe_morsels = listed.max(
            listed
                .min(target_morsels.saturating_sub(1))
                .saturating_add(target_morsels),
        );
        if max_stripe_morsels <= threshold {
            return None;
        }
    }
    if listed_files.len() > threshold
        && let Ok(total_units) = u32::try_from(listed_files.len())
    {
        let units: Vec<(usize, u32)> = if ring.len() == active_workers {
            let mut ranked: Vec<(u64, u128)> = listed_files.clone();
            crate::engine::affinity::assign(&mut ranked, ring, shared_cache);
            ranked.sort_unstable_by_key(|&(k, _)| k);
            listed_files
                .iter()
                .enumerate()
                .map(|(idx, &(key, _))| {
                    let owner = ranked
                        .binary_search_by_key(&key, |&(k, _)| k)
                        .map_or(idx % active_workers, |pos| ranked[pos].1 as usize);
                    (owner % active_workers, idx as u32)
                })
                .collect()
        } else {
            (0..listed_files.len())
                .map(|idx| (idx % active_workers, idx as u32))
                .collect()
        };
        let queue = WorkLeaseQueue::new(units, active_workers, lease_cfg);
        if !queue.should_assign_statically() {
            let (initial_grants, is_static) = queue.take_initial_assignments();
            let guard = server.registry().register(env.job_id, stage_id, queue);
            return Some(ActiveStageWorkLease {
                _guard: guard,
                server_addr: server.addr().to_owned(),
                unit_kind: WorkLeaseUnitKind::Files,
                total_units,
                initial_grants,
                is_static,
            });
        }
    }

    // Mode B: morsel-level dynamic work leasing for in-memory or local-disk tables without
    // triggering remote object-store footer reads on the coordinator.
    let can_plan_morsels_locally =
        ts.as_any().is::<goose_vector::MemoryTableSource>() || ts.host_page_cache();
    if !can_plan_morsels_locally {
        return None;
    }
    let Ok((morsels, _)) = ts.plan_morsels(
        goose_vector::ScanPlanRequest::new(shared_projection, &spec.filters, morsel_size)
            .with_runtime_filters(&shared_filters)
            .with_drivers(target_drivers),
    ) else {
        return None;
    };
    if morsels.len() <= threshold {
        return None;
    }
    let total_units = u32::try_from(morsels.len()).ok()?;
    let units: Vec<(usize, u32)> = if ring.len() == active_workers && ts.prefers_cache_affinity() {
        let mut ranges: Vec<(u64, u128)> = morsels
            .iter()
            .enumerate()
            .map(|(idx, m)| {
                let key = crate::engine::affinity::key(m, false).unwrap_or(idx as u64);
                let bytes = m
                    .planned_scan_bytes()
                    .unwrap_or_else(|| m.estimated_rows().max(1) as u64);
                (key, u128::from(bytes.max(1)))
            })
            .collect();
        let original_keys: Vec<u64> = ranges.iter().map(|&(k, _)| k).collect();
        ranges.sort_unstable_by_key(|&(k, _)| k);
        ranges.dedup_by(|next, first| {
            if next.0 != first.0 {
                return false;
            }
            first.1 += next.1;
            true
        });
        crate::engine::affinity::assign(&mut ranges, ring, shared_cache);
        ranges.sort_unstable_by_key(|&(k, _)| k);
        original_keys
            .into_iter()
            .enumerate()
            .map(|(idx, key)| {
                let owner = ranges
                    .binary_search_by_key(&key, |&(k, _)| k)
                    .map_or(idx % active_workers, |pos| ranges[pos].1 as usize);
                (owner % active_workers, idx as u32)
            })
            .collect()
    } else {
        (0..morsels.len())
            .map(|idx| (idx % active_workers, idx as u32))
            .collect()
    };
    let queue = WorkLeaseQueue::new(units, active_workers, lease_cfg);
    if queue.should_assign_statically() {
        return None;
    }
    let (initial_grants, is_static) = queue.take_initial_assignments();
    let guard = server.registry().register(env.job_id, stage_id, queue);
    Some(ActiveStageWorkLease {
        _guard: guard,
        server_addr: server.addr().to_owned(),
        unit_kind: WorkLeaseUnitKind::Morsels,
        total_units,
        initial_grants,
        is_static,
    })
}
