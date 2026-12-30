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

//! Worker stage execution, paged root spilling, and streaming shuffle producers.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_vector::MemoryTableSource;
use goose_vector::STAGE_SOURCE_KIND_IO;
use goose_vector::STAGE_SOURCE_KIND_MEMORY;
use goose_vector::ShuffleStore;
use goose_vector::SinkRuntime;
use goose_vector::TableSource;
use goose_vector::WorkerStorageProvider;
use parking_lot::Mutex;

use crate::config::ExecutionConfig;
use crate::config::ExecutionMode;
use crate::distributed::DistributedError;
use crate::distributed::cluster::exchange_stream::StageStreamParams;
use crate::distributed::cluster::exchange_stream::build_stage_exchange_stream_override;
use crate::distributed::cluster::exchange_stream::virtual_bucket_assignments;
use crate::distributed::cluster::open_worker_shuffle_store;
use crate::distributed::cluster::open_worker_spill_runtime;
use crate::distributed::cluster::worker::WorkerState;
use crate::distributed::cluster::worker::dispatch::retain_completion;
use crate::distributed::cluster::worker::join_working_set;
use crate::distributed::cluster::worker::replay_spill_target;
use crate::distributed::cluster::worker::shuffle_overlap;
use crate::distributed::partition_store::CompactPartitionTable;
use crate::distributed::partition_store::ShufflePartitionStore;
use crate::distributed::protocol::BucketStat;
use crate::distributed::protocol::EncodedStageScan;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::ObjectStoreShuffleSpec;
use crate::distributed::protocol::OutgoingExchange;
use crate::distributed::protocol::WireMessage;
use crate::distributed::result_stream::ResultChannel;
use crate::distributed::shuffle::ShuffleTransport;
use crate::distributed::shuffle::with_streaming_shuffle_with_transport;
use crate::engine::ExchangeStreamOverride;
use crate::engine::ExecutionContext;
use crate::engine::execute_physical_plan;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::planner::PhysicalPlan;

struct WorkerRemoteStagingCleanup {
    runtime: Arc<dyn SinkRuntime>,
    target_path: String,
    staging_dir: std::path::PathBuf,
    worker_id: usize,
}

impl Drop for WorkerRemoteStagingCleanup {
    fn drop(&mut self) {
        self.runtime.cleanup_worker_remote_staging(
            &self.target_path,
            &self.staging_dir,
            self.worker_id,
        );
    }
}

fn decode_stage_scans_for_worker(
    stage_scans: &[EncodedStageScan],
    storage: Option<&Arc<dyn WorkerStorageProvider>>,
    replay_off_owner: bool,
) -> Result<HashMap<String, Arc<dyn TableSource>>, DistributedError> {
    let mut stage_catalog = HashMap::with_capacity(stage_scans.len());
    for scan in stage_scans {
        let source: Arc<dyn TableSource> = match scan.kind_tag {
            STAGE_SOURCE_KIND_MEMORY => Arc::new(
                MemoryTableSource::decode_stage_source(
                    &scan.table_name,
                    scan.schema.clone(),
                    &scan.payload,
                )
                .map_err(|e| DistributedError::from_io_exn(&e))?,
            ),
            STAGE_SOURCE_KIND_IO => {
                let provider = storage.ok_or_else(|| {
                    DistributedError::internal("Worker has no WorkerStorageProvider configured")
                })?;
                provider
                    .decode_stage_source(
                        &scan.table_name,
                        &scan.schema,
                        &scan.payload,
                        scan.credentials.clone(),
                        replay_off_owner,
                    )
                    .map_err(|e| DistributedError::from_io_exn(&e))?
            }
            tag => {
                return Err(DistributedError::data_corruption(format!(
                    "Unknown stage scan kind tag {tag}"
                )));
            }
        };
        stage_catalog.insert(scan.table_name.clone(), source);
    }
    Ok(stage_catalog)
}

struct PreparedWorkerStageEnv {
    replay_spill_bytes: u64,
    shuffle_writer_store: Option<Arc<dyn ShuffleStore>>,
    overflow_shuffle_store: Option<Arc<dyn ShuffleStore>>,
    cancelled: Arc<AtomicBool>,
    stream_override: ExchangeStreamOverride,
    pool: Arc<MemoryPool>,
    operator_pool: Arc<MemoryPool>,
    stage_catalog: HashMap<String, Arc<dyn TableSource>>,
    local_cfg: ExecutionConfig,
    stage_spill: Option<Arc<dyn goose_vector::SpillRuntime>>,
    virtual_bucket_assignments: Arc<HashMap<u64, (usize, Vec<u16>)>>,
}

struct WorkerStageEnvParams<'a> {
    tenant: goose_ir::TenantTag,
    job_id: u64,
    cancelled: Arc<AtomicBool>,
    worker_id: usize,
    num_workers: usize,
    plan: &'a mut PhysicalPlan,
    stage_scans: &'a [EncodedStageScan],
    incoming_shuffle: Option<&'a ObjectStoreShuffleSpec>,
    incoming_object_store_exchanges: &'a [u64],
    incoming_exchanges: &'a [IncomingExchangeSpec],
    stage_memory_limit_bytes: Option<u64>,
    outgoing: Option<&'a OutgoingExchange>,
    sink_stage: bool,
    replay_off_owner: bool,
    stage_ttff_ns: Option<Arc<std::sync::atomic::AtomicU64>>,
}

fn prepare_worker_stage_env(
    state: &WorkerState,
    params: WorkerStageEnvParams<'_>,
) -> Result<PreparedWorkerStageEnv, DistributedError> {
    let cancelled = params.cancelled;
    if params.num_workers == 0 || params.worker_id >= params.num_workers {
        return Err(DistributedError::internal(
            "Worker index is outside the stage worker count",
        ));
    }
    validate_worker_stage_sinks(params.plan, params.sink_stage)?;
    let stage_catalog = decode_stage_scans_for_worker(
        params.stage_scans,
        state.storage.as_ref(),
        params.replay_off_owner,
    )?;
    // Build direction is derived locally from decoded scan metadata and never
    // changes the versioned stage payload. Each stage binds it once before its drivers start.
    crate::planner::build_side::prepare(params.plan, &stage_catalog);
    let mut local_cfg = state
        .config
        .clone()
        .with_execution_mode(ExecutionMode::Local)
        .with_tenant(params.tenant);
    local_cfg.scan_byte_budget = goose_vector::ScanByteBudget::current();
    local_cfg.query_deadline = goose_vector::QueryDeadline::current();
    let pool = state.job_stage_pool(params.job_id, params.stage_memory_limit_bytes);
    // Both incoming exchange decoders and outgoing shuffle encoders need space
    // in the stage pool when a stateful operator fills its budget and spills.
    let mut needs_exchange = false;
    params
        .plan
        .visit(&mut |p| needs_exchange |= matches!(p, PhysicalPlan::ExchangeSource { .. }));
    let mut shuffle_writer_store = params
        .outgoing
        .and_then(|out| out.object_store.as_ref())
        .map(|spec| open_worker_shuffle_store(state.storage.as_ref(), spec, cancelled.clone()))
        .transpose()?;
    let mut overflow_shuffle_store = params
        .outgoing
        .filter(|out| out.object_store.is_none())
        .and_then(|out| out.overflow_object_store.as_ref())
        .map(|spec| open_worker_shuffle_store(state.storage.as_ref(), spec, cancelled.clone()))
        .transpose()?;
    if let (Some(store), Some(out), Some(recorder)) = (
        &shuffle_writer_store,
        params.outgoing,
        state.inbox.shuffle_profile(params.job_id),
    ) {
        let peer = recorder.peer(crate::metrics::shuffle::ShuffleEdge {
            exchange: out.exchange_id,
            sender: Some(params.worker_id as u32),
            receiver: None,
        });
        shuffle_writer_store = Some(crate::metrics::shuffle::observe_store(store, Some(peer)));
    }
    if let (Some(store), Some(out), Some(recorder)) = (
        &overflow_shuffle_store,
        params.outgoing,
        state.inbox.shuffle_profile(params.job_id),
    ) {
        let peer = recorder.peer(crate::metrics::shuffle::ShuffleEdge {
            exchange: out.exchange_id,
            sender: Some(params.worker_id as u32),
            receiver: None,
        });
        overflow_shuffle_store = Some(crate::metrics::shuffle::observe_store(store, Some(peer)));
    }
    let limit = pool.limit_bytes();
    let mut headroom = 0;
    if limit != usize::MAX {
        if needs_exchange {
            headroom = crate::distributed::shuffle::decode_headroom(limit, local_cfg.num_drivers);
            if params.incoming_shuffle.is_some() {
                headroom += crate::distributed::packed::directory_budget(limit);
            }
        }
        if let Some(store) = &shuffle_writer_store {
            headroom += crate::distributed::shuffle::encode_headroom(limit, local_cfg.num_drivers);
            headroom = headroom.saturating_add(crate::distributed::packed::writer_workspace(
                store.segment_block_bytes(),
            ));
            // Tiny exchanges can still finish with only a fraction of a full part.
            headroom = headroom.min(limit - limit / 4);
        } else if !needs_exchange && params.outgoing.is_some() {
            headroom = crate::distributed::shuffle::encode_headroom(limit, local_cfg.num_drivers);
        }
    }
    // Only shuffle bytes that compete with this stage for the same capacity
    // reduce its operator budget. The parent still charges every sibling.
    let stage_spill = open_worker_spill_runtime(state.storage.as_ref())?;
    let mut replay_spill_bytes = 0;
    let root = state.memory.limit_bytes();
    let reserved = state.partition_store.reserved_bytes();
    let mut retained_hot = shuffle_overlap(root, limit, headroom, reserved);
    let has_direct_inputs = params.incoming_shuffle.is_none()
        || (!params.incoming_object_store_exchanges.is_empty()
            && params.incoming_exchanges.iter().any(|s| {
                !params
                    .incoming_object_store_exchanges
                    .contains(&s.exchange_id)
            }));
    if retained_hot > 0
        && needs_exchange
        && has_direct_inputs
        && let Some(spill) = stage_spill.as_deref()
    {
        let required = join_working_set(params.plan, params.incoming_exchanges);
        let capacity = limit.saturating_sub(headroom);
        let target = replay_spill_target(root, limit, reserved, capacity, required);
        if required > capacity.saturating_sub(retained_hot) && target > 0 {
            replay_spill_bytes =
                state
                    .partition_store
                    .evict_hot(params.job_id, target, spill, &cancelled)?;
            retained_hot = shuffle_overlap(
                state.memory.limit_bytes(),
                limit,
                headroom,
                state.partition_store.reserved_bytes(),
            );
        }
    }
    let operator_pool = if headroom > 0 || retained_hot > 0 {
        pool.child(limit.saturating_sub(headroom).saturating_sub(retained_hot))
    } else {
        pool.clone()
    };
    local_cfg.memory_limit_bytes = operator_pool
        .is_bounded()
        .then_some(operator_pool.limit_bytes());
    let stream_override = build_stage_exchange_stream_override(StageStreamParams {
        tenant: local_cfg.tenant.clone(),
        worker_id: params.worker_id as u32,
        local_addr: state.local_addr.clone(),
        pool: pool.clone(),
        storage: state.storage.as_ref(),
        inbox: &state.inbox,
        job_id: params.job_id,
        auth: state.auth.clone(),
        partition_store: Arc::clone(&state.partition_store),
        needs_exchange,
        cancelled: &cancelled,
        incoming_shuffle: params.incoming_shuffle,
        incoming_object_store_exchanges: params.incoming_object_store_exchanges,
        incoming_exchanges: params.incoming_exchanges,
        stage_ttff_ns: params.stage_ttff_ns,
    })?;

    state
        .inbox
        .register_stage_resources(params.job_id, &pool, stage_spill.as_ref());
    let virtual_bucket_assignments =
        Arc::new(virtual_bucket_assignments(params.incoming_exchanges));
    Ok(PreparedWorkerStageEnv {
        replay_spill_bytes,
        shuffle_writer_store,
        overflow_shuffle_store,
        cancelled,
        stream_override,
        pool,
        operator_pool,
        stage_catalog,
        local_cfg,
        stage_spill,
        virtual_bucket_assignments,
    })
}

pub(crate) fn execute_worker_stage(
    state: &WorkerState,
    mut message: WireMessage,
    socket: Option<ResultChannel>,
    cancelled: Arc<AtomicBool>,
    reply_charge: &mut Option<MemoryReservation>,
) -> Result<WireMessage, DistributedError> {
    let task_clock = message
        .stage_identity()
        .and_then(|(job, _)| state.inbox.shuffle_profile(job))
        .map(|_| {
            goose_ir::task_path::Attempt::begin(|| {
                static ORIGIN: std::sync::OnceLock<fastant::Instant> = std::sync::OnceLock::new();
                ORIGIN
                    .get_or_init(fastant::Instant::now)
                    .elapsed()
                    .as_nanos() as u64
            })
        });
    let stage_ttff_ns = task_clock
        .is_some()
        .then(|| Arc::new(std::sync::atomic::AtomicU64::new(0)));
    let setup_wait = goose_ir::task_path::wait(goose_ir::task_path::Wait::StageSetup);
    // Extract only the output-specific fields before destructuring the common stage envelope.
    let stream_results = matches!(
        &message,
        WireMessage::RunStage {
            stream_results: true,
            ..
        }
    );
    if stream_results && socket.is_none() {
        return Err(DistributedError::transport(
            "Missing root result connection",
        ));
    }
    let (outgoing, attempt) = match &mut message {
        WireMessage::RunStage {
            outgoing, attempt, ..
        } => (outgoing.take(), *attempt),
        _ => (None, None),
    };
    if outgoing
        .as_ref()
        .is_some_and(|out| out.target_addrs.is_empty())
    {
        return Err(DistributedError::internal(
            "Outgoing exchange has no destination workers",
        ));
    }
    let sink = if let WireMessage::RunSinkStage {
        run_id,
        sink_credentials,
        ..
    } = &mut message
    {
        let storage = state.storage.as_ref().ok_or_else(|| {
            DistributedError::internal("Worker has no WorkerStorageProvider configured")
        })?;
        storage
            .validate_run_id(run_id)
            .map_err(|e| DistributedError::from_io_exn(&e))?;
        Some((
            storage,
            std::mem::take(run_id),
            std::mem::take(sink_credentials),
        ))
    } else {
        None
    };
    let (WireMessage::RunStage {
        job_id,
        worker_id,
        num_workers,
        plan,
        stage_scans,
        incoming_shuffle,
        incoming_object_store_exchanges,
        incoming_exchanges,
        split_policy,
        memory_limit_bytes,
        tenant,
        ..
    }
    | WireMessage::RunSinkStage {
        job_id,
        worker_id,
        num_workers,
        plan,
        stage_scans,
        incoming_shuffle,
        incoming_object_store_exchanges,
        incoming_exchanges,
        split_policy,
        memory_limit_bytes,
        tenant,
        ..
    }) = message
    else {
        unreachable!()
    };
    let mut plan = Arc::unwrap_or_clone(plan);
    let env = prepare_worker_stage_env(
        state,
        WorkerStageEnvParams {
            tenant,
            job_id,
            cancelled: Arc::clone(&cancelled),
            worker_id,
            num_workers,
            plan: &mut plan,
            stage_scans: &stage_scans,
            incoming_shuffle: incoming_shuffle.as_ref(),
            incoming_object_store_exchanges: &incoming_object_store_exchanges,
            incoming_exchanges: &incoming_exchanges,
            stage_memory_limit_bytes: memory_limit_bytes,
            outgoing: outgoing.as_deref(),
            sink_stage: sink.is_some(),
            replay_off_owner: split_policy.as_ref().is_some_and(|p| p.replay_off_owner),
            stage_ttff_ns: stage_ttff_ns.clone(),
        },
    )?;
    let mut ctx = ExecutionContext::local(&env.local_cfg, &env.stage_catalog);
    ctx.cancel = Some(crate::engine::CancelFlag::Shared(env.cancelled.clone()));
    ctx.sink_runtime = state
        .storage
        .as_ref()
        .map(|s| s.clone() as Arc<dyn SinkRuntime>);
    ctx.memory_pool = Some(env.operator_pool.clone());
    ctx.spill_runtime = env.stage_spill.clone();
    ctx.worker_shard = Some((worker_id, num_workers));
    ctx.virtual_bucket_assignments = env.virtual_bucket_assignments.clone();
    ctx.exchange_membership_facts = Arc::new(
        incoming_exchanges
            .iter()
            .filter_map(|s| s.membership_facts.map(|f| (s.exchange_id, f)))
            .collect(),
    );
    if let [a, b] = incoming_exchanges.as_slice()
        && !a.is_broadcast
        && !b.is_broadcast
        && a.total_buckets == b.total_buckets
        && a.total_buckets > 0
        && a.assigned_buckets == b.assigned_buckets
        && a.skew_slices.is_empty()
        && b.skew_slices.is_empty()
        && !a.producer_addrs.is_empty()
        && !b.producer_addrs.is_empty()
    {
        ctx.paired_exchanges = Some([a.exchange_id, b.exchange_id]);
    }
    ctx.stage_split_policy = split_policy;
    ctx.work_lease_opener = Some(Arc::new(
        crate::distributed::work_lease::ControlLaneWorkLeaseOpener,
    ));
    ctx.stage_can_subdivide_scan_ranges = true;
    plan.visit(&mut |node| {
        if matches!(node, PhysicalPlan::HashJoin { .. }) {
            // One shard may spill or decline its local runtime filter while a
            // peer prunes and reslices the same storage group.
            ctx.stage_can_subdivide_scan_ranges = false;
        }
    });
    ctx.exchange_stream_override = Some(env.stream_override.clone());
    let cleanup = if let Some((storage, run_id, creds)) = sink {
        let runtime = storage
            .sink_runtime_with_credentials(creds)
            .map_err(|e| DistributedError::from_io_exn(&e))?
            .unwrap_or_else(|| storage.clone() as Arc<dyn SinkRuntime>);
        let PhysicalPlan::Sink { spec, .. } = &plan else {
            unreachable!("validated staged sink root")
        };
        // Allocate on receipt so even a repeated delivery of the same request has
        // distinct writers and cleanup. Only the returned manifest can publish files.
        let attempt = crate::distributed::cluster::next_distributed_job_id();
        let staging_dir = runtime
            .staging_dir_for(&spec.target_path, &run_id)
            .join(format!("w{worker_id}-a{attempt}"));
        let mut staged = crate::engine::StagedSinkContext::new(run_id);
        staged.attempt_dir = Some(staging_dir.clone());
        let cleanup = WorkerRemoteStagingCleanup {
            staging_dir,
            target_path: spec.target_path.clone(),
            runtime: runtime.clone(),
            worker_id,
        };
        ctx.sink_runtime = Some(runtime);
        ctx.staged_sink = Some(staged);
        Some(cleanup)
    } else {
        None
    };
    // A producer attempt that fails before its completion record is published can never be
    // selected by a consumer, so its partition buffers are released when this guard drops.
    let mut uncommitted = UncommittedAttempt {
        partition_store: &state.partition_store,
        job: job_id,
        attempt: outgoing.as_ref().and_then(|out| out.attempt).or(attempt),
    };
    drop(setup_wait);
    let (batches_bytes, profile, peak_memory_bytes, bucket_stats, sealed, partition_table) =
        if let Some(out) = &outgoing {
            let out = execute_worker_shuffle(state, job_id, worker_id, out, &plan, &ctx, &env)?;
            (
                goose_vector::RowVectorChunkEncoder::default().finish(),
                out.profile,
                env.pool.peak_bytes() as u64,
                out.bucket_stats,
                out.sealed,
                out.partition_table,
            )
        } else {
            let paged_threshold = ctx
                .stage_split_policy
                .as_ref()
                .and_then(|p| p.result_page_inline_threshold_bytes);
            if let Some(socket) = socket {
                let _result_socket_guard = match &socket {
                    ResultChannel::Tcp(stream) => stream.try_clone().ok().map(|cloned| {
                        let id = crate::distributed::cluster::next_distributed_job_id();
                        state.active_result_sockets.lock().insert(id, cloned);
                        if state.shutdown.load(Ordering::Acquire)
                            && let Some(sock) = state.active_result_sockets.lock().remove(&id)
                        {
                            let _ = sock.shutdown(std::net::Shutdown::Both);
                        }
                        struct LocalSocketGuard<'a> {
                            sockets: &'a Mutex<HashMap<u64, std::net::TcpStream>>,
                            id: u64,
                        }
                        impl Drop for LocalSocketGuard<'_> {
                            fn drop(&mut self) {
                                self.sockets.lock().remove(&self.id);
                            }
                        }
                        LocalSocketGuard {
                            sockets: &state.active_result_sockets,
                            id,
                        }
                    }),
                    ResultChannel::Tunnel(_) => None,
                };
                let output = crate::distributed::result_stream::sender_for_tenant(
                    ctx.config.tenant.clone(),
                    socket,
                    env.cancelled.clone(),
                    Some(Arc::clone(&state.shutdown)),
                    env.operator_pool.clone(),
                );
                let (_, profile) = crate::engine::execute_to_output(&plan, &ctx, &output)
                    .map_err(|e| DistributedError::from_exec_exn(&e))?;
                let peak = profile.peak_memory_bytes.max(env.pool.peak_bytes() as u64);
                let root = profile
                    .root
                    .ok_or_else(|| DistributedError::internal("Stage returned no profile"))?;
                (Vec::new(), root, peak, Vec::new(), None, None)
            } else if cleanup.is_none() {
                let threshold = paged_threshold.filter(|&threshold| {
                    let store_limit = state
                        .config
                        .worker_inbox_limit_bytes
                        .min(env.pool.limit_bytes());
                    threshold == 0
                        || ctx.spill_runtime.is_some()
                        || (store_limit as u64) >= threshold.saturating_mul(4)
                });
                let (bytes, profile, ptable) = execute_paged_root_stage(
                    state,
                    PagedRootTask {
                        job_id,
                        worker_id,
                        attempt,
                        inline_threshold_bytes: threshold,
                    },
                    &plan,
                    &ctx,
                    &env,
                    reply_charge,
                )?;
                let peak = profile.peak_memory_bytes.max(env.pool.peak_bytes() as u64);
                let root = profile
                    .root
                    .ok_or_else(|| DistributedError::internal("Stage returned no profile"))?;
                (bytes, root, peak, Vec::new(), None, ptable)
            } else {
                let (_, profile) = execute_physical_plan(&plan, &ctx)
                    .map_err(|e| DistributedError::from_exec_exn(&e))?;
                let peak = profile.peak_memory_bytes.max(env.pool.peak_bytes() as u64);
                let root = profile
                    .root
                    .ok_or_else(|| DistributedError::internal("Stage returned no profile"))?;
                (Vec::new(), root, peak, Vec::new(), None, None)
            }
        };
    let mut profile = profile;
    if env.replay_spill_bytes > 0 {
        profile.metrics.spilled_bytes = profile
            .metrics
            .spilled_bytes
            .saturating_add(env.replay_spill_bytes);
        profile.metrics.spill_files = profile.metrics.spill_files.saturating_add(1);
    }
    let limit = env.pool.limit_bytes();
    let effective_memory_limit_bytes = (limit != usize::MAX).then_some(limit as u64);
    let mut progress = goose_vector::ScanByteBudget::current().worker_snapshot();
    let (mem_bytes, live_disk_bytes) = state.inbox.job_resource_bytes(job_id);
    progress.mem_bytes =
        mem_bytes.saturating_add(state.partition_store.job_hot_bytes(job_id) as u64);
    progress.live_disk_bytes = live_disk_bytes;
    let finish_task_path = |clock: Option<goose_ir::task_path::Attempt>| {
        clock.map(|c| {
            let mut sample = c.finish();
            if let Some(slot) = &stage_ttff_ns {
                let raw = slot.load(Ordering::Relaxed);
                if raw > 0 {
                    sample.first_frame_ns = Some(raw - 1);
                }
            }
            sample
        })
    };
    if let Some(cleanup) = cleanup {
        let outcomes = ctx.staged_sink.expect("staged collector").outcomes;
        let outcomes = std::mem::take(&mut *outcomes.lock());
        let outcomes_json = cleanup
            .runtime
            .encode_worker_outcomes(&outcomes)
            .map_err(|e| DistributedError::from_io_exn(&e))?;
        return Ok(WireMessage::SinkStageResult {
            task_path: finish_task_path(task_clock),
            progress,
            outcomes_json,
            effective_memory_limit_bytes,
            profile,
            peak_memory_bytes,
        });
    }
    let response = WireMessage::StageResult {
        task_path: finish_task_path(task_clock),
        progress,
        batches_bytes,
        effective_memory_limit_bytes,
        profile,
        peak_memory_bytes,
        bucket_stats,
        partition_table,
    };
    if let Some(out) = outgoing {
        retain_completion(state, job_id, sealed, &out, &response)?;
    }
    // A cancellation that found nothing to discard, because this output was not sealed yet,
    // leaves the flag set. The guard then drops the output here.
    if cancelled.load(Ordering::Acquire) {
        return Err(DistributedError::cancelled("Stage attempt cancelled"));
    }
    uncommitted.attempt = None;
    Ok(response)
}

struct UncommittedAttempt<'a> {
    partition_store: &'a ShufflePartitionStore,
    job: u64,
    attempt: Option<u64>,
}

impl Drop for UncommittedAttempt<'_> {
    fn drop(&mut self) {
        if let Some(attempt) = self.attempt {
            self.partition_store.discard_attempt(self.job, attempt);
        }
    }
}

struct PagedRootTask {
    job_id: u64,
    worker_id: usize,
    attempt: Option<u64>,
    inline_threshold_bytes: Option<u64>,
}

fn execute_paged_root_stage(
    state: &WorkerState,
    task: PagedRootTask,
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    env: &PreparedWorkerStageEnv,
    reply_charge: &mut Option<MemoryReservation>,
) -> Result<
    (
        Vec<u8>,
        crate::metrics::ExecutionProfile,
        Option<CompactPartitionTable>,
    ),
    DistributedError,
> {
    let PagedRootTask {
        job_id,
        worker_id,
        attempt,
        inline_threshold_bytes,
    } = task;
    let store_limit = state
        .config
        .worker_inbox_limit_bytes
        .min(env.pool.limit_bytes());
    let chunk_target_bytes = if store_limit < usize::MAX {
        crate::distributed::shuffle::COMMITTED_CHUNK_TARGET_BYTES
            .min((store_limit / 4).max(16 * 1024))
    } else {
        crate::distributed::shuffle::COMMITTED_CHUNK_TARGET_BYTES
    };
    struct PagedSinkState {
        tenant: goose_ir::TenantTag,
        charge: MemoryReservation,
        inline_bytes: u64,
        writer: Option<crate::distributed::partition_store::ShuffleAttemptWriter>,
        encoder: goose_vector::RowVectorChunkEncoder,
        chunk_rows: usize,
        chunk_target_bytes: usize,
        total_rows: u64,
        spilled_bytes: u64,
        spill_files: u64,
    }

    impl PagedSinkState {
        fn finish_chunk(&mut self) -> exn::Result<Vec<u8>, DistributedError> {
            let encoder = std::mem::take(&mut self.encoder);
            self.chunk_rows = 0;
            // Keep the raw buffer live alongside compression scratch and its output.
            if encoder.should_attempt_outer_lz4()
                && goose_vector::wire_chunk_compression().is_some()
            {
                self.charge
                    .try_grow(encoder.encoded_bytes().saturating_mul(3))?;
            }
            let bytes = encoder.finish_maybe_compressed(true);
            self.charge.try_resize(bytes.capacity())?;
            Ok(bytes)
        }

        fn flush_chunk(&mut self) -> exn::Result<(), DistributedError> {
            if self.chunk_rows == 0 {
                return Ok(());
            }
            let bytes = Arc::new(self.finish_chunk()?);
            if let Some(writer) = &self.writer {
                let outcome = writer.append_wire_for(&self.tenant, 0, bytes)?;
                self.spilled_bytes = self.spilled_bytes.saturating_add(outcome.spilled_bytes);
                if outcome.created_file {
                    self.spill_files = self.spill_files.saturating_add(1);
                }
            }
            self.charge.try_resize(0)
        }

        fn push(&mut self, batch: &goose_vector::RowVector) -> exn::Result<(), DistributedError> {
            let active = batch.active_rows();
            if active == 0 {
                return Ok(());
            }
            self.total_rows = self.total_rows.saturating_add(active as u64);
            let workspace =
                goose_vector::GooseFrame::encode_workspace_bound(batch).saturating_add(8);
            // A growing destination can double even for a small appended frame.
            let capacity = self.encoder.capacity_bytes();
            let spare = capacity.saturating_sub(self.encoder.encoded_bytes());
            let growth = if workspace > spare { capacity } else { 0 };
            self.charge.try_grow(workspace.saturating_add(growth))?;
            self.encoder
                .try_push(batch)
                .map_err(DistributedError::from_vector)?;
            self.charge.try_resize(self.encoder.capacity_bytes())?;
            self.chunk_rows += active;
            if self.writer.is_some()
                && (self.chunk_rows >= 16_384
                    || self.encoder.encoded_bytes() >= self.chunk_target_bytes)
            {
                self.flush_chunk()?;
            }
            Ok(())
        }
    }

    let sink_state = Arc::new(Mutex::new(PagedSinkState {
        tenant: ctx.config.tenant.clone(),
        charge: MemoryReservation::new(Some(env.pool.clone()), "Root result encode"),
        inline_bytes: 0,
        writer: None,
        encoder: goose_vector::RowVectorChunkEncoder::default(),
        chunk_rows: 0,
        chunk_target_bytes,
        total_rows: 0,
        spilled_bytes: 0,
        spill_files: 0,
    }));
    let sink_ref = Arc::clone(&sink_state);
    let partition_store = Arc::clone(&state.partition_store);
    let spill_runtime = ctx.spill_runtime.clone();
    let cancelled = Arc::clone(&env.cancelled);
    let output: crate::engine::RootOutput = Arc::new(move |batch| {
        if batch.active_rows() == 0 {
            return Ok(());
        }
        let mut st = sink_ref.lock();
        if st.writer.is_none()
            && let Some(threshold) = inline_threshold_bytes
        {
            st.inline_bytes = st
                .inline_bytes
                .saturating_add(batch.logical_byte_size() as u64);
            if threshold > 0 && st.inline_bytes <= threshold {
                return st.push(&batch);
            }
            let attempt =
                attempt.unwrap_or_else(crate::distributed::cluster::next_distributed_job_id);
            let writer = partition_store.begin_attempt(
                job_id,
                attempt,
                worker_id as u32,
                1,
                spill_runtime.clone(),
                Arc::clone(&cancelled),
            )?;
            st.writer = Some(writer);
            if st.encoder.encoded_bytes() >= st.chunk_target_bytes {
                st.flush_chunk()?;
            }
        }
        st.push(&batch)
    });

    let exec_result = crate::engine::execute_to_output(plan, ctx, &output);
    drop(output);
    let mut st = Arc::into_inner(sink_state)
        .expect("root drivers joined")
        .into_inner();
    match exec_result {
        Ok((_, mut profile)) => {
            if st.writer.is_some() {
                st.flush_chunk().map_err(|e| (*e).clone())?;
                let writer = st.writer.take().expect("checked is_some");
                writer.add_rows(st.total_rows);
                let table = writer.seal()?;
                if let Some(root) = &mut profile.root {
                    root.metrics.spilled_bytes =
                        root.metrics.spilled_bytes.saturating_add(st.spilled_bytes);
                    root.metrics.spill_files =
                        root.metrics.spill_files.saturating_add(st.spill_files);
                }
                Ok((Vec::new(), profile, Some(table)))
            } else {
                let bytes = st.finish_chunk().map_err(|e| (*e).clone())?;
                // The payload coexists with its archive and the framed RPC body.
                st.charge
                    .try_grow(bytes.len().saturating_mul(2))
                    .map_err(|e| (*e).clone())?;
                *reply_charge = Some(st.charge);
                Ok((bytes, profile, None))
            }
        }
        Err(err) => {
            let dist_err = DistributedError::from_exec_exn(&err);
            if let Some(writer) = st.writer.take() {
                writer.abort(dist_err.clone());
            }
            Err(dist_err)
        }
    }
}

struct WorkerShuffleOutput {
    profile: ExecutionProfileNode,
    bucket_stats: Vec<BucketStat>,
    sealed: Option<crate::distributed::packed::SealedSegment>,
    partition_table: Option<CompactPartitionTable>,
}

fn execute_worker_shuffle(
    state: &WorkerState,
    job_id: u64,
    worker_id: usize,
    out: &OutgoingExchange,
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    env: &PreparedWorkerStageEnv,
) -> Result<WorkerShuffleOutput, DistributedError> {
    let spilled = std::sync::atomic::AtomicU64::new(0);
    let files = std::sync::atomic::AtomicU64::new(0);
    let recorder = state.inbox.shuffle_profile(job_id);
    let force_spill = state.partition_store.force_spill() && ctx.spill_runtime.is_some();
    let num_partitions = if matches!(out.partitioning, goose_ir::Partitioning::Broadcast) {
        1
    } else {
        out.num_buckets.max(1)
    };
    let attempt_writer = if env.shuffle_writer_store.is_none() {
        let attempt = out
            .attempt
            .ok_or_else(|| DistributedError::internal("Missing pull shuffle attempt"))?;
        let writer = state.partition_store.begin_attempt_with(
            crate::distributed::partition_store::AttemptSpec {
                job_id,
                attempt_id: attempt,
                producer_id: worker_id as u32,
                num_partitions,
                consume_once: out.stream_overlap,
                spill: ctx.spill_runtime.clone(),
                overflow_store: env.overflow_shuffle_store.clone(),
                cancelled: env.cancelled.clone(),
            },
        )?;
        Some(writer)
    } else {
        None
    };
    let retain_local_cb =
        |bucket, seq: &std::sync::atomic::AtomicU64, batch: &goose_vector::RowVector| {
            let Some(writer) = &attempt_writer else {
                return Ok(false);
            };
            let admitted = writer.try_append_local_for(&ctx.config.tenant, bucket, batch)?;
            if admitted {
                seq.fetch_add(1, Ordering::Relaxed);
            }
            Ok(admitted)
        };
    let retain_cb = |bucket, _seq, bytes| {
        let writer = attempt_writer.as_ref().ok_or_else(|| {
            DistributedError::internal("Missing ShuffleAttemptWriter for pull shuffle")
        })?;
        let outcome = writer.append_wire_for(&ctx.config.tenant, bucket, bytes)?;
        if outcome.spilled_bytes > 0 {
            if let Some(recorder) = &recorder {
                let peer = recorder.peer(crate::metrics::shuffle::ShuffleEdge {
                    exchange: out.exchange_id,
                    sender: Some(worker_id as u32),
                    receiver: out.profile_receiver(usize::from(bucket)),
                });
                crate::metrics::shuffle::record(
                    &peer,
                    &[(
                        crate::metrics::shuffle::ShuffleMetric::RetainedSpillBytes,
                        outcome.spilled_bytes,
                    )],
                );
            }
            spilled.fetch_add(outcome.spilled_bytes, Ordering::Relaxed);
        }
        if outcome.created_file {
            files.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    };
    let (mut profile, bucket_stats, sealed) = match with_streaming_shuffle_with_transport(
        out,
        job_id,
        &env.cancelled,
        ShuffleTransport {
            profile: recorder.as_deref(),
            fast_paths: Some(&ctx.config.fast_paths),
            stage_limit: env.pool.limit_bytes(),
            pool: &env.pool,
            retain_local: (!force_spill && attempt_writer.is_some()).then_some(&retain_local_cb),
            retain: attempt_writer.is_some().then_some(&retain_cb),
            producer_worker_id: worker_id,
            shuffle_store: env.shuffle_writer_store.as_ref(),
        },
        |stream| crate::engine::execute_streaming_stage(plan, ctx, stream),
    ) {
        Ok(output) => output,
        Err(err) => {
            if let Some(writer) = attempt_writer {
                writer.abort(err.clone());
            }
            return Err(err);
        }
    };
    let _finish_wait = goose_ir::task_path::wait(goose_ir::task_path::Wait::ExchangeFinish);
    let (partition_table, async_spilled_bytes, async_spill_files) =
        if let Some(writer) = attempt_writer {
            let total_rows: u64 = bucket_stats
                .iter()
                .fold(0u64, |acc, s| acc.saturating_add(s.rows));
            writer.add_rows(total_rows);
            let (table, ab, af) = writer.seal_with_async_stats()?;
            (Some(table), ab, af)
        } else {
            (None, 0, 0)
        };
    profile.metrics.spilled_bytes = profile
        .metrics
        .spilled_bytes
        .saturating_add(spilled.into_inner())
        .saturating_add(async_spilled_bytes);
    profile.metrics.spill_files = profile
        .metrics
        .spill_files
        .saturating_add(files.into_inner())
        .saturating_add(async_spill_files);
    Ok(WorkerShuffleOutput {
        profile,
        bucket_stats,
        sealed,
        partition_table,
    })
}

fn validate_worker_stage_sinks(
    plan: &PhysicalPlan,
    sink_stage: bool,
) -> Result<(), DistributedError> {
    let mut sinks = 0;
    plan.visit(&mut |node| sinks += usize::from(matches!(node, PhysicalPlan::Sink { .. })));
    if sinks != usize::from(sink_stage)
        || (sink_stage && !matches!(plan, PhysicalPlan::Sink { .. }))
    {
        return Err(DistributedError::internal(
            "A worker sink is only allowed at the root of a sink stage",
        ));
    }
    Ok(())
}
