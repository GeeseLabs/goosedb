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

//! Worker RPC message routing for control, pull-shuffle, and stage requests.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use exn::Exn;
use goose_ir::ErrorCode;
use goose_vector::IoError;
use goose_vector::WorkerStorageProvider;
use parking_lot::Mutex;

use crate::distributed::DistributedError;
use crate::distributed::cluster::ActiveTaskGuard;
use crate::distributed::cluster::open_worker_shuffle_store;
use crate::distributed::cluster::open_worker_spill_runtime;
use crate::distributed::cluster::worker::WorkerScanCreditLease;
use crate::distributed::cluster::worker::WorkerState;
use crate::distributed::cluster::worker::stage_exec::execute_worker_stage;
use crate::distributed::job_registry::WorkerJobRegistry;
use crate::distributed::protocol::OutgoingExchange;
use crate::distributed::protocol::WireMessage;
use crate::distributed::result_stream::ResultChannel;
use crate::distributed::transport::RpcAuthScope;
use crate::distributed::transport::TransferScopes;
use crate::distributed::transport::clear_credit_connections;
use crate::memory_pool::MemoryReservation;
use crate::pool::MorselThreadPool;

pub fn handle_worker_request(
    msg: WireMessage,
    state: &WorkerState,
    shutdown: &AtomicBool,
) -> WireMessage {
    handle_stage_request(msg, state, shutdown, None)
}

pub fn handle_stage_request(
    msg: WireMessage,
    state: &WorkerState,
    shutdown: &AtomicBool,
    socket: Option<ResultChannel>,
) -> WireMessage {
    stage_reply(msg, state, shutdown, socket).0
}

/// The transport holds the root payload reservation through the reply write.
pub(crate) fn stage_reply(
    msg: WireMessage,
    state: &WorkerState,
    shutdown: &AtomicBool,
    socket: Option<ResultChannel>,
) -> (WireMessage, Option<MemoryReservation>) {
    let mut charge = None;
    let finished = match (&state.observer, &msg) {
        (
            Some(observe),
            WireMessage::RunStage {
                job_id,
                stage_id,
                worker_id,
                outgoing,
                ..
            },
        ) => Some(observe(
            *job_id,
            *stage_id & !crate::distributed::cluster::PREPARED_STAGE,
            *worker_id,
            outgoing.as_ref().and_then(|out| out.attempt),
        )),
        (
            Some(observe),
            WireMessage::RunSinkStage {
                job_id,
                stage_id,
                worker_id,
                ..
            },
        ) => Some(observe(
            *job_id,
            *stage_id & !crate::distributed::cluster::PREPARED_STAGE,
            *worker_id,
            None,
        )),
        _ => None,
    };
    let reply = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        dispatch_worker_request(msg, state, shutdown, socket, &mut charge)
    }))
    .unwrap_or_else(|_| WireMessage::error(ErrorCode::Internal, "Worker request panicked"));
    if let Some(finish) = finished {
        finish(&reply);
    }
    (reply, charge)
}

/// The listener bounds each shuffle transfer by its job's cancellation and query deadline
/// through the reply write.
pub(crate) fn transfer_scopes(inbox: &Arc<WorkerJobRegistry>) -> TransferScopes {
    let inbox = Arc::clone(inbox);
    Arc::new(move |job| inbox.transfer_scope(job))
}

fn dispatch_worker_request(
    msg: WireMessage,
    state: &WorkerState,
    shutdown: &AtomicBool,
    socket: Option<ResultChannel>,
    charge: &mut Option<MemoryReservation>,
) -> WireMessage {
    let _auth = RpcAuthScope::enter(state.auth.as_ref());
    if let WireMessage::OpenJob { required_udfs, .. } = &msg {
        let worker = state
            .config
            .worker_id
            .as_deref()
            .unwrap_or(&state.local_addr);
        for id in required_udfs {
            if let Err(e) = state.config.udf_registry.require(id, worker) {
                return WireMessage::error(e.code, e.message);
            }
        }
    }
    // Close admission at the job boundary. Leased queries may be between stages.
    if let WireMessage::OpenJob { job_id, .. } = &msg
        && !*state.accepting_stages.lock()
        && state.inbox.flag(*job_id).is_err()
    {
        return WireMessage::error(ErrorCode::Transport, "Worker is draining");
    }
    let _active_stage = if let Some((job_id, _)) = msg.stage_identity() {
        let accepting = state.accepting_stages.lock();
        if !*accepting && state.inbox.flag(job_id).is_err() {
            return WireMessage::error(ErrorCode::Transport, "Worker is draining");
        }
        Some(ActiveTaskGuard::new(&state.active_tasks))
    } else {
        None
    };
    let _job_stage = match &msg {
        WireMessage::RunCompactionTaskV2 { job_id, .. } => {
            match state.inbox.enter_stage(*job_id, false) {
                Ok(guard) => Some(guard),
                Err(e) => return WireMessage::error(e.code, e.message),
            }
        }
        WireMessage::RunStage {
            job_id, stage_id, ..
        }
        | WireMessage::RunSinkStage {
            job_id, stage_id, ..
        } => {
            let require_open = stage_id & crate::distributed::cluster::PREPARED_STAGE != 0;
            match state.inbox.enter_stage(*job_id, require_open) {
                Ok(guard) => Some(guard),
                Err(e) => return WireMessage::error(e.code, e.message),
            }
        }
        _ => None,
    };
    let attempt = match &msg {
        WireMessage::RunStage {
            job_id, attempt, ..
        } => match state.inbox.enter_attempt(*job_id, *attempt) {
            Ok(guard) => Some(guard),
            Err(e) => return WireMessage::error(e.code, e.message),
        },
        WireMessage::RunCompactionTaskV2 { job_id, .. }
        | WireMessage::RunSinkStage { job_id, .. } => {
            match state.inbox.enter_attempt(*job_id, None) {
                Ok(guard) => Some(guard),
                Err(e) => return WireMessage::error(e.code, e.message),
            }
        }
        _ => None,
    };
    let _cpu = MorselThreadPool::enter_worker(Some(state.cpu_pool.clone()));
    let _stage_ticket = if let Some(work) = msg.stage_identity() {
        let cancelled = attempt
            .as_ref()
            .map_or_else(Arc::default, |attempt| Arc::clone(attempt.cancelled()));
        let reserved = match state.inbox.take_pipeline_ticket(work.0, work.1) {
            Ok(None) if work.1 & crate::distributed::cluster::PREPARED_STAGE != 0 => {
                return WireMessage::error(
                    ErrorCode::Transport,
                    "Prepared stage missing on worker",
                );
            }
            Ok(ticket) => ticket,
            Err(e) => return WireMessage::error(e.code, e.message),
        };
        match reserved.map_or_else(
            || {
                state
                    .slots
                    .demand(msg.stage_tenant(), work, cancelled, msg.stage_deadline())
                    .and_then(|demand| demand.acquire())
            },
            Ok,
        ) {
            Ok(ticket) => Some(ticket),
            Err(e) => return WireMessage::error(e.code, e.message),
        }
    } else {
        None
    };
    let deadline = msg.stage_deadline();
    let _scope = deadline.enter();
    if let Some((job, _)) = msg.stage_identity() {
        state.inbox.record_deadline(job, msg.query_deadline());
    }
    // A shuffle transfer runs under its job's query deadline and stops with the job.
    let transfer_scope = msg
        .transfer_job()
        .and_then(|job| state.inbox.transfer_scope(job));
    if let Some((cancelled, _)) = &transfer_scope
        && cancelled.load(Ordering::Acquire)
    {
        return WireMessage::error(ErrorCode::Cancelled, "Worker job cancelled");
    }
    let _transfer_deadline = transfer_scope.as_ref().map(|(_, job)| job.enter());
    let _transfer_interrupt = transfer_scope
        .as_ref()
        .map(|(cancelled, _)| crate::distributed::transport::InterruptScope::enter(&[cancelled]));
    if transfer_scope.is_some() && goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
    {
        return WireMessage::error(ErrorCode::Cancelled, "Query deadline expired");
    }
    let scan_budget = match &msg {
        WireMessage::RunStage {
            job_id,
            stage_id,
            worker_id,
            num_workers,
            ..
        }
        | WireMessage::RunSinkStage {
            job_id,
            stage_id,
            worker_id,
            num_workers,
            ..
        } => state
            .inbox
            .static_progress(*job_id)
            .expect("active stage owns job")
            .with_stage_limit(msg.stage_scan_limit())
            .with_scan_shard(*job_id, *stage_id, *worker_id, *num_workers),
        _ => Default::default(),
    };
    let scan_budget = match msg.stage_identity() {
        Some((job, _)) => scan_budget.with_remote_charge(state.inbox.scan_charge(job)),
        None => scan_budget,
    };
    let scan_budget = match &attempt {
        Some(attempt) => scan_budget.with_cancellation(Arc::clone(attempt.cancelled())),
        None => scan_budget,
    };
    scan_budget.set_cpu_capacity(state.cpu_cores());
    let _query_cpu = scan_budget.enter_query_cpu();
    let _scan_scope = scan_budget.enter();
    if deadline.remaining_ms() == Some(0) {
        return WireMessage::error(ErrorCode::Cancelled, "Query deadline expired");
    }
    let wire_err = |e: DistributedError| WireMessage::from_distributed(e);
    if matches!(
        msg,
        WireMessage::OpenJob { .. } | WireMessage::CancelJob { .. } | WireMessage::ClearJob { .. }
    ) && let Err(err) = state.inbox.watch_shuffle(&state.partition_store)
    {
        return wire_err(err);
    }
    let io_err = |e: Exn<IoError>| WireMessage::from_distributed(DistributedError::from_io_exn(&e));
    let require_storage = || -> exn::Result<&Arc<dyn WorkerStorageProvider>, IoError> {
        state.storage.as_ref().ok_or_else(|| {
            Exn::new(IoError::internal(
                "Worker has no WorkerStorageProvider configured",
            ))
        })
    };
    match msg {
        WireMessage::ReadStaticProgress { job_id } => {
            let budget = state.inbox.static_progress(job_id).unwrap_or_default();
            budget.set_cpu_capacity(state.cpu_cores());
            let mut sample = budget.worker_snapshot();
            let (mem_bytes, live_disk_bytes) = state.inbox.job_resource_bytes(job_id);
            sample.mem_bytes =
                mem_bytes.saturating_add(state.partition_store.job_hot_bytes(job_id) as u64);
            sample.live_disk_bytes = live_disk_bytes;
            WireMessage::StaticProgress { sample }
        }
        WireMessage::Shutdown => {
            state.signal_shutdown();
            shutdown.store(true, Ordering::Release);
            WireMessage::Ack
        }
        WireMessage::PreparePipelineStage {
            job_id,
            stage_id,
            reserve,
            tenant,
            deadline,
        } => {
            if !reserve {
                let _ = state.inbox.take_pipeline_ticket(job_id, stage_id);
                return WireMessage::Ack;
            }
            // Overlap is admitted only while both shuffle and root memory stay strictly below the
            // 45% low watermark; above it, return PipelineBusy so the coordinator materializes.
            let root_limit = state.memory.limit_bytes();
            let root_above_low = root_limit != usize::MAX
                && state.memory.reserved_bytes()
                    >= (root_limit / 100).saturating_mul(
                        crate::distributed::shuffle_reservoir::SHUFFLE_LOW_WATERMARK_PCT,
                    );
            if state.partition_store.is_above_low_watermark() || root_above_low {
                return WireMessage::PipelineBusy;
            }
            let flag = match state.inbox.pipeline_flag(job_id) {
                Ok(flag) => flag,
                Err(e) => return wire_err(e),
            };
            match state
                .slots
                .demand(
                    tenant,
                    (
                        job_id,
                        stage_id & !crate::distributed::cluster::PREPARED_STAGE,
                    ),
                    flag.clone(),
                    deadline,
                )
                .and_then(|demand| demand.request())
            {
                Ok(ticket) if ticket.granted() => {
                    match state
                        .inbox
                        .set_pipeline_ticket(job_id, stage_id, &flag, ticket, deadline)
                    {
                        Ok(()) if stage_id & crate::distributed::cluster::PREPARED_STAGE != 0 => {
                            state.status_reply(state.active_tasks())
                        }
                        Ok(()) => WireMessage::Ack,
                        Err(e) => wire_err(e),
                    }
                }
                Ok(_) => WireMessage::PipelineBusy,
                Err(e) => WireMessage::error(e.code, e.message),
            }
        }
        WireMessage::ReadWorkerSlots { after } => WireMessage::WorkerSlots {
            instance_id: state.instance_id,
            snapshot: {
                let mut snapshot = state.slots.snapshot(after);
                snapshot.drivers = state.cpu_pool.worker_usage();
                snapshot
            },
        },
        WireMessage::Ping { version }
            if version != crate::distributed::protocol::PROTOCOL_VERSION =>
        {
            let error = crate::distributed::protocol::incompatible_version(version);
            WireMessage::error(error.code, error.message)
        }
        WireMessage::Ping { .. } if !*state.accepting_stages.lock() => {
            WireMessage::error(ErrorCode::Transport, "Worker is draining")
        }
        WireMessage::Ping { .. } => state.status_reply(state.active_tasks()),
        WireMessage::OpenJob {
            required_udfs: _,
            profile_shuffle,
            job_id,
            scan_credit: Some((worker, endpoint)),
            read_limits,
        } => {
            let spill = match open_worker_spill_runtime(state.storage.as_ref()) {
                Ok(rt) => rt,
                Err(e) => return wire_err(e),
            };
            let lease = {
                let mut credits = state.scan_credits.lock();
                let lease = credits.entry(job_id).or_insert_with(|| {
                    Arc::new(WorkerScanCreditLease {
                        remaining: AtomicU64::new(0),
                        next_chunk: AtomicU64::new(4 << 20),
                        refill_lock: Mutex::new(()),
                        worker,
                        endpoint,
                        auth: state.auth.clone(),
                        job_id,
                    })
                });
                Arc::clone(lease)
            };
            let charge = Arc::new(move |bytes| lease.charge(bytes));
            state
                .inbox
                .open_with_read_limits(job_id, spill, Some(charge), read_limits, profile_shuffle)
                .map_or_else(io_err, |()| WireMessage::Ack)
        }
        WireMessage::OpenJob {
            required_udfs: _,
            profile_shuffle,
            job_id,
            scan_credit: None,
            read_limits,
        } => {
            let spill_rt = match open_worker_spill_runtime(state.storage.as_ref()) {
                Ok(rt) => rt,
                Err(e) => return wire_err(e),
            };
            state
                .inbox
                .open_with_read_limits(job_id, spill_rt, None, read_limits, profile_shuffle)
                .map_or_else(io_err, |()| WireMessage::Ack)
        }
        WireMessage::ClearJob { job_id } | WireMessage::CancelJob { job_id } => {
            let profile = state.inbox.shuffle_profile(job_id);
            // Wake any blocked pipelined producers or consumers before draining active stages.
            state.partition_store.cancel_job(job_id);
            // The registry unlinks shuffle data when the last stage leaves,
            // even if this RPC times out waiting for it.
            let drained = state.inbox.clear(job_id);
            let lease = state.scan_credits.lock().remove(&job_id);
            if drained.is_ok()
                && matches!(msg, WireMessage::ClearJob { .. })
                && let Some(lease) = lease
            {
                lease.refund_remaining();
            }
            clear_credit_connections(job_id);
            drained.map_or_else(wire_err, |()| {
                if matches!(msg, WireMessage::ClearJob { .. }) {
                    // A different pipeline can own a reserved ticket before its stage starts.
                    let active = state
                        .active_tasks()
                        .max(usize::from(state.slots.has_demand()));
                    match profile {
                        Some(recorder) => WireMessage::ShuffleProfile {
                            instance_id: state.instance_id,
                            active_tasks: u32::try_from(active).unwrap_or(u32::MAX),
                            edges: recorder.snapshot(),
                        },
                        None => state.status_reply(active),
                    }
                } else {
                    WireMessage::Ack
                }
            })
        }
        WireMessage::CancelAttempt { job_id, attempt } => {
            // Flag it before dropping sealed output, so an execution that is still running
            // cannot commit afterwards and one that already committed is released here.
            state.inbox.cancel_attempt(job_id, attempt);
            state.partition_store.discard_attempt(job_id, attempt);
            WireMessage::Ack
        }
        WireMessage::FetchShuffleChunk { req } => {
            crate::distributed::transport::data_server::handle_fetch_chunk(
                &state.partition_store,
                &state.inbox,
                req,
            )
        }
        WireMessage::FetchShuffleBatch {
            max_total_bytes,
            stop_on_incomplete,
            reqs,
        } => crate::distributed::transport::data_server::handle_fetch_batch(
            &state.partition_store,
            &state.inbox,
            max_total_bytes,
            stop_on_incomplete,
            reqs,
        ),
        stage @ (WireMessage::RunStage { .. } | WireMessage::RunSinkStage { .. }) => {
            let origin = match &stage {
                WireMessage::RunStage {
                    job_id,
                    stage_id,
                    worker_id,
                    outgoing,
                    ..
                } => goose_ir::ErrorContext {
                    query_id: Some(job_id.to_string()),
                    stage_id: Some(*stage_id),
                    attempt: outgoing.as_ref().and_then(|o| o.attempt),
                    worker_id: Some(format!("worker-{worker_id}")),
                    operator: None,
                },
                WireMessage::RunSinkStage {
                    job_id,
                    stage_id,
                    worker_id,
                    ..
                } => goose_ir::ErrorContext {
                    query_id: Some(job_id.to_string()),
                    stage_id: Some(*stage_id),
                    attempt: None,
                    worker_id: Some(format!("worker-{worker_id}")),
                    operator: None,
                },
                _ => Default::default(),
            };
            let cancelled = attempt
                .as_ref()
                .expect("a stage has an attempt")
                .cancelled();
            execute_worker_stage(state, stage, socket, Arc::clone(cancelled), charge)
                .unwrap_or_else(|e| WireMessage::from_distributed(e.with_context(origin)))
        }
        WireMessage::RunCompactionTaskV2 { task_json, .. } => {
            let result = state.cpu_pool.map(1, 1, |_| {
                require_storage().and_then(|s| s.execute_compaction_task_json(&task_json))
            });
            match result.into_iter().next().unwrap() {
                Ok(outcome_json) => WireMessage::CompactionTaskResult { outcome_json },
                Err(e) => io_err(e),
            }
        }
        WireMessage::CoalesceShuffleSegments {
            job_id,
            exchange_id,
            output_attempt,
            output_fragment,
            num_buckets,
            bucket_owners,
            input_runs,
            object_store,
            memory_limit_bytes,
            deadline,
        } => {
            let _deadline_guard = deadline.enter();
            let run = || -> Result<WireMessage, DistributedError> {
                let cancelled = state.inbox.flag(job_id)?;
                let mut store = open_worker_shuffle_store(
                    state.storage.as_ref(),
                    &object_store,
                    cancelled.clone(),
                )?;
                if let Some(recorder) = state.inbox.shuffle_profile(job_id) {
                    let peer = recorder.peer(crate::metrics::shuffle::ShuffleEdge {
                        exchange: exchange_id,
                        sender: None,
                        receiver: Some(output_fragment),
                    });
                    store = crate::metrics::shuffle::observe_store(&store, Some(peer));
                }
                let pool = state.job_stage_pool(job_id, memory_limit_bytes);
                let runs = crate::distributed::packed::coalesce_segments(
                    crate::distributed::packed::CoalesceRequest {
                        store: &store,
                        job: job_id,
                        input_runs: &input_runs,
                        output_attempt,
                        output_fragment,
                        num_buckets,
                        bucket_owners: &bucket_owners,
                        pool: &pool,
                        cancelled: &cancelled,
                    },
                )?;
                Ok(WireMessage::CoalescedShuffleResult { runs })
            };
            run().unwrap_or_else(WireMessage::from_distributed)
        }
        other => WireMessage::error(
            ErrorCode::Internal,
            format!("Unexpected message on worker: {other:?}"),
        ),
    }
}

/// The completion frame and its partitions share an attempt ID, allowing lost-reply recovery
/// to fetch the exact `StageResult` without re-executing the producer.
pub(crate) fn retain_completion(
    state: &WorkerState,
    job: u64,
    sealed: Option<crate::distributed::packed::SealedSegment>,
    output: &OutgoingExchange,
    response: &WireMessage,
) -> Result<(), DistributedError> {
    let Some(attempt) = output.attempt else {
        return Ok(());
    };
    let bytes = response.encode();
    if let Some(segment) = sealed {
        segment.publish(bytes)
    } else if !output.stream_overlap {
        state
            .partition_store
            .publish_completion(job, attempt, bytes)
    } else {
        Ok(())
    }
}
