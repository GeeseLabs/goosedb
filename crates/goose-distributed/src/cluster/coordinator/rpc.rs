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

//! Worker RPC dispatch, wire compression resolution, and parallel worker task runners.

use goose_exec::PhysicalPlan;

use crate::DistributedError;
use crate::cluster::Arc;
use crate::cluster::HashMap;
use crate::cluster::Ordering;
use crate::cluster::Partitioning;
use crate::cluster::TableSource;
use crate::cluster::TcpExecEnv;
use crate::cluster::broadcast_job_control;
use crate::cluster::coordinator::Mutex;
use crate::protocol::ChunkPayload;
use crate::protocol::KeyRange;
use crate::protocol::OutgoingExchange;
use crate::protocol::WireMessage;
use crate::transport::RpcAuthToken;
use crate::transport::send_rpc_typed_in_pool_with_auth;
use crate::transport::spawn_rpc;
pub(crate) fn send_tracked_stage(
    env: &TcpExecEnv<'_>,
    addr: &str,
    msg: &WireMessage,
    attempt_id: Option<u64>,
    replay: bool,
) -> Result<WireMessage, DistributedError> {
    if let Some(observer) = &env.config.dispatch_observer
        && let WireMessage::RunStage {
            stage_id,
            worker_id,
            ..
        }
        | WireMessage::RunSinkStage {
            stage_id,
            worker_id,
            ..
        } = msg
    {
        (observer.emit)(
            &observer.job,
            env.job_id,
            goose_exec::config::DispatchEvent::Fragment {
                stage: *stage_id & !crate::cluster::PREPARED_STAGE,
                shard: *worker_id,
                attempt: attempt_id,
                address: addr,
                replay,
            },
        );
    }
    let Some(tails) = &env.stages.task_tails else {
        return send_stage_rpc(env, addr, msg);
    };
    let start_ns = env.stages.task_origin.elapsed_ns();
    let response = send_stage_rpc(env, addr, msg);
    let end_ns = env.stages.task_origin.elapsed_ns();
    let (stage, shard, exchange) = match msg {
        WireMessage::RunStage {
            stage_id,
            worker_id,
            outgoing,
            ..
        } => (
            *stage_id,
            *worker_id,
            outgoing.as_ref().map(|out| out.exchange_id),
        ),
        WireMessage::RunSinkStage {
            stage_id,
            worker_id,
            ..
        } => (*stage_id, *worker_id, None),
        _ => return response,
    };
    let (success, path, rows) = match &response {
        Ok(
            WireMessage::StageResult {
                task_path, profile, ..
            }
            | WireMessage::SinkStageResult {
                task_path, profile, ..
            },
        ) => (
            true,
            *task_path,
            Some(profile.sum_metric(|n| {
                if n.children.is_empty() {
                    n.metrics.rows_out
                } else {
                    0
                }
            })),
        ),
        _ => (false, None, None),
    };
    let mut tails = tails.lock();
    let stage = stage & !crate::cluster::PREPARED_STAGE;
    if tails.stages.len() >= goose_exec::metrics::tails::MAX_STAGES
        && !tails.stages.contains_key(&stage)
    {
        tails.truncated = true;
        return response;
    }
    let summary = tails.stages.entry(stage).or_default();
    summary.exchange = exchange;
    summary.is_root = exchange.is_none();
    let (parts, rest_breakdown) = goose_exec::metrics::tails::partition(end_ns - start_ns, path);
    summary.record(
        goose_exec::metrics::tails::Attempt {
            id: attempt_id,
            shard,
            worker: addr.chars().take(128).collect(),
            start_ns,
            end_ns,
            input_rows: rows,
            success,
            replay,
            skew: path.and_then(|p| p.skew),
            parts,
            rest_breakdown,
            first_frame_ns: path.and_then(|p| p.first_frame_ns),
        },
        env.stages.task_details,
    );
    response
}

pub(crate) fn send_stage_rpc(
    env: &TcpExecEnv<'_>,
    addr: &str,
    msg: &WireMessage,
) -> Result<WireMessage, DistributedError> {
    if goose_vector::ScanByteBudget::current().progress().is_some() {
        env.stages
            .static_progress
            .lock()
            .entry(addr.to_owned())
            .or_default();
    }
    let response = match (msg, env.output) {
        (
            WireMessage::RunStage {
                stream_results: true,
                ..
            },
            Some(output),
        ) => {
            let mut first_failure = false;
            let response = crate::transport::send_result_stage_with_auth(
                addr,
                msg,
                output,
                env.stages.coordinator_pool.clone(),
                env.auth,
                |error| {
                    // Rows of an attempt that lost its fragment are refused by design.
                    if !goose_vector::io_scheduler::interrupted() {
                        first_failure = env.stages.record_first_failure(error.clone()).1;
                    }
                },
            );
            if first_failure {
                broadcast_job_control(
                    &env.roster.opened(),
                    &WireMessage::CancelJob { job_id: env.job_id },
                    env.auth,
                );
                env.roster.abandon_stages();
            }
            response
        }
        _ => send_rpc_typed_in_pool_with_auth(addr, msg, &env.stages.coordinator_pool, env.auth),
    };
    let resp = match response {
        Ok(reply) => reply,
        Err(error)
            if error.code == goose_ir::ErrorCode::Transport
                && error
                    .report
                    .as_ref()
                    .is_none_or(|r| r.context.worker_id.is_none()) =>
        {
            // A producer can lose its reply after sealing the attempt. Read back that
            // exact completion record before the scheduler fences or replays its inputs.
            let (out, fragment) = match msg {
                WireMessage::RunStage {
                    outgoing: Some(out),
                    worker_id,
                    ..
                } => (out, *worker_id),
                _ => return Err((*error).clone()),
            };
            let Some(attempt) = out.attempt else {
                return Err((*error).clone());
            };
            let bucket = crate::protocol::COMPLETION_BUCKET;
            let bytes = if let Some(store) = env.shuffle_store {
                let id = goose_vector::ShuffleSegmentId {
                    job: env.job_id,
                    attempt,
                    fragment: fragment as u32,
                };
                match store.completion(id, crate::transport::MAX_FRAME_BYTES) {
                    Ok(bytes) => Some(ChunkPayload::from(bytes)),
                    Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => None,
                    Err(e) => return Err(DistributedError::from_io_value(&e)),
                }
            } else {
                match send_rpc_typed_in_pool_with_auth(
                    addr,
                    &WireMessage::FetchShuffleChunk {
                        req: crate::partition_store::FetchChunkRequest {
                            job_id: env.job_id,
                            exchange_id: out.exchange_id,
                            attempt_id: attempt,
                            partition_id: bucket,
                            byte_offset: 0,
                            end_offset: u64::MAX,
                            max_bytes: crate::transport::MAX_FRAME_BYTES as u32,
                            wait_ms: 0,
                            pipelined: false,
                        },
                    },
                    &env.stages.coordinator_pool,
                    env.auth,
                ) {
                    Ok(WireMessage::FetchShuffleChunkReply { mut resp })
                        if resp.chunks.len() == 1 =>
                    {
                        resp.chunks.pop()
                    }
                    _ => None,
                }
            };
            let bytes = bytes.ok_or_else(|| (*error).clone())?;
            let result = WireMessage::decode(&bytes).map_err(|e| (*e).clone())?;
            if !matches!(&result,WireMessage::StageResult{bucket_stats,..} if bucket_stats.iter().all(|s| s.output.is_some_and(|r|r.attempt==attempt && r.fragment as usize==fragment)))
            {
                return Err(DistributedError::data_corruption(
                    "Invalid exchange completion record",
                ));
            }
            result
        }
        Err(error) => return Err((*error).clone()),
    };
    if let WireMessage::StageResult { progress, .. }
    | WireMessage::SinkStageResult { progress, .. } = &resp
    {
        {
            let mut workers = env.stages.static_progress.lock();
            let prior = workers.entry(addr.to_owned()).or_default();
            goose_vector::ScanByteBudget::current().observe_worker_cpu(addr, progress.cpu);
            goose_vector::ScanByteBudget::current()
                .merge_static_snapshot(prior, env.job_id, progress);
        }
    }
    Ok(resp)
}

fn parse_canonical_ip(addr: &str) -> Option<std::net::IpAddr> {
    addr.parse::<std::net::SocketAddr>()
        .ok()
        .map(|socket| socket.ip().to_canonical())
}

/// Membership words for one published key. Duplicate keys set no new bits, so the
/// row estimate is capped by the key's distinct count where the plan derives one.
pub(crate) fn key_words(
    plan: &PhysicalPlan,
    slot: u32,
    rows: Option<f64>,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> u32 {
    let ndv = plan.schema().fields.get(slot as usize).and_then(|field| {
        goose_exec::planner::cardinality::key_ndv(plan, field.column_id(), catalog)
    });
    let keys = rows.map(|rows| ndv.map_or(rows, |ndv| rows.min(ndv as f64)));
    KeyRange::capacity(keys) as u32
}

pub(crate) fn loopback_endpoints(addrs: &[String]) -> bool {
    !addrs.is_empty()
        && addrs
            .iter()
            .all(|addr| parse_canonical_ip(addr).is_some_and(|ip| ip.is_loopback()))
}

fn same_host_endpoints(sources: &[String], targets: &[String]) -> bool {
    if sources.is_empty() || targets.is_empty() {
        return false;
    }
    if loopback_endpoints(sources) && loopback_endpoints(targets) {
        return true;
    }
    let Some(first) = parse_canonical_ip(&sources[0]) else {
        return false;
    };
    sources
        .iter()
        .chain(targets.iter())
        .all(|addr| parse_canonical_ip(addr) == Some(first))
}

pub fn resolve_wire_compression(
    policy: goose_exec::ShuffleWireCompression,
    object_store: bool,
    worker_addrs: &[String],
    target_addrs: &[String],
) -> goose_exec::ShuffleWireCompression {
    if object_store {
        return goose_exec::ShuffleWireCompression::Always;
    }
    if target_addrs.len() <= 1 {
        return goose_exec::ShuffleWireCompression::Never;
    }
    match policy {
        goose_exec::ShuffleWireCompression::Auto => {
            if same_host_endpoints(worker_addrs, target_addrs) {
                goose_exec::ShuffleWireCompression::Never
            } else {
                goose_exec::ShuffleWireCompression::Auto
            }
        }
        goose_exec::ShuffleWireCompression::Always => goose_exec::ShuffleWireCompression::Always,
        goose_exec::ShuffleWireCompression::Never => goose_exec::ShuffleWireCompression::Never,
    }
}

const DEFAULT_VIRTUAL_SHUFFLE_BUCKETS: usize = 64;
const ADAPTIVE_BUCKETS_PER_TARGET: usize = 4;
const MAX_ADAPTIVE_BUCKETS: usize = 512;

/// Virtual buckets of an exchange with `targets` consumers. Across several consumers the
/// count is a multiple of `targets`, so every consumer owns the same number of buckets.
pub fn shuffle_bucket_count(part: &Partitioning, targets: usize, virtual_buckets: usize) -> usize {
    if targets > 1 {
        virtual_buckets.max(targets).div_ceil(targets) * targets
    } else if matches!(part, Partitioning::Hash(_, n) if *n > 1) {
        virtual_buckets.max(targets)
    } else {
        1
    }
}

/// Scale default virtual buckets for wide exchanges so AQE can split and coalesce
/// work on both direct and object-store shuffles.
pub fn shuffle_bucket_count_for_mode(
    part: &Partitioning,
    targets: usize,
    virtual_buckets: usize,
    _object_store: bool,
) -> usize {
    let effective = if virtual_buckets == DEFAULT_VIRTUAL_SHUFFLE_BUCKETS && targets > 16 {
        targets
            .saturating_mul(ADAPTIVE_BUCKETS_PER_TARGET)
            .min(MAX_ADAPTIVE_BUCKETS)
    } else {
        virtual_buckets
    };
    shuffle_bucket_count(part, targets, effective)
}

/// Returns the Tier-1 coalescing group count `G = ceil(sqrt(N))` when an object-store exchange
/// benefits from two-tier segment coalescing (`N` producer segments -> `G` coalesced segments).
pub fn object_store_coalesce_groups(
    num_producers: usize,
    num_consumers: usize,
    total_bytes: u64,
    min_producers: usize,
    max_cell_bytes: u64,
) -> Option<usize> {
    if min_producers == 0
        || num_producers < min_producers.max(4)
        || num_consumers < 4
        || total_bytes == 0
    {
        return None;
    }
    let cells = (num_producers as u64).saturating_mul(num_consumers as u64);
    let avg_cell_bytes = total_bytes / cells.max(1);
    if avg_cell_bytes > max_cell_bytes {
        return None;
    }
    let groups = (num_producers as f64).sqrt().ceil() as usize;
    Some(groups.clamp(2, num_producers / 2))
}

/// Unified exchange builder covering regular exchanges, overlap edges, AQE `agg_split`, and
/// parallel range `ORDER BY` without static cardinality guessing:
/// - Forced remote (`ShuffleMode::ObjectStore`, or multi-worker topology containing any
///   `--transport tunnel` worker): routes 100% through `object_store` packed segments.
/// - Direct-TCP `ShuffleMode::Auto` with configured `shuffle_uri`: runs on `ShufflePartitionStore`
///   with `overflow_object_store` attached so the worker's three-tier dual-watermark reservoir
///   spills locally first and dynamically overflows to S3 under memory/disk/slot pressure.
/// - Pure `ShuffleMode::DirectTcp` (or `Auto` without `shuffle_uri`): memory + local disk spill.
pub(crate) fn build_stage_outgoing_exchange(
    eid: u64,
    part: Partitioning,
    target_addrs: Vec<String>,
    env: &TcpExecEnv<'_>,
    stream_overlap: bool,
) -> OutgoingExchange {
    let tunnel_involved = env
        .worker_addrs
        .iter()
        .any(|addr| crate::transport::is_tunnel_addr(addr))
        || target_addrs
            .iter()
            .any(|addr| crate::transport::is_tunnel_addr(addr));
    let forced_remote = env.shuffle_spec.cloned().or_else(|| {
        tunnel_involved
            .then(|| env.stages.auto_shuffle_spec.clone())
            .flatten()
    });
    let overflow_remote = if forced_remote.is_none() && !stream_overlap {
        env.stages.auto_shuffle_spec.clone()
    } else {
        None
    };
    let hash_buckets = shuffle_bucket_count_for_mode(
        &part,
        target_addrs.len(),
        env.config.virtual_shuffle_buckets,
        forced_remote.is_some(),
    );
    let wire_compression = resolve_wire_compression(
        env.config.shuffle_wire_compression,
        forced_remote.is_some(),
        env.worker_addrs,
        &target_addrs,
    );
    let mut out = OutgoingExchange::for_targets(
        eid,
        part,
        target_addrs,
        hash_buckets,
        forced_remote,
        wire_compression,
    );
    out.stream_overlap = stream_overlap && out.object_store.is_none();
    out.overflow_object_store = overflow_remote;
    out
}

pub fn run_workers<T: Send>(
    first: &Mutex<Option<DistributedError>>,
    job: u64,
    addrs: &[String],
    n: usize,
    auth: Option<&RpcAuthToken>,
    run: impl Fn(usize, &str) -> Result<T, DistributedError> + Sync,
) -> Result<Vec<T>, DistributedError> {
    run_tasks(
        first,
        || {
            broadcast_job_control(addrs, &WireMessage::CancelJob { job_id: job }, auth);
        },
        addrs.iter().take(n).enumerate(),
        |(i, addr)| run(i, addr),
    )
}

impl TcpExecEnv<'_> {
    pub(crate) fn run_tasks<I: Send, T: Send>(
        &self,
        tasks: impl IntoIterator<Item = I>,
        run: impl Fn(I) -> Result<T, DistributedError> + Sync,
    ) -> Result<Vec<T>, DistributedError> {
        run_tasks(
            &self.stages.failure,
            || {
                self.stages.cancelled.store(true, Ordering::Release);
                broadcast_job_control(
                    &self.roster.opened(),
                    &WireMessage::CancelJob {
                        job_id: self.job_id,
                    },
                    self.auth,
                );
                self.roster.abandon_stages();
            },
            tasks,
            run,
        )
    }
}

pub(crate) fn map_workers<I: Send, T: Send>(
    workers: impl IntoIterator<Item = I>,
    run: impl Fn(I) -> T + Sync,
) -> Vec<T> {
    let mut workers = workers.into_iter();
    let Some(first) = workers.next() else {
        return Vec::new();
    };
    std::thread::scope(|scope| {
        let run = &run;
        let handles: Vec<_> = workers.map(|i| spawn_rpc(scope, move || run(i))).collect();
        std::iter::once(run(first))
            .chain(
                handles
                    .into_iter()
                    .map(|h| h.join().expect("stage worker panicked")),
            )
            .collect()
    })
}

fn run_tasks<I: Send, T: Send>(
    first: &Mutex<Option<DistributedError>>,
    abort: impl Fn() + Sync,
    tasks: impl IntoIterator<Item = I>,
    run: impl Fn(I) -> Result<T, DistributedError> + Sync,
) -> Result<Vec<T>, DistributedError> {
    let results = map_workers(tasks, |i| match run(i) {
        Ok(value) => Some(value),
        Err(error) => {
            let notify = {
                let mut guard = first.lock();
                if guard.is_none() {
                    *guard = Some(error);
                    true
                } else {
                    false
                }
            };
            if notify {
                abort();
            }
            None
        }
    });
    match first.lock().clone() {
        Some(e) => Err(e),
        None => Ok(results.into_iter().flatten().collect()),
    }
}
