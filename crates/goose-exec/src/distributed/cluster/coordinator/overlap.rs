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

//! Pipelined producer-consumer overlap and sampled range global-sort orchestration.

use std::panic::AssertUnwindSafe;
use std::panic::catch_unwind;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use goose_ir::Partitioning;

use crate::Coordinator;
use crate::config::StageExecutionMode;
use crate::distributed::DistributedError;
use crate::distributed::cluster::StageInputPlan;
use crate::distributed::cluster::TcpExecEnv;
use crate::distributed::cluster::aqe::plan_stage_inputs;
use crate::distributed::cluster::broadcast_job_control;
use crate::distributed::cluster::coordinator::TcpDispatchSpec;
use crate::distributed::cluster::coordinator::TcpSink;
use crate::distributed::cluster::coordinator::TcpStageResult;
use crate::distributed::cluster::coordinator::replace_exchange_source;
use crate::distributed::cluster::coordinator::rpc::build_stage_outgoing_exchange;
use crate::distributed::cluster::coordinator::rpc::run_workers;
use crate::distributed::cluster::encode_stage_scans_for_plan;
use crate::distributed::cluster::exchange_stream::CompletedExchange;
use crate::distributed::dispatch::StageScanBloom;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::OutgoingExchange;
use crate::distributed::protocol::WireMessage;
use crate::distributed::transport::is_tunnel_addr;
use crate::distributed::transport::send_rpc;
use crate::distributed::transport::spawn_rpc;
use crate::planner::PhysicalPlan;

fn overlap_producer_panicked() -> DistributedError {
    DistributedError::internal("Overlap producer stage panicked")
}

struct OverlapStageGuard<'a> {
    job_id: u64,
    workers: &'a [String],
    roster: &'a crate::distributed::cluster::stage_recovery::StageRoster<'a>,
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

impl Coordinator {
    pub(crate) fn can_overlap_pipeline(env: &TcpExecEnv<'_>) -> bool {
        (match env.config.stage_execution_mode {
            StageExecutionMode::Auto => env.config.pipeline_overlap_enabled,
            StageExecutionMode::Interactive => true,
            StageExecutionMode::Batch => false,
        }) && env.shuffle_spec.is_none()
            && env.worker_addrs.len() > 1
            && !env.worker_addrs.iter().any(|addr| is_tunnel_addr(addr))
    }

    pub(crate) fn run_with_overlap_producer(
        producer: crate::distributed::cluster::stage_dag::PipelineEdge,
        cons_plan: &PhysicalPlan,
        outgoing: Option<OutgoingExchange>,
        env: &TcpExecEnv<'_>,
        sink: Option<TcpSink<'_>>,
        cons_scan_blooms: &[StageScanBloom],
        drain_paged_root: bool,
    ) -> Result<TcpStageResult, DistributedError> {
        let single_file_consumer = sink.is_some_and(|s| s.single_file);
        let terminal = outgoing.is_none();
        let crate::distributed::cluster::stage_dag::PipelineEdge {
            plan: resolved_prod,
            partition: part,
            exchange: eid,
            scan_blooms: prod_scan_blooms,
        } = producer;
        // The live edge starts at this producer; its own inputs are already committed.
        let resolved_prod =
            crate::distributed::cluster::aqe::swap_committed_build_sides(&resolved_prod, env)
                .unwrap_or(resolved_prod);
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
                inputs,
                TcpDispatchSpec {
                    outgoing,
                    stage_scans: Some(consumer_scans),
                    sink,
                    scan_blooms: cons_scan_blooms,
                    drain_paged_root,
                    ordered_workers: false,
                },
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
                if ce.is_broadcast() {
                    for specs in &mut per_worker {
                        specs.push(IncomingExchangeSpec::assigned(
                            other_eid,
                            1,
                            true,
                            ce.broadcast_buckets.clone(),
                        ));
                    }
                } else if ce.is_hash() && ce.num_buckets == probe_buckets.num_buckets {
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
                crate::distributed::cluster::aqe::attach_committed_runs(
                    &mut per_worker,
                    &completed,
                    env.worker_addrs,
                );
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
                            stage_id: stage_id | crate::distributed::cluster::PREPARED_STAGE,
                            reserve,
                            tenant: env.config.tenant.clone(),
                            deadline: env.config.query_deadline,
                        };
                        match send_rpc(addr, &request).map_err(|e| (*e).clone())? {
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
            let ((_, profile, stats), _, pull_tables) = Self::dispatch_tcp(
                &resolved_prod,
                env,
                prod_inputs,
                TcpDispatchSpec {
                    outgoing: Some(prod_out.clone()),
                    stage_scans: Some(producer_scans),
                    sink: None,
                    scan_blooms: &prod_scan_blooms,
                    drain_paged_root: true,
                    ordered_workers: false,
                },
            )?;
            Self::finalize_exchange(eid, &part, &prod_out, &stats, pull_tables, profile, env)?;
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
            .map(|_| crate::distributed::cluster::next_distributed_job_id())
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
                            prod_inputs,
                            TcpDispatchSpec {
                                outgoing: Some(prod_out_ref.clone()),
                                stage_scans: Some(producer_scans),
                                sink: None,
                                scan_blooms: prod_blooms_ref,
                                drain_paged_root: true,
                                ordered_workers: false,
                            },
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

    pub(crate) fn run_sampled_range_global_sort(
        root_plan: &PhysicalPlan,
        spec: &crate::distributed::cluster::stage_dag::ParallelGlobalSortSpec,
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
        let splitters = if workers > 1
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
            // Small input, identical sort keys, or single worker:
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
            crate::distributed::cluster::aqe::attach_committed_runs(
                &mut single_inputs.per_worker_specs,
                &env.stages.completed_exchanges.lock(),
                env.worker_addrs,
            );
            return Self::dispatch_tcp(
                root_plan,
                env,
                single_inputs,
                TcpDispatchSpec {
                    outgoing: None,
                    stage_scans: None,
                    sink: None,
                    scan_blooms,
                    drain_paged_root,
                    ordered_workers: false,
                },
            );
        }

        let num_parts = (splitters.len() + 1).min(workers);
        let range_eid = crate::distributed::cluster::next_distributed_job_id();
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
            let mut plan = crate::distributed::cluster::aqe::build_default_stage_inputs(
                &[spec.upstream_eid],
                workers,
                &guard,
            );
            crate::distributed::cluster::aqe::attach_committed_runs(
                &mut plan.per_worker_specs,
                &guard,
                env.worker_addrs,
            );
            plan
        };
        for specs in &mut repart_inputs.per_worker_specs {
            env.roster.refresh_inputs(env, specs)?;
        }
        let ((_, mut repart_prof, repart_stats), _, repart_tables) = Self::dispatch_tcp(
            &repart_plan,
            env,
            repart_inputs,
            TcpDispatchSpec {
                outgoing: Some(range_out.clone()),
                stage_scans: None,
                sink: None,
                scan_blooms: &[],
                drain_paged_root: true,
                ordered_workers: false,
            },
        )?;
        repart_prof
            .operator
            .push_str(&format!(" [range-partitioned sort {num_parts}w]"));
        Self::finalize_exchange(
            range_eid,
            &range_part,
            &range_out,
            &repart_stats,
            repart_tables,
            repart_prof,
            env,
        )?;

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
        crate::distributed::cluster::aqe::attach_committed_runs(
            &mut sort_inputs.per_worker_specs,
            &env.stages.completed_exchanges.lock(),
            env.worker_addrs,
        );
        Self::dispatch_tcp(
            &parallel_root,
            env,
            sort_inputs,
            TcpDispatchSpec {
                outgoing: None,
                stage_scans: None,
                sink: None,
                scan_blooms,
                drain_paged_root,
                ordered_workers: true,
            },
        )
    }
}
