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

//! Distributed TCP fragment dispatch, speculation, and sink-stage execution.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_ir::Partitioning;
use goose_vector::RowVector;
use goose_vector::SinkRuntime;
use parking_lot::Mutex;

use crate::Coordinator;
use crate::distributed::DistributedError;
use crate::distributed::cluster::SHARED_EXCHANGE;
use crate::distributed::cluster::StageInputPlan;
use crate::distributed::cluster::TcpExecEnv;
use crate::distributed::cluster::aqe::plan_stage_inputs;
use crate::distributed::cluster::coordinator::ExchangeRunSpec;
use crate::distributed::cluster::coordinator::FragmentDispatchSpec;
use crate::distributed::cluster::coordinator::QueryRows;
use crate::distributed::cluster::coordinator::StagedOutcomes;
use crate::distributed::cluster::coordinator::TcpDispatchSpec;
use crate::distributed::cluster::coordinator::TcpSink;
use crate::distributed::cluster::coordinator::TcpStageResult;
use crate::distributed::cluster::coordinator::WorkerProfiles;
use crate::distributed::cluster::coordinator::constrain_custom_sink_stage;
use crate::distributed::cluster::coordinator::filter_summary_budget;
use crate::distributed::cluster::coordinator::maybe_build_stage_work_lease;
use crate::distributed::cluster::coordinator::rpc::build_stage_outgoing_exchange;
use crate::distributed::cluster::coordinator::rpc::key_words;
use crate::distributed::cluster::coordinator::rpc::loopback_endpoints;
use crate::distributed::cluster::coordinator::run_staged_sink;
use crate::distributed::cluster::encode_stage_scans_for_plan;
use crate::distributed::cluster::speculation::StageRace;
use crate::distributed::cluster::worker_stage_sample;
use crate::distributed::dispatch::StageScanBloom;
use crate::distributed::dispatch::WorkLeaseSpec;
use crate::distributed::partition_store::ExchangeDirectory;
use crate::distributed::protocol::KeyRange;
use crate::distributed::protocol::OutgoingExchange;
use crate::distributed::protocol::WireMessage;
use crate::distributed::pull_stream::PullShuffleConfig;
use crate::distributed::result_stream::ResultPartitionPager;
use crate::distributed::shuffle::DIRECT_BLOOM_MIN_WORDS;
use crate::distributed::transport::DataLaneShuffleFetcher;
use crate::distributed::transport::is_tunnel_addr;
use crate::engine::BoundedBatchCollector;
use crate::memory_pool::MemoryReservation;
use crate::planner::PhysicalPlan;

impl Coordinator {
    pub(crate) fn run_tcp_fragment(
        plan: &PhysicalPlan,
        pipeline: Option<crate::distributed::cluster::stage_dag::PipelineEdge>,
        env: &TcpExecEnv<'_>,
        outgoing: Option<&mut OutgoingExchange>,
        sink: Option<TcpSink<'_>>,
        scan_blooms: &[StageScanBloom],
    ) -> Result<TcpStageResult, DistributedError> {
        Self::run_tcp_fragment_raw(
            plan,
            pipeline,
            env,
            FragmentDispatchSpec {
                outgoing,
                sink,
                scan_blooms,
                parallel_sort: None,
                drain_paged_root: true,
            },
        )
    }

    pub(crate) fn run_tcp_fragment_raw(
        plan: &PhysicalPlan,
        pipeline: Option<crate::distributed::cluster::stage_dag::PipelineEdge>,
        env: &TcpExecEnv<'_>,
        spec: FragmentDispatchSpec<'_>,
    ) -> Result<TcpStageResult, DistributedError> {
        let FragmentDispatchSpec {
            mut outgoing,
            sink,
            scan_blooms,
            parallel_sort,
            drain_paged_root,
        } = spec;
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
                ExchangeRunSpec::plain(producer.exchange, producer.partition, false),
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
        let swapped = crate::distributed::cluster::aqe::swap_committed_build_sides(plan, &env);
        let mut active_plan = swapped.as_ref().unwrap_or(plan);
        let agg_split_stage2;
        if let Some(agg_split) =
            crate::distributed::cluster::aqe::try_plan_agg_skew_split(active_plan, &env)
        {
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
            let ((_, mid_prof, mid_stats), _, mid_tables) = Self::dispatch_tcp(
                &agg_split.stage1_plan,
                &env,
                agg_split.stage1_inputs,
                TcpDispatchSpec {
                    outgoing: Some(mid_out.clone()),
                    stage_scans: None,
                    sink: None,
                    scan_blooms: &[],
                    drain_paged_root: true,
                    ordered_workers: false,
                },
            )?;
            Self::finalize_exchange(
                agg_split.mid_eid,
                &agg_split.mid_partitioning,
                &mid_out,
                &mid_stats,
                mid_tables,
                mid_prof,
                &env,
            )?;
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
            inputs,
            TcpDispatchSpec {
                outgoing: outgoing.as_deref().cloned(),
                stage_scans: None,
                sink,
                scan_blooms,
                drain_paged_root,
                ordered_workers: false,
            },
        )
    }

    pub(crate) fn dispatch_tcp(
        stage_plan: &PhysicalPlan,
        env: &TcpExecEnv<'_>,
        input_plan: StageInputPlan,
        spec: TcpDispatchSpec<'_>,
    ) -> Result<TcpStageResult, DistributedError> {
        let TcpDispatchSpec {
            mut outgoing,
            stage_scans,
            sink,
            scan_blooms,
            drain_paged_root,
            ordered_workers,
        } = spec;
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
        crate::distributed::cluster::join_filter::cap_extended_scan_blooms(
            &mut split_policy.extended_scan_blooms,
        );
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
                if let Some(eid) = crate::distributed::cluster::join_filter::key_source_exchange(
                    stage_plan,
                    *slot as usize,
                ) && let Some(source) = env.stages.completed_exchanges.lock().get(&eid)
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
                    let attempt = crate::distributed::cluster::next_distributed_job_id();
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
                stage_id: if pinned.is_some() { stage_id | crate::distributed::cluster::PREPARED_STAGE } else { stage_id },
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
                tenant: env.config.tenant.clone(),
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

            let mut decode_charge = None;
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
                            let (decoded, charge) = crate::distributed::result_stream::decode(
                                env.stages.coordinator_pool.clone(),
                                batches_bytes.into(),
                            )
                            .map_err(|e| (*e).clone())?;
                            decode_charge = Some(charge);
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
            Ok((
                batches,
                decode_charge,
                stats,
                pull_table,
                outcome,
                profile,
                sample,
            ))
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
        for (bs, mut charge, bstats, ptable, outcome, p, sample) in responses {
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
                            output(batch).map_err(|e| (*e).clone())?;
                        }
                        Ok(())
                    } else {
                        all_batches
                            .extend_reserved(batches, charge.as_mut())
                            .map_err(|e| (*e).clone())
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
                        DataLaneShuffleFetcher::for_tenant(
                            env.auth.cloned(),
                            Some(pool),
                            env.config.tenant.clone(),
                        ),
                        None,
                        env.stages.cancelled.clone(),
                        pull_cfg,
                    );
                    let page_rows = env.config.batch_size.max(4_096);
                    loop {
                        let page = pager.next_page(page_rows).map_err(|e| (*e).clone())?;
                        if page.is_empty() {
                            break;
                        }
                        emit_ordered(page)?;
                    }
                }
            } else {
                pull_tables.extend(ptable);
                all_batches
                    .extend_reserved(bs, charge.as_mut())
                    .map_err(|e| (*e).clone())?;
            }
        }
        if outgoing.is_none() && sink.is_none() && drain_paged_root && !pull_tables.is_empty() {
            let dir = ExchangeDirectory::from_tables(0, 1, std::mem::take(&mut pull_tables))?;
            let pool = env.stages.coordinator_pool.clone();
            let pull_cfg = PullShuffleConfig::for_pool(&pool, 2, false);
            let pager = ResultPartitionPager::open(
                env.job_id,
                &dir,
                pool.clone(),
                DataLaneShuffleFetcher::for_tenant(
                    env.auth.cloned(),
                    Some(pool),
                    env.config.tenant.clone(),
                ),
                None,
                env.stages.cancelled.clone(),
                pull_cfg,
            );
            let page_rows = env.config.batch_size.max(4_096);
            loop {
                let page = pager.next_page(page_rows).map_err(|e| (*e).clone())?;
                if page.is_empty() {
                    break;
                }
                all_batches.extend(page).map_err(|e| (*e).clone())?;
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
                .map_err(|e| (*e).clone())?;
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

    pub(crate) fn exec_tcp_sink_stage(
        plan: &PhysicalPlan,
        env: &TcpExecEnv<'_>,
        sink_runtime: &Arc<dyn SinkRuntime>,
    ) -> Result<QueryRows, DistributedError> {
        let plan = constrain_custom_sink_stage(plan, sink_runtime.as_ref(), env.worker_addrs.len());
        let crate::distributed::cluster::stage_dag::ResolvedRoot {
            plan: stage_plan,
            pipeline,
            scan_blooms,
            ..
        } = crate::distributed::cluster::stage_dag::StageDag::resolve_tcp(
            &plan,
            env,
            Self::can_overlap_pipeline(env),
        )?;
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
