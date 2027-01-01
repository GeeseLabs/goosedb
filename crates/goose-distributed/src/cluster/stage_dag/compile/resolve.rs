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

//! Stage exchange resolution, pipelining candidacy, and TCP execution handoff.

use std::collections::HashMap;
use std::collections::HashSet;

use goose_exec::planner::PhysicalPlan;
use goose_ir::Partitioning;

use crate::DistributedError;
use crate::cluster::Coordinator;
use crate::cluster::SHARED_EXCHANGE;
use crate::cluster::StageExchanges;
use crate::cluster::TcpExecEnv;
use crate::cluster::stage_dag::Build;
use crate::cluster::stage_dag::Inputs;
use crate::cluster::stage_dag::MAX_CONCURRENT_STAGES;
use crate::cluster::stage_dag::Output;
use crate::cluster::stage_dag::ParallelGlobalSortSpec;
use crate::cluster::stage_dag::PipelineEdge;
use crate::cluster::stage_dag::ResolvedRoot;
use crate::cluster::stage_dag::StageDag;
use crate::cluster::stage_dag::StageMemoryEstimate;
use crate::cluster::stage_dag::StageSpec;
use crate::cluster::stage_dag::aqe_broadcast_worthwhile;
use crate::cluster::stage_dag::auto_should_materialize_pipeline_edge;
use crate::cluster::stage_dag::drains_barrier;
use crate::cluster::stage_dag::effective_stage_memory_limit;
use crate::cluster::stage_dag::estimate_plan_memory;
use crate::cluster::stage_dag::max_heavy_concurrent_stages;
use crate::cluster::stage_dag::stage_active_workers;
use crate::protocol::WireMessage;

impl StageDag {
    pub(crate) fn resolve(
        plan: &mut PhysicalPlan,
        workers: usize,
        state: &StageExchanges<'_>,
        layouts: &crate::cluster::stage_layout::Layouts,
        run: &(impl Fn(&PhysicalPlan, u64, Partitioning, bool) -> Result<(), DistributedError> + Sync),
    ) -> Result<(), DistributedError> {
        state.check_aborted()?;
        let (graph, inputs) = Self::compile(
            plan,
            Build {
                state,
                workers,
                tcp: None,
                local_ctes: workers == 1,
            },
        )?;
        let inline: HashMap<u64, usize> = graph
            .stages
            .iter()
            .enumerate()
            .filter(|(_, stage)| stage.gate_by.is_some())
            .map(|(i, stage)| (stage.exchange, i))
            .collect();
        let outputs = graph.run(
            state,
            &inline,
            MAX_CONCURRENT_STAGES,
            &|_, _| true,
            &|mut stage, _, _| {
                goose_exec::planner::build_side::prepare(&mut stage.plan, state.catalog);
                goose_exec::planner::grouping::prepare(&mut stage.plan, state.catalog);
                let single_reader = state.single_reader_outputs.lock().contains(&stage.exchange);
                layouts.check_fragment(
                    &mut stage.plan,
                    if single_reader { 1 } else { workers },
                    state,
                    &mut |p, id, part, track_null_key| run(p, id, part, track_null_key),
                )?;
                layouts.publish(stage.exchange, &stage.partitioning, &stage.plan);
                run(
                    &stage.plan,
                    stage.exchange,
                    stage.partitioning,
                    stage.track_null_key,
                )?;
                Ok(Output::Materialized)
            },
            &|| {},
        )?;
        inputs.prepare(plan, &outputs, &inline, state.catalog);
        layouts.check_fragment(plan, workers, state, &mut |p, id, part, track_null_key| {
            run(p, id, part, track_null_key)
        })?;
        Ok(())
    }

    // A pipelined consumer must drain its sole live edge; filter publication,
    // shared CTEs and promotion decisions all require a completed producer.
    // Supports both single-input unary stages and multi-input HashJoin stages where all build
    // inputs materialize as a Build-Barrier and the sole probe edge streams live (Pipelined-Probe).
    fn pipeline_source(
        &self,
        inputs: &Inputs,
        mut plan: &PhysicalPlan,
        allow_gather_limit: bool,
    ) -> Option<(usize, bool)> {
        if inputs.data.is_empty() {
            return None;
        }
        let mut saw_join = false;
        let mut build_eids: Vec<u64> = Vec::new();
        let gather_limit = allow_gather_limit
            && inputs.data.len() == 1
            && matches!(
                self.stages[inputs.data[0]].partitioning,
                Partitioning::Single
            )
            && matches!(plan, PhysicalPlan::Limit { fetch: Some(_), .. });
        while !matches!(plan, PhysicalPlan::ExchangeSource { .. }) {
            if matches!(plan, PhysicalPlan::Limit { .. }) && !gather_limit {
                return None;
            }
            if let PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                build_side,
                ..
            } = plan
            {
                saw_join = true;
                let (probe, build) = match build_side {
                    goose_exec::planner::BuildSide::Right => (left.as_ref(), right.as_ref()),
                    goose_exec::planner::BuildSide::Left(_) => (right.as_ref(), left.as_ref()),
                };
                // A build side that emits unmatched rows cannot be broadcast-replicated across
                // pipelined probe workers without duplicating unmatched build output.
                let build_emits_unmatched = match build_side {
                    goose_exec::planner::BuildSide::Right => {
                        goose_exec::operators::hash_join::emits_build_after_probe(*join_type)
                    }
                    goose_exec::planner::BuildSide::Left(_) => matches!(
                        join_type,
                        goose_ir::JoinType::Left
                            | goose_ir::JoinType::Full
                            | goose_ir::JoinType::LeftSemi
                            | goose_ir::JoinType::LeftAnti
                            | goose_ir::JoinType::LeftMarkIn
                    ),
                };
                let mut has_bcast_build = false;
                build.visit(&mut |n| {
                    if let PhysicalPlan::ExchangeSource { exchange_id, .. } = n {
                        build_eids.push(*exchange_id);
                        if self.stages.iter().any(|s| {
                            s.exchange == *exchange_id
                                && matches!(s.partitioning, Partitioning::Broadcast)
                        }) {
                            has_bcast_build = true;
                        }
                    }
                });
                if build_emits_unmatched && has_bcast_build {
                    return None;
                }
                plan = probe;
                continue;
            }
            plan = plan.unary_input()?;
        }
        let PhysicalPlan::ExchangeSource {
            exchange_id: probe_eid,
            ..
        } = plan
        else {
            return None;
        };
        if build_eids.contains(probe_eid) {
            return None;
        }
        let matching: Vec<usize> = inputs
            .data
            .iter()
            .copied()
            .filter(|&idx| self.stages[idx].exchange == *probe_eid)
            .collect();
        if matching.len() != 1 {
            return None;
        }
        let source = matching[0];
        let stage = &self.stages[source];
        if matches!(stage.partitioning, Partitioning::Broadcast)
            || inputs.filter_edges.iter().any(|e| e.producer == source)
            || inputs
                .composite_filter_edges
                .iter()
                .any(|e| e.producer == source)
        {
            return None;
        }
        if !saw_join {
            // Unary consumer must have no extra data inputs or scan filter edges.
            if inputs.data.len() != 1
                || !inputs.filter_edges.is_empty()
                || !inputs.composite_filter_edges.is_empty()
            {
                return None;
            }
            return Some((source, false));
        }
        // Build-Barrier + Pipelined-Probe: every non-probe input must be a materialized build
        // exchange (Broadcast or co-partitioned Hash) and probe must not be a Single gather when
        // hash-partitioned builds are present.
        let mut has_hash_build = false;
        for &dep in &inputs.data {
            if dep == source {
                continue;
            }
            let dep_stage = &self.stages[dep];
            if !build_eids.contains(&dep_stage.exchange) {
                return None;
            }
            match dep_stage.partitioning {
                Partitioning::Broadcast => {}
                Partitioning::Hash(..) => has_hash_build = true,
                _ => return None,
            }
        }
        if has_hash_build && !matches!(stage.partitioning, Partitioning::Hash(..)) {
            return None;
        }
        Some((source, true))
    }

    pub fn pipeline_candidates(&self) -> Vec<bool> {
        let mut available: Vec<_> = self.stages.iter().map(StageSpec::can_pipeline).collect();
        // A broadcast source must survive promotion. A declined producer's
        // alternate build can also acquire a key slot and must publish a summary.
        for stage in &self.stages {
            for source in stage
                .promote_from
                .into_iter()
                .chain(stage.on_decline.as_ref().map(|a| a.build))
            {
                available[source] = false;
            }
        }
        available
    }

    pub(crate) fn resolve_tcp(
        plan: &PhysicalPlan,
        env: &TcpExecEnv<'_>,
        overlap: bool,
    ) -> Result<ResolvedRoot, DistributedError> {
        env.stages.check_aborted()?;
        let mut root = plan.clone();
        let (mut graph, inputs) = Self::compile_tcp(&mut root, env)?;
        let single_reader_exchanges = env.stages.single_reader_outputs.lock().clone();
        // Identify root `Exchange(Single) -> Sort` (without an enclosing `Limit` or `Sink`)
        // eligible for sampled range-partitioned parallel global sorting. Rewrite the upstream
        // stage to keep worker-local shards while reservoir-sampling sort keys.
        let parallel_sort = detect_and_prepare_parallel_global_sort(
            &root,
            &inputs,
            &mut graph,
            env.worker_addrs.len(),
            &single_reader_exchanges,
        );
        // A single root cursor can stop its producer as soon as the global
        // LIMIT is satisfied. Other shortcuts lack a stage-wide completion signal.
        let mut pipelines = std::collections::HashSet::new();
        if overlap {
            let mut read_only = true;
            plan.visit(&mut |node| read_only &= !matches!(node, PhysicalPlan::Sink { .. }));
            let discover = env.roster.discovers_members();
            let auto = env.config.stage_execution_mode == goose_ir::StageExecutionMode::Auto;
            let stage_mem_limit = effective_stage_memory_limit(
                env.effective_worker_memory_limit_bytes(),
                env.config.remote_stage_memory_limit_bytes,
            );
            let cluster_workers = env.worker_addrs.len().max(1);
            let mut stage_estimates = Vec::new();
            let mut stage_workers = Vec::new();
            let mut root_est = StageMemoryEstimate::default();
            let mut root_workers = cluster_workers;
            let mut materialized_barriers = vec![false; graph.stages.len()];
            let mut auto_barriers = 0u64;
            if auto {
                let mut exchange_info = HashMap::with_capacity(graph.stages.len());
                stage_estimates.reserve(graph.stages.len());
                stage_workers.reserve(graph.stages.len());
                for stage in &graph.stages {
                    let w = stage_active_workers(&stage.inputs, &graph.stages, cluster_workers);
                    let est =
                        estimate_plan_memory(&stage.plan, w, env.stages.catalog, &exchange_info);
                    exchange_info.insert(stage.exchange, (est, stage.partitioning.clone()));
                    stage_workers.push(w);
                    stage_estimates.push(est);
                }
                root_workers = stage_active_workers(&inputs, &graph.stages, cluster_workers);
                root_est =
                    estimate_plan_memory(&root, root_workers, env.stages.catalog, &exchange_info);
            }
            let root_allowed = !discover || (read_only && graph.stages.len() == 1);
            let mut available = graph.pipeline_candidates();
            let mut protected_source = vec![false; graph.stages.len()];
            // Single-reader stages execute on one worker and must stay materialized rather than
            // entering multi-worker pipelined overlap (either as producer or consumer).
            for (idx, stage) in graph.stages.iter().enumerate() {
                if single_reader_exchanges.contains(&stage.exchange) {
                    available[idx] = false;
                    protected_source[idx] = true;
                }
            }
            for stage in &graph.stages {
                for src in stage
                    .promote_from
                    .into_iter()
                    .chain(stage.on_decline.as_ref().map(|a| a.build))
                    .chain(stage.inputs.filter_edges.iter().map(|e| e.producer))
                    .chain(
                        stage
                            .inputs
                            .composite_filter_edges
                            .iter()
                            .map(|e| e.producer),
                    )
                {
                    protected_source[src] = true;
                }
            }
            for src in inputs
                .filter_edges
                .iter()
                .map(|e| e.producer)
                .chain(inputs.composite_filter_edges.iter().map(|e| e.producer))
            {
                protected_source[src] = true;
            }
            let mut paired_probe = vec![false; graph.stages.len()];
            let can_use_source = |stages: &[StageSpec],
                                  source: usize,
                                  is_join_probe: bool,
                                  cons_inputs: &Inputs,
                                  avail: &[bool],
                                  paired: &[bool]|
             -> bool {
                if paired[source] || protected_source[source] {
                    return false;
                }
                if avail[source] {
                    return true;
                }
                is_join_probe && stages[source].can_pipeline_probe_for(cons_inputs)
            };
            let should_materialize_join_probe =
                |stages: &[StageSpec], source: usize, cons_inputs: &Inputs| -> bool {
                    if !auto || !env.config.aqe_enabled {
                        return false;
                    }
                    let has_hash_build = cons_inputs.data.iter().any(|&dep| {
                        dep != source && matches!(stages[dep].partitioning, Partitioning::Hash(..))
                    });
                    if !has_hash_build {
                        return false;
                    }
                    env.config.aqe_swap_build_ratio > 0 || env.config.aqe_skew_factor > 0
                };
            let mut root_source = root_allowed
                .then(|| graph.pipeline_source(&inputs, &root, env.output.is_some()))
                .flatten()
                .filter(|&(source, is_join)| {
                    can_use_source(
                        &graph.stages,
                        source,
                        is_join,
                        &inputs,
                        &available,
                        &paired_probe,
                    )
                });
            let root_first = !auto || matches!(root, PhysicalPlan::Limit { .. });
            if let Some((source, is_join)) = root_source.filter(|_| root_first) {
                root_source = None;
                let materialize = auto
                    && (auto_should_materialize_pipeline_edge(
                        stage_estimates[source],
                        &graph.stages[source].partitioning,
                        root_est,
                        &root,
                        root_workers,
                        stage_mem_limit,
                        env.config.aqe_enabled,
                    ) || (is_join
                        && should_materialize_join_probe(&graph.stages, source, &inputs)));
                if materialize {
                    available[source] = false;
                    paired_probe[source] = true;
                    materialized_barriers[source] = true;
                    auto_barriers += 1;
                } else {
                    available[source] = false;
                    paired_probe[source] = true;
                    pipelines.insert(graph.stages[source].exchange);
                }
            }
            // Reserve disjoint adjacent pairs. Auto keeps a committed output at the
            // end of each fully draining interior consumer. Its live input is never
            // replayed independently; prior to publication the query can restart.
            for offset in 0..graph.stages.len() {
                // Drain the upstream barrier first in Auto: a grouped exchange
                // can be large even when a later gather has only scalar states.
                let i = if auto {
                    offset
                } else {
                    graph.stages.len() - 1 - offset
                };
                let stage = &graph.stages[i];
                if !available[i] || (auto && (!read_only || !drains_barrier(&stage.plan))) {
                    continue;
                }
                let Some((source, is_join)) =
                    graph.pipeline_source(&stage.inputs, &stage.plan, false)
                else {
                    continue;
                };
                if can_use_source(
                    &graph.stages,
                    source,
                    is_join,
                    &stage.inputs,
                    &available,
                    &paired_probe,
                ) {
                    if auto
                        && (auto_should_materialize_pipeline_edge(
                            stage_estimates[source],
                            &graph.stages[source].partitioning,
                            stage_estimates[i],
                            &graph.stages[i].plan,
                            stage_workers[i],
                            stage_mem_limit,
                            env.config.aqe_enabled,
                        ) || (is_join
                            && should_materialize_join_probe(&graph.stages, source, &stage.inputs)))
                    {
                        if !materialized_barriers[source] {
                            materialized_barriers[source] = true;
                            auto_barriers += 1;
                        }
                        continue;
                    }
                    available[i] = false;
                    available[source] = false;
                    paired_probe[source] = true;
                    pipelines.insert(graph.stages[source].exchange);
                    graph.stages[i].pipeline_source = Some(source);
                }
            }
            if let Some((source, is_join)) = root_source.filter(|&(source, is_join)| {
                can_use_source(
                    &graph.stages,
                    source,
                    is_join,
                    &inputs,
                    &available,
                    &paired_probe,
                )
            }) {
                let materialize = auto
                    && (auto_should_materialize_pipeline_edge(
                        stage_estimates[source],
                        &graph.stages[source].partitioning,
                        root_est,
                        &root,
                        root_workers,
                        stage_mem_limit,
                        env.config.aqe_enabled,
                    ) || (is_join
                        && should_materialize_join_probe(&graph.stages, source, &inputs)));
                if materialize {
                    available[source] = false;
                    paired_probe[source] = true;
                    if !materialized_barriers[source] {
                        materialized_barriers[source] = true;
                        auto_barriers += 1;
                    }
                } else {
                    available[source] = false;
                    paired_probe[source] = true;
                    pipelines.insert(graph.stages[source].exchange);
                }
            }
            if auto && env.config.aqe_enabled && auto_barriers > 0 {
                env.stages.aqe.lock().auto_materialization_barriers += auto_barriers;
            }
            if read_only && auto && !pipelines.is_empty() {
                // Mark the execution before dispatching even an independent sibling.
                (env.mark_live_query)();
            }
        }
        let layouts = crate::cluster::stage_layout::Layouts::new(
            env.config.dispatch_observer.clone(),
            env.job_id,
        );
        let ids: Vec<_> = graph.stages.iter().map(|stage| stage.exchange).collect();
        let inline = graph
            .stages
            .iter()
            .enumerate()
            .filter(|(_, stage)| {
                stage.promote_from.is_some()
                    || stage.on_decline.as_ref().is_some_and(|f| f.promote)
                    || stage.gate_by.is_some()
            })
            .map(|(i, stage)| (stage.exchange, i))
            .collect();
        let worker_cores = env
            .config
            .distributed_worker_cores
            .unwrap_or(env.config.num_drivers);
        let max_heavy = max_heavy_concurrent_stages(worker_cores);
        let outputs = graph.run(
            env.stages,
            &inline,
            max_heavy,
            &|stage, outputs| {
                let Some(limit) = stage.observed_limit else {
                    return true;
                };
                // Both guards observe committed dependencies before dispatch. If
                // declined, a peer waiting solely for this filter is immediately ready.
                let rows = match &stage.plan {
                    PhysicalPlan::Scan { spec } => {
                        let mut scan = spec.clone();
                        let domains = stage
                            .inputs
                            .filter_edges
                            .iter()
                            .filter_map(|edge| match &outputs[edge.producer] {
                                Output::Filters(domains, _) => domains
                                    .iter()
                                    .find(|(slot, _)| *slot == edge.producer_slot)
                                    .map(|(_, domain)| {
                                        let _ = domain.attach_kind(
                                            &mut scan,
                                            edge.column,
                                            edge.kind,
                                            env.stages.catalog,
                                        );
                                        domain
                                    }),
                                _ => None,
                            })
                            .collect::<Vec<_>>();
                        crate::cluster::join_filter::applied_scan_rows(
                            &scan,
                            env.stages.catalog,
                            domains.into_iter(),
                        )
                    }
                    PhysicalPlan::HashJoin {
                        left,
                        right,
                        join_type,
                        ..
                    } => match if *join_type == goose_ir::JoinType::LeftSemi {
                        right
                    } else {
                        left
                    }
                    .as_ref()
                    {
                        PhysicalPlan::ExchangeSource { exchange_id, .. }
                            if !inline
                                .get(exchange_id)
                                .is_some_and(|&i| matches!(outputs[i], Output::Inline(..))) =>
                        {
                            env.stages
                                .completed_exchanges
                                .lock()
                                .get(exchange_id)
                                .map(|ce| ce.total_rows as f64)
                        }
                        _ => None,
                    },
                    _ => None,
                };
                rows.is_some_and(|rows| rows < limit)
            },
            &|stage, enabled, scan_blooms| {
                let mut plan = stage.plan;
                if let Some((producer, witness)) = stage.witness {
                    // Retain the ordinary streaming join under a small configured
                    // pool or for a large committed candidate. Only key membership
                    // reaches each witness shard; candidate payloads stay owned.
                    let budget = env
                        .config
                        .memory_limit_bytes
                        .map_or(u64::MAX, |b| (b / 8) as u64)
                        .min(env.config.aqe_broadcast_join_threshold_bytes)
                        .min(16 << 20);
                    let admitted = env
                        .stages
                        .completed_exchanges
                        .lock()
                        .get(&producer)
                        .is_some_and(|ce| {
                            budget > 0
                                && ce.is_hash()
                                && !ce.is_broadcast()
                                && ce.total_bytes <= budget
                        });
                    if admitted {
                        plan = witness
                            .summarize(plan)
                            .map_err(|e| DistributedError::new(e.code, e.message.clone()))?;
                    }
                }
                let promoted = if let Some(i) = stage.promote_from {
                    let eid = ids[i];
                    let limit = goose_ir::stats::effective_broadcast_threshold(
                        env.config.aqe_broadcast_join_threshold_bytes,
                        env.effective_worker_memory_limit_bytes(),
                        env.worker_addrs.len(),
                    )
                    .min(env.replication_budget());
                    let small = if limit > 0 {
                        let completed = env.stages.completed_exchanges.lock();
                        completed.get(&eid).is_some_and(|ce| {
                            let build_est =
                                goose_ir::stats::hash_table_bytes(ce.total_bytes, ce.total_rows);
                            let probe_bytes =
                                goose_exec::planner::cardinality::estimated_filter_rows(
                                    &plan,
                                    env.stages.catalog,
                                )
                                .map(|rows| {
                                    goose_ir::stats::estimated_bytes(
                                        rows,
                                        plan.schema().nominal_row_bytes(),
                                    )
                                })
                                .or_else(|| {
                                    let exchange_info: HashMap<
                                        u64,
                                        (StageMemoryEstimate, Partitioning),
                                    > = completed
                                        .iter()
                                        .map(|(&id, stats)| {
                                            (
                                                id,
                                                (
                                                    StageMemoryEstimate {
                                                        stateful_bytes_per_worker: 0,
                                                        output_rows: Some(stats.total_rows as f64),
                                                        output_bytes: Some(stats.total_bytes),
                                                        has_stateful_op: false,
                                                        low_confidence: false,
                                                    },
                                                    Partitioning::Single,
                                                ),
                                            )
                                        })
                                        .collect();
                                    estimate_plan_memory(
                                        &plan,
                                        env.worker_addrs.len(),
                                        env.stages.catalog,
                                        &exchange_info,
                                    )
                                    .output_bytes
                                });
                            build_est <= limit
                                && aqe_broadcast_worthwhile(
                                    env.config.cost_profile.exchange_weights(),
                                    ce.total_bytes,
                                    build_est,
                                    limit,
                                    env.worker_addrs.len(),
                                    probe_bytes,
                                )
                        })
                    } else {
                        false
                    };
                    if small {
                        crate::cluster::aqe::promote_exchange_to_broadcast(eid, env)?;
                        env.stages.replicated.lock().insert(eid);
                        layouts.promoted(eid);
                        env.stages.aqe.lock().broadcast_promotions += 1;
                    } else {
                        env.stages.aqe.lock().broadcast_declines += 1;
                    }
                    small
                } else {
                    false
                };
                if promoted {
                    return Ok(Output::Inline(plan, scan_blooms));
                }
                let mut pipeline = stage.pipeline;
                let single_reader = env
                    .stages
                    .single_reader_outputs
                    .lock()
                    .contains(&stage.exchange);
                if !single_reader {
                    layouts.check(&mut plan, &mut pipeline, env)?;
                }
                layouts.publish(stage.exchange, &stage.partitioning, &plan);
                if pipelines.contains(&stage.exchange) {
                    return Ok(Output::Pipeline(PipelineEdge {
                        plan,
                        partition: stage.partitioning,
                        exchange: stage.exchange,
                        scan_blooms,
                    }));
                }
                let filter_keys: Vec<(u32, bool)> = if enabled {
                    stage
                        .key_slots
                        .iter()
                        .map(|k| (k.slot, k.want_membership))
                        .collect()
                } else {
                    Vec::new()
                };
                let composite_keys: Vec<Vec<u32>> = if enabled {
                    stage.composite_key_slots
                } else {
                    Vec::new()
                };
                let (keys, composites) = Coordinator::run_and_record_exchange(
                    &plan,
                    crate::cluster::coordinator::ExchangeRunSpec {
                        eid: stage.exchange,
                        part: stage.partitioning,
                        filter_keys: &filter_keys,
                        composite_keys: &composite_keys,
                        sort_sample_exprs: &stage.sort_sample_exprs,
                        track_null_key: stage.track_null_key,
                    },
                    pipeline,
                    &scan_blooms,
                    env,
                )?;
                Ok(if !filter_keys.is_empty() || !composite_keys.is_empty() {
                    Output::Filters(
                        keys.into_iter().map(|(s, k)| (s, k.into())).collect(),
                        composites.into_iter().map(|(s, k)| (s, k.into())).collect(),
                    )
                } else {
                    Output::Materialized
                })
            },
            &|| {
                crate::cluster::broadcast_job_control(
                    &env.roster.opened(),
                    &WireMessage::CancelJob { job_id: env.job_id },
                    env.auth,
                );
                env.roster.abandon_stages();
            },
        )?;
        let scan_blooms = inputs.prepare(&mut root, &outputs, &inline, env.stages.catalog);
        let mut pipeline = outputs.into_iter().find_map(|out| match out {
            Output::Pipeline(edge) => Some(edge),
            _ => None,
        });
        layouts.check(&mut root, &mut pipeline, env)?;
        Ok(ResolvedRoot {
            plan: root,
            pipeline,
            scan_blooms,
            parallel_sort,
        })
    }
}

fn detect_and_prepare_parallel_global_sort(
    root: &PhysicalPlan,
    root_inputs: &Inputs,
    graph: &mut StageDag,
    cluster_workers: usize,
    single_reader_exchanges: &HashSet<u64>,
) -> Option<ParallelGlobalSortSpec> {
    if cluster_workers <= 1 {
        return None;
    }
    let sort_node = match root {
        PhysicalPlan::Sort { .. } => root,
        PhysicalPlan::Project { input, .. }
            if matches!(input.as_ref(), PhysicalPlan::Sort { .. }) =>
        {
            input.as_ref()
        }
        _ => return None,
    };
    let PhysicalPlan::Sort { input, exprs } = sort_node else {
        return None;
    };
    if exprs.is_empty()
        || exprs.len() > crate::range_sort::MAX_SORT_SAMPLE_COLS
        || !exprs.iter().all(|e| e.expr.is_infallible())
    {
        return None;
    }
    let PhysicalPlan::ExchangeSource {
        exchange_id: upstream_eid,
        schema: upstream_schema,
        ..
    } = input.as_ref()
    else {
        return None;
    };
    if *upstream_eid & SHARED_EXCHANGE != 0 || single_reader_exchanges.contains(upstream_eid) {
        return None;
    }
    let mut root_refs = 0usize;
    root.visit(&mut |n| {
        if let PhysicalPlan::ExchangeSource { exchange_id, .. } = n
            && *exchange_id == *upstream_eid
        {
            root_refs += 1;
        }
    });
    if root_refs != 1 || root_inputs.data.len() != 1 {
        return None;
    }
    let stage_idx = root_inputs.data[0];
    let stage = graph.stages.get(stage_idx)?;
    if stage.exchange != *upstream_eid
        || !matches!(stage.partitioning, Partitioning::Single)
        || stage.promote_from.is_some()
        || stage.on_decline.is_some()
        || stage.gate_by.is_some()
        || stage.is_gate
        || !stage.key_slots.is_empty()
        || !stage.composite_key_slots.is_empty()
        || stage.track_null_key
        || matches!(
            stage.plan,
            PhysicalPlan::Values { .. } | PhysicalPlan::OrderedProducer { .. }
        )
    {
        return None;
    }
    // Verify no other stage in the DAG consumes `stage_idx`.
    let consumed_elsewhere = graph.stages.iter().enumerate().any(|(i, s)| {
        i != stage_idx
            && (s.inputs.data.contains(&stage_idx)
                || s.promote_from == Some(stage_idx)
                || s.inputs
                    .filter_edges
                    .iter()
                    .any(|e| e.producer == stage_idx)
                || s.inputs
                    .composite_filter_edges
                    .iter()
                    .any(|e| e.producer == stage_idx))
    });
    if consumed_elsewhere {
        return None;
    }
    // Only parallelize when the upstream stage itself executes across multiple workers.
    if stage_active_workers(&stage.inputs, &graph.stages, cluster_workers) <= 1 {
        return None;
    }
    let stage_mut = &mut graph.stages[stage_idx];
    stage_mut.partitioning = Partitioning::RoundRobin(cluster_workers);
    stage_mut.sort_sample_exprs = exprs.clone();
    Some(ParallelGlobalSortSpec {
        upstream_eid: *upstream_eid,
        upstream_schema: upstream_schema.clone(),
        sort_exprs: exprs.clone(),
    })
}
