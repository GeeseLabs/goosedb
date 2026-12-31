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

//! Planned SQL execution, sample loads, worker dispatch, and result-cache integration.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::PhysicalPlan;
use goose_ir::ErrorCode;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::display::ExplainNode;
use goose_lakehouse::SinkCommitSummary;
use goose_sql::ExplainOptions;
use goose_sql::SqlStatement;
use goose_vector::RowVector;

use crate::ControlError;
use crate::ControlPlane;
use crate::QueryExecutionResponse;
use crate::RboTraceDto;
use crate::RoutingMode;
use crate::WorkerLifecycleState;
use crate::aggregate_bytes_scanned;
use crate::execution::explain::ExplainAnalyzeInput;
use crate::execution::explain::ExplainOnlyInput;
use crate::execution::explain::FinalizePlanRequest;
use crate::execution::explain::build_explain_only_response;
use crate::execution::explain::format_explain_analyze;
use crate::execution::explain::render_explain_plans;
use crate::execution::sink::CatalogSinkCommitter;
use crate::execution::sink::PreparedDurableSink;
use crate::execution::sink::SinkRegistration;
use crate::execution::sink::stateless_temp_error;
use crate::execution::summarize_batches;
use crate::metrics::PlanningPhase;
use crate::metrics::PlanningPhases;
use crate::planning::PreparedSql;
use crate::planning::PreparedStatement;
use crate::routing;

#[derive(Clone, Copy)]
pub(crate) enum ExecutionDispatch<'a> {
    Auto,
    FixedWorkers {
        addrs: &'a [String],
        oom_retry: bool,
        reason: &'static str,
    },
}

pub(crate) struct SqlExecContext<'a> {
    pub(crate) query_id: &'a str,
    pub(crate) scheduling_tenant: &'a goose_ir::TenantTag,
    pub(crate) max_rows: Option<usize>,
    pub(crate) started_ns: u64,
    pub(crate) chosen_route: &'a mut RoutingMode,
    pub(crate) cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    pub(crate) track_job: bool,
    pub(crate) dispatch: ExecutionDispatch<'a>,
    pub(crate) stage_create: bool,
    pub(crate) max_scan_bytes: Option<u64>,
    pub(crate) evicted_workers: &'a std::cell::Cell<usize>,
    pub(crate) phases: &'a PlanningPhases,
    pub(crate) cache_hint: Option<Option<crate::result_cache::ResultCacheKey>>,
}

struct LocatedPlan {
    explain_mode: Option<ExplainOptions>,
    logical_tree: Option<Box<ExplainNode>>,
    opt_plan: LogicalPlan,
    cardinality: Option<goose_exec::CardinalityProfile>,
    join_trace: (
        Option<goose_optimizer::JoinTrace>,
        goose_optimizer::JoinTrace,
    ),
    temp_opt_tree: Option<ExplainNode>,
    rbo_trace: Vec<RboTraceDto>,
    phys_plan: PhysicalPlan,
    choices: Vec<String>,
    out_schema: Schema,
    exec_cfg: ExecutionConfig,
    routing_mode: RoutingMode,
    catalog_snapshot: HashMap<String, Arc<dyn goose_io::TableSource>>,
    sink_post_commit: Option<Box<SinkRegistration>>,
    sink_runtime_override: Option<Arc<dyn goose_vector::SinkRuntime>>,
    staged_commit: Option<Arc<CatalogSinkCommitter>>,
    temp_sink: Option<goose_ir::SinkSpec>,
    cache_key: Option<crate::result_cache::ResultCacheKey>,
}

impl ControlPlane {
    pub(crate) fn execute_sql_inner(
        &self,
        prepared: PreparedStatement,
        ctx: SqlExecContext<'_>,
    ) -> exn::Result<(QueryExecutionResponse, Option<Box<SinkRegistration>>), ControlError> {
        match prepared {
            PreparedStatement::Plan(plan) => self.execute_planned_sql_inner(plan, ctx),
            PreparedStatement::Direct(SqlStatement::LoadSample(spec)) => {
                self.execute_sample_load_inner(&spec, ctx)
            }
            PreparedStatement::Direct(stmt) => {
                *ctx.chosen_route = RoutingMode::LocalScaleUp;
                if ctx.track_job {
                    self.jobs
                        .routed(ctx.query_id, RoutingMode::LocalScaleUp, 0, None, "direct")?;
                }
                self.execute_direct_statement(
                    ctx.query_id,
                    stmt,
                    ctx.max_rows,
                    ctx.started_ns,
                    ctx.cancel.as_ref(),
                )
                .map(|response| (response, None))
            }
        }
    }

    pub(crate) fn execute_planned_sql_inner(
        &self,
        mut prepared: PreparedSql,
        ctx: SqlExecContext<'_>,
    ) -> exn::Result<(QueryExecutionResponse, Option<Box<SinkRegistration>>), ControlError> {
        let runs = prepared.explain.is_none_or(|options| options.analyze);
        let created = match &mut prepared.sink {
            Some(spec) if runs => self
                .catalog
                .read_session()
                .create_assigned_table(spec, &prepared.optimized.plan.schema())
                .map_err(ControlError::from_dataframe)?,
            _ => None,
        };
        let result = self.execute_located_plan(prepared, ctx);
        let note = goose_session::context::settle_created_table(created, result.is_ok());
        match (result, note) {
            (Err(error), Some(note)) => {
                let mut noted = (*error).clone();
                noted.message = format!("{}. {note}", noted.message);
                if let Some(report) = &mut noted.report {
                    report.message = noted.message.clone();
                }
                Err(error.raise(noted))
            }
            (result, _) => result,
        }
    }

    fn execute_located_plan(
        &self,
        prepared: PreparedSql,
        ctx: SqlExecContext<'_>,
    ) -> exn::Result<(QueryExecutionResponse, Option<Box<SinkRegistration>>), ControlError> {
        let target_workers = match ctx.dispatch {
            ExecutionDispatch::FixedWorkers { addrs, .. } => addrs.len(),
            _ => 1,
        };
        let estimated_scan_bytes = prepared.bytes;
        if let Some(cap) = ctx.max_scan_bytes.filter(|&cap| estimated_scan_bytes > cap) {
            exn::bail!(ControlError::new(
                ErrorCode::QuotaExceeded,
                format!(
                    "Estimated scan of {estimated_scan_bytes} bytes exceeds max_scan_bytes {cap}"
                )
            ));
        }

        // Resolve the cache key completely outside the CatalogState read lock so
        // filesystem/object-store stamp probes never block concurrent catalog writers.
        struct CacheCatalogStamp {
            catalog_revision: u64,
            adhoc_epoch: u64,
            sources: HashMap<String, Arc<dyn goose_io::TableSource>>,
        }
        let mut pre_resolved_cache_key: Option<crate::result_cache::ResultCacheKey> = None;
        let mut cache_validation: Option<CacheCatalogStamp> = None;
        let ambient_exceeded = goose_vector::ScanByteBudget::current()
            .remaining()
            .is_some_and(|rem| estimated_scan_bytes > rem);
        let sandbox_bypasses_cache = self
            .catalog
            .read_session()
            .sandbox()
            .bypasses_result_cache();
        if self.result_cache.is_active()
            && !sandbox_bypasses_cache
            && prepared.sink.is_none()
            && prepared.explain.is_none()
            && !ambient_exceeded
        {
            match ctx.cache_hint {
                // A live stream is consumed once and never materialized.
                _ if ctx.track_job && self.jobs.live_output(ctx.query_id).is_some() => {
                    self.result_cache.record_bypass();
                }
                Some(key) => {
                    pre_resolved_cache_key = key;
                }
                None => {
                    let (probe, validation) = {
                        let live = prepared
                            .discovery_snapshot
                            .is_none()
                            .then(|| self.catalog.read_state());
                        let state = prepared
                            .discovery_snapshot
                            .as_deref()
                            .or(live.as_deref())
                            .expect("execution catalog");
                        let pre_schema = prepared.optimized.plan.schema();
                        let pre_catalog =
                            self.catalog_for_plan(&state.session, &prepared.optimized.plan, false)?;
                        let probe = self.extract_result_cache_probe(
                            prepared.evaluated_statement_clock,
                            &prepared.optimized.plan,
                            &pre_schema,
                            state,
                            &pre_catalog,
                        );
                        let validation = CacheCatalogStamp {
                            catalog_revision: state.session.catalog_revision,
                            adhoc_epoch: state.adhoc_epoch,
                            sources: pre_catalog,
                        };
                        (probe, validation)
                    };
                    if let Some(key) = probe.and_then(|p| p.compute_key(&self.global)) {
                        if let Some(cached) = self.result_cache.get(&key) {
                            *ctx.chosen_route = RoutingMode::LocalScaleUp;
                            return Ok((
                                self.finish_cached_response(
                                    ctx.query_id,
                                    &cached,
                                    ctx.max_rows,
                                    ctx.started_ns,
                                    ctx.track_job,
                                )?,
                                None,
                            ));
                        }
                        pre_resolved_cache_key = Some(key);
                        cache_validation = Some(validation);
                    } else {
                        self.result_cache.record_bypass();
                    }
                }
            }
        }

        let referenced_tables = prepared.referenced_tables;
        let located = {
            let live = prepared
                .discovery_snapshot
                .is_none()
                .then(|| self.catalog.read_state());
            let state = prepared
                .discovery_snapshot
                .as_deref()
                .or(live.as_deref())
                .expect("execution catalog");
            let guard = &state.session;
            let resolved_cache_key = match (pre_resolved_cache_key, cache_validation) {
                (Some(key), Some(stamp)) => {
                    let effective = guard.effective_catalog();
                    let still_valid = state.session.catalog_revision == stamp.catalog_revision
                        && state.adhoc_epoch == stamp.adhoc_epoch
                        && stamp.sources.iter().all(|(name, src)| {
                            effective.get(name).is_some_and(|cur| Arc::ptr_eq(cur, src))
                        });
                    still_valid.then_some(key)
                }
                (key, None) => key,
                (None, Some(_)) => None,
            };
            let PreparedSql {
                admission_trace,
                discovery_snapshot: _,
                explain: explain_mode,
                logical_tree,
                optimized: opt_res,
                sink,
                bytes: est_bytes,
                ..
            } = prepared;
            let dry_run = explain_mode.is_some_and(|o| !o.analyze);
            let plan = &opt_res.plan;
            let routing_sink = sink
                .as_deref()
                .filter(|spec| spec.format != SinkFormat::Memory);
            if self.mode == "serve"
                && sink
                    .as_ref()
                    .is_some_and(|spec| spec.format == SinkFormat::Memory)
                && !dry_run
            {
                exn::bail!(stateless_temp_error());
            }

            let admission_trace = admission_trace.map(std::cell::RefCell::new);
            let roster = goose_io::execution_log::enabled().then(|| self.cluster.list_workers());
            let target = routing::RouteTarget {
                plan,
                sink: routing_sink,
                bytes: est_bytes,
            };
            let (routing_mode, mode) = if dry_run {
                self.preview_route(target, state, admission_trace.as_ref())
            } else {
                match ctx.dispatch {
                    ExecutionDispatch::FixedWorkers { addrs, .. }
                        if !addrs.is_empty()
                            && self.scan_credit_available(addrs)
                            && state.can_distribute(plan, routing_sink) =>
                    {
                        (
                            RoutingMode::DistributedCluster,
                            ExecutionMode::DistributedTcp {
                                worker_addrs: addrs.to_vec(),
                            },
                        )
                    }
                    ExecutionDispatch::FixedWorkers { .. } => {
                        (RoutingMode::LocalScaleUp, ExecutionMode::Local)
                    }
                    ExecutionDispatch::Auto => {
                        let (routing, worker_addrs) =
                            self.choose_routing(target, state, roster.as_deref());
                        let mode = match routing {
                            RoutingMode::LocalScaleUp => ExecutionMode::Local,
                            RoutingMode::DistributedCluster => {
                                ExecutionMode::DistributedTcp { worker_addrs }
                            }
                        };
                        (routing, mode)
                    }
                }
            };
            // Check the final plan too. Its catalog or scan-credit support may
            // have changed while the job waited for capacity.
            if routing_mode == RoutingMode::LocalScaleUp
                && !dry_run
                && let Some(limit) = self
                    .cluster
                    .pool
                    .get()
                    .and_then(|p| p.cfg.max_local_scan_bytes)
                && est_bytes > limit
            {
                exn::bail!(ControlError::new(
                    ErrorCode::QuotaExceeded,
                    format!(
                        "Estimated scan of {est_bytes} bytes exceeds the coordinator max_local_scan_bytes limit of {limit}. This plan requires workers. Check for local-only inputs, worker capacity and scan credit support"
                    )
                ));
            }
            let reason = match ctx.dispatch {
                _ if dry_run => "explain",
                ExecutionDispatch::Auto => "automatic",
                ExecutionDispatch::FixedWorkers { addrs, .. }
                    if !addrs.is_empty() && routing_mode == RoutingMode::LocalScaleUp =>
                {
                    "local_only"
                }
                ExecutionDispatch::FixedWorkers { reason, .. } => reason,
            };
            goose_io::execution_log::event("scheduling_decision", || {
                let addrs: &[String] = match &mode {
                    ExecutionMode::DistributedTcp { worker_addrs } => worker_addrs,
                    _ => &[],
                };
                let candidates: Vec<_> = roster.as_deref().unwrap_or_default().iter().map(|w| serde_json::json!({
                    "worker_id": w.worker_id, "instance_id": w.instance_id, "state": w.state, "rpc_addr": w.rpc_addr,
                    "excluded_reason": w.offline_reason, "selected": addrs.contains(&w.rpc_addr),
                    "last_heartbeat_ms": w.last_heartbeat_ms
                })).collect();
                serde_json::json!({
                    "job_id": ctx.query_id, "needed_workers": addrs.len(), "candidates": candidates,
                    "needed_workers_source": match ctx.dispatch {
                        ExecutionDispatch::Auto => "automatic_routing",
                        ExecutionDispatch::FixedWorkers { .. } => "admission_lease"
                    },
                    "estimated_scan_bytes": est_bytes, "route": routing_mode, "routing_reason": reason
                })
            });
            if let (Some(roster), ExecutionMode::DistributedTcp { worker_addrs }) = (&roster, &mode)
                && roster.iter().any(|w| w.offline_reason.is_some())
                && worker_addrs.len() < roster.len()
            {
                goose_io::execution_log::warning("worker_unavailable_at_dispatch", || {
                    serde_json::json!({
                        "job_id": ctx.query_id, "registered_workers": roster.len(), "selected_workers": worker_addrs.len(),
                        "unavailable": roster.iter().filter_map(|w| w.offline_reason.map(|reason| serde_json::json!({
                            "worker_id": w.worker_id, "reason": reason
                        }))).collect::<Vec<_>>()
                    })
                });
            }
            *ctx.chosen_route = routing_mode;
            if ctx.track_job {
                let count = match &mode {
                    ExecutionMode::DistributedTcp { worker_addrs } => worker_addrs.len(),
                    _ => 0,
                };
                self.jobs
                    .routed(ctx.query_id, routing_mode, count, Some(est_bytes), reason)?;
            }
            let mut exec_cfg = guard.config().clone().with_execution_mode(mode);
            if let ExecutionMode::DistributedTcp { worker_addrs } = &exec_cfg.execution_mode {
                let healthy = self.cluster.healthy_workers();
                let selected: Vec<_> = healthy
                    .iter()
                    .filter(|w| worker_addrs.contains(&w.rpc_addr))
                    .collect();
                if let Some(min_cores) = selected.iter().map(|w| w.cpu_cores).min() {
                    exec_cfg.distributed_worker_cores = Some(min_cores);
                }
                let min_worker_mem = selected
                    .iter()
                    .filter_map(|w| w.memory_budget_bytes.filter(|&b| b > 0))
                    .min();
                exec_cfg.distributed_worker_memory_limit_bytes =
                    goose_exec::WorkerMemoryCeiling::from_advertised(min_worker_mem);
            }
            if goose_io::execution_log::enabled() {
                exec_cfg.dispatch_observer = Some(goose_exec::config::DispatchObserver {
                    job: ctx.query_id.into(),
                    emit: log_dispatch,
                });
            }
            if matches!(
                ctx.dispatch,
                ExecutionDispatch::FixedWorkers {
                    oom_retry: true,
                    ..
                }
            ) {
                // Keep all workers leased for an OOM retry active across post-shuffle stages
                // instead of coalescing sub-64MiB shuffles back onto fewer workers.
                exec_cfg.aqe_target_stage_bytes_per_worker = 1;
            }
            let has_sink = sink.is_some();
            let (durable_sink, temp_sink) = match sink {
                Some(spec) if spec.format == SinkFormat::Memory => (None, Some(*spec)),
                other => (other, None),
            };
            let (sink_post_commit, sink_runtime_override, staged_commit) = if let Some(ref spec) =
                durable_sink
            {
                let PreparedDurableSink {
                    post_commit,
                    runtime,
                    staged_commit,
                } = self.prepare_durable_sink(state, spec, ctx.stage_create, ctx.cancel.clone())?;
                (post_commit, Some(runtime), staged_commit)
            } else {
                (None, None, None)
            };

            let planner = ctx.phases.enter(PlanningPhase::PlannerCpu);
            let finalized = self.finalize_physical_plan(
                opt_res,
                FinalizePlanRequest {
                    session: guard,
                    exec_cfg: &exec_cfg,
                    target_workers,
                    plan_sink: durable_sink.as_deref(),
                    schema_only: dry_run,
                    capture_rbo_trace: explain_mode.is_some_and(|o| o.verbose),
                    record_choices: explain_mode.is_some(),
                },
            )?;
            // Capture the sink-wrapped optimized tree (covering both durable and TEMP sinks).
            let temp_opt_tree = logical_tree
                .is_some()
                .then(|| {
                    durable_sink
                        .as_deref()
                        .or(temp_sink.as_ref())
                        .map(|spec| spec.explain_node(finalized.opt_plan.explain_tree()))
                })
                .flatten();
            let out_schema = if has_sink {
                goose_ir::SinkSpec::output_schema()
            } else {
                finalized.opt_plan.schema()
            };
            let cardinality = explain_mode.is_some_and(|o| o.analyze).then(|| {
                goose_exec::CardinalityProfile::new_with_sink(
                    &finalized.opt_plan,
                    durable_sink.is_some(),
                    guard,
                )
            });
            drop(planner);
            self.configure_shuffle(&mut exec_cfg)?;
            exec_cfg.query_deadline = goose_vector::QueryDeadline::current();
            exec_cfg.scan_byte_budget = goose_vector::ScanByteBudget::current();
            LocatedPlan {
                explain_mode,
                logical_tree,
                opt_plan: finalized.opt_plan,
                cardinality,
                join_trace: (
                    admission_trace
                        .map(std::cell::RefCell::into_inner)
                        .filter(|t| !t.text.is_empty()),
                    finalized.final_search,
                ),
                temp_opt_tree,
                rbo_trace: finalized.rbo_trace,
                phys_plan: finalized.phys_plan,
                choices: finalized.choices,
                out_schema,
                exec_cfg,
                routing_mode,
                catalog_snapshot: finalized.catalog_snapshot,
                sink_post_commit,
                sink_runtime_override,
                staged_commit,
                temp_sink,
                cache_key: resolved_cache_key,
            }
        };

        let LocatedPlan {
            explain_mode,
            logical_tree,
            opt_plan,
            cardinality,
            join_trace,
            temp_opt_tree,
            rbo_trace,
            phys_plan,
            choices,
            out_schema,
            exec_cfg,
            routing_mode,
            catalog_snapshot,
            sink_post_commit,
            sink_runtime_override,
            staged_commit,
            temp_sink,
            cache_key,
        } = located;

        let pruning = if explain_mode.is_some() {
            phys_plan
                .scan_pruning(&catalog_snapshot)
                .map_err(ControlError::from_exec)?
        } else {
            Default::default()
        };

        let render_plans = || {
            render_explain_plans(
                logical_tree,
                &opt_plan,
                temp_opt_tree,
                &phys_plan,
                &choices,
                &pruning,
                explain_mode,
            )
        };

        // Handle EXPLAIN / EXPLAIN VERBOSE without executing
        if let Some(ExplainOptions {
            verbose,
            analyze: false,
            ..
        }) = explain_mode
        {
            let wall_ms =
                (self.global.monotonic_ns().saturating_sub(ctx.started_ns) as f64) / 1_000_000.0;
            return Ok((
                build_explain_only_response(ExplainOnlyInput {
                    query_id: ctx.query_id,
                    routing_mode,
                    wall_ms,
                    verbose,
                    rendered: render_plans(),
                    join_trace: &join_trace,
                    rbo_trace,
                    referenced_tables,
                }),
                None,
            ));
        }

        phys_plan.register_scan_progress(&exec_cfg.scan_byte_budget, &catalog_snapshot);
        exec_cfg
            .scan_byte_budget
            .set_cpu_capacity(exec_cfg.num_drivers);
        let _local_admission = crate::local_admission::acquire(
            &self.global,
            &opt_plan,
            estimated_scan_bytes,
            &exec_cfg,
            ctx.cancel.as_deref(),
        )?;

        let (mut batches, mut profile, emitted_rows, streamed_cache_batches) = {
            let initial = match &exec_cfg.execution_mode {
                ExecutionMode::DistributedTcp { worker_addrs } => worker_addrs.as_slice(),
                _ => &[],
            };
            let admission_order: HashMap<_, _> = initial
                .iter()
                .enumerate()
                .map(|(i, addr)| (addr, i))
                .collect();
            let stage_members = || {
                let mut workers = self.cluster.list_workers();
                workers.retain(|w| {
                    w.state == WorkerLifecycleState::Healthy
                        || (w.state == WorkerLifecycleState::Draining
                            && admission_order.contains_key(&w.rpc_addr))
                });
                workers.sort_by_key(|w| {
                    (
                        admission_order
                            .get(&w.rpc_addr)
                            .copied()
                            .unwrap_or(usize::MAX),
                        w.active_tasks,
                        w.worker_id.clone(),
                    )
                });
                workers
                    .into_iter()
                    .map(|w| (w.rpc_addr, w.instance_id, w.worker_id))
                    .collect()
            };
            let capacity = match ctx.dispatch {
                ExecutionDispatch::FixedWorkers { .. } => initial.len(),
                _ if initial.len() == 1 => 1,
                _ => usize::MAX,
            };
            let is_explain_analyze =
                matches!(explain_mode, Some(ExplainOptions { analyze: true, .. }));
            let analyze_row_counter =
                (is_explain_analyze && temp_sink.is_none() && staged_commit.is_none())
                    .then(|| Arc::new(std::sync::atomic::AtomicUsize::new(0)));
            let raw_output = if let Some(counter) = &analyze_row_counter {
                let counter_ref = Arc::clone(counter);
                Some(Arc::new(move |batch: RowVector| {
                    counter_ref
                        .fetch_add(batch.active_rows(), std::sync::atomic::Ordering::Relaxed);
                    Ok(())
                }) as goose_exec::engine::RootOutput)
            } else if ctx.track_job
                && explain_mode.is_none()
                && temp_sink.is_none()
                && staged_commit.is_none()
            {
                self.jobs.root_output(ctx.query_id, &out_schema)
            } else {
                None
            };
            type CacheTee = Arc<parking_lot::Mutex<Option<(Vec<RowVector>, usize)>>>;
            let max_entry_bytes = self.result_cache.max_entry_bytes();
            let cache_tee: Option<CacheTee> =
                (cache_key.is_some() && analyze_row_counter.is_none() && raw_output.is_some())
                    .then(|| Arc::new(parking_lot::Mutex::new(Some((Vec::new(), 64usize)))));
            let output: Option<goose_exec::engine::RootOutput> = match (raw_output, &cache_tee) {
                (Some(inner), Some(tee)) => {
                    let tee_ref = Arc::clone(tee);
                    Some(Arc::new(move |batch: RowVector| {
                        {
                            let mut guard = tee_ref.lock();
                            if let Some((ref mut collected, ref mut bytes)) = *guard {
                                let next =
                                    bytes.saturating_add(batch.approx_memory_bytes().max(64));
                                if next <= max_entry_bytes {
                                    collected.push(batch.clone());
                                    *bytes = next;
                                } else {
                                    *guard = None;
                                }
                            }
                        }
                        inner(batch)
                    }))
                }
                (other, _) => other,
            };
            let planning_ns = self.global.monotonic_ns().saturating_sub(ctx.started_ns);
            let budget = &exec_cfg.scan_byte_budget;
            let before = budget.stage_progress().2;
            let result = self.coordinator.execute_plan_with_options(
                &phys_plan,
                &exec_cfg,
                &catalog_snapshot,
                goose_distributed::cluster::ExecuteOptions {
                    cancel: ctx.cancel,
                    sink_runtime: sink_runtime_override,
                    membership: Some(goose_distributed::cluster::StageMembership {
                        capacity,
                        discover: &stage_members,
                    }),
                    output: output.as_ref(),
                },
            );
            // Worker samples are cumulative per execution. Local drivers already
            // charge their own pool, so only retire CPU from remote executions.
            if !initial.is_empty()
                && let Some((ns, _)) = budget.observed_query_cpu()
            {
                crate::metrics::record_worker_cpu(&self.global, ctx.scheduling_tenant, ns);
            }
            let observed = budget.stage_progress().2.saturating_sub(before);
            let reported = result
                .as_ref()
                .map_or(0, |(_, p)| p.aggregate_spilled_bytes());
            if reported > observed {
                budget.observe_spill(reported - observed);
            }
            self.spilled_bytes
                .fetch_add(observed.max(reported), std::sync::atomic::Ordering::Relaxed);
            let (batches, mut profile) = result
                .map_err(|err| self.map_worker_exec_error(err, initial, ctx.evicted_workers))?;
            profile.query_timing.get_or_insert_default().planning_ns = planning_ns;
            let captured = cache_tee.and_then(|tee| tee.lock().take().map(|(b, _)| b));
            let emitted = if let Some(counter) = analyze_row_counter {
                Some(counter.load(std::sync::atomic::Ordering::Relaxed))
            } else {
                output.and_then(|_| self.jobs.emitted_rows(ctx.query_id))
            };
            (batches, profile, emitted, captured)
        };
        let post_exec_t0_ns = self.global.monotonic_ns();
        if let Some(spec) = temp_sink {
            let (_, info) = self
                .catalog
                .commit_temp_sink(&spec, phys_plan.schema(), batches)?;
            batches =
                vec![goose_exec::sink_summary_to_batch(&info).map_err(ControlError::from_exec)?];
            profile.sink_summary = Some(info);
        }
        let rendered = render_plans();
        let control_post_ns = self.global.monotonic_ns().saturating_sub(post_exec_t0_ns);
        if let Some(timing) = profile.query_timing.as_mut() {
            timing.post_exec_ns = timing.post_exec_ns.saturating_add(control_post_ns);
        }
        let wall_ms =
            (self.global.monotonic_ns().saturating_sub(ctx.started_ns) as f64) / 1_000_000.0;
        let bytes_scanned = aggregate_bytes_scanned(&profile);
        let pruned_row_groups = profile.aggregate_pruned_row_groups();
        let pruned_files = profile.aggregate_pruned_files();
        let spilled_bytes = profile.aggregate_spilled_bytes();
        let profile_dto = crate::execution_profile_to_dto(&profile);
        let sink_summary = profile
            .sink_summary
            .as_ref()
            .map(SinkCommitSummary::from_commit_info);
        if sink_summary.is_some() && staged_commit.is_none() {
            self.publish_storage_changes(
                sink_post_commit
                    .as_ref()
                    .map(|sink| sink.target_location.clone()),
            );
        }

        let mut response = QueryExecutionResponse {
            referenced_tables,
            committed: profile.sink_summary.is_some(),
            bytes_scanned,
            spilled_bytes,
            pruned_row_groups,
            pruned_files,
            file_counts_incomplete: profile.aggregate_file_counts_incomplete(),
            logical_plan: rendered.logical,
            optimized_plan: rendered.optimized,
            physical_plan: rendered.physical,
            rbo_trace,
            profile: profile_dto,
            sink_summary,
            ..QueryExecutionResponse::empty(ctx.query_id, routing_mode, wall_ms)
        };
        if let Some(ExplainOptions {
            verbose,
            analyze: true,
            format,
        }) = explain_mode
        {
            let output_rows =
                emitted_rows.unwrap_or(0) + batches.iter().map(|b| b.active_rows()).sum::<usize>();
            response.explain_text = Some(format_explain_analyze(ExplainAnalyzeInput {
                verbose,
                format,
                routing_mode,
                cardinality: cardinality.expect("ANALYZE captures cardinalities"),
                profile: &profile,
                pruning: &pruning,
                join_trace: &join_trace,
                output_rows,
                phases: ctx.phases,
                logical_plan: &response.logical_plan,
                optimized_plan: &response.optimized_plan,
                physical_plan: &response.physical_plan,
                json_plans: rendered.json_plans,
            }));
        } else {
            (
                response.columns,
                response.rows,
                response.total_rows,
                response.truncated,
            ) = summarize_batches(&out_schema, &batches, ctx.max_rows);
            if let Some(rows) = emitted_rows {
                response.total_rows = rows;
            }
            if let Some(key) = cache_key {
                let cache_batches = if emitted_rows.is_some() {
                    streamed_cache_batches.map(Cow::Owned)
                } else {
                    Some(Cow::Borrowed(batches.as_slice()))
                };
                if let Some(cb) = cache_batches
                    && let approx_bytes =
                        crate::result_cache::entry_approx_bytes(&cb, &out_schema, &response)
                    && approx_bytes <= self.result_cache.max_entry_bytes()
                {
                    self.result_cache.insert(
                        key,
                        crate::result_cache::CachedQueryResult {
                            schema: out_schema.clone(),
                            batches: cb.into_owned(),
                            total_rows: response.total_rows,
                            approx_bytes,
                            referenced_tables: response.referenced_tables.clone(),
                            logical_plan: response.logical_plan.clone(),
                            optimized_plan: response.optimized_plan.clone(),
                            physical_plan: response.physical_plan.clone(),
                            profile: response.profile.clone(),
                        },
                    );
                } else {
                    self.result_cache.record_oversized_skip();
                }
            }
            response.schema = out_schema;
            response.batches = batches;
        }
        Ok((response, sink_post_commit))
    }

    fn map_worker_exec_error(
        &self,
        err: exn::Exn<goose_distributed::DistributedError>,
        worker_addrs: &[String],
        evicted_workers: &std::cell::Cell<usize>,
    ) -> exn::Exn<ControlError> {
        let code = err.code;
        let msg = err.message.clone();
        if code == ErrorCode::Transport && !worker_addrs.is_empty() {
            evicted_workers.set(self.cluster.evict_unreachable_workers(worker_addrs));
            let live = self.cluster.healthy_workers();
            if worker_addrs
                .iter()
                .any(|a| !live.iter().any(|w| &w.rpc_addr == a))
            {
                return err.raise(ControlError::new(
                    ErrorCode::Transport,
                    format!("Worker unreachable: {msg}"),
                ));
            }
        }
        err.raise(ControlError::new(code, msg))
    }
}

fn log_dispatch(job: &str, execution: u64, observation: goose_exec::config::DispatchEvent<'_>) {
    use goose_exec::config::DispatchEvent;
    match observation {
        DispatchEvent::Started => goose_io::execution_log::event("execution_started", || {
            serde_json::json!({
                "job_id": job, "execution_id": execution
            })
        }),
        DispatchEvent::LayoutRepair {
            exchange,
            operator,
            required,
        } => goose_io::execution_log::warning("stage_partition_repair", || {
            serde_json::json!({
                "job_id": job, "execution_id": execution, "exchange": exchange,
                "operator": operator, "required": format!("{required:?}")
            })
        }),
        DispatchEvent::Restart {
            reason,
            error,
            remaining_workers,
        } => goose_io::execution_log::warning("job_recovery", || {
            serde_json::json!({
                "job_id": job, "execution_id": execution, "decision": "restart_batch", "reason": reason,
                "error_code": error.as_str(), "remaining_workers": remaining_workers
            })
        }),
        DispatchEvent::Fragment {
            stage,
            shard,
            attempt,
            address,
            replay,
        } => goose_io::execution_log::event("fragment_dispatch", || {
            serde_json::json!({
                "job_id": job, "execution_id": execution, "stage": stage, "fragment": shard,
                "attempt": attempt, "rpc_addr": address, "replay": replay
            })
        }),
    }
}
