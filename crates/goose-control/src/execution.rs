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

mod explain;
mod plan;
mod sink;

use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::display::ExplainFormat;
use goose_sql::SqlStatement;

pub(crate) use self::explain::FinalizePlanRequest;
pub(crate) use self::explain::render_physical_plan;
use self::plan::ExecutionDispatch;
use self::plan::SqlExecContext;
use self::sink::SinkRegistration;
pub(crate) use self::sink::stateless_temp_error;
use crate::ControlError;
use crate::ControlPlane;
use crate::QueryExecutionResponse;
use crate::QueryRecord;
use crate::QueryStatus;
use crate::RoutingMode;
use crate::WorkloadClass;
use crate::batches_to_json_rows;
use crate::catalog;
use crate::history::now_epoch_ms_for_host;
use crate::history::redaction::redact_log_preview;
use crate::metrics::PlanningPhase;
use crate::metrics::PlanningPhases;
use crate::planning::AdmissionPlan;
use crate::planning::PlanCapture;
use crate::planning::PreparedStatement;
use crate::pool;

impl ControlPlane {
    /// Executes SQL with adaptive Scale-Up First routing, records white-box telemetry
    /// in `QueryHistory`, and returns structured rows + raw batches + operator profile.
    pub fn execute_sql(
        &self,
        sql: &str,
        max_rows: Option<usize>,
    ) -> exn::Result<QueryExecutionResponse, ControlError> {
        self.execute_sql_with_job(&self.history.next_id(), sql, max_rows, None, None, None)
    }

    /// Executes SQL with a caller-owned cancellation flag.
    pub fn execute_sql_with_cancel(
        &self,
        sql: &str,
        max_rows: Option<usize>,
        cancel: Arc<std::sync::atomic::AtomicBool>,
    ) -> exn::Result<QueryExecutionResponse, ControlError> {
        self.execute_sql_with_job(
            &self.history.next_id(),
            sql,
            max_rows,
            Some(cancel),
            None,
            None,
        )
    }

    pub(crate) fn execute_sql_with_job(
        &self,
        query_id: &str,
        sql: &str,
        max_rows: Option<usize>,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
        max_scan_bytes: Option<u64>,
        job_id: Option<&str>,
    ) -> exn::Result<QueryExecutionResponse, ControlError> {
        let _context = self.global.enter();
        let caller_tenant = self.tenant();
        self.validate_stateless_sql(sql)?;
        let (session_read_only, sandbox) = {
            let session = self.catalog.read_session();
            (session.is_read_only(), session.sandbox())
        };
        let read_only = goose_sql::validate_read_only_sql(sql).is_ok();
        if session_read_only && !read_only {
            exn::bail!(ControlError::access_denied(
                "Session is read-only; only read-only queries are allowed"
            ));
        }
        let max_scan_bytes = max_scan_bytes
            .into_iter()
            .chain(sandbox.max_scan_bytes)
            .min();
        let _sandbox_deadline = sandbox.timeout_ms.map(|ms| {
            goose_vector::QueryDeadline::after_ms_for_host(&self.global, Some(ms))
                .enter_for_host(Arc::clone(&self.global))
        });
        let track_job = job_id.is_some();
        let job_id = job_id.unwrap_or(query_id);
        let scan_budget = goose_vector::ScanByteBudget::current_entered()
            .filter(|budget| {
                budget.progress().is_some()
                    && (max_scan_bytes.is_none() || budget.remaining().is_some())
                    && sandbox.max_scan_bytes.is_none()
            })
            .unwrap_or_else(|| {
                let budget = goose_vector::ScanByteBudget::tracked_with_cancellation_for_host(
                    Arc::clone(&self.global),
                    max_scan_bytes,
                    cancel.clone(),
                );
                if let Some(parent) = goose_vector::ScanByteBudget::current_entered() {
                    budget.with_parent_limits(max_scan_bytes, &[&parent])
                } else {
                    budget.with_ambient_limit()
                }
            });
        if scan_budget.read_limits().is_none() {
            scan_budget
                .set_read_limits(self.query_read_limits(None, None)?)
                .map_err(ControlError::from_io)?;
        }
        let _scan_scope = scan_budget.enter();
        let started_at_ms = now_epoch_ms_for_host(&self.global);
        let started_ns = self.global.monotonic_ns();
        let _active_guard = self.cluster.begin_query_for(caller_tenant.clone());
        let phases = PlanningPhases::new(Arc::clone(&self.global));

        let mut chosen_route = RoutingMode::LocalScaleUp;
        let evicted_workers = std::cell::Cell::new(0);
        let checkpoint = scan_budget.checkpoint();
        let initial_spill = scan_budget.stage_progress().2;
        let mut first_failure = None;
        let mut prepare_retry = |error: &ControlError| {
            first_failure = Some(goose_io::redact_uri_in_text(&error.message));
            // A cache hit can complete the retry without ever installing a new root output.
            if track_job {
                self.jobs.discard_attempt(job_id);
            }
            // Rewind logical scan progress, but physical writes already happened.
            let written = scan_budget.stage_progress().2.saturating_sub(initial_spill);
            scan_budget.restore_checkpoint(&checkpoint);
            scan_budget.observe_spill(written);
        };
        let previous_stages = scan_budget.stage_progress().1;
        let stage_mode = self.catalog.read_session().config().stage_execution_mode;
        // An attached cursor may already have delivered rows from this attempt.
        let live = self.jobs.live_output(job_id);
        let can_retry = || live.as_ref().is_none_or(|s| s.may_retry());
        let can_retry_transport = || {
            if !can_retry() {
                return false;
            }
            evicted_workers.get() > 0
                && (stage_mode == goose_ir::StageExecutionMode::Interactive
                    || scan_budget.stage_progress().1 == previous_stages)
        };
        let attempt = |dispatch: ExecutionDispatch<'_>,
                       prepared: Option<AdmissionPlan>,
                       cache_hint: Option<Option<crate::result_cache::ResultCacheKey>>,
                       chosen: &mut RoutingMode|
         -> exn::Result<QueryExecutionResponse, ControlError> {
            evicted_workers.set(0);
            let lock_catalog = || {
                (
                    (!read_only).then(|| self.catalog_update.writer.lock()),
                    read_only.then(|| self.catalog_update.read()),
                )
            };
            let guards = lock_catalog();
            let planner = phases.enter(PlanningPhase::PlannerCpu);
            self.sync_adhoc_epoch()?;
            let (reused_admission, candidate) = {
                let live = self.catalog.read_state();
                match prepared {
                    // Admission already ran any data-dependent binding. Its own
                    // source snapshot is checked below, after worker acquisition.
                    Some(admission)
                        if matches!(
                            &admission.prepared,
                            PreparedStatement::Plan(p) if p.discovery_snapshot.is_some()
                        ) =>
                    {
                        (false, Some(admission.prepared))
                    }
                    Some(admission) if admission.valid_for(&live) => {
                        (true, Some(admission.prepared))
                    }
                    _ => (
                        false,
                        self.try_prepare_sql(sql, &live, PlanCapture::Trees, false)?,
                    ),
                }
            };
            let (_guards, prepared) = match candidate {
                Some(prepared) => (guards, prepared),
                None => {
                    drop(guards);
                    let (_, prepared) = self.prepare_discovered_sql(sql, cancel.clone())?;
                    (lock_catalog(), prepared)
                }
            };
            drop(planner);
            let effective_cache_hint = if reused_admission { cache_hint } else { None };
            if let PreparedStatement::Plan(plan) = &prepared
                && let Some(snapshot) = &plan.discovery_snapshot
            {
                self.check_discovery_snapshot(snapshot, &plan.optimized.plan)?;
            }
            let stage_create = !read_only && prepared.can_stage_create();
            let defer_write_lock = !read_only && defers_catalog_write_lock(&prepared);
            if defer_write_lock {
                // Release the outer writer mutex before Iceberg v3 DML / OPTIMIZE execution so
                // concurrent reads, DML, and compaction run lock-free and only acquire the
                // catalog write gate around metadata publication and catalog refresh.
                drop(_guards);
            }
            let _exclusive = (!read_only && !stage_create && !defer_write_lock)
                .then(|| self.catalog_update.snapshot.write());
            let workload = classify_prepared_workload(&prepared, read_only, stage_mode);
            let scheduling_tenant = workload.scheduling_tenant(&caller_tenant);
            let json_plan = matches!(
                &prepared,
                PreparedStatement::Plan(p) if p.explain.is_some_and(|o| o.format == ExplainFormat::Json)
            ) || matches!(
                &prepared,
                PreparedStatement::Direct(
                    SqlStatement::Delete { explain: Some(o), .. }
                        | SqlStatement::Update { explain: Some(o), .. }
                        | SqlStatement::Merge { explain: Some(o), .. }
                ) if o.format == ExplainFormat::Json
            );
            let (mut response, post_commit) = self.execute_sql_inner(
                prepared,
                SqlExecContext {
                    query_id: job_id,
                    scheduling_tenant: &scheduling_tenant,
                    max_rows,
                    started_ns,
                    chosen_route: chosen,
                    cancel: cancel.clone(),
                    track_job,
                    dispatch,
                    stage_create,
                    max_scan_bytes,
                    evicted_workers: &evicted_workers,
                    phases: &phases,
                    cache_hint: effective_cache_hint,
                },
            )?;
            if let Some(update) = post_commit {
                self.register_committed_sink(*update);
            }
            if (track_job || json_plan)
                && let Some(plan) = &response.explain_text
            {
                let schema = Arc::new(goose_ir::Schema::new(vec![goose_ir::Field::new(
                    "plan",
                    goose_ir::DataType::Utf8,
                    false,
                )]));
                let v = goose_vector::Vector::from_scalars(
                    &goose_ir::DataType::Utf8,
                    &[goose_ir::ScalarValue::Utf8(plan.clone())],
                )
                .map_err(|e| ControlError::internal(e.to_string()))?;
                response.batches = vec![
                    goose_vector::RowVector::new(schema.clone(), vec![v])
                        .map_err(|e| ControlError::internal(e.to_string()))?,
                ];
                response.schema = (*schema).clone();
                (
                    response.columns,
                    response.rows,
                    response.total_rows,
                    response.truncated,
                ) = summarize_batches(
                    &response.schema,
                    &response.batches,
                    if track_job { None } else { max_rows },
                );
            }
            Ok(response)
        };
        let mut run = || -> exn::Result<QueryExecutionResponse, ControlError> {
            let Some(pool) = self.cluster.pool.get() else {
                let result = attempt(ExecutionDispatch::Auto, None, None, &mut chosen_route);
                if read_only
                    && can_retry_transport()
                    && let Err(err) = &result
                    && err.code == ErrorCode::Transport
                {
                    goose_io::execution_log::event("job_recovery", || {
                        serde_json::json!({
                            "job_id": job_id, "decision": "retry_transport"
                        })
                    });
                    prepare_retry(err);
                    return attempt(ExecutionDispatch::Auto, None, None, &mut chosen_route);
                }
                return result;
            };
            // Release catalog locks before admission so cold workers can synchronize.
            let (mut prepared, demand) = {
                let _planner = phases.enter(PlanningPhase::PlannerCpu);
                self.admission_plan(sql, &pool.cfg, max_scan_bytes, cancel.clone())?
            };
            // Check the snapshot-keyed result cache completely lock-free before leasing any
            // workers.
            let mut prechecked_cache: Option<Option<crate::result_cache::ResultCacheKey>> = None;
            let sandbox_bypasses_cache = self
                .catalog
                .read_session()
                .sandbox()
                .bypasses_result_cache();
            if read_only
                && !sandbox_bypasses_cache
                && live.is_none()
                && self.result_cache.is_active()
                && let PreparedStatement::Plan(plan) = &prepared.prepared
                && plan.sink.is_none()
                && plan.explain.is_none()
                && plan.discovery_snapshot.is_none()
                && !goose_vector::ScanByteBudget::current()
                    .remaining()
                    .is_some_and(|rem| plan.bytes > rem)
            {
                let key = prepared
                    .cache_probe
                    .take()
                    .and_then(|p| p.compute_key(&self.global));
                if let Some(cache_key) = key {
                    if let Some(cached) = self.result_cache.get(&cache_key) {
                        chosen_route = RoutingMode::LocalScaleUp;
                        return self.finish_cached_response(
                            job_id, &cached, max_rows, started_ns, track_job,
                        );
                    }
                    prechecked_cache = Some(Some(cache_key));
                } else {
                    self.result_cache.record_bypass();
                    prechecked_cache = Some(None);
                }
            }
            let bytes = prepared.prepared.bytes();
            let need = demand.cold;
            goose_io::execution_log::event("pool_demand", || {
                serde_json::json!({
                    "job_id": job_id, "needed_workers": need, "needed_workers_source": "static_pool_estimate",
                    "estimated_scan_bytes": bytes, "routed_scan_bytes": demand.scan_bytes(),
                    "estimated_memory_bytes": demand.estimated_memory_bytes
                })
            });
            if need == 0 {
                return attempt(
                    ExecutionDispatch::FixedWorkers {
                        addrs: &[],
                        oom_retry: false,
                        reason: if demand.scan_bytes() < pool.cfg.scale_out_threshold_bytes {
                            "below_threshold"
                        } else {
                            "local_only"
                        },
                    },
                    Some(prepared),
                    prechecked_cache,
                    &mut chosen_route,
                );
            }
            let warm_count = self.cluster.healthy_workers().len();
            // The last worker can leave between planning and admission.
            if warm_count == 0 && pool.cfg.runs_locally_when_cold(bytes) {
                return attempt(
                    ExecutionDispatch::FixedWorkers {
                        addrs: &[],
                        oom_retry: false,
                        reason: "local_only",
                    },
                    Some(prepared),
                    prechecked_cache,
                    &mut chosen_route,
                );
            }
            let used = std::cell::Cell::new(need);
            let pool_workload =
                classify_prepared_workload(&prepared.prepared, read_only, stage_mode);
            let acquire_fixed = |req_need: usize,
                                 prepared_slot: Option<AdmissionPlan>,
                                 cache_hint: Option<
                Option<crate::result_cache::ResultCacheKey>,
            >,
                                 is_retry: bool,
                                 oom_retry: bool,
                                 chosen_route: &mut RoutingMode| {
                let leasing = phases.enter(PlanningPhase::WorkerLease);
                let tenant = pool_workload.scheduling_tenant(&caller_tenant);
                let (lease, reason) = match pool.try_publish_warm_for(
                    &tenant,
                    &self.cluster,
                    job_id,
                    &demand,
                    req_need,
                    is_retry,
                ) {
                    pool::WarmAdmission::Published(lease) => (Some(lease), "warm_lease"),
                    pool::WarmAdmission::Local => (None, "local_cost"),
                    pool::WarmAdmission::Unavailable => match pool.acquire_outcome_with_demand(
                        tenant,
                        &self.cluster,
                        job_id,
                        pool::PoolAcquireRequest {
                            need: req_need,
                            bytes,
                            affinity_keys: &demand.affinity_keys,
                            estimated_memory_bytes: demand.estimated_memory_bytes,
                        },
                        cancel.as_deref(),
                        |state| {
                            if track_job {
                                self.jobs.waiting(job_id, req_need, state)
                            } else {
                                Ok(())
                            }
                        },
                    )? {
                        pool::AcquireOutcome::Leased(lease) => (Some(lease), "pool_lease"),
                        pool::AcquireOutcome::NoWorkers if !pool.cfg.requires_workers(bytes) => {
                            (None, "local_only")
                        }
                        pool::AcquireOutcome::NoWorkers => {
                            exn::bail!(ControlError::transport(
                                "Query requires remote workers (estimated scan exceeds max_local_scan_bytes) but no healthy workers are registered"
                            ))
                        }
                    },
                };
                drop(leasing);
                let addrs = lease
                    .as_ref()
                    .map_or(&[][..], |lease| lease.addrs.as_slice());
                used.set(addrs.len());
                goose_io::execution_log::event("pool_admission", || {
                    serde_json::json!({
                        "job_id": job_id, "requested_workers": req_need, "leased_workers": addrs.len(),
                        "retry": is_retry, "oom_retry": oom_retry
                    })
                });
                let result = attempt(
                    ExecutionDispatch::FixedWorkers {
                        addrs,
                        oom_retry: oom_retry && !addrs.is_empty(),
                        reason,
                    },
                    prepared_slot,
                    cache_hint,
                    chosen_route,
                );
                Ok((addrs.is_empty(), result))
            };
            let (timed_out_local, result) = acquire_fixed(
                need,
                Some(prepared),
                prechecked_cache,
                false,
                false,
                &mut chosen_route,
            )?;
            if timed_out_local {
                return result;
            }
            if let Err(ref err) = result {
                if !can_retry() {
                    return result;
                }
                let available_workers = self.cluster.healthy_workers().len();
                if let Some(next) = retry_workers(
                    &pool.cfg,
                    read_only,
                    chosen_route,
                    can_retry_transport(),
                    if err.code == ErrorCode::MemoryLimitExceeded {
                        used.get()
                    } else {
                        need
                    },
                    available_workers,
                    err.code,
                ) {
                    goose_io::execution_log::event("job_recovery", || {
                        serde_json::json!({
                            "job_id": job_id, "decision": "retry_with_pool", "error_code": err.code.as_str(), "requested_workers": next
                        })
                    });
                    prepare_retry(err);
                    let (_, retry_res) = acquire_fixed(
                        next,
                        None,
                        None,
                        true,
                        err.code == ErrorCode::MemoryLimitExceeded,
                        &mut chosen_route,
                    )?;
                    return retry_res;
                }
            }
            result
        };
        let deadline = goose_vector::QueryDeadline::current();
        let res = if deadline.remaining_ms() == Some(0) {
            Err(ControlError::timeout("Query timed out").into())
        } else {
            // Writes read their inputs too: an `INSERT ... SELECT` or CTAS must see the
            // latest commit of every source table, as a query does.
            let refreshed = {
                let _refresh = phases.enter(PlanningPhase::SourceRefresh);
                self.refresh_query_sources(sql)
            };
            refreshed.and_then(|()| run())
        };
        phases.publish();
        goose_io::execution_log::event("planning_phases", || {
            serde_json::json!({
                "job_id": job_id,
                "source_refresh_ns": phases.total_ns(PlanningPhase::SourceRefresh),
                "worker_lease_ns": phases.total_ns(PlanningPhase::WorkerLease),
                "planner_cpu_ns": phases.total_ns(PlanningPhase::PlannerCpu)
            })
        });
        // The engine also uses cancellation to interrupt work at the deadline.
        let res = res.map_err(|error| {
            if error.code == ErrorCode::Cancelled && deadline.remaining_ms() == Some(0) {
                error.raise(ControlError::timeout("Query timed out"))
            } else {
                error
            }
        });
        let res = res.map_err(|error| {
            if let Some(first) = &first_failure {
                let mut failure = (*error).clone();
                failure.message = format!("{} (first attempt failed: {first})", failure.message);
                error.raise(failure)
            } else {
                error
            }
        });
        if let Err(error) = &res {
            goose_io::execution_log::event("job_failed", || {
                serde_json::json!({
                    "job_id": job_id,
                    "error_code": error.code.as_str(),
                    "decision": "return_error",
                    "sql_preview": redact_log_preview(sql, 512),
                    "reason": redact_log_preview(&error.message, 512)
                })
            });
        }
        let response = res.as_ref().ok();
        let tenant = &caller_tenant;
        let status = match &res {
            Ok(_) => QueryStatus::Succeeded,
            Err(e) if e.code == ErrorCode::Cancelled => QueryStatus::Cancelled,
            Err(_) => QueryStatus::Failed,
        };
        let wall_ms = response.map_or_else(
            || (self.global.monotonic_ns().saturating_sub(started_ns) as f64) / 1_000_000.0,
            |r| r.wall_ms,
        );
        let routing_mode = response.map_or(chosen_route, |r| r.routing_mode);
        let bytes_scanned = response.map_or(0, |r| r.bytes_scanned);
        let spilled_bytes = response.map_or(0, |r| r.spilled_bytes);
        let redacted_sql = goose_io::redact_uri_in_text(sql);
        let slow = self
            .slow_query_threshold_ms
            .is_some_and(|threshold| wall_ms >= threshold as f64);
        self.query_metrics.record(
            wall_ms / 1000.0,
            status,
            res.as_ref().err().map(|e| e.code),
            slow,
        );
        if slow {
            let mut sql_preview = redacted_sql.as_str();
            if sql_preview.len() > 512 {
                let mut cut = 512;
                while !sql_preview.is_char_boundary(cut) {
                    cut -= 1;
                }
                sql_preview = &sql_preview[..cut];
            }
            let threshold_ms = self.slow_query_threshold_ms.unwrap_or(0);
            log::warn!(
                "slow_query query_id={query_id} tenant={} status={status:?} routing={routing_mode:?} wall_ms={wall_ms:.1} threshold_ms={threshold_ms} bytes_scanned={bytes_scanned} spilled_bytes={spilled_bytes} sql={sql_preview:?}",
                tenant.id(),
            );
            goose_io::execution_log::warning("slow_query", || {
                serde_json::json!({
                    "query_id": query_id,
                    "tenant": tenant.id(),
                    "status": format!("{status:?}").to_ascii_lowercase(),
                    "wall_ms": wall_ms,
                    "threshold_ms": threshold_ms,
                    "bytes_scanned": bytes_scanned,
                    "spilled_bytes": spilled_bytes,
                })
            });
        }
        self.history.record(QueryRecord {
            tenant_id: tenant.id().into(),
            tenant_weight: tenant.weight(),
            query_id: query_id.into(),
            sql: redacted_sql,
            status,
            routing_mode,
            started_at_ms,
            wall_ms,
            rows_out: response.map_or(0, |r| r.total_rows as u64),
            bytes_scanned,
            pruned_row_groups: response.map_or(0, |r| r.pruned_row_groups),
            pruned_files: response.map_or(0, |r| r.pruned_files),
            file_counts_incomplete: response.is_some_and(|r| r.file_counts_incomplete),
            logical_plan: response.map(|r| r.logical_plan.clone()),
            optimized_plan: response.map(|r| r.optimized_plan.clone()),
            rbo_trace: response.map(|r| r.rbo_trace.clone()).unwrap_or_default(),
            physical_plan: response.map(|r| r.physical_plan.clone()),
            profile: response.and_then(|r| r.profile.clone()),
            sink_summary: response.and_then(|r| r.sink_summary.clone()),
            error: res
                .as_ref()
                .err()
                .map(|e| goose_io::redact_uri_in_text(&e.message))
                .or(first_failure),
        });
        res
    }

    pub(crate) fn extract_result_cache_probe(
        &self,
        evaluated_statement_clock: bool,
        plan: &LogicalPlan,
        out_schema: &Schema,
        state: &catalog::CatalogState,
        catalog_snapshot: &HashMap<String, Arc<dyn goose_io::TableSource>>,
    ) -> Option<crate::result_cache::CacheProbe> {
        let tenant = self.tenant();
        crate::result_cache::extract_cache_probe(&crate::result_cache::CacheProbeContext {
            epoch: self.result_cache.epoch(),
            evaluated_statement_clock,
            plan,
            out_schema,
            tenant_id: tenant.id(),
            principal: &self.principal,
            caller: self.caller.as_ref(),
            access_policy: self.access_policy(),
            has_custom_authorizer: self.table_authorizer.is_some(),
            state,
            catalog_snapshot,
        })
    }

    fn finish_cached_response(
        &self,
        query_id: &str,
        cached: &crate::result_cache::CachedQueryResult,
        max_rows: Option<usize>,
        started_ns: u64,
        track_job: bool,
    ) -> exn::Result<QueryExecutionResponse, ControlError> {
        if track_job {
            self.jobs.routed(
                query_id,
                RoutingMode::LocalScaleUp,
                0,
                Some(0),
                "result_cache",
            )?;
        }
        let wall_ms = (self.global.monotonic_ns().saturating_sub(started_ns) as f64) / 1_000_000.0;
        let (columns, rows, total_rows, truncated) =
            summarize_batches(&cached.schema, &cached.batches, max_rows);
        Ok(QueryExecutionResponse {
            referenced_tables: cached.referenced_tables.clone(),
            committed: false,
            query_id: query_id.into(),
            routing_mode: RoutingMode::LocalScaleUp,
            wall_ms,
            schema: cached.schema.clone(),
            batches: cached.batches.clone(),
            columns,
            rows,
            total_rows: if max_rows.is_some() {
                total_rows
            } else {
                cached.total_rows
            },
            truncated,
            bytes_scanned: 0,
            spilled_bytes: 0,
            pruned_row_groups: 0,
            pruned_files: 0,
            file_counts_incomplete: false,
            result_cache_hit: true,
            logical_plan: cached.logical_plan.clone(),
            optimized_plan: cached.optimized_plan.clone(),
            physical_plan: cached.physical_plan.clone(),
            rbo_trace: Vec::new(),
            profile: cached.profile.clone(),
            sink_summary: None,
            explain_text: None,
        })
    }

    fn execute_sample_load_inner(
        &self,
        spec: &goose_sql::SampleLoadSpec,
        ctx: SqlExecContext<'_>,
    ) -> exn::Result<(QueryExecutionResponse, Option<Box<SinkRegistration>>), ControlError> {
        let tables = self.prepare_sample_load(&self.catalog.read_state(), spec, true)?;
        // Admission treats the procedure as direct SQL. Lease warm workers for its sink plans
        // when a pool is configured and no workers were assigned to the outer statement.
        let lease = (self.cluster.pool.get().is_some()
            && matches!(
                ctx.dispatch,
                ExecutionDispatch::FixedWorkers { addrs: [], .. }
            ))
        .then(|| self.cluster.lease_warm_workers());
        let addrs = lease
            .as_ref()
            .map(|lease| lease.addrs())
            .unwrap_or_default();
        let dispatch = if lease.is_some() {
            ExecutionDispatch::FixedWorkers {
                addrs: &addrs,
                oom_retry: false,
                reason: "sample_load",
            }
        } else {
            ctx.dispatch
        };
        let mut rows = Vec::with_capacity(tables.len());
        let mut sources = Vec::new();
        let mut bytes_scanned = 0u64;
        let mut committed = false;
        if ctx.track_job {
            self.jobs.routed(
                ctx.query_id,
                RoutingMode::LocalScaleUp,
                0,
                None,
                "sample_load",
            )?;
        }
        for table in tables {
            if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
                exn::bail!(ControlError::timeout("Sample load timed out"));
            }
            if ctx
                .cancel
                .as_ref()
                .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
            {
                exn::bail!(ControlError::cancelled("Sample load cancelled"));
            }
            if table.skipped {
                rows.push(table.summary_row(0, 0));
                continue;
            }
            let prepared = {
                let state = self.catalog.read_state();
                let (plan, sink) = table
                    .plan(&state.session)
                    .map_err(ControlError::from_dataframe)?;
                self.prepare_logical_plan(
                    plan,
                    Some(Box::new(sink)),
                    None,
                    PlanCapture::None,
                    &state.session,
                    false,
                )?
            };
            let mut route = RoutingMode::LocalScaleUp;
            let executed = self.execute_planned_sql_inner(
                prepared,
                SqlExecContext {
                    query_id: ctx.query_id,
                    scheduling_tenant: ctx.scheduling_tenant,
                    max_rows: None,
                    started_ns: ctx.started_ns,
                    chosen_route: &mut route,
                    cancel: ctx.cancel.clone(),
                    track_job: ctx.track_job,
                    dispatch,
                    stage_create: false,
                    max_scan_bytes: ctx.max_scan_bytes,
                    evicted_workers: ctx.evicted_workers,
                    phases: ctx.phases,
                    cache_hint: Some(None),
                },
            );
            if route == RoutingMode::DistributedCluster {
                *ctx.chosen_route = route;
            }
            let (result, post_commit) = executed?;
            sources.extend(result.referenced_tables.unwrap_or_default());
            committed |= result.committed;
            if let Some(update) = post_commit {
                self.register_committed_sink(*update);
            }
            let summary = result.sink_summary.ok_or_else(|| {
                ControlError::internal("Sample load committed without statistics")
            })?;
            bytes_scanned = bytes_scanned.saturating_add(result.bytes_scanned);
            rows.push(table.summary_row(summary.rows_written, summary.bytes_written));
        }
        let goose_session::SqlOutput::Rows {
            schema, batches, ..
        } = goose_session::context::sample_load_output(rows)
            .map_err(ControlError::from_dataframe)?
        else {
            unreachable!("Sample import summary contains rows");
        };
        let mut response = self.finish_direct_response(
            ctx.query_id,
            ctx.started_ns,
            ctx.max_rows,
            schema,
            batches,
            "LoadSample".into(),
        )?;
        response.referenced_tables = Some(sources);
        response.committed = committed;
        response.routing_mode = *ctx.chosen_route;
        response.bytes_scanned = bytes_scanned;
        Ok((response, None))
    }
}

fn defers_catalog_write_lock(prepared: &PreparedStatement) -> bool {
    matches!(
        prepared,
        PreparedStatement::Direct(
            SqlStatement::Delete { .. } | SqlStatement::Update { .. } | SqlStatement::Merge { .. }
        )
    ) || matches!(
        prepared,
        PreparedStatement::Direct(SqlStatement::Context(ctx))
            if matches!(**ctx, goose_sql::ContextStatement::Optimize { .. })
    )
}

fn classify_prepared_workload(
    prepared: &PreparedStatement,
    read_only: bool,
    stage_mode: goose_ir::StageExecutionMode,
) -> WorkloadClass {
    if matches!(
        prepared,
        PreparedStatement::Direct(SqlStatement::Context(ctx))
            if matches!(**ctx, goose_sql::ContextStatement::Optimize { .. })
    ) {
        return WorkloadClass::Maintain;
    }
    if !read_only {
        return WorkloadClass::Batch;
    }
    if stage_mode == goose_ir::StageExecutionMode::Batch
        || prepared.bytes() >= WorkloadClass::BATCH_SCAN_THRESHOLD_BYTES
    {
        return WorkloadClass::Batch;
    }
    WorkloadClass::Interactive
}

fn retry_workers(
    cfg: &pool::PoolConfig,
    read_only: bool,
    chosen_route: RoutingMode,
    retry_admission: bool,
    need: usize,
    available: usize,
    code: ErrorCode,
) -> Option<usize> {
    if retry_admission && read_only && code == ErrorCode::Transport {
        return Some(need);
    }
    cfg.retry(
        read_only && chosen_route == RoutingMode::DistributedCluster,
        need,
        available,
        code,
    )
}

pub(crate) fn summarize_batches(
    schema: &Schema,
    batches: &[goose_vector::RowVector],
    max_rows: Option<usize>,
) -> (
    Vec<catalog::FieldDto>,
    Vec<Vec<serde_json::Value>>,
    usize,
    bool,
) {
    if let Some(cap) = max_rows {
        batches_to_json_rows(schema, batches, cap)
    } else {
        let total: usize = batches.iter().map(|b| b.active_rows()).sum();
        (catalog::schema_to_field_dtos(schema), vec![], total, false)
    }
}
