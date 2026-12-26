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

use goose_ir::display::ExplainFormat;
use goose_ir::display::ExplainNode;
use goose_sql::ExplainOptions;

use super::*;
use crate::metrics::PlanningPhase;
use crate::metrics::PlanningPhases;
use crate::planning::AdmissionPlan;
use crate::planning::PlanCapture;
use crate::planning::PreparedSql;
use crate::planning::PreparedStatement;

#[derive(Clone, Copy)]
enum ExecutionDispatch<'a> {
    Auto,
    FixedWorkers {
        addrs: &'a [String],
        oom_retry: bool,
        reason: &'static str,
    },
}

#[derive(Clone)]
pub(super) struct SinkRegistration {
    table_name: Option<String>,
    target_location: String,
    format: SinkFormat,
    options: goose_ir::SinkOptions,
    partition_by: Vec<String>,
    credentials: goose_io::credentials::StorageCredentials,
}

struct CatalogSinkCommitter {
    control: ControlPlane,
    update: Option<Box<SinkRegistration>>,
    refresh_error: parking_lot::Mutex<Option<exn::Exn<ControlError>>>,
    cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
}

impl std::fmt::Debug for CatalogSinkCommitter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CatalogSinkCommitter")
    }
}

impl goose_io::storage_provider::SinkCommitter for CatalogSinkCommitter {
    fn commit(
        &self,
        config: &goose_io::SinkConfig,
        schema: &Schema,
        outcomes: Vec<goose_io::DriverSinkOutcome>,
    ) -> exn::Result<goose_io::SinkCommitSummary, goose_io::IoError> {
        let snapshot = &self.control.catalog_update.snapshot;
        let _publish = match goose_vector::QueryDeadline::current().remaining_ms() {
            Some(ms) => snapshot
                .try_write_for(std::time::Duration::from_millis(ms))
                .ok_or_else(|| {
                    goose_io::IoError::new(ErrorCode::Timeout, "Query timed out waiting to publish")
                })?,
            None => snapshot.write(),
        };
        if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
            exn::bail!(goose_io::IoError::new(
                ErrorCode::Timeout,
                "Query timed out before sink publication"
            ));
        }
        if self
            .cancel
            .as_ref()
            .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
        {
            exn::bail!(goose_io::IoError::new(
                ErrorCode::Cancelled,
                "Query cancelled before sink publication"
            ));
        }
        let summary = goose_io::commit_sink(config, schema, outcomes)?;
        self.control
            .publish_storage_changes([config.target_location()]);
        if let Some(update) = &self.update {
            // The executor must disarm its staging cleanup once storage has committed,
            // even if reopening the published table fails.
            *self.refresh_error.lock() = self
                .control
                .register_committed_sink((**update).clone())
                .err();
        }
        Ok(summary)
    }
}

impl PreparedStatement {
    fn can_stage_create(&self) -> bool {
        let PreparedStatement::Plan(plan) = self else {
            return false;
        };
        let Some(spec) = &plan.sink else {
            return false;
        };
        spec.table_name.is_some()
            && spec.write_mode == goose_ir::SinkWriteMode::ErrorIfExists
            && !matches!(spec.format, SinkFormat::Memory | SinkFormat::Custom(_))
            // The catalog publishes a table without a location before the query runs.
            && !spec.target_path.is_empty()
            // Local writers stage in a separate directory. Remote directory sinks can
            // write final object keys while the pipeline is still running.
            && !goose_io::is_remote_uri(&spec.target_path)
    }
}

impl ControlPlane {
    pub(super) fn validate_durable_output(&self, location: &str) -> exn::Result<(), ControlError> {
        if self.mode == "serve" && catalog::is_relative_local_sink(location) {
            exn::bail!(ControlError::invalid_sql(
                "Relative local output paths are not supported on 'goose serve'; write to a mounted catalog, remote URI, or an absolute shared path",
            ));
        }
        Ok(())
    }

    pub(super) fn validate_stateless_sql(&self, sql: &str) -> exn::Result<(), ControlError> {
        if self.mode == "serve" && goose_sql::mutates_temp_tables(sql) {
            exn::bail!(stateless_temp_error());
        }
        Ok(())
    }

    pub(super) fn validate_statement_output(
        &self,
        session: &SessionContext,
        statement: &SqlStatement,
    ) -> exn::Result<(), ControlError> {
        let output = match statement {
            SqlStatement::CreateTable {
                temporary: false,
                format,
                name,
                location,
                ..
            } if *format != SinkFormat::Memory => Some((Some(name.as_str()), location.as_str())),
            SqlStatement::CloneTable { name, location, .. } => {
                Some((Some(name.as_str()), location.as_str()))
            }
            SqlStatement::Sink { spec, .. }
            | SqlStatement::Explain {
                options: goose_sql::ExplainOptions { analyze: true, .. },
                sink: Some(spec),
                ..
            } if spec.format != SinkFormat::Memory => {
                Some((spec.table_name.as_deref(), spec.target_path.as_str()))
            }
            SqlStatement::LoadSample(spec) => {
                spec.destination.location().map(|path| (None, path.trim()))
            }
            SqlStatement::Context(statement) => match statement.as_ref() {
                goose_sql::ContextStatement::RegisterTable { location, .. } => {
                    Some((None, location.as_str()))
                }
                goose_sql::ContextStatement::Optimize {
                    target: Some(goose_sql::ContextTarget::Location(location)),
                    ..
                } => {
                    self.check_maintain_output(session, None, location)?;
                    self.validate_durable_output(location)?;
                    None
                }
                _ => None,
            },
            SqlStatement::Delete {
                table,
                explain: None,
                ..
            }
            | SqlStatement::Update {
                table,
                explain: None,
                ..
            }
            | SqlStatement::Merge {
                table,
                explain: None,
                ..
            } => {
                if let Some(location) = session
                    .dml_output_location(table)
                    .map_err(ControlError::from_dataframe)?
                {
                    self.check_output(session, Some(table), &location)?;
                    self.validate_durable_output(&location)?;
                }
                None
            }
            _ => None,
        };
        if let Some((name, location)) = output {
            self.check_output(session, name, location)?;
            self.validate_durable_output(location)?;
        }
        Ok(())
    }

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
        let _tenant = self.enter_tenant();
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
        let _sandbox_deadline = sandbox
            .timeout_ms
            .map(|ms| goose_vector::QueryDeadline::after_ms(Some(ms)).enter());
        let track_job = job_id.is_some();
        let job_id = job_id.unwrap_or(query_id);
        let scan_budget = goose_vector::ScanByteBudget::current_entered()
            .filter(|budget| {
                budget.progress().is_some()
                    && (max_scan_bytes.is_none() || budget.remaining().is_some())
                    && sandbox.max_scan_bytes.is_none()
            })
            .unwrap_or_else(|| {
                let budget = goose_vector::ScanByteBudget::tracked_with_cancellation(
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
        let started_at_ms = now_epoch_ms();
        let t0 = Instant::now();
        let _active_guard = self.cluster.begin_query();
        let phases = PlanningPhases::default();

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
                    Some(admission) if matches!(&admission.prepared, PreparedStatement::Plan(p) if p.discovery_snapshot.is_some()) => {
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
            let _exclusive =
                (!read_only && !stage_create).then(|| self.catalog_update.snapshot.write());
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
                job_id,
                sql,
                prepared,
                max_rows,
                t0,
                chosen,
                cancel.clone(),
                track_job,
                dispatch,
                stage_create,
                max_scan_bytes,
                &evicted_workers,
                &phases,
                effective_cache_hint,
            )?;
            if let Some(update) = post_commit {
                self.register_committed_sink(*update)?;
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
                            "job_id":job_id,"decision":"retry_transport"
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
                let key = prepared.cache_probe.take().and_then(|p| p.compute_key());
                if let Some(cache_key) = key {
                    if let Some(cached) = self.result_cache.get(&cache_key) {
                        chosen_route = RoutingMode::LocalScaleUp;
                        return self
                            .finish_cached_response(job_id, &cached, max_rows, t0, track_job);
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
                    "job_id":job_id,"needed_workers":need,"needed_workers_source":"static_pool_estimate",
                    "estimated_scan_bytes":bytes,"routed_scan_bytes":demand.scan_bytes(),
                    "estimated_memory_bytes":demand.estimated_memory_bytes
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
            let acquire_fixed = |req_need: usize,
                                 prepared_slot: Option<planning::AdmissionPlan>,
                                 cache_hint: Option<
                Option<crate::result_cache::ResultCacheKey>,
            >,
                                 is_retry: bool,
                                 oom_retry: bool,
                                 chosen_route: &mut RoutingMode| {
                let leasing = phases.enter(PlanningPhase::WorkerLease);
                let (lease, reason) = match pool.try_publish_warm(
                    &self.cluster,
                    job_id,
                    &demand,
                    req_need,
                    is_retry,
                ) {
                    pool::WarmAdmission::Published(lease) => (Some(lease), "warm_lease"),
                    pool::WarmAdmission::Local => (None, "local_cost"),
                    pool::WarmAdmission::Unavailable => match pool.acquire_outcome_with_demand(
                        &self.cluster,
                        job_id,
                        req_need,
                        bytes,
                        &demand.affinity_keys,
                        demand.estimated_memory_bytes,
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
                        "job_id":job_id,"requested_workers":req_need,"leased_workers":addrs.len(),
                        "retry":is_retry,"oom_retry":oom_retry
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
                            "job_id":job_id,"decision":"retry_with_pool","error_code":err.code.as_str(),"requested_workers":next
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
                "job_id":job_id,
                "source_refresh_ns":phases.total_ns(PlanningPhase::SourceRefresh),
                "worker_lease_ns":phases.total_ns(PlanningPhase::WorkerLease),
                "planner_cpu_ns":phases.total_ns(PlanningPhase::PlannerCpu)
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
                let preview = |text: &str| {
                    let mut safe = goose_io::opendal_store::redact_storage_error(text);
                    let lower = safe.to_ascii_lowercase().replace(['-', '_'], "");
                    if [
                        "password",
                        "secret",
                        "token",
                        "credential",
                        "accesskey",
                        "apikey",
                        "privatekey",
                        "accountkey",
                    ]
                    .iter()
                    .any(|key| lower.contains(key))
                    {
                        return "[redacted]".to_owned();
                    }
                    safe.truncate(safe.floor_char_boundary(512));
                    safe
                };
                serde_json::json!({
                    "job_id":job_id, "error_code":error.code.as_str(), "decision":"return_error",
                    "sql_preview":preview(sql), "reason":preview(&error.message)
                })
            });
        }
        let response = res.as_ref().ok();
        let tenant = goose_ir::TenantTag::current();
        let status = match &res {
            Ok(_) => QueryStatus::Succeeded,
            Err(e) if e.code == ErrorCode::Cancelled => QueryStatus::Cancelled,
            Err(_) => QueryStatus::Failed,
        };
        let wall_ms = response.map_or_else(|| t0.elapsed().as_secs_f64() * 1000.0, |r| r.wall_ms);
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

    pub(super) fn extract_result_cache_probe(
        &self,
        sql: &str,
        plan: &LogicalPlan,
        out_schema: &Schema,
        state: &catalog::CatalogState,
        catalog_snapshot: &std::collections::HashMap<String, Arc<dyn goose_io::TableSource>>,
    ) -> Option<crate::result_cache::CacheProbe> {
        let tenant = self.tenant();
        crate::result_cache::extract_cache_probe(&crate::result_cache::CacheProbeContext {
            epoch: self.result_cache.epoch(),
            sql,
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
        t0: Instant,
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
        let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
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

    #[expect(
        clippy::too_many_arguments,
        reason = "One execution serves synchronous callers and jobs with distinct deadlines and limits"
    )]
    fn execute_sql_inner(
        &self,
        query_id: &str,
        sql: &str,
        prepared: PreparedStatement,
        max_rows: Option<usize>,
        t0: Instant,

        chosen_route: &mut RoutingMode,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
        track_job: bool,
        dispatch: ExecutionDispatch<'_>,
        stage_create: bool,
        max_scan_bytes: Option<u64>,
        evicted_workers: &std::cell::Cell<usize>,
        phases: &PlanningPhases,
        cache_hint: Option<Option<crate::result_cache::ResultCacheKey>>,
    ) -> exn::Result<(QueryExecutionResponse, Option<Box<SinkRegistration>>), ControlError> {
        match prepared {
            PreparedStatement::Plan(plan) => self.execute_planned_sql_inner(
                query_id,
                sql,
                plan,
                max_rows,
                t0,
                chosen_route,
                cancel,
                track_job,
                dispatch,
                stage_create,
                max_scan_bytes,
                evicted_workers,
                phases,
                cache_hint,
            ),
            PreparedStatement::Direct(SqlStatement::LoadSample(spec)) => self
                .execute_sample_load_inner(
                    query_id,
                    &spec,
                    max_rows,
                    t0,
                    chosen_route,
                    cancel,
                    track_job,
                    dispatch,
                    max_scan_bytes,
                    evicted_workers,
                    phases,
                ),
            PreparedStatement::Direct(stmt) => {
                *chosen_route = RoutingMode::LocalScaleUp;
                if track_job {
                    self.jobs
                        .routed(query_id, RoutingMode::LocalScaleUp, 0, None, "direct")?;
                }
                self.execute_direct_statement(query_id, stmt, max_rows, t0, cancel.as_ref())
            }
        }
    }

    fn register_committed_sink(&self, sink: SinkRegistration) -> exn::Result<(), ControlError> {
        let staged =
            ControlCatalog::from_session(self.catalog.read_session().registration_context());
        let mut changes = if sink.format == SinkFormat::Goose {
            self.catalog.refresh_goose_readers(
                &staged,
                |path| goose_io::same_storage_location(path, &sink.target_location),
                sink.table_name.as_deref(),
            )?
        } else {
            Default::default()
        };
        if let Some(name) = sink.table_name {
            let explicit_location = sink.options.explicit_location;
            let mut record = staged
                .register_sink_location_with_options(
                    name,
                    &sink.target_location,
                    sink.format,
                    sink.partition_by,
                    sink.credentials,
                    sink.options,
                )
                .map_err(|e| {
                    let msg = format!("Sink committed but catalog refresh failed: {e}");
                    e.raise(ControlError::internal(msg))
                })?;
            record.sink_options.explicit_location = explicit_location;
            changes.records.push(record);
        }
        self.catalog.install_storage_changes(
            &staged,
            changes,
            self.adhoc_write_epoch
                .load(std::sync::atomic::Ordering::Acquire),
        );
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Sample imports use the same pipeline and job controls as other catalog writes"
    )]
    fn execute_sample_load_inner(
        &self,
        query_id: &str,
        spec: &goose_sql::SampleLoadSpec,
        max_rows: Option<usize>,
        t0: Instant,
        chosen_route: &mut RoutingMode,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
        track_job: bool,
        dispatch: ExecutionDispatch<'_>,
        max_scan_bytes: Option<u64>,
        evicted_workers: &std::cell::Cell<usize>,
        phases: &PlanningPhases,
    ) -> exn::Result<(QueryExecutionResponse, Option<Box<SinkRegistration>>), ControlError> {
        let tables = self.prepare_sample_load(&self.catalog.read_state(), spec, true)?;
        // Admission treats the procedure as direct SQL. Lease warm workers for its sink plans
        // when a pool is configured and no workers were assigned to the outer statement.
        let lease = (self.cluster.pool.get().is_some()
            && matches!(dispatch, ExecutionDispatch::FixedWorkers { addrs: [], .. }))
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
            dispatch
        };
        let mut rows = Vec::with_capacity(tables.len());
        let mut sources = Vec::new();
        let mut bytes_scanned = 0u64;
        let mut committed = false;
        if track_job {
            self.jobs
                .routed(query_id, RoutingMode::LocalScaleUp, 0, None, "sample_load")?;
        }
        for table in tables {
            if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
                exn::bail!(ControlError::timeout("Sample load timed out"));
            }
            if cancel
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
                )?
            };
            let mut route = RoutingMode::LocalScaleUp;
            let executed = self.execute_planned_sql_inner(
                query_id,
                "",
                prepared,
                None,
                t0,
                &mut route,
                cancel.clone(),
                track_job,
                dispatch,
                false,
                max_scan_bytes,
                evicted_workers,
                phases,
                Some(None),
            );
            if route == RoutingMode::DistributedCluster {
                *chosen_route = route;
            }
            let (result, post_commit) = executed?;
            sources.extend(result.referenced_tables.unwrap_or_default());
            committed |= result.committed;
            if let Some(update) = post_commit {
                self.register_committed_sink(*update)?;
            }
            let summary = result.sink_summary.ok_or_else(|| {
                ControlError::internal("Sample load committed without statistics")
            })?;
            bytes_scanned = bytes_scanned.saturating_add(result.bytes_scanned);
            rows.push(table.summary_row(summary.rows_written, summary.bytes_written));
        }
        let goose_dataframe::internal::SqlOutput::Rows {
            schema, batches, ..
        } = goose_dataframe::context::sample_load_output(rows)
            .map_err(ControlError::from_dataframe)?
        else {
            unreachable!("Sample import summary contains rows");
        };
        let (mut response, update) = self.finish_direct_response(
            query_id,
            t0,
            max_rows,
            schema,
            batches,
            "LoadSample".into(),
            None,
        )?;
        response.referenced_tables = Some(sources);
        response.committed = committed;
        response.routing_mode = *chosen_route;
        response.bytes_scanned = bytes_scanned;
        Ok((response, update))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Forwards the controls of a prepared plan to its execution"
    )]
    fn execute_planned_sql_inner(
        &self,
        query_id: &str,
        sql: &str,
        mut prepared: PreparedSql,
        max_rows: Option<usize>,
        t0: Instant,
        chosen_route: &mut RoutingMode,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
        track_job: bool,
        dispatch: ExecutionDispatch<'_>,
        stage_create: bool,
        max_scan_bytes: Option<u64>,
        evicted_workers: &std::cell::Cell<usize>,
        phases: &PlanningPhases,
        cache_hint: Option<Option<crate::result_cache::ResultCacheKey>>,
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
        let result = self.execute_located_plan(
            query_id,
            sql,
            prepared,
            max_rows,
            t0,
            chosen_route,
            cancel,
            track_job,
            dispatch,
            stage_create,
            max_scan_bytes,
            evicted_workers,
            phases,
            cache_hint,
        );
        let note = goose_dataframe::context::settle_created_table(created, result.is_ok());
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

    #[expect(
        clippy::too_many_arguments,
        reason = "Executes a prepared physical plan with optional job cancellation and routing overrides"
    )]
    fn execute_located_plan(
        &self,
        query_id: &str,
        sql: &str,
        prepared: PreparedSql,
        max_rows: Option<usize>,
        t0: Instant,

        chosen_route: &mut RoutingMode,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
        track_job: bool,
        dispatch: ExecutionDispatch<'_>,
        stage_create: bool,
        max_scan_bytes: Option<u64>,
        evicted_workers: &std::cell::Cell<usize>,
        phases: &PlanningPhases,
        cache_hint: Option<Option<crate::result_cache::ResultCacheKey>>,
    ) -> exn::Result<(QueryExecutionResponse, Option<Box<SinkRegistration>>), ControlError> {
        let target_workers = match dispatch {
            ExecutionDispatch::FixedWorkers { addrs, .. } => addrs.len(),
            _ => 1,
        };
        let estimated_scan_bytes = prepared.bytes;
        if max_scan_bytes.is_some_and(|cap| estimated_scan_bytes > cap) {
            exn::bail!(ControlError::new(
                ErrorCode::QuotaExceeded,
                format!(
                    "Estimated scan of {estimated_scan_bytes} bytes exceeds max_scan_bytes {}",
                    max_scan_bytes.unwrap()
                )
            ));
        }

        // Resolve the cache key completely outside the CatalogState read lock so
        // filesystem/object-store stamp probes never block concurrent catalog writers.
        struct CacheCatalogStamp {
            memory_epoch: u64,
            adhoc_epoch: u64,
            sources: std::collections::HashMap<String, Arc<dyn goose_io::TableSource>>,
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
            match cache_hint {
                // A live stream is consumed once and never materialized.
                _ if track_job && self.jobs.live_output(query_id).is_some() => {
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
                            sql,
                            &prepared.optimized.plan,
                            &pre_schema,
                            state,
                            &pre_catalog,
                        );
                        let validation = CacheCatalogStamp {
                            memory_epoch: state.memory_epoch,
                            adhoc_epoch: state.adhoc_epoch,
                            sources: pre_catalog,
                        };
                        (probe, validation)
                    };
                    if let Some(key) = probe.and_then(|p| p.compute_key()) {
                        if let Some(cached) = self.result_cache.get(&key) {
                            *chosen_route = RoutingMode::LocalScaleUp;
                            return Ok((
                                self.finish_cached_response(
                                    query_id, &cached, max_rows, t0, track_job,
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

        let (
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
        ) = {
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
                    let still_valid = state.memory_epoch == stamp.memory_epoch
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
            let (routing_mode, mode) = if dry_run {
                self.preview_route(
                    plan,
                    routing_sink,
                    est_bytes,
                    state,
                    guard,
                    admission_trace.as_ref(),
                )
            } else {
                match dispatch {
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
                        let (routing, worker_addrs) = self.choose_routing(
                            plan,
                            routing_sink,
                            est_bytes,
                            state,
                            guard,
                            roster.as_deref(),
                        );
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
            let reason = match dispatch {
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
                    "worker_id":w.worker_id, "instance_id":w.instance_id, "state":w.state, "rpc_addr":w.rpc_addr,
                    "excluded_reason":w.offline_reason, "selected":addrs.contains(&w.rpc_addr),
                    "last_heartbeat_ms":w.last_heartbeat_ms
                })).collect();
                serde_json::json!({"job_id":query_id, "needed_workers":addrs.len(), "candidates":candidates,
                    "needed_workers_source": match dispatch { ExecutionDispatch::Auto => "automatic_routing",
                        ExecutionDispatch::FixedWorkers { .. } => "admission_lease" },
                    "estimated_scan_bytes":est_bytes,"route":routing_mode,"routing_reason":reason})
            });
            if let (Some(roster), ExecutionMode::DistributedTcp { worker_addrs }) = (&roster, &mode)
                && roster.iter().any(|w| w.offline_reason.is_some())
                && worker_addrs.len() < roster.len()
            {
                goose_io::execution_log::warning("worker_unavailable_at_dispatch", || {
                    serde_json::json!({
                        "job_id":query_id,"registered_workers":roster.len(),"selected_workers":worker_addrs.len(),
                        "unavailable":roster.iter().filter_map(|w| w.offline_reason.map(|reason| serde_json::json!({
                            "worker_id":w.worker_id,"reason":reason
                        }))).collect::<Vec<_>>()
                    })
                });
            }
            *chosen_route = routing_mode;
            if track_job {
                let count = match &mode {
                    ExecutionMode::DistributedTcp { worker_addrs } => worker_addrs.len(),
                    _ => 0,
                };
                self.jobs
                    .routed(query_id, routing_mode, count, Some(est_bytes), reason)?;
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
                    job: query_id.into(),
                    emit: log_dispatch,
                });
            }
            let planner = phases.enter(PlanningPhase::PlannerCpu);
            let workers = exec_cfg.planning_workers(target_workers);
            let mut opt_res = guard
                .optimizer()
                .finalize_for_topology(
                    opt_res,
                    workers,
                    exec_cfg.effective_broadcast_threshold_bytes(workers),
                    Some(guard),
                )
                .map_err(ControlError::from)?;
            let final_search = opt_res.take_join_search();
            let mut plan_memo = opt_res.take_memo();
            // Capture the sink-wrapped optimized tree before splitting TEMP sinks.
            let temp_opt_tree = logical_tree
                .is_some()
                .then(|| {
                    sink.as_ref()
                        .map(|spec| spec.explain_node(opt_res.plan.explain_tree()))
                })
                .flatten();
            let rbo_trace = if explain_mode.is_some_and(|o| o.verbose) {
                rbo_trace_to_dtos(&opt_res.trace)
            } else {
                Vec::new()
            };
            let out_schema = if sink.is_some() {
                goose_ir::SinkSpec::output_schema()
            } else {
                opt_res.plan.schema()
            };
            let plan = opt_res.plan;
            let (durable_sink, temp_sink) = match sink {
                Some(spec) if spec.format == SinkFormat::Memory => (None, Some(*spec)),
                other => (other, None),
            };
            let (sink_post_commit, sink_runtime_override, staged_commit) = if let Some(ref spec) =
                durable_sink
            {
                self.check_output(guard, spec.table_name.as_deref(), &spec.target_path)?;
                let target_rec =
                    spec.table_name
                        .as_deref()
                        .and_then(|name| state.table_record(name))
                        .or_else(|| {
                            let location = spec.target_path.trim_end_matches('/');
                            let (name, _) = state.registrations.iter().find(|(_, stamp)| {
                                stamp.location.trim_end_matches('/') == location
                            })?;
                            state.table_record(name)
                        });
                let table_creds = target_rec
                    .map(|record| record.storage_credentials())
                    .unwrap_or_default();
                // A REST table is published by its catalog session, which only the sink has.
                let rest = spec
                    .options
                    .iceberg_catalog
                    .as_ref()
                    .is_some_and(|catalog| {
                        catalog.kind == goose_ir::plan::IcebergCatalogKind::Rest
                    });
                let effective_creds = if !table_creds.is_empty() && !rest {
                    table_creds
                } else {
                    guard
                        .credentials_for_sink(&spec.target_path, spec.table_name.as_deref())
                        .map_err(ControlError::from_io)?
                };
                let effective_creds =
                    effective_creds.with_location_policy(guard.location_policy().clone());
                let runtime =
                    goose_io::IoStorageProvider::with_credentials(effective_creds.clone())
                        .with_spill_dir(self.spill_dir.clone())
                        .with_remote_spill_uri(self.remote_spill_uri.clone())
                        .with_format_registry(Arc::clone(guard.format_registry()));
                let runtime = guard.configure_sink_runtime(runtime, spec);
                let table_name = guard.sink_registration_name(spec);
                let mut post =
                    (table_name.is_some() || spec.format == SinkFormat::Goose).then(|| {
                        Box::new(SinkRegistration {
                            table_name: table_name.map(str::to_owned),
                            target_location: spec.target_path.clone(),
                            format: spec.format.clone(),
                            options: spec.options.clone(),
                            partition_by: spec.partition_by.clone(),
                            credentials: effective_creds,
                        })
                    });
                let staged_commit = stage_create.then(|| {
                    Arc::new(CatalogSinkCommitter {
                        control: self.clone(),
                        update: post.take(),
                        refresh_error: Default::default(),
                        cancel: cancel.clone(),
                    })
                });
                let runtime: Arc<dyn goose_vector::SinkRuntime> = Arc::new(match &staged_commit {
                    Some(commit) => runtime.with_committer(commit.clone()),
                    None => runtime,
                });
                (post, Some(runtime), staged_commit)
            } else {
                (None, None, None)
            };

            let catalog_snapshot = self.catalog_for_plan(guard, &plan, dry_run)?;
            if matches!(
                dispatch,
                ExecutionDispatch::FixedWorkers {
                    oom_retry: true,
                    ..
                }
            ) {
                // Keep all workers leased for an OOM retry active across post-shuffle stages
                // instead of coalescing sub-64MiB shuffles back onto fewer workers.
                exec_cfg.aqe_target_stage_bytes_per_worker = 1;
            }

            let opt_plan = plan;
            let cardinality = explain_mode.is_some_and(|o| o.analyze).then(|| {
                goose_exec::CardinalityProfile::new_with_sink(
                    &opt_plan,
                    durable_sink.is_some(),
                    guard,
                )
            });
            let (phys_plan, choices, _) =
                PhysicalPlanner::new_with_stats(&exec_cfg, &catalog_snapshot, Some(guard))
                    .plan_optional_sink_with_memo_and_trace(
                        &opt_plan,
                        durable_sink.as_deref(),
                        &mut plan_memo,
                        target_workers,
                        explain_mode.is_some(),
                        false,
                    )
                    .map_err(ControlError::from_exec)?;
            drop(planner);
            self.configure_shuffle(&mut exec_cfg)?;
            exec_cfg.query_deadline = goose_vector::QueryDeadline::current();
            exec_cfg.scan_byte_budget = goose_vector::ScanByteBudget::current();
            (
                explain_mode,
                logical_tree,
                opt_plan,
                cardinality,
                (
                    admission_trace
                        .map(std::cell::RefCell::into_inner)
                        .filter(|t| !t.text.is_empty()),
                    final_search,
                ),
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
                resolved_cache_key,
            )
        };

        let pruning = if explain_mode.is_some() {
            phys_plan
                .scan_pruning(&catalog_snapshot)
                .map_err(ControlError::from_exec)?
        } else {
            Default::default()
        };

        // Format only when emitting a successful public response. Admission,
        // execution errors and internal sample imports do not need these trees.
        let render_plans = || {
            let Some(mut logical) = logical_tree.map(|tree| *tree) else {
                return Default::default();
            };
            let mut optimized = temp_opt_tree.unwrap_or_else(|| opt_plan.explain_tree());
            let options = explain_mode.unwrap_or_default();
            if options.format == ExplainFormat::Text {
                return (
                    logical.render_redacted(options.format, goose_io::redact_uri_in_text),
                    optimized.render_redacted(options.format, goose_io::redact_uri_in_text),
                    goose_io::redact_uri_in_text(&PhysicalPlanner::display_choices(
                        &phys_plan, &choices, &pruning,
                    )),
                    None,
                );
            }
            let mut physical = phys_plan.explain_tree(&pruning);
            for tree in [&mut logical, &mut optimized, &mut physical] {
                tree.redact(goose_io::redact_uri_in_text);
            }
            let logical_plan = logical.render(options.format);
            let optimized_plan = optimized.render(options.format);
            let physical_plan = physical.render(options.format);
            let plans = (!options.analyze || options.verbose).then(|| {
                ExplainNode::plans(options.verbose.then_some(logical), optimized, physical)
                    .optional(
                        "physical_alternatives",
                        (!choices.is_empty())
                            .then(|| goose_io::redact_uri_in_text(&choices.join("\n"))),
                    )
            });
            (logical_plan, optimized_plan, physical_plan, plans)
        };

        let write_search =
            |out: &mut String, scans: &std::collections::HashMap<String, Option<usize>>| {
                if let Some(admission) = &join_trace.0 {
                    out.push_str("Admission join search\n");
                    admission.append_to(out, scans);
                    out.push_str("Final join search\n");
                }
                join_trace.1.append_to(out, scans);
            };
        // Handle EXPLAIN / EXPLAIN VERBOSE without executing
        if let Some(ExplainOptions {
            verbose,
            analyze: false,
            ..
        }) = explain_mode
        {
            let (logical_tree, opt_tree, phys_tree, plans) = render_plans();
            let mut trace = String::new();
            if verbose {
                let mut search = String::new();
                write_search(&mut search, &Default::default());
                trace.push_str(&goose_io::redact_uri_in_text(&search));
                trace.push_str("\n== RBO Rule Trace ==\n");
                for t in &rbo_trace {
                    if t.changed {
                        trace.push_str(&format!(
                            "[iter {}] {} APPLIED:\n{}\n",
                            t.iteration, t.rule_name, t.plan_tree
                        ));
                    }
                }
            }
            let explain_text = if let Some(tree) = plans {
                tree.optional("optimization_trace", verbose.then_some(trace))
                    .render(ExplainFormat::Json)
            } else {
                format!(
                    "== Logical Plan ==\n{logical_tree}\n== Optimized Logical Plan ==\n{opt_tree}\n== Physical Plan ({routing_mode:?}) ==\n{phys_tree}\n{trace}"
                )
            };
            let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
            return Ok((
                QueryExecutionResponse {
                    logical_plan: logical_tree,
                    optimized_plan: opt_tree,
                    physical_plan: phys_tree,
                    rbo_trace,
                    referenced_tables: prepared.referenced_tables,
                    explain_text: Some(explain_text),
                    ..QueryExecutionResponse::empty(query_id, routing_mode, wall_ms)
                },
                None,
            ));
        }

        phys_plan.register_scan_progress(&exec_cfg.scan_byte_budget, &catalog_snapshot);
        exec_cfg
            .scan_byte_budget
            .set_cpu_capacity(exec_cfg.num_drivers);
        let _local_admission = crate::local_admission::acquire(
            &opt_plan,
            estimated_scan_bytes,
            &exec_cfg,
            cancel.as_deref(),
        )?;

        let (mut batches, mut profile, emitted_rows, streamed_cache_batches) = {
            let initial = match &exec_cfg.execution_mode {
                ExecutionMode::DistributedTcp { worker_addrs } => worker_addrs.as_slice(),
                _ => &[],
            };
            let admission_order: std::collections::HashMap<_, _> = initial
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
            let capacity = match dispatch {
                ExecutionDispatch::FixedWorkers { .. } => initial.len(),
                _ if initial.len() == 1 => 1,
                _ => usize::MAX,
            };
            let raw_output = if track_job
                && explain_mode.is_none()
                && temp_sink.is_none()
                && staged_commit.is_none()
            {
                self.jobs.root_output(query_id, &out_schema)
            } else {
                None
            };
            type CacheTee = Arc<parking_lot::Mutex<Option<(Vec<RowVector>, usize)>>>;
            let max_entry_bytes = self.result_cache.max_entry_bytes();
            let cache_tee: Option<CacheTee> = (cache_key.is_some() && raw_output.is_some())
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
            let planning_ns = t0.elapsed().as_nanos() as u64;
            let budget = &exec_cfg.scan_byte_budget;
            let before = budget.stage_progress().2;
            let result = self.coordinator.execute_plan_with_options(
                &phys_plan,
                &exec_cfg,
                &catalog_snapshot,
                goose_exec::distributed::cluster::ExecuteOptions {
                    cancel,
                    sink_runtime: sink_runtime_override,
                    membership: Some(goose_exec::distributed::cluster::StageMembership {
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
                crate::metrics::record_worker_cpu(ns);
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
            let (batches, mut profile) =
                result.map_err(|err| self.map_worker_exec_error(err, initial, evicted_workers))?;
            profile.query_timing.get_or_insert_default().planning_ns = planning_ns;
            let captured = cache_tee.and_then(|tee| tee.lock().take().map(|(b, _)| b));
            (
                batches,
                profile,
                output.and_then(|_| self.jobs.emitted_rows(query_id)),
                captured,
            )
        };
        let post_exec_t0 = fastant::Instant::now();
        if let Some(commit) = &staged_commit
            && let Some(error) = commit.refresh_error.lock().take()
        {
            return Err(error);
        }
        if let Some(spec) = temp_sink {
            let (_, info) = self
                .catalog
                .commit_temp_sink(&spec, phys_plan.schema(), batches)?;
            batches =
                vec![goose_exec::sink_summary_to_batch(&info).map_err(ControlError::from_exec)?];
            profile.sink_summary = Some(info);
        }
        let (logical_tree, opt_tree, phys_tree, plans) = render_plans();
        let control_post_ns = post_exec_t0.elapsed().as_nanos() as u64;
        if let Some(timing) = profile.query_timing.as_mut() {
            timing.post_exec_ns = timing.post_exec_ns.saturating_add(control_post_ns);
        }
        let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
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
            referenced_tables: prepared.referenced_tables,
            committed: profile.sink_summary.is_some(),
            bytes_scanned,
            spilled_bytes,
            pruned_row_groups,
            pruned_files,
            file_counts_incomplete: profile.aggregate_file_counts_incomplete(),
            logical_plan: logical_tree,
            optimized_plan: opt_tree,
            physical_plan: phys_tree,
            rbo_trace,
            profile: profile_dto,
            sink_summary,
            ..QueryExecutionResponse::empty(query_id, routing_mode, wall_ms)
        };
        if let Some(ExplainOptions {
            verbose,
            analyze: true,
            format,
        }) = explain_mode
        {
            let mut tree = cardinality
                .expect("ANALYZE captures cardinalities")
                .explain_tree(&profile, verbose, format, &pruning, write_search);
            if format == ExplainFormat::Json {
                tree.metric(
                    "output_rows",
                    batches.iter().map(|b| b.active_rows()).sum::<usize>(),
                );
                if let Some(timing) = &profile.query_timing {
                    tree.metric("planning_ns", timing.planning_ns);
                }
                for phase in PlanningPhase::ALL {
                    tree.metric(phase.profile_key(), phases.total_ns(phase));
                }
                if let Some(plans) = plans {
                    tree.children.insert(0, plans);
                }
            }
            let mut text = String::new();
            if verbose && format == ExplainFormat::Text {
                text = format!(
                    "== Logical Plan ==\n{}\n== Optimized Logical Plan ==\n{}\n== Physical Plan ({routing_mode:?}) ==\n{}\n",
                    response.logical_plan, response.optimized_plan, response.physical_plan,
                );
            }
            text.push_str(&tree.render_redacted(format, goose_io::redact_uri_in_text));
            response.explain_text = Some(text);
        } else {
            (
                response.columns,
                response.rows,
                response.total_rows,
                response.truncated,
            ) = summarize_batches(&out_schema, &batches, max_rows);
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

    pub(super) fn adapt_stateless_error(
        &self,
        err: exn::Exn<ControlError>,
    ) -> exn::Exn<ControlError> {
        if self.mode != "serve" {
            return err;
        }
        let Some(message) = rewrite_stateless_temp_hint(&err.message) else {
            return err;
        };
        let mut mapped = (*err).clone();
        mapped.message = message;
        if let Some(report) = mapped.report.as_deref_mut() {
            report.message = mapped.message.clone();
            for cause in &mut report.causes {
                if let Some(rewritten) = rewrite_stateless_temp_hint(&cause.message) {
                    cause.message = rewritten;
                }
            }
        }
        err.raise(mapped)
    }

    fn map_worker_exec_error(
        &self,
        err: exn::Exn<goose_exec::DistributedError>,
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

pub(super) fn stateless_temp_error() -> ControlError {
    ControlError::invalid_sql(
        "Stateless serve does not persist temporary tables or views across requests. Use a WITH CTE, CREATE VIEW (on a writable catalog mount), or write to a mounted .goose or Iceberg table",
    )
}

fn rewrite_stateless_temp_hint(message: &str) -> Option<String> {
    if let Some(prefix) =
        message.strip_suffix(", specify LOCATION '<path>', or use CREATE TEMP TABLE")
    {
        return Some(format!("{prefix} or specify LOCATION '<path>'"));
    }
    if let Some(prefix) = message.strip_suffix(". Use CREATE TEMP TABLE AS for memory") {
        return Some(prefix.to_owned());
    }
    if message == "Use CREATE TEMP TABLE for in-memory tables" {
        return Some(stateless_temp_error().message);
    }
    if let Some(prefix) = message.strip_suffix(" or use CREATE TEMP VIEW") {
        return Some(prefix.to_owned());
    }
    None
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

fn log_dispatch(job: &str, execution: u64, observation: goose_exec::config::DispatchEvent<'_>) {
    use goose_exec::config::DispatchEvent;
    match observation {
        DispatchEvent::Started => goose_io::execution_log::event("execution_started", || {
            serde_json::json!({
                "job_id":job, "execution_id":execution
            })
        }),
        DispatchEvent::LayoutRepair {
            exchange,
            operator,
            required,
        } => goose_io::execution_log::warning("stage_partition_repair", || {
            serde_json::json!({
                "job_id":job, "execution_id":execution, "exchange":exchange,
                "operator":operator, "required":format!("{required:?}")
            })
        }),
        DispatchEvent::Restart {
            reason,
            error,
            remaining_workers,
        } => goose_io::execution_log::warning("job_recovery", || {
            serde_json::json!({
                "job_id":job,"execution_id":execution,"decision":"restart_batch","reason":reason,
                "error_code":error.as_str(),"remaining_workers":remaining_workers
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
                "job_id":job,"execution_id":execution,"stage":stage,"fragment":shard,
                "attempt":attempt,"rpc_addr":address,"replay":replay
            })
        }),
    }
}
