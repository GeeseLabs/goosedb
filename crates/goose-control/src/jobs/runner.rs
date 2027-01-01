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

//! Active job runtime state, request validation, submission, and execution loop.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use parking_lot::Mutex;

use crate::ControlError;
use crate::ControlPlane;
use crate::ProfileNodeDto;
use crate::QueryExecutionResponse;
use crate::RoutingMode;
use crate::WorkloadClass;
use crate::history::now_epoch_ms_for_host;
use crate::jobs::CANCELLED;
use crate::jobs::CHUNK_ROWS;
use crate::jobs::JobManager;
use crate::jobs::JobProgressDto;
use crate::jobs::JobRecord;
use crate::jobs::JobRequest;
use crate::jobs::JobState;
use crate::jobs::UNATTACHED;
use crate::jobs::live;
use crate::jobs::params::bind_params_mapped;
use crate::jobs::results;
use crate::jobs::results::Results;
use crate::jobs::types::ResultMode;
use crate::jobs::uploads;
use crate::planning::QueryPreview;

const DEFAULT_RESTRICTED_MAX_RECURSION_DEPTH: u64 = 10_000;

pub(crate) struct DurableAttempt {
    pub(crate) writer: results::ResultWriter,
    pub(crate) logical_bytes: usize,
}

pub(crate) enum ActiveOutput {
    Buffered,
    Stream(Arc<live::LiveArrow>),
    Durable {
        force_parquet: bool,
        ephemeral: bool,
        attempt: Option<Arc<Mutex<DurableAttempt>>>,
    },
}

impl ActiveOutput {
    pub(crate) fn stream(&self) -> Option<&Arc<live::LiveArrow>> {
        match self {
            Self::Stream(stream) => Some(stream),
            _ => None,
        }
    }

    pub(crate) fn take_stream(&mut self) -> Option<Arc<live::LiveArrow>> {
        if matches!(self, Self::Stream(_)) {
            let Self::Stream(stream) = std::mem::replace(self, Self::Buffered) else {
                unreachable!();
            };
            Some(stream)
        } else {
            None
        }
    }
}

pub(crate) struct Active {
    pub(crate) pool_wait_ns: Option<u64>,
    pub(crate) pending_key: Option<String>,
    pub(crate) admitted: bool,
    // Serialize terminal writes with cancellation and reservation cleanup.
    // Never wait for this lock while holding active.
    pub(crate) publication: Arc<Mutex<()>>,
    pub(crate) tenant: String,
    pub(crate) subject: String,
    pub(crate) cluster: std::sync::Weak<crate::ClusterState>,
    pub(crate) flag: Arc<AtomicBool>,
    pub(crate) output: ActiveOutput,
    pub(crate) budget: goose_vector::ScanByteBudget,
    pub(crate) deadline: goose_vector::QueryDeadline,
    pub(crate) reason: Option<StopReason>,
    pub(crate) done: Arc<asyncband::event::ManualResetEvent>,
    pub(crate) timer: Option<tokio::task::AbortHandle>,
    pub(crate) attach_timer: Option<tokio::task::AbortHandle>,
}

impl Active {
    // Polling observes the current interval on a copy. Only transitions charge
    // the stored record, including cancellation and failures before dispatch.
    pub(crate) fn observe_pool_wait(
        &self,
        host: &goose_ir::GlobalContext,
        progress: &mut JobProgressDto,
    ) {
        if let Some(start_ns) = self.pool_wait_ns {
            let elapsed = host.monotonic_ns().saturating_sub(start_ns) / 1_000_000;
            progress.pool_wait_ms += elapsed;
        }
    }

    pub(crate) fn stop_timers(&mut self) {
        if let Some(timer) = self.timer.take() {
            timer.abort();
        }
        if let Some(timer) = self.attach_timer.take() {
            timer.abort();
        }
    }
}

impl Drop for Active {
    fn drop(&mut self) {
        self.stop_timers();
        if let Some(live) = self.output.take_stream() {
            live.publish(false);
        }
        self.done.set();
    }
}

pub(crate) struct JobReservation {
    pub(crate) manager: Arc<JobManager>,
    pub(crate) id: String,
    pub(crate) published: bool,
}

impl Drop for JobReservation {
    fn drop(&mut self) {
        let Some(publication) = self.manager.publication(&self.id) else {
            return;
        };
        let _publishing = publication.lock();
        if self.published {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if let Some(mut record) = self.manager.hot.get(&self.id)
                    && !record.state.terminal()
                {
                    let host = self.manager.global_context();
                    let reason = self.manager.active.lock().get_mut(&self.id).and_then(|a| {
                        a.observe_pool_wait(&host, &mut record.progress);
                        a.pool_wait_ns = None;
                        a.reason
                    });
                    if let Some(reason) = reason {
                        record.finish_with_error(&host, &reason.error(), None);
                    } else {
                        record.finish_with_error(
                            &host,
                            &ControlError::internal("Job execution interrupted"),
                            None,
                        );
                    }
                    let _ = self.manager.store.update(&record);
                }
            }));
        }
        self.manager.release(&self.id, false);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum StopReason {
    Timeout,
    Unattached,
    Cancelled,
}

impl StopReason {
    pub(crate) fn error(self) -> ControlError {
        match self {
            Self::Timeout => ControlError::timeout("Job timed out"),
            Self::Unattached => ControlError::cancelled(UNATTACHED),
            Self::Cancelled => ControlError::cancelled(CANCELLED),
        }
    }
}

fn invalid_job_syntax(
    statement: &str,
    original: &str,
    primary: Option<goose_ir::SourceSpan>,
) -> ControlError {
    let category = if statement
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .find(|s| !s.is_empty())
        .is_some_and(|s| s.eq_ignore_ascii_case("CALL"))
    {
        "CALL"
    } else {
        "SQL"
    };
    match primary.and_then(|s| Some((s, s.line_column(original)?))) {
        Some((span, (line, column))) => {
            let mut error = ControlError::invalid_sql(format!(
                "Invalid {category} statement at Line: {line}, Column: {column}"
            ));
            error.sql_location = Some(Box::new(crate::error::SqlLocation {
                primary: span.start..span.end,
                related: None,
                types: None,
            }));
            error
        }
        None => ControlError::invalid_sql(format!("Invalid {category} statement")),
    }
}

pub(crate) fn ceiling(request: Option<u64>, configured: Option<u64>) -> Option<u64> {
    match (request, configured) {
        (Some(a), Some(b)) => Some(a.min(b)),
        _ => request.or(configured),
    }
}

/// Monotonically clamps a requested `max_recursion_depth` against server/principal ceilings.
/// `0` (unlimited) is never permitted when a positive ceiling exists or in restricted sessions.
fn clamp_recursion_depth(
    requested: Option<u64>,
    ceiling: Option<u64>,
    restricted: bool,
) -> Option<u64> {
    let cap = ceiling
        .filter(|&v| v > 0)
        .or_else(|| restricted.then_some(DEFAULT_RESTRICTED_MAX_RECURSION_DEPTH));
    match (requested, cap) {
        (Some(0), Some(cap)) => Some(cap),
        (Some(0), None) => Some(0),
        (Some(req), Some(cap)) => Some(req.min(cap)),
        (Some(req), None) => Some(req),
        (None, Some(cap)) => Some(cap),
        (None, None) => None,
    }
}

impl JobManager {
    fn check_request<'a>(
        &self,
        control: &ControlPlane,
        req: &'a JobRequest,
    ) -> exn::Result<(goose_sql::BoundSql<'a>, Vec<bool>), ControlError> {
        let bound = bind_params_mapped(&req.sql, &req.params);
        let is_maintenance = bound.as_ref().is_ok_and(|bound| {
            let statements = bound.statements();
            !statements.is_empty()
                && statements.iter().all(|&(_, statement)| {
                    goose_sql::validate_read_only_sql(statement).is_err()
                        && matches!(
                            goose_sql::parse_context_sql(statement),
                            Ok(Some(goose_sql::ContextStatement::Optimize { .. }))
                        )
                })
        });
        control.authorize_write_origin(&req.write_origin, is_maintenance)?;
        let bound = bound?;
        let statements = bound.statements();
        if statements.is_empty() {
            exn::bail!(ControlError::invalid_sql("SQL is empty"));
        }
        let result_mode = ResultMode::parse(req.result_mode.as_deref())?;
        let stream = result_mode.is_stream();
        let stream_err_msg = result_mode.stream_single_statement_error();
        if stream && statements.len() != 1 {
            exn::bail!(ControlError::stream_unsupported(stream_err_msg));
        }
        let scopes = &control.principal.scopes;

        let mut checks = Vec::with_capacity(statements.len());
        let mut mutating_count = 0usize;
        for &(offset, statement) in &statements {
            if let Err(error) = goose_sql::validate_sql_syntax(statement)
                && !goose_sql::mutates_temp_tables(statement)
            {
                let primary = error.span.map(|s| bound.original_span(s.offset(offset)));
                return Err(invalid_job_syntax(statement, &req.sql, primary).into());
            }
            control.validate_stateless_sql(statement)?;
            let read_only = goose_sql::validate_read_only_sql(statement).is_ok();
            let is_maintain = !read_only
                && matches!(
                    goose_sql::parse_context_sql(statement),
                    Ok(Some(goose_sql::ContextStatement::Optimize { .. }))
                );
            if req.read_only && !read_only {
                return Err(ControlError::access_denied(
                    "Session is read-only; only read-only queries are allowed",
                )
                .into());
            }
            if req.ephemeral && !read_only {
                return Err(
                    ControlError::invalid_request("Ephemeral jobs must be read-only").into(),
                );
            }
            if stream && !read_only {
                return Err(ControlError::stream_unsupported(stream_err_msg).into());
            }
            if self.options.read_only && !read_only {
                return Err(ControlError::access_denied(
                    "Server is running in read-only mode; only read-only queries are allowed",
                )
                .into());
            }
            if read_only {
                if !scopes.contains("query:read") {
                    return Err(ControlError::access_denied("Requires query:read").into());
                }
            } else if is_maintain {
                if !scopes.contains("query:maintain") && !scopes.contains("query:write") {
                    return Err(ControlError::access_denied(
                        "Requires query:maintain or query:write",
                    )
                    .into());
                }
            } else if !scopes.contains("query:write") {
                return Err(ControlError::access_denied("Requires query:write").into());
            }
            if !read_only {
                mutating_count += 1;
            }
            checks.push(read_only);
        }
        if mutating_count > 1 {
            exn::bail!(ControlError::invalid_sql(
                "Multi-statement scripts may contain at most one mutating DML/DDL statement per non-transactional job; submit independent idempotent jobs or orchestrate with GooseFlow",
            ));
        }
        if control.catalog.read_session().is_read_only() && checks.contains(&false) {
            exn::bail!(ControlError::access_denied("Workspace is read-only"));
        }
        if let Some(spec) = &req.workspace {
            control.authorize_workspace(spec)?;
            if spec.defaults.read_only == Some(true) && checks.contains(&false) {
                exn::bail!(ControlError::access_denied("Workspace is read-only"));
            }
        }
        Ok((bound, checks))
    }

    pub(crate) fn session_for_request(
        control: &ControlPlane,
        req: &mut JobRequest,
    ) -> ControlPlane {
        if control.tenant.is_some() || req.tenant.is_default() {
            req.tenant = control.tenant();
        }
        if let Some(spec) = &req.workspace {
            let limits = goose_session::context::workspace_limits(spec);
            req.limits.timeout_ms = ceiling(req.limits.timeout_ms, limits.timeout_ms);
            req.limits.max_scan_bytes = ceiling(req.limits.max_scan_bytes, limits.max_scan_bytes);
        }
        let quota = &control.principal.quota;
        req.read_only |= req.sandbox.read_only;
        req.limits.timeout_ms = ceiling(
            ceiling(req.limits.timeout_ms, quota.max_timeout_ms),
            req.sandbox.timeout_ms,
        );
        req.limits.max_scan_bytes = ceiling(
            ceiling(req.limits.max_scan_bytes, quota.max_scan_bytes),
            req.sandbox.max_scan_bytes,
        );
        req.limits.memory_limit = ceiling(
            ceiling(req.limits.memory_limit, quota.max_memory_bytes),
            req.sandbox.max_memory_bytes,
        );
        let recursion_ceiling = quota
            .max_recursion_depth
            .filter(|&v| v > 0)
            .into_iter()
            .chain(
                control
                    .jobs
                    .options
                    .default_max_recursion_depth
                    .filter(|&v| v > 0),
            )
            .chain(req.sandbox.max_recursion_depth.filter(|&v| v > 0))
            .min();
        let restricted = req.read_only
            || control.jobs.options.read_only
            || control.auth_state().requires_auth()
            || !control.principal.scopes.contains("query:write");
        req.limits.max_recursion_depth = clamp_recursion_depth(
            req.limits.max_recursion_depth,
            recursion_ceiling,
            restricted,
        );
        let overlay = control.session_overlay_with_tenant(req.tenant.clone());
        let effective_ceiling = recursion_ceiling
            .or_else(|| restricted.then_some(DEFAULT_RESTRICTED_MAX_RECURSION_DEPTH));
        if let Some(cap) = effective_ceiling {
            overlay
                .catalog
                .write_state()
                .session
                .clamp_max_recursion_depth(cap);
        }
        overlay
    }

    fn configure_session(
        &self,
        control: &ControlPlane,
        req: &JobRequest,
    ) -> exn::Result<Vec<Arc<uploads::Upload>>, ControlError> {
        if let Some(spec) = &req.workspace {
            control.apply_remote_workspace(spec)?;
        }
        {
            let session = &mut control.catalog.write_state().session;
            if let Some(ref selected) = req.session_namespace {
                let db = selected.catalog.as_deref().unwrap_or("memory").to_owned();
                let ns = if db.eq_ignore_ascii_case("memory") {
                    None
                } else {
                    selected
                        .schema
                        .as_deref()
                        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("default"))
                        .map(str::to_owned)
                };
                session
                    .execute_context_statement(goose_sql::ContextStatement::Use {
                        database: db,
                        namespace: ns,
                    })
                    .map_err(ControlError::from_dataframe)?;
            }
            let effective_user = req
                .session_user
                .as_deref()
                .filter(|u| !u.is_empty())
                .or_else(|| {
                    let subj = control.principal.subject.as_str();
                    (!subj.is_empty()).then_some(subj)
                })
                .map(str::to_owned);
            session.set_current_user(effective_user);
            session.set_write_origin(req.write_origin.clone());
            if let Some(mode) = req.stage_execution_mode {
                session.set_stage_execution_mode(mode);
            }
            if let Some(limit) = req.limits.max_recursion_depth {
                session.set_max_recursion_depth(limit);
            }
            if let Some(memory) = req.limits.memory_limit {
                session.clamp_memory_limit(usize::try_from(memory).unwrap_or(usize::MAX));
            }
            if req.sandbox != goose_session::context::SessionSandbox::default() {
                session.merge_sandbox(req.sandbox);
            }
        }
        self.bind_job_inputs(control, req)
    }

    pub(crate) fn dry_run(
        &self,
        control: &ControlPlane,
        mut req: JobRequest,
    ) -> exn::Result<QueryPreview, ControlError> {
        let _context = control.global.enter();
        let control = Self::session_for_request(control, &mut req);
        let _limits = control.enter_inspection_limits(req.limits.timeout_ms);
        let deadline = goose_vector::QueryDeadline::current();
        if deadline.remaining_ms() == Some(0) {
            exn::bail!(StopReason::Timeout.error());
        }
        let (bound, checks) = self.check_request(&control, &req)?;
        let budget = goose_vector::ScanByteBudget::tracked_for_host(
            Arc::clone(&control.global),
            ceiling(
                req.limits.max_scan_bytes,
                self.options.default_max_scan_bytes,
            ),
        );
        budget
            .set_read_limits(
                control.query_read_limits(req.workspace.as_ref(), req.limits.max_inflight_reads)?,
            )
            .map_err(ControlError::from_io)?;
        let _scan = budget.enter();
        let _pins = self.configure_session(&control, &req)?;
        let mut preview = QueryPreview {
            read_only: !checks.contains(&false),
            bytes: Some(0),
            ..Default::default()
        };
        control.check_job_script(&bound, Some(&mut preview))?;
        if deadline.remaining_ms() == Some(0) {
            exn::bail!(StopReason::Timeout.error());
        }
        Ok(preview)
    }

    pub fn submit(
        self: &Arc<Self>,
        control: ControlPlane,
        mut req: JobRequest,
    ) -> exn::Result<JobRecord, ControlError> {
        let _context = control.global.enter();
        let control = Self::session_for_request(&control, &mut req);
        let (bound, checks) = self.check_request(&control, &req)?;
        let result_mode = ResultMode::parse(req.result_mode.as_deref())?;
        let capture_final_read = !result_mode.is_stream() && checks.last() == Some(&true);
        let (r, reservation) = self.reserve(&control, &req, |job| {
            let control = control.clone();
            let pins = self.configure_session(&control, &req)?;
            if checks.len() > 1 && checks.contains(&false) {
                control.check_job_script(&bound, None)?;
            } else {
                for ((_, statement), read_only) in bound.statements().into_iter().zip(checks) {
                    control.check_job_statement(statement, read_only)?;
                }
            }
            job.stage_execution_mode = Some(
                control
                    .catalog
                    .read_session()
                    .config()
                    .stage_execution_mode
                    .as_str()
                    .into(),
            );
            Ok((control, pins))
        })?;
        if let Some((guard, (control, pins))) = reservation {
            let id = r.job_id.clone();
            let m = self.clone();
            let workload =
                WorkloadClass::for_sql_script(&req.sql, req.stage_execution_mode, req.ephemeral);
            if let Err(err) = self.exec_pool.submit_with_class(
                Some(id.clone()),
                workload,
                req.tenant.clone(),
                move || {
                    let _reservation = (guard, pins);
                    if let Err(e) = m.run(&control, &id, req, None, capture_final_read) {
                        log::debug!("Job {id}: {e}");
                    }
                    drop(_reservation);
                    m.maybe_run_throttled_prune(&control);
                },
            ) {
                return Err(ControlError::transport(format!(
                    "Failed to spawn query execution worker: {err}"
                ))
                .into());
            }
        }
        Ok(r)
    }

    pub fn execute(
        self: &Arc<Self>,
        control: &ControlPlane,
        sql: &str,
        max_rows: Option<usize>,
    ) -> exn::Result<QueryExecutionResponse, ControlError> {
        let mut req = JobRequest::sql(sql);
        req.tenant = control.tenant();
        let (record, _reservation) = self.reserve(control, &req, |job| {
            job.stage_execution_mode = Some(
                control
                    .catalog
                    .read_session()
                    .config()
                    .stage_execution_mode
                    .as_str()
                    .into(),
            );
            Ok(())
        })?;
        let (flag, deadline) = self
            .active
            .lock()
            .get(&record.job_id)
            .map(|a| (Some(a.flag.clone()), a.deadline))
            .unwrap_or((None, goose_vector::QueryDeadline::current()));
        let workload =
            WorkloadClass::for_sql_script(&req.sql, req.stage_execution_mode, req.ephemeral);
        let _slot = self.exec_pool.acquire_sync_slot_with_class(
            workload,
            &req.tenant,
            flag.as_deref(),
            deadline,
        )?;
        let res = self.run(control, &record.job_id, req, max_rows, false);
        drop(_slot);
        drop(_reservation);
        self.results.prune_expired_files(&*self.store);
        res
    }

    fn update_active(
        &self,
        id: &str,
        mutate: impl FnOnce(&mut Active, &mut JobRecord),
    ) -> exn::Result<(), ControlError> {
        let mut active = self.active.lock();
        let a = active
            .get_mut(id)
            .ok_or_else(|| ControlError::cancelled(CANCELLED))?;
        if let Some(reason) = a.reason {
            exn::bail!(reason.error());
        }
        let host = self.global_context();
        let mut j = self
            .hot
            .get(id)
            .ok_or_else(|| ControlError::not_found("Unknown job"))?;
        a.observe_pool_wait(&host, &mut j.progress);
        mutate(a, &mut j);
        self.hot.update(&j)
    }

    pub(crate) fn waiting(
        &self,
        id: &str,
        need: usize,
        state: JobState,
    ) -> exn::Result<(), ControlError> {
        let now_ns = self.global_context().monotonic_ns();
        self.update_active(id, |a, j| {
            a.pool_wait_ns = Some(now_ns);
            j.state = state;
            j.progress.routing_reason = None;
            j.progress.active_workers = 0;
            j.progress.phase = format!("{state:?}").to_ascii_lowercase();
            j.needed_workers = need;
            j.routing_mode = Some(RoutingMode::DistributedCluster);
        })
    }

    pub(crate) fn routed(
        &self,
        id: &str,
        mode: RoutingMode,
        workers: usize,
        estimated_bytes: Option<u64>,
        reason: &'static str,
    ) -> exn::Result<(), ControlError> {
        self.update_active(id, |a, j| {
            a.pool_wait_ns = None;
            j.progress.routing_reason = Some(reason.into());
            j.state = JobState::Running;
            j.progress.phase = "running".into();
            j.progress.active_workers = workers;
            if estimated_bytes.is_some() {
                j.progress.estimated_scan_bytes = estimated_bytes;
            }
            j.routing_mode = Some(mode);
            j.needed_workers = workers;
        })
    }

    pub(crate) fn run(
        &self,
        control: &ControlPlane,
        id: &str,
        req: JobRequest,
        max_rows: Option<usize>,
        capture_final_read: bool,
    ) -> exn::Result<QueryExecutionResponse, ControlError> {
        let _context = control.global.enter();
        let (flag, deadline, budget, publish_lock) = {
            let active = self.active.lock();
            let mut r = self
                .hot
                .get(id)
                .ok_or_else(|| ControlError::not_found("Unknown job"))?;
            let Some(a) = active.get(id) else {
                let code = r
                    .error_code
                    .as_deref()
                    .and_then(goose_ir::ErrorCode::from_str_name)
                    .unwrap_or(goose_ir::ErrorCode::Cancelled);
                exn::bail!(ControlError::new(
                    code,
                    r.error.unwrap_or_else(|| CANCELLED.into())
                ));
            };
            if let Some(reason) = a.reason {
                exn::bail!(reason.error());
            }
            r.started_at_ms = Some(now_epoch_ms_for_host(&control.global));
            if control.cluster.pool.get().is_none() {
                r.state = JobState::Running;
                r.progress.phase = "running".into();
            }
            self.hot.update(&r)?;
            (
                a.flag.clone(),
                a.deadline,
                a.budget.clone(),
                a.publication.clone(),
            )
        };
        let live = self.live_output(id);
        let result_mode = ResultMode::parse(req.result_mode.as_deref())?;
        let deadline_scope = deadline.enter();
        let deadline = goose_vector::QueryDeadline::current();
        let mut committed = false;
        let mut last_sink = None;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if deadline.remaining_ms() == Some(0) {
                exn::bail!(StopReason::Timeout.error());
            }
            let bound = bind_params_mapped(&req.sql, &req.params)?;
            let statements = bound.statements();
            let (last, prelude) = statements
                .split_last()
                .ok_or_else(|| ControlError::invalid_sql("SQL is empty"))?;
            let limit = ceiling(
                req.limits.max_scan_bytes,
                self.options.default_max_scan_bytes,
            );
            if !prelude.is_empty() {
                budget.register_scan_plan(|| None);
            }
            let _scan = budget.enter();
            let mut execute =
                |ordinal: usize, &(offset, statement): &(usize, &str), rows, query_id: &str| {
                    let key = req.storage_key(&control.principal.subject, ordinal);
                    control
                        .catalog
                        .write_state()
                        .session
                        .set_commit_idempotency_key(key);
                    let response = control
                        .execute_sql_with_job(
                            query_id,
                            statement,
                            rows,
                            Some(flag.clone()),
                            limit,
                            Some(id),
                        )
                        .map_err(|e| ControlError::in_script(e, &bound, offset))?;
                    committed |= response.committed;
                    if response.sink_summary.is_some() {
                        last_sink = response.sink_summary.clone();
                    }
                    Ok::<_, exn::Exn<ControlError>>(response)
                };
            // Give each history entry its own cursor. The final query shares the job ID.
            let mut sources = Vec::new();
            for (ordinal, statement) in prelude.iter().enumerate() {
                let response = execute(ordinal, statement, Some(0), &control.history.next_id())?;
                sources.extend(response.referenced_tables.unwrap_or_default());
            }
            if capture_final_read
                && let Some(active) = self.active.lock().get_mut(id)
                && matches!(active.output, ActiveOutput::Buffered)
            {
                active.output = ActiveOutput::Durable {
                    force_parquet: result_mode.is_spill_parquet(),
                    ephemeral: req.ephemeral,
                    attempt: None,
                };
            }
            let result = execute(prelude.len(), last, max_rows, id);
            // Drop an unpublished writer before waiters observe cancellation or failure.
            let attempt = self.take_attempt(id);
            let mut q = result?;
            q.committed = committed;
            q.referenced_tables.get_or_insert_default().extend(sources);
            let mut bytes = q.batches.iter().map(|b| b.logical_byte_size()).sum();
            let uri = if let Some(stream) = &live {
                for batch in &q.batches {
                    stream.push(batch)?;
                }
                stream.start_empty(&q.schema)?;
                stream.finish_encoder()?;
                q.total_rows = stream.rows.load(Ordering::Relaxed);
                bytes = stream.bytes.load(Ordering::Relaxed);
                Some("stream://consumed".into())
            } else if let Some(attempt) = attempt {
                let attempt = Arc::try_unwrap(attempt)
                    .map_err(|_| ControlError::internal("Unfinished root output producer"))?
                    .into_inner();
                q.total_rows = attempt.writer.rows();
                bytes = attempt.logical_bytes;
                attempt.writer.finish(&self.results)?
            } else {
                self.results.save_with_ephemeral(
                    id,
                    &q,
                    result_mode.is_spill_parquet(),
                    req.ephemeral,
                    &flag,
                )?
            };
            Ok::<_, exn::Exn<ControlError>>((q, uri, bytes))
        }))
        .unwrap_or_else(|_| Err(exn::Exn::new(ControlError::internal("Job worker panicked"))));
        if let Some(out) = &req.sandbox_out {
            let final_sandbox = control.catalog.read_session().sandbox();
            out.lock().merge(final_sandbox);
        }
        if result.is_ok()
            && let Some(out) = &req.session_namespace_out
        {
            let rt = control.catalog.read_session().runtime_context();
            *out.lock() = crate::jobs::types::SessionNamespace {
                catalog: rt.database().map(str::to_owned),
                schema: rt.namespace().map(str::to_owned),
            };
        }
        // Roll back saved batches only while they are known to be unpublished.
        struct Publication<'a> {
            results: &'a Results,
            id: &'a str,
            keep: bool,
        }
        impl Drop for Publication<'_> {
            fn drop(&mut self) {
                if !self.keep {
                    self.results.discard(self.id);
                }
            }
        }
        let mut publication = Publication {
            results: &self.results,
            id,
            keep: false,
        };
        // Cleanup and failure publication must outlive the query deadline.
        drop(deadline_scope);
        let _publishing = publish_lock.lock();
        let mut active = self.active.lock();
        let a = active
            .get_mut(id)
            .ok_or_else(|| ControlError::cancelled(CANCELLED))?;
        let mut r = self
            .hot
            .get(id)
            .ok_or_else(|| ControlError::not_found("Unknown job"))?;
        if deadline.remaining_ms() == Some(0) {
            a.reason.get_or_insert(StopReason::Timeout);
        }
        if flag.load(Ordering::Acquire)
            && live
                .as_ref()
                .is_some_and(|s| s.disconnected.load(Ordering::Acquire))
        {
            a.reason.get_or_insert(StopReason::Cancelled);
        }
        a.observe_pool_wait(&control.global, &mut r.progress);
        r.observe_scan(&budget);
        let reason = a.reason;
        drop(active);
        // A queued cancellation already published the terminal record.
        let cancelled_while_queued = r.state.terminal();
        r.committed = committed;
        let answer = match result {
            _ if cancelled_while_queued => Err(exn::Exn::new(
                reason.unwrap_or(StopReason::Cancelled).error(),
            )),
            Ok((q, uri, bytes)) if reason.is_none() || q.committed => {
                r.routing_mode = Some(q.routing_mode);
                r.total_rows = q.total_rows;
                r.result.total_rows = Some(q.total_rows);
                r.result.total_bytes = Some(bytes);
                r.result.chunk_count = q.total_rows.div_ceil(CHUNK_ROWS);
                if let Some(profile) = &q.profile {
                    fn count_leaves(node: &ProfileNodeDto) -> (u64, u64) {
                        if node.children.is_empty() {
                            return (node.metrics.rows_out, node.metrics.morsels_processed);
                        }
                        node.children
                            .iter()
                            .map(count_leaves)
                            .fold((0, 0), |(a, b), (c, d)| (a + c, b + d))
                    }
                    let (rows, splits) = count_leaves(profile);
                    r.progress.rows_scanned = r.progress.rows_scanned.max(rows);
                    r.progress.splits_done = r.progress.splits_done.max(splits);
                    r.progress.splits_total = r.progress.splits_total.max(r.progress.splits_done);
                }
                r.progress.total_stages =
                    r.progress.total_stages.max(u64::from(q.profile.is_some()));
                r.progress.current_stage = r.progress.total_stages;
                r.progress.spilled_bytes = r.progress.spilled_bytes.max(q.spilled_bytes);
                r.wall_ms = q.wall_ms;
                r.bytes_scanned = q.bytes_scanned;
                r.pruned_files = q.pruned_files;
                r.file_counts_incomplete = q.file_counts_incomplete;
                r.result_cache_hit = q.result_cache_hit;
                r.pruned_row_groups = q.pruned_row_groups;
                r.columns = q.columns.clone();
                r.logical_plan = Some(q.logical_plan.clone());
                r.optimized_plan = Some(q.optimized_plan.clone());
                r.physical_plan = Some(q.physical_plan.clone());
                r.rbo_trace = q.rbo_trace.clone();
                r.encode_report = q.aggregated_encode_report();
                r.sink_summary = q.sink_summary.clone();
                r.profile = q.profile.clone();
                r.explain_text = q.explain_text.clone();
                r.result_uri = uri;
                r.finish_succeeded(&control.global);
                Ok(q)
            }
            other => {
                r.sink_summary = last_sink;
                let err = if let Some(reason) = reason {
                    exn::Exn::new(reason.error())
                } else if let Err(e) = other {
                    e
                } else {
                    exn::Exn::new(ControlError::cancelled(CANCELLED))
                };
                r.sql_location = err.sql_location.clone();
                let mut report = err.error_report();
                report.context.merge_missing(&goose_ir::ErrorContext {
                    query_id: Some(id.to_string()),
                    ..Default::default()
                });
                let err = if committed {
                    report.retryable = false;
                    let failure = (*err)
                        .clone()
                        .with_report(report.clone())
                        .with_hint("A statement committed. Check its effects before retrying.");
                    err.raise(failure)
                } else {
                    err
                };
                r.finish_with_error(&control.global, &err, Some(report));
                Err(err)
            }
        };
        publication.keep = true;
        let mut update = if cancelled_while_queued {
            Ok(())
        } else {
            // A committed mutation cannot be rolled back on a publication timeout.
            let _deadline = answer
                .as_ref()
                .is_ok_and(|q| !q.committed)
                .then(|| deadline.enter());
            self.store.update(&r)
        };
        // The object store caches the CAS winner or marks an uncertain failure.
        // For single-tier stores the hot record is the authoritative readback.
        if update.is_ok() {
            publication.keep = answer.is_ok();
        } else if let Some(saved) = self.hot.get(id)
            && saved.job_id == id
            && !saved.publication_uncertain
            && (saved.state.terminal() || self.lease.is_none())
        {
            publication.keep = saved.state == JobState::Succeeded;
            if saved.same_result(&r) {
                update = Ok(());
            }
        }
        drop(publication);
        self.release(id, update.is_ok() && answer.is_ok());
        update?;
        answer
    }
}
