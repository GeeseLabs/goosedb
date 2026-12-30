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

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_exec::ExecutionProfile;
use goose_exec::StreamCancelHandle;
use goose_io::ArrowArrayStream;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TenantTag;
#[cfg(feature = "test-utils")]
use goose_sql::SqlBinder;
use goose_sql::SqlStatement;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use parking_lot::Mutex;

use super::Database;
use super::ProgressCounters;
use super::QueryPhase;
use super::Session;
use super::TableBudget;
use super::placement;
use crate::DataFrameError;
use crate::context::SessionContext;
use crate::context::SqlOutput;
use crate::stream::PlannedQuery;
use crate::stream::RecordBatchStream;

/// Holds a shared name from binding through publication, without locking readers during I/O.
struct CreateReservation<'a> {
    db: &'a Database,
    name: String,
}

impl Drop for CreateReservation<'_> {
    fn drop(&mut self) {
        self.db.creating.lock().remove(&self.name);
    }
}

fn new_registration<'a>(ctx: &SessionContext, statement: &'a SqlStatement) -> Option<&'a str> {
    let spec = match statement {
        SqlStatement::CreateTable {
            name,
            temporary: false,
            conflict,
            options,
            ..
        }
        | SqlStatement::CloneTable {
            name,
            conflict,
            options,
            ..
        } if *conflict != goose_sql::CreateConflict::Replace
            && options.iceberg_catalog.is_none()
            && options.cas_generic_catalog.is_none() =>
        {
            return Some(name);
        }
        SqlStatement::Sink { spec, .. } => spec,
        SqlStatement::Explain {
            sink: Some(spec),
            options,
            ..
        } if options.analyze => spec,
        _ => return None,
    };
    if spec.write_mode == goose_ir::SinkWriteMode::ErrorIfExists
        && spec.format != goose_ir::SinkFormat::Memory
    {
        ctx.sink_registration_name(spec)
    } else {
        None
    }
}

pub(super) struct QueryState {
    deadline: Mutex<QueryDeadline>,
    pub(super) stream: Mutex<Option<RecordBatchStream>>,
    active: Arc<Mutex<Option<StreamCancelHandle>>>,
    phase: AtomicU8,
    cancel: Arc<AtomicBool>,
    pub(super) scans: ScanByteBudget,
    spilled: AtomicU64,
    stages: AtomicU64,
}

impl Default for QueryState {
    fn default() -> Self {
        let cancel = Arc::<AtomicBool>::default();
        Self {
            deadline: Mutex::new(QueryDeadline::current()),
            stream: Mutex::new(None),
            active: Arc::default(),
            phase: AtomicU8::new(QueryPhase::Idle as u8),
            scans: ScanByteBudget::tracked_with_cancellation(None, Some(cancel.clone())),
            cancel,
            spilled: 0.into(),
            stages: 0.into(),
        }
    }
}

impl QueryState {
    fn set_phase(&self, phase: QueryPhase) {
        self.phase.store(phase as u8, Ordering::Release);
    }

    fn transition_to_running(&self) {
        let _ = self.phase.compare_exchange(
            QueryPhase::Planning as u8,
            QueryPhase::Running as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    fn tighten_deadline(&self, candidate: QueryDeadline) {
        let mut deadline = self.deadline.lock();
        *deadline = QueryDeadline::earliest(*deadline, candidate);
    }

    fn check_running(&self) -> exn::Result<(), DataFrameError> {
        if self.cancel.load(Ordering::Acquire) {
            exn::bail!(DataFrameError::new(ErrorCode::Cancelled, "Query cancelled"));
        }
        if self.deadline.lock().remaining_ns() == Some(0) {
            exn::bail!(DataFrameError::new(
                ErrorCode::Timeout,
                "Query deadline expired"
            ));
        }
        Ok(())
    }

    pub(super) fn cancel(&self) {
        self.cancel.store(true, Ordering::Release);
        let active = self.active.lock().clone();
        if let Some(handle) = active {
            handle.request_cancel();
        }
        let mut current = self.phase.load(Ordering::Acquire);
        while current == QueryPhase::Planning as u8 || current == QueryPhase::Running as u8 {
            match self.phase.compare_exchange_weak(
                current,
                QueryPhase::Cancelled as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
    }

    pub(super) fn counters(&self) -> ProgressCounters {
        let (splits_total, splits_done, rows_scanned, bytes_scanned) =
            self.scans.progress().unwrap_or_default();
        let terminal_stages = self.stages.load(Ordering::Acquire);
        let (current, total, spilled) = self.scans.stage_progress();
        ProgressCounters {
            phase: QueryPhase::from_u8(self.phase.load(Ordering::Acquire)),
            current_stage: current.max(terminal_stages),
            total_stages: total.max(terminal_stages),
            splits_done,
            splits_total,
            rows_scanned,
            bytes_scanned,
            spilled_bytes: spilled.max(self.spilled.load(Ordering::Acquire)),
        }
    }

    fn record_profile(&self, profile: &ExecutionProfile) {
        self.spilled
            .store(profile.aggregate_spilled_bytes(), Ordering::Release);
        self.stages.store(
            profile.stage_telemetry.len().max(1) as u64,
            Ordering::Release,
        );
    }
}

struct QuerySetup<'a> {
    ctx: &'a mut SessionContext,
    state: &'a QueryState,
    /// Absent when the context is a fork that carries per-query table bindings.
    table_budget: Option<&'a TableBudget>,
    old_cancel: Option<Arc<AtomicBool>>,
    old_budget: ScanByteBudget,
    old_deadline: QueryDeadline,
    old_query_hash: Option<String>,
    armed: bool,
}

impl Drop for QuerySetup<'_> {
    fn drop(&mut self) {
        self.ctx.query_pool = None;
        self.ctx.spill_account = None;
        self.ctx.cancel_flag = self.old_cancel.take();
        self.ctx.config.scan_byte_budget = std::mem::take(&mut self.old_budget);
        self.ctx.config.query_deadline = self.old_deadline;
        self.ctx.config.query_hash = self.old_query_hash.take();
        if let Some(budget) = self.table_budget {
            budget.publish(self.ctx);
        }
        if self.armed {
            let cancelled = self.state.cancel.load(Ordering::Acquire);
            self.state.set_phase(if cancelled {
                QueryPhase::Cancelled
            } else {
                QueryPhase::Failed
            });
        }
    }
}

impl Session {
    pub fn query(
        &self,
        sql: &str,
        params: &[(&str, ScalarValue)],
    ) -> exn::Result<QueryStream, DataFrameError> {
        self.query_with_tables(sql, params, Vec::new(), self.cancel_epoch(), None)
    }

    pub(crate) fn query_with_tables(
        &self,
        sql: &str,
        params: &[(&str, ScalarValue)],
        tables: Vec<goose_io::arrow_ffi::ArrowTableArgument>,
        epoch: u64,
        timeout_ms: Option<u64>,
    ) -> exn::Result<QueryStream, DataFrameError> {
        self.run_statements(
            sql,
            params,
            tables,
            "Expected a SQL statement",
            epoch,
            timeout_ms,
        )
    }

    pub fn execute_sql_script(&self, script: &str) -> exn::Result<QueryStream, DataFrameError> {
        self.run_statements(
            script,
            &[],
            Vec::new(),
            "Expected a SQL script",
            self.cancel_epoch(),
            None,
        )
    }

    fn run_statements(
        &self,
        sql: &str,
        params: &[(&str, ScalarValue)],
        tables: Vec<goose_io::arrow_ffi::ArrowTableArgument>,
        empty_error: &'static str,
        epoch: u64,
        query_timeout_ms: Option<u64>,
    ) -> exn::Result<QueryStream, DataFrameError> {
        let mut prior = goose_sql::split_sql_statement_ranges(sql).into_iter();
        let Some(last) = prior.next_back() else {
            exn::bail!(DataFrameError::invalid_sql(empty_error));
        };
        if let Some(target) = placement::explain_target(&sql[last.clone()]) {
            if prior.len() > 0 || !tables.is_empty() {
                exn::bail!(DataFrameError::invalid_sql(
                    "EXPLAIN PLACEMENT requires one statement"
                ));
            }
            return self.explain_placement(target);
        }
        if !tables.is_empty() && prior.len() > 0 {
            exn::bail!(DataFrameError::invalid_sql(
                "Table bindings apply to a single read query"
            ));
        }
        let mut session = self.ctx.lock();
        let scoped = !tables.is_empty();
        let mut local = scoped.then(|| {
            let shared = self.db.baseline.lock();
            session.refresh_shared_catalog(&shared);
            self.table_budget.publish(&session);
            session.fork()
        });
        let ctx = local.as_mut().unwrap_or(&mut session);
        for table in tables {
            // The fork owns this override. The session keeps its original table.
            ctx.check_memory_table_size(&table.name, &table.batches)?;
            ctx.register_memory(table.name, table.schema, table.batches);
        }
        // Progress, cancellation and the producer belong to one query generation.
        // Releasing an older handle therefore cannot cancel its successor.
        let _scope = ctx.enter_context();
        let limits = ctx.effective_execution_limits();
        let _host = ctx.config.query_deadline.enter();
        let timeout = limits
            .timeout_ms
            .into_iter()
            .chain(self.timeout_ms)
            .chain(query_timeout_ms)
            .min();
        let _deadline = QueryDeadline::after_ms(timeout).enter();
        let mut state = QueryState::default();
        state.scans = ctx.workspace_budget(&limits, Some(state.cancel.clone()), None)?;
        let state = Arc::new(state);
        if prior.len() > 0 {
            state.scans.register_scan_plan(|| None);
        }
        {
            let mut current = self.state.lock();
            if self.cancel_epoch() != epoch {
                exn::bail!(DataFrameError::new(ErrorCode::Cancelled, "Query cancelled"));
            }
            *current = state.clone();
        }
        let old_cancel = ctx.cancel_flag.replace(state.cancel.clone());
        let tenant = ctx.tenant().clone();
        let _tenant = tenant.enter();
        state.set_phase(QueryPhase::Planning);
        let budget = state.scans.clone();
        let _scan = budget.enter();
        budget.set_cpu_capacity(ctx.config.num_drivers);
        if ctx.spill_dir().is_some() || ctx.remote_spill_uri().is_some() {
            ctx.spill_account = Some(
                goose_io::IoGlobalContext::current()
                    .spill_governor()
                    .open_query(Some(state.cancel.clone())),
            );
        }
        let old_budget = std::mem::replace(&mut ctx.config.scan_byte_budget, budget);
        let old_deadline =
            std::mem::replace(&mut ctx.config.query_deadline, QueryDeadline::current());
        let old_query_hash = ctx.config.query_hash.take();
        let mut guard = QuerySetup {
            ctx,
            state: &state,
            table_budget: (!scoped).then_some(&self.table_budget),
            old_cancel,
            old_budget,
            old_deadline,
            old_query_hash,
            armed: true,
        };
        let pool = guard.ctx.config.memory_limit_bytes.map_or_else(
            goose_exec::MemoryPool::unbounded,
            goose_exec::MemoryPool::new,
        );
        guard.ctx.query_pool = Some(pool.clone());
        let flow_active = match goose_exec::flow::resolve_config_checked() {
            goose_exec::flow::FlowSampleConfigResolution::Enabled(_) => true,
            goose_exec::flow::FlowSampleConfigResolution::Disabled => false,
            goose_exec::flow::FlowSampleConfigResolution::Invalid(msg) => {
                goose_io::execution_log::warn_message("flow_sampling_disabled", &msg);
                false
            }
        };
        let params = bind_params(params)?;
        let mut execute = |range: std::ops::Range<usize>, scoped| {
            let statement = &sql[range.clone()];
            guard.ctx.config.query_hash =
                flow_active.then(|| goose_exec::flow::hash_query_text(statement));
            self.execute_one(guard.ctx, &state, statement, &params, scoped)
                .map_err(|e| DataFrameError::remap_sql(e, sql, |s| s.offset(range.start)))
        };
        for range in prior {
            let (mut stream, _, _) = execute(range, false)?;
            stream.try_for_each(|batch| batch.map(drop))?;
        }
        let (stream, explain, eager) = execute(last, scoped)?;
        if eager {
            state.set_phase(QueryPhase::Succeeded);
        }
        let final_pool = guard.ctx.query_pool.clone().unwrap_or(pool);
        guard.armed = false;
        let schema = stream.schema().clone();
        *state.stream.lock() = Some(stream);
        Ok(QueryStream {
            schema,
            tenant,
            pool: final_pool,
            finished: false,
            profile: None,
            explain,
            db: self.db.clone(),
            state: state.clone(),
            tracks_progress: !eager,
        })
    }

    fn execute_one(
        &self,
        ctx: &mut SessionContext,
        state: &QueryState,
        sql: &str,
        params: &HashMap<&str, &ScalarValue>,
        scoped: bool,
    ) -> exn::Result<(RecordBatchStream, Option<String>, bool), DataFrameError> {
        state.check_running()?;
        let shared = self.db.baseline.lock();
        if !scoped {
            ctx.refresh_shared_catalog(&shared);
        }
        ctx.clear_adhoc_sources();
        if let Some(route) = placement::resolve(ctx, sql)? {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Remote query requires coordinator '{}'. Run through the Goose CLI or a remote client",
                route.endpoint
            )));
        }
        let _sandbox_scope = if ctx.sandbox().has_execution_limits() {
            let limits = ctx.effective_execution_limits();
            let tightened_deadline = QueryDeadline::earliest(
                ctx.config.query_deadline,
                QueryDeadline::after_ms(limits.timeout_ms),
            );
            ctx.config.query_deadline = tightened_deadline;
            state.tighten_deadline(tightened_deadline);
            let tightened_budget = ctx.workspace_budget(
                &limits,
                Some(state.cancel.clone()),
                Some(&ctx.config.scan_byte_budget),
            )?;
            ctx.config.scan_byte_budget = tightened_budget.clone();
            Some((tightened_budget.enter(), tightened_deadline.enter()))
        } else {
            None
        };
        if let Some(mem) = ctx.sandbox().max_memory_bytes {
            let cap = usize::try_from(mem).unwrap_or(usize::MAX);
            let current = ctx.config.memory_limit_bytes.map_or(cap, |c| c.min(cap));
            let tighten_pool = ctx
                .query_pool
                .as_ref()
                .is_none_or(|p| current < p.limit_bytes());
            if tighten_pool {
                ctx.query_pool = Some(goose_exec::MemoryPool::new(current));
            }
        }
        let statement = ctx.bound_sql_with_params(sql, sql.contains('$').then_some(params))?;
        let _reservation = if let Some(name) = new_registration(ctx, &statement)
            && ctx.runtime_mount_for_table(name) == shared.runtime_mount_for_table(name)
        {
            if !self.db.creating.lock().insert(name.to_owned()) {
                exn::bail!(DataFrameError::new(
                    ErrorCode::CasConflict,
                    format!("Table '{name}' is already being created")
                ));
            }
            Some(CreateReservation {
                db: &self.db,
                name: name.to_owned(),
            })
        } else {
            None
        };
        drop(shared);
        if scoped && !matches!(&statement, SqlStatement::Query(_)) {
            exn::bail!(DataFrameError::invalid_sql(
                "Table bindings apply to a read query"
            ));
        }
        state.stages.store(1, Ordering::Release);
        state.transition_to_running();
        state.check_running()?;
        match statement {
            SqlStatement::Query(plan) => {
                let stream = PlannedQuery {
                    ctx,
                    plan,
                    sink: None,
                }
                .prepare_lazy_stream({
                    let active = state.active.clone();
                    let cancel = state.cancel.clone();
                    move |handle| {
                        *active.lock() = Some(handle.clone());
                        // Cancellation before publication could only signal the parent.
                        if cancel.load(Ordering::Acquire) {
                            handle.request_cancel();
                        }
                    }
                })?;
                Ok((stream, None, false))
            }
            statement => {
                let output = ctx.execute_shared_statement(&self.db.baseline, statement)?;
                if !scoped {
                    self.table_budget.publish(ctx);
                }
                let (schema, batches, profile, explain) = match output {
                    SqlOutput::Rows {
                        batches,
                        schema,
                        profile,
                    } => (schema, batches, *profile, None),
                    SqlOutput::Explain(text) => {
                        let (batches, schema) = crate::context::single_utf8_batch("plan", &text)?;
                        (schema, batches, ExecutionProfile::default(), Some(text))
                    }
                };
                state.record_profile(&profile);
                Ok((
                    RecordBatchStream::collected(schema, batches, profile),
                    explain,
                    true,
                ))
            }
        }
    }
}

fn bind_params<'a>(
    params: &'a [(&str, ScalarValue)],
) -> exn::Result<HashMap<&'a str, &'a ScalarValue>, DataFrameError> {
    let mut values = HashMap::with_capacity(params.len());
    for (name, value) in params {
        if name.is_empty() {
            exn::bail!(DataFrameError::invalid_sql("Empty parameter name"));
        }
        if values.insert(*name, value).is_some() {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Duplicate parameter '{name}'"
            )));
        }
    }
    Ok(values)
}

pub struct QueryStream {
    pub(super) tracks_progress: bool,
    pub(super) tenant: TenantTag,
    pub(super) pool: Arc<goose_exec::MemoryPool>,
    pub(super) schema: Schema,
    pub(super) finished: bool,
    pub(super) profile: Option<ExecutionProfile>,
    pub(super) explain: Option<String>,
    pub(super) db: Arc<Database>,
    pub(super) state: Arc<QueryState>,
}

/// Cancels one query without keeping its stream alive.
#[derive(Clone)]
pub struct QueryCancelHandle(std::sync::Weak<QueryState>);

impl QueryCancelHandle {
    pub fn cancel(&self) {
        if let Some(state) = self.0.upgrade() {
            state.cancel();
        }
    }
}

impl QueryStream {
    pub fn cancel_handle(&self) -> QueryCancelHandle {
        QueryCancelHandle(Arc::downgrade(&self.state))
    }

    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn with_locked_stream_for_test(&self, check: impl FnOnce(&goose_exec::MemoryPool)) {
        let _stream = self.state.stream.lock();
        check(&self.pool);
    }

    #[doc(hidden)]
    pub fn profile(&self) -> Option<&ExecutionProfile> {
        self.profile.as_ref()
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub fn explain_text(&self) -> Option<&str> {
        self.explain.as_deref()
    }

    pub fn next_batch(&mut self) -> exn::Result<Option<RowVector>, DataFrameError> {
        self.next().transpose()
    }

    fn finish(&mut self, phase: QueryPhase) {
        self.finished = true;
        if let Some(stream) = self.state.stream.lock().take() {
            self.profile = stream.profile().cloned();
            drop(stream);
            if !self.tracks_progress {
                return;
            }
            if let Some(profile) = &self.profile {
                self.state.record_profile(profile);
            }
            self.state.set_phase(phase);
        }
    }

    #[doc(hidden)]
    pub fn into_sql_output(mut self) -> exn::Result<SqlOutput, DataFrameError> {
        if let Some(text) = self.explain.take() {
            return Ok(SqlOutput::Explain(text));
        }
        let schema = std::mem::replace(&mut self.schema, Schema::empty());
        let (batches, profile) = self.collect_with_profile()?;
        Ok(SqlOutput::Rows {
            schema,
            batches,
            profile: Box::new(profile),
        })
    }

    #[doc(hidden)]
    pub fn collect_with_profile(
        mut self,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DataFrameError> {
        let mut collector = goose_exec::engine::BoundedBatchCollector::new(self.pool.clone());
        while let Some(batch) = self.next_batch()? {
            if let Err(error) = collector.extend([batch]) {
                self.finish(QueryPhase::Failed);
                return Err(DataFrameError::from_exec(error));
            }
        }
        let batches = collector.into_batches();
        Ok((batches, self.profile.take().unwrap_or_default()))
    }

    pub fn into_arrow_c_stream(self) -> exn::Result<ArrowArrayStream, DataFrameError> {
        let schema = self.schema.clone();
        let batches = self.filter_map(|r| match r {
            Ok(batch) if batch.active_rows() == 0 => None,
            Ok(batch) => Some(Ok(batch)),
            Err(e) => {
                let error = goose_io::IoError::new(e.code, e.message.clone());
                Some(Err(e.raise(error)))
            }
        });
        Ok(goose_io::arrow_ffi::export_arrow_stream_from_iter(
            schema, batches,
        ))
    }
}

impl Iterator for QueryStream {
    type Item = exn::Result<RowVector, DataFrameError>;

    fn next(&mut self) -> Option<Self::Item> {
        let _scope = self.db.global.enter();
        let _tenant = self.tenant.enter();
        if self.finished {
            return None;
        }
        let pull = || {
            if self.tracks_progress {
                self.state.check_running()?;
            }
            let item = self.state.stream.lock().as_mut().and_then(Iterator::next);
            // Cancellation or timeout can occur during a blocking pull.
            if self.tracks_progress {
                self.state.check_running()?;
            }
            item.transpose()
        };
        let item = pull().transpose();
        match &item {
            None => self.finish(QueryPhase::Succeeded),
            Some(Err(e)) => self.finish(if e.code == ErrorCode::Cancelled {
                QueryPhase::Cancelled
            } else {
                QueryPhase::Failed
            }),
            Some(Ok(_)) => {}
        }
        item
    }
}

impl Drop for QueryStream {
    fn drop(&mut self) {
        self.finish(QueryPhase::Cancelled);
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn bind_params_for_test<'a>(
    sql: &'a str,
    params: &[(&str, ScalarValue)],
) -> exn::Result<std::borrow::Cow<'a, str>, DataFrameError> {
    let values = bind_params(params)?;
    if sql.contains('$') {
        SqlBinder::new(&SessionContext::new())
            .with_params(&values)
            .sql_to_statement(sql)
            .map_err(DataFrameError::from_sql)?;
    }
    Ok(sql.into())
}
