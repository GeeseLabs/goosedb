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
use goose_session::PlannedQuery;
use goose_session::QueryExecution;
use goose_session::RecordBatchStream;
use goose_session::SessionContext;
use goose_session::SqlOutput;
#[cfg(feature = "test-utils")]
use goose_sql::SqlBinder;
use goose_sql::SqlStatement;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use parking_lot::Mutex;

use crate::DataFrameError;
use crate::database::Database;
use crate::database::ProgressCounters;
use crate::database::QueryPhase;
use crate::database::Session;
use crate::database::TableBudget;
use crate::database::placement;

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
        SqlStatement::Explain { statement, options } if options.analyze => match statement.as_ref()
        {
            SqlStatement::Sink { spec, .. } => spec,
            _ => return None,
        },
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

pub(crate) struct QueryState {
    deadline: Mutex<QueryDeadline>,
    pub(crate) stream: Mutex<Option<RecordBatchStream>>,
    active: Arc<Mutex<Option<StreamCancelHandle>>>,
    phase: AtomicU8,
    cancel: Arc<AtomicBool>,
    pub(crate) scans: ScanByteBudget,
    spilled: AtomicU64,
    stages: AtomicU64,
}

impl QueryState {
    pub(crate) fn for_host(host: Arc<goose_ir::GlobalContext>) -> Self {
        let cancel = Arc::<AtomicBool>::default();
        Self {
            deadline: Mutex::new(QueryDeadline::current()),
            stream: Mutex::new(None),
            active: Arc::default(),
            phase: AtomicU8::new(QueryPhase::Idle as u8),
            scans: ScanByteBudget::tracked_with_cancellation_for_host(
                host,
                None,
                Some(cancel.clone()),
            ),
            cancel,
            spilled: 0.into(),
            stages: 0.into(),
        }
    }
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

    fn check_running(&self, host: &goose_ir::GlobalContext) -> exn::Result<(), DataFrameError> {
        if self.cancel.load(Ordering::Acquire) {
            exn::bail!(DataFrameError::new(ErrorCode::Cancelled, "Query cancelled"));
        }
        if self.deadline.lock().remaining_ns_for_host(host) == Some(0) {
            exn::bail!(DataFrameError::new(
                ErrorCode::Timeout,
                "Query deadline expired"
            ));
        }
        Ok(())
    }

    pub(crate) fn cancel(&self) {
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

    pub(crate) fn counters(&self) -> ProgressCounters {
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

/// A generation of execution resources and bindings. Only durable session
/// changes are published. Arrow arguments belong to a single read statement.
struct QueryContext<'a> {
    execution: QueryExecution,
    state: &'a QueryState,
    db: &'a Database,
    table_budget: &'a TableBudget,
    tables: Vec<goose_io::arrow_ffi::ArrowTableArgument>,
}

impl Drop for QueryContext<'_> {
    fn drop(&mut self) {
        // Publication transfers terminal progress to the stream. Binding or
        // execution can fail (or unwind through the FFI) before that handoff.
        if self.state.stream.lock().is_none() {
            self.state
                .set_phase(if self.state.cancel.load(Ordering::Acquire) {
                    QueryPhase::Cancelled
                } else {
                    QueryPhase::Failed
                });
        }
    }
}

impl<'a> QueryContext<'a> {
    fn begin(
        ctx: &SessionContext,
        session: &'a Session,
        state: &'a QueryState,
        tables: Vec<goose_io::arrow_ffi::ArrowTableArgument>,
    ) -> Self {
        state.scans.set_cpu_capacity(ctx.config.num_drivers);
        Self {
            execution: ctx.query_execution(state.cancel.clone(), state.scans.clone()),
            state,
            db: &session.db,
            table_budget: &session.table_budget,
            tables,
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

    pub(crate) fn query_with_owned_params(
        &self,
        sql: &str,
        params: &[(String, ScalarValue)],
    ) -> exn::Result<QueryStream, DataFrameError> {
        let borrowed: Vec<(&str, &ScalarValue)> =
            params.iter().map(|(k, v)| (k.as_str(), v)).collect();
        self.run_statements(
            sql,
            &borrowed,
            Vec::new(),
            "Expected a SQL statement",
            self.cancel_epoch(),
            None,
        )
    }

    pub(crate) fn query_with_tables(
        &self,
        sql: &str,
        params: &[(&str, ScalarValue)],
        tables: Vec<goose_io::arrow_ffi::ArrowTableArgument>,
        epoch: u64,
        timeout_ms: Option<u64>,
    ) -> exn::Result<QueryStream, DataFrameError> {
        let borrowed: Vec<(&str, &ScalarValue)> = params.iter().map(|(k, v)| (*k, v)).collect();
        self.run_statements(
            sql,
            &borrowed,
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
        params: &[(&str, &ScalarValue)],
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
        // Progress, cancellation and the producer belong to one query generation.
        // Releasing an older handle therefore cannot cancel its successor.
        let _scope = session.enter_context();
        let limits = session.effective_execution_limits();
        let host_ctx = Arc::clone(session.global_context());
        let _host = session
            .config
            .query_deadline
            .enter_for_host(Arc::clone(&host_ctx));
        let timeout = limits
            .timeout_ms
            .into_iter()
            .chain(self.timeout_ms)
            .chain(query_timeout_ms)
            .min();
        let _deadline = QueryDeadline::after_ms_for_host(&host_ctx, timeout)
            .enter_for_host(Arc::clone(&host_ctx));
        let mut state = QueryState::for_host(host_ctx);
        state.scans = session.workspace_budget(&limits, Some(state.cancel.clone()), None)?;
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
        state.set_phase(QueryPhase::Planning);
        let _scan = state.scans.enter();
        let mut query = QueryContext::begin(&session, self, &state, tables);
        let flow_active = QueryExecution::flow_enabled();
        let params = bind_params(params)?;
        let mut execute = |range: std::ops::Range<usize>| {
            let statement = &sql[range.clone()];
            query.execution.query_hash =
                flow_active.then(|| goose_exec::flow::hash_query_text(statement));
            query
                .execute_one(&mut session, statement, &params)
                .map_err(|e| DataFrameError::remap_sql(e, sql, |s| s.offset(range.start)))
        };
        for range in prior {
            let (mut stream, _, _) = execute(range)?;
            stream.try_for_each(|batch| batch.map(drop))?;
        }
        let (stream, explain, eager) = execute(last)?;
        if eager {
            state.set_phase(QueryPhase::Succeeded);
        }
        let schema = stream.schema().clone();
        *state.stream.lock() = Some(stream);
        Ok(QueryStream {
            schema,
            pool: query
                .execution
                .query_pool
                .clone()
                .expect("begin_query installs a pool"),
            finished: false,
            profile: None,
            explain,
            db: self.db.clone(),
            state: state.clone(),
            tracks_progress: !eager,
        })
    }
}

impl QueryContext<'_> {
    fn execute_one(
        &mut self,
        session: &mut SessionContext,
        sql: &str,
        params: &HashMap<&str, &ScalarValue>,
    ) -> exn::Result<(RecordBatchStream, Option<String>, bool), DataFrameError> {
        let query = &mut self.execution;
        let state = self.state;
        state.check_running(&self.db.global)?;
        let shared = self.db.baseline.lock();
        let revision = session.catalog_revision;
        session.refresh_shared_catalog(&shared);
        if session.catalog_revision != revision {
            self.table_budget.publish(session);
        }
        let _sandbox_scope = if session.sandbox().has_execution_limits() {
            let limits = session.effective_execution_limits();
            let host_ctx = Arc::clone(session.global_context());
            let tightened_deadline = QueryDeadline::earliest(
                query.query_deadline,
                QueryDeadline::after_ms_for_host(&host_ctx, limits.timeout_ms),
            );
            query.query_deadline = tightened_deadline;
            state.tighten_deadline(tightened_deadline);
            let tightened_budget = session.workspace_budget(
                &limits,
                Some(state.cancel.clone()),
                query.scan_byte_budget.as_ref(),
            )?;
            query.scan_byte_budget = Some(tightened_budget.clone());
            Some((
                tightened_budget.enter(),
                tightened_deadline.enter_for_host(host_ctx),
            ))
        } else {
            None
        };
        if let Some(mem) = session.sandbox().max_memory_bytes {
            let cap = usize::try_from(mem).unwrap_or(usize::MAX);
            let current = session
                .config
                .memory_limit_bytes
                .map_or(cap, |c| c.min(cap));
            let tighten_pool = query
                .query_pool
                .as_ref()
                .is_none_or(|p| current < p.limit_bytes());
            if tighten_pool {
                query.query_pool = Some(goose_exec::MemoryPool::new(current));
            }
        }
        let scoped = !self.tables.is_empty();
        let mut ctx = session.statement_context(query.clone());
        for table in self.tables.drain(..) {
            ctx.check_memory_table_size(&table.name, &table.batches)?;
            ctx.register_memory(table.name, table.schema, table.batches);
        }
        if let Some(route) = placement::resolve(&ctx, sql)? {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Remote query requires coordinator '{}'. Run through the Goose CLI or a remote client",
                route.endpoint
            )));
        }
        let statement = ctx.bound_sql_with_params(sql, sql.contains('$').then_some(params))?;
        let _reservation = if let Some(name) = new_registration(&ctx, &statement)
            && ctx.runtime_mount_for_table(name) == shared.runtime_mount_for_table(name)
        {
            if !self.db.creating.lock().insert(name.to_owned()) {
                exn::bail!(DataFrameError::new(
                    ErrorCode::CasConflict,
                    format!("Table '{name}' is already being created")
                ));
            }
            Some(CreateReservation {
                db: self.db,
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
        state.check_running(&self.db.global)?;
        match statement {
            SqlStatement::Query(plan) => {
                let stream = PlannedQuery {
                    ctx: &ctx,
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
                let output = session.execute_and_publish(ctx, |ctx| {
                    ctx.execute_shared_statement(&self.db.baseline, statement)
                });
                self.table_budget.publish(session);
                let (schema, batches, profile, explain) = match output? {
                    SqlOutput::Rows {
                        batches,
                        schema,
                        profile,
                    } => (schema, batches, *profile, None),
                    SqlOutput::Explain(text) => {
                        let (batches, schema) =
                            goose_session::context::single_utf8_batch("plan", &text)?;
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
    params: &[(&'a str, &'a ScalarValue)],
) -> exn::Result<HashMap<&'a str, &'a ScalarValue>, DataFrameError> {
    let mut values = HashMap::with_capacity(params.len());
    for &(name, value) in params {
        if name.is_empty() {
            exn::bail!(DataFrameError::invalid_sql("Empty parameter name"));
        }
        if values.insert(name, value).is_some() {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Duplicate parameter '{name}'"
            )));
        }
    }
    Ok(values)
}

pub struct QueryStream {
    pub(crate) tracks_progress: bool,
    pub(crate) pool: Arc<goose_exec::MemoryPool>,
    pub(crate) schema: Schema,
    pub(crate) finished: bool,
    pub(crate) profile: Option<ExecutionProfile>,
    pub(crate) explain: Option<String>,
    pub(crate) db: Arc<Database>,
    pub(crate) state: Arc<QueryState>,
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
    pub fn with_locked_stream_for_test(&self, check: impl FnOnce(&goose_exec::MemoryPool)) {
        let _stream = self.state.stream.lock();
        check(&self.pool);
    }

    /// Execution profile recorded once the stream finishes.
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

    /// Materializes all remaining batches or `EXPLAIN` output together with the execution profile.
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

    /// Drains all remaining batches and returns them together with the execution profile.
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
        if self.finished {
            return None;
        }
        let pull = || {
            if self.tracks_progress {
                self.state.check_running(&self.db.global)?;
            }
            let item = self.state.stream.lock().as_mut().and_then(Iterator::next);
            // Cancellation or timeout can occur during a blocking pull.
            if self.tracks_progress {
                self.state.check_running(&self.db.global)?;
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
pub fn bind_params_for_test<'a>(
    sql: &'a str,
    params: &[(&str, ScalarValue)],
) -> exn::Result<std::borrow::Cow<'a, str>, DataFrameError> {
    let borrowed: Vec<(&str, &ScalarValue)> = params.iter().map(|(k, v)| (*k, v)).collect();
    let values = bind_params(&borrowed)?;
    if sql.contains('$') {
        SqlBinder::new(&SessionContext::new())
            .with_params(&values)
            .sql_to_statement(sql)
            .map_err(DataFrameError::from_sql)?;
    }
    Ok(sql.into())
}
