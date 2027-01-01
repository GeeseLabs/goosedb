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

//! Prepared statement state, logical/physical planning, ETL execution, EXPLAIN, and
//! local/distributed dispatch.

use std::collections::HashMap;
use std::sync::Arc;

use goose_distributed::Coordinator;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionProfile;
use goose_io::TableSource;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::display::ExplainFormat;
use goose_ir::display::ExplainNode;
use goose_sql::SchemaProvider;
use goose_sql::SinkResolution;
use goose_sql::SqlBinder;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;

use crate::context::QueryExecution;
use crate::context::SessionContext;
use crate::context::SqlOutput;
use crate::context::StatementPlan;
use crate::context::runtime::finish_created_table;
use crate::error::DataFrameError;
use crate::stream::PlannedQuery;
use crate::stream::RecordBatchStream;

// Bound column IDs belong to one plan. Scan positions, names, types and nullability
// must match across plans, including columns that the optimizer may prune later.
pub(crate) fn same_columns(left: &Schema, right: &Schema) -> bool {
    left.len() == right.len()
        && left.fields().iter().zip(right.fields()).all(|(a, b)| {
            a.name == b.name && a.data_type == b.data_type && a.nullable == b.nullable
        })
}

#[derive(Clone, Debug)]
pub(crate) struct StatementState {
    budget: Option<ScanByteBudget>,
    digest: Option<String>,
    sources: Vec<(String, Schema)>,
    sink: Option<PreparedSink>,
}

#[derive(Clone, Debug)]
struct PreparedSink {
    spec: SinkSpec,
    location: String,
    input: Schema,
    target: SinkResolution,
    destination: Option<Schema>,
}

impl PreparedSink {
    fn compatible_with(&self, current: &Self) -> bool {
        self.location == current.location
            && self.target == current.target
            && same_columns(&self.input, &current.input)
            && match (&self.destination, &current.destination) {
                (None, None) => true,
                (Some(a), Some(b)) => same_columns(a, b),
                _ => false,
            }
    }
}

struct PhysicalResources {
    catalog: HashMap<String, Arc<dyn TableSource>>,
    runtime: Arc<dyn goose_vector::SinkRuntime>,
}

impl SessionContext {
    /// Prepare snapshot statistics once per referenced table, outside cost enumeration.
    pub fn prepare_statistics(&self, plan: &LogicalPlan) -> exn::Result<(), DataFrameError> {
        let _context = self.enter_context();
        for name in plan.reachable_table_names() {
            if let Some(source) = self.resident_source(&name) {
                source
                    .prepare_statistics()
                    .map_err(DataFrameError::from_io)?;
            }
        }
        Ok(())
    }

    /// Plans a bound query for the optimizer and physical engine.
    pub fn optimize_logical<'a>(
        &self,
        plan: impl Into<StatementPlan<&'a LogicalPlan>>,
    ) -> exn::Result<StatementPlan<LogicalPlan>, DataFrameError> {
        self.optimize_logical_with_memo(plan).map(|(plan, _)| plan)
    }

    /// Plans a bound query and returns both the optimized logical plan and its warm
    /// [`goose_ir::memo::PlanMemo`] for zero-copy physical planning.
    pub fn optimize_logical_with_memo<'a>(
        &self,
        plan: impl Into<StatementPlan<&'a LogicalPlan>>,
    ) -> exn::Result<(StatementPlan<LogicalPlan>, goose_ir::memo::PlanMemo), DataFrameError> {
        let _context = self.enter_context();
        let plan = plan.into();
        let StatementPlan {
            plan: (optimized, memo),
            state,
            ..
        } = self.transform_statement(&plan, |plan, _| {
            self.optimize_owned_plan_with_memo(plan.clone())
        })?;
        Ok((
            StatementPlan {
                plan: optimized,
                sink: plan.sink,
                state,
            },
            memo,
        ))
    }

    pub(crate) fn optimize_owned_plan_with_memo(
        &self,
        plan: LogicalPlan,
    ) -> exn::Result<(LogicalPlan, goose_ir::memo::PlanMemo), DataFrameError> {
        let _context = self.enter_context();
        self.prepare_statistics(&plan)?;
        self.optimizer()
            .optimize_with_stats_returning_memo(plan, Some(self))
            .map_err(|e| exn::Exn::new(DataFrameError::from(e)))
    }

    pub fn physical_query_plan<'a>(
        &self,
        plan: impl Into<StatementPlan<&'a LogicalPlan>>,
    ) -> exn::Result<StatementPlan<goose_exec::PhysicalPlan>, DataFrameError> {
        let _context = self.enter_context();
        let plan = plan.into();
        self.transform_statement(&plan, |plan, sink| {
            let (optimized, mut memo) = self.optimize_owned_plan_with_memo(plan.clone())?;
            Ok(self
                .plan_optimized_with_sink_and_memo(&optimized, sink, &mut memo, true)?
                .0)
        })
    }

    pub fn execute_logical_plan(
        &self,
        statement: StatementPlan<LogicalPlan>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DataFrameError> {
        let StatementPlan { plan, sink, state } = statement;
        PlannedQuery {
            ctx: self,
            plan,
            sink,
        }
        .collect_with_profile(state.as_deref())
    }

    pub(crate) fn pivot_values(
        &self,
        plan: LogicalPlan,
    ) -> exn::Result<Vec<ScalarValue>, DataFrameError> {
        let query = PlannedQuery {
            ctx: self,
            plan,
            sink: None,
        };
        let mut values = Vec::new();
        for batch in query.execute_stream(None)? {
            let compact = batch?.compact();
            values.extend((0..compact.num_rows).map(|row| compact.column(0).get_scalar(row)));
        }
        Ok(values)
    }

    pub fn resolve_dynamic_pivot(
        &self,
        statement: SqlStatement,
    ) -> exn::Result<SqlStatement, DataFrameError> {
        match statement {
            SqlStatement::DynamicPivot(pivot) => {
                let values = self.pivot_values(pivot.discovery_plan())?;
                pivot.resolve(values).map_err(DataFrameError::from_sql)
            }
            SqlStatement::Explain { statement, options }
                if matches!(statement.as_ref(), SqlStatement::DynamicPivot(_)) =>
            {
                let SqlStatement::DynamicPivot(pivot) = *statement else {
                    unreachable!()
                };
                let values = self.pivot_values(pivot.discovery_plan())?;
                let resolved = pivot.resolve(values).map_err(DataFrameError::from_sql)?;
                Ok(SqlStatement::Explain {
                    statement: Box::new(resolved),
                    options,
                })
            }
            other => Ok(other),
        }
    }

    pub(crate) fn bound_sql(&self, query: &str) -> exn::Result<SqlStatement, DataFrameError> {
        self.bound_sql_with_params(query, None)
    }

    pub fn bound_sql_with_params(
        &self,
        query: &str,
        params: Option<&HashMap<&str, &ScalarValue>>,
    ) -> exn::Result<SqlStatement, DataFrameError> {
        self.begin_statement();
        if self.is_read_only()
            && let Err(reason) = goose_sql::validate_read_only_sql(query)
        {
            // The guard parses the statement and can also fail on malformed SQL.
            goose_sql::validate_sql_syntax(query).map_err(DataFrameError::from_sql)?;
            exn::bail!(DataFrameError::access_denied(format!(
                "Read-only SQL session: {reason}"
            )));
        }
        let statement = match params {
            Some(params) => SqlBinder::new(self)
                .with_params(params)
                .sql_to_statement(query)
                .map_err(DataFrameError::from_sql)?,
            None => sql_to_plan(query, self).map_err(DataFrameError::from_sql)?,
        };
        let statement = self.runtime_statement(statement);
        let statement = self.resolve_dynamic_pivot(statement)?;
        self.validate_statement_location(&statement)?;
        Ok(statement)
    }

    pub fn set_write_origin(&mut self, origin: goose_ir::WriteOriginWire) {
        self.write_origin = origin;
    }

    pub fn write_origin(&self) -> &goose_ir::WriteOriginWire {
        &self.write_origin
    }

    pub fn set_commit_idempotency_key(&mut self, key: Option<String>) {
        self.commit_idempotency_key = key;
    }

    pub fn commit_idempotency_key(&self) -> Option<&str> {
        self.commit_idempotency_key.as_deref()
    }

    pub fn runtime_statement(&self, mut statement: SqlStatement) -> SqlStatement {
        match statement.explain_target_mut().0 {
            SqlStatement::Sink { spec, .. } if spec.format != goose_ir::SinkFormat::Memory => {
                spec.options.write_origin = self.write_origin.clone();
                if spec.options.idempotency_key().is_none()
                    && let Some(key) = self.commit_idempotency_key.as_deref()
                {
                    spec.options = std::mem::take(&mut spec.options).with_idempotency_key(key);
                }
            }
            SqlStatement::CreateTable {
                options,
                temporary: false,
                ..
            }
            | SqlStatement::CloneTable { options, .. } => {
                options.write_origin = self.write_origin.clone()
            }
            _ => {}
        }
        statement
    }

    pub fn query_logical_plan(
        &self,
        query: &str,
    ) -> exn::Result<StatementPlan<LogicalPlan>, DataFrameError> {
        let _context = self.enter_context();
        self.with_execution_config(None, |config| {
            let (plan, sink) = self.bind_query_plan(query)?;
            let state = Some(self.statement_state(&plan, sink.as_ref(), config)?);
            Ok(StatementPlan { plan, sink, state })
        })
    }

    pub(crate) fn canonical_sink_location(spec: &SinkSpec) -> exn::Result<String, DataFrameError> {
        let path = &spec.target_path;
        Ok(if spec.format == SinkFormat::Memory || path.is_empty() {
            path.clone()
        } else if goose_io::is_remote_uri(path) {
            goose_io::canonicalize_remote_uri(path).map_err(DataFrameError::from_io)?
        } else {
            goose_io::local_path_from_location(path)
                .and_then(|path| goose_io::LocalPathPolicy::resolve_path(&path))
                .map_err(DataFrameError::from_io)?
                .to_string_lossy()
                .into_owned()
        })
    }

    fn prepared_sink(
        &self,
        spec: SinkSpec,
        input: Schema,
    ) -> exn::Result<PreparedSink, DataFrameError> {
        let (target, destination) = match spec.table_name.as_deref() {
            Some(name) => (
                self.resolve_write_target(name)
                    .map_err(DataFrameError::from_sql)?,
                self.table_schema_checked(name)
                    .map_err(DataFrameError::from_sql)?,
            ),
            None => (SinkResolution::Absent, None),
        };
        let location = Self::canonical_sink_location(&spec)?;
        Ok(PreparedSink {
            spec,
            location,
            input,
            target,
            destination,
        })
    }

    fn statement_state(
        &self,
        plan: &LogicalPlan,
        sink: Option<&SinkSpec>,
        config: &ExecutionConfig,
    ) -> exn::Result<Arc<StatementState>, DataFrameError> {
        let digest = self.workspace_digest();
        let mut sources = Vec::new();
        for name in plan.referenced_tables() {
            let schema = self
                .table_scan_schema_checked(&name)
                .map_err(DataFrameError::from_sql)?
                .ok_or_else(|| {
                    DataFrameError::table_not_found("Missing prepared statement source")
                })?;
            sources.push((name, schema));
        }
        Ok(Arc::new(StatementState {
            budget: digest.map(|_| config.scan_byte_budget.clone()),
            digest: digest.map(str::to_owned),
            sources,
            sink: sink
                .map(|spec| self.prepared_sink(spec.clone(), plan.schema()))
                .transpose()?,
        }))
    }

    fn transform_statement<P>(
        &self,
        plan: &StatementPlan<&LogicalPlan>,
        transform: impl FnOnce(&LogicalPlan, Option<&SinkSpec>) -> exn::Result<P, DataFrameError>,
    ) -> exn::Result<StatementPlan<P>, DataFrameError> {
        let sink_meta = plan.sink.as_ref().map(|s| (s.clone(), plan.plan.schema()));
        self.with_statement_config(plan.state.as_deref(), sink_meta, |config| {
            let state = match &plan.state {
                Some(state) => state.clone(),
                None => self.statement_state(plan.plan, plan.sink.as_ref(), config)?,
            };
            Ok(StatementPlan {
                plan: transform(plan.plan, plan.sink.as_ref())?,
                sink: None,
                state: Some(state),
            })
        })
    }

    pub(crate) fn with_statement_config<T>(
        &self,
        state: Option<&StatementState>,
        sink: Option<(SinkSpec, Schema)>,
        run: impl FnOnce(&ExecutionConfig) -> exn::Result<T, DataFrameError>,
    ) -> exn::Result<T, DataFrameError> {
        self.with_execution_config(state.and_then(|s| s.budget.as_ref()), |config| {
            if let Some(state) = state {
                let stale = || {
                    DataFrameError::invalid_sql(
                        "Stale prepared plan. The workspace, source schema or write target changed. Prepare the query again.",
                    )
                };
                if self.workspace_digest() != state.digest.as_deref() {
                    exn::bail!(stale());
                }
                match (&state.sink, sink) {
                    (None, None) => {}
                    (Some(bound), Some((spec, input))) if bound.spec == spec => {
                        if !bound.compatible_with(&self.prepared_sink(spec, input)?) {
                            exn::bail!(stale());
                        }
                    }
                    _ => exn::bail!(stale()),
                }
                for (name, expected) in &state.sources {
                    let actual = self
                        .table_scan_schema_checked(name)
                        .map_err(DataFrameError::from_sql)?;
                    if actual.is_none_or(|schema| !same_columns(expected, &schema)) {
                        exn::bail!(stale());
                    }
                }
            }
            run(config)
        })
    }

    fn bind_query_plan(
        &self,
        query: &str,
    ) -> exn::Result<(LogicalPlan, Option<SinkSpec>), DataFrameError> {
        match self.bound_sql(query)? {
            SqlStatement::DynamicPivot(_) => unreachable!("dynamic pivot resolved during binding"),
            SqlStatement::Query(plan) => Ok((plan, None)),
            SqlStatement::Sink { input, spec } => Ok((input, Some(*spec))),
            SqlStatement::Explain { .. } => exn::bail!(DataFrameError::invalid_sql(
                "EXPLAIN requires statement execution"
            )),
            metadata
            @ (SqlStatement::DescribeTable { .. } | SqlStatement::DescribeQuery { .. }) => {
                let (batches, schema) = self.metadata_batches(metadata, |_| None)?;
                let rows = batches
                    .iter()
                    .flat_map(|batch| {
                        (0..batch.num_rows).map(|row| {
                            batch
                                .columns
                                .iter()
                                .map(|col| col.get_scalar(row))
                                .collect()
                        })
                    })
                    .collect::<Vec<_>>();
                let schema = schema.with_global_ids();
                let plan = LogicalPlan::Values { schema, rows };
                Ok((plan, None))
            }
            SqlStatement::Context(_) => exn::bail!(DataFrameError::invalid_sql(
                "Catalog statements require statement execution"
            )),
            SqlStatement::LoadSample(_) => exn::bail!(DataFrameError::invalid_sql(
                "Sample imports require execute_etl_sql"
            )),
            SqlStatement::CreateView { .. }
            | SqlStatement::DropView { .. }
            | SqlStatement::CreateTable { .. }
            | SqlStatement::CloneTable { .. }
            | SqlStatement::DropTable { .. }
            | SqlStatement::TruncateTable { .. }
            | SqlStatement::CreateSchema { .. }
            | SqlStatement::DropSchema { .. }
            | SqlStatement::AlterTable { .. }
            | SqlStatement::RenameTable { .. }
            | SqlStatement::Delete { .. }
            | SqlStatement::Update { .. }
            | SqlStatement::Merge { .. }
            | SqlStatement::NoOp { .. } => exn::bail!(DataFrameError::invalid_sql(
                "DDL/DML requires statement execution"
            )),
        }
    }

    pub fn execute_etl_sql(&mut self, query: &str) -> exn::Result<SqlOutput, DataFrameError> {
        let _context = self.enter_context();
        self.flush_pending_tables();
        if self.workspace_digest().is_none() {
            return self.execute_script(query);
        }
        let _scope = self.enter_workspace_execution(None)?;
        self.execute_script(query)
    }

    pub fn effective_execution_limits(&self) -> goose_lakehouse::workspace::WorkspaceLimits {
        let mut limits = self.runtime.workspace_limits();
        limits.timeout_ms = limits
            .timeout_ms
            .into_iter()
            .chain(self.sandbox.timeout_ms)
            .min();
        limits.max_scan_bytes = limits
            .max_scan_bytes
            .into_iter()
            .chain(self.sandbox.max_scan_bytes)
            .min();
        limits
    }

    pub(crate) fn enter_workspace_execution(
        &self,
        previous: Option<&ScanByteBudget>,
    ) -> exn::Result<impl Sized + use<>, DataFrameError> {
        let limits = self.effective_execution_limits();
        let host_ctx = Arc::clone(self.global_context());
        let host = self.deadline().enter_for_host(Arc::clone(&host_ctx));
        let deadline = goose_vector::QueryDeadline::after_ms_for_host(&host_ctx, limits.timeout_ms)
            .enter_for_host(host_ctx);
        let scan = self.workspace_budget(&limits, None, previous)?.enter();
        // Tuple fields drop in order. Restore the enclosing deadline last.
        Ok((scan, deadline, host))
    }

    fn execute_script(&mut self, query: &str) -> exn::Result<SqlOutput, DataFrameError> {
        let statements = goose_sql::split_sql_statement_ranges(query);
        let Some((last, prior)) = statements.split_last() else {
            return self.execute_etl_statement(query);
        };
        let mut execute = |range: &std::ops::Range<usize>| {
            self.execute_etl_statement(&query[range.clone()])
                .map_err(|e| DataFrameError::remap_sql(e, query, |s| s.offset(range.start)))
        };
        for range in prior {
            execute(range)?;
        }
        execute(last)
    }

    fn execute_etl_statement(&mut self, query: &str) -> exn::Result<SqlOutput, DataFrameError> {
        let _sandbox_scope = if self.sandbox.has_execution_limits() {
            Some(self.enter_workspace_execution(None)?)
        } else {
            None
        };
        let mut execution = self.execution.clone();
        execution.query_hash =
            QueryExecution::flow_enabled().then(|| goose_exec::flow::hash_query_text(query));
        let statement = self.statement_context(execution);
        self.execute_and_publish(statement, |ctx| {
            let stmt = ctx.bound_sql(query)?;
            ctx.execute_bound_etl_statement(stmt)
        })
    }

    pub(crate) fn execute_bound_etl_statement(
        &mut self,
        stmt: SqlStatement,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        match stmt {
            SqlStatement::LoadSample(spec) => self.execute_sample_load(&spec),
            SqlStatement::Context(statement) => self.execute_context_statement(*statement),
            SqlStatement::DynamicPivot(_) => unreachable!("dynamic pivot resolved during binding"),
            SqlStatement::Query(plan) => {
                let df = PlannedQuery {
                    ctx: self,
                    plan,
                    sink: None,
                };
                let schema = df.schema();
                let result = df.collect_with_profile(None);
                self.flush_pending_tables();
                let (batches, profile) = result?;
                Ok(SqlOutput::Rows {
                    batches,
                    schema,
                    profile: Box::new(profile),
                })
            }
            SqlStatement::Sink { input, spec } => {
                if spec.format == SinkFormat::Memory {
                    let (batches, profile) = self.execute_temp_input(input, &spec)?;
                    return Ok(SqlOutput::Rows {
                        batches,
                        schema: SinkSpec::output_schema(),
                        profile: Box::new(profile),
                    });
                }
                let df = PlannedQuery {
                    ctx: self,
                    plan: input,
                    sink: Some(*spec),
                };
                let schema = df.schema();
                let result = df.collect_with_profile(None);
                self.flush_pending_tables();
                let (batches, profile) = result?;
                Ok(SqlOutput::Rows {
                    batches,
                    schema,
                    profile: Box::new(profile),
                })
            }
            SqlStatement::Delete {
                table,
                file_col,
                pos_col,
                plan,
            } => self.execute_dml(crate::context::DmlExecutionRequest {
                kind: crate::context::DmlKind::Delete,
                table,
                file_col,
                pos_col,
                row_id_col: None,
                plan,
                explain: None,
            }),
            SqlStatement::Update {
                table,
                file_col,
                pos_col,
                row_id_col,
                plan,
            } => self.execute_dml(crate::context::DmlExecutionRequest {
                kind: crate::context::DmlKind::Update,
                table,
                file_col,
                pos_col,
                row_id_col: Some(row_id_col),
                plan,
                explain: None,
            }),
            SqlStatement::Merge {
                table,
                file_col,
                pos_col,
                row_id_col,
                plan,
                ..
            } => self.execute_dml(crate::context::DmlExecutionRequest {
                kind: crate::context::DmlKind::Merge,
                table,
                file_col,
                pos_col,
                row_id_col: Some(row_id_col),
                plan,
                explain: None,
            }),
            SqlStatement::Explain { statement, options } => match *statement {
                SqlStatement::Query(plan) => {
                    let result = if options.analyze {
                        self.explain_analyze_with_trace(plan, None, options.verbose, options.format)
                    } else {
                        PlannedQuery {
                            ctx: self,
                            plan,
                            sink: None,
                        }
                        .explain(options.verbose, options.format)
                    };
                    self.flush_pending_tables();
                    result.map(SqlOutput::Explain)
                }
                SqlStatement::Sink { input, spec } => {
                    let sink = Some(*spec);
                    let result = if options.analyze {
                        self.explain_analyze_with_trace(
                            input,
                            sink,
                            options.verbose,
                            options.format,
                        )
                    } else {
                        PlannedQuery {
                            ctx: self,
                            plan: input,
                            sink,
                        }
                        .explain(options.verbose, options.format)
                    };
                    self.flush_pending_tables();
                    result.map(SqlOutput::Explain)
                }
                SqlStatement::Delete {
                    table,
                    file_col,
                    pos_col,
                    plan,
                } => self.execute_dml(crate::context::DmlExecutionRequest {
                    kind: crate::context::DmlKind::Delete,
                    table,
                    file_col,
                    pos_col,
                    row_id_col: None,
                    plan,
                    explain: Some(options),
                }),
                SqlStatement::Update {
                    table,
                    file_col,
                    pos_col,
                    row_id_col,
                    plan,
                } => self.execute_dml(crate::context::DmlExecutionRequest {
                    kind: crate::context::DmlKind::Update,
                    table,
                    file_col,
                    pos_col,
                    row_id_col: Some(row_id_col),
                    plan,
                    explain: Some(options),
                }),
                SqlStatement::Merge {
                    table,
                    file_col,
                    pos_col,
                    row_id_col,
                    plan,
                    ..
                } => self.execute_dml(crate::context::DmlExecutionRequest {
                    kind: crate::context::DmlKind::Merge,
                    table,
                    file_col,
                    pos_col,
                    row_id_col: Some(row_id_col),
                    plan,
                    explain: Some(options),
                }),
                SqlStatement::DynamicPivot(_) => {
                    unreachable!("dynamic pivot resolved during binding")
                }
                _ => unreachable!("EXPLAIN binder validates inner statement"),
            },
            direct => self.execute_direct_ddl_or_metadata(direct, |_| None),
        }
    }

    // Enter before resolving execution sources and pass the same limits to
    // drivers and streams that may outlive the caller's thread-local scope.
    pub(crate) fn with_execution_config<T>(
        &self,
        previous: Option<&ScanByteBudget>,
        run: impl FnOnce(&ExecutionConfig) -> exn::Result<T, DataFrameError>,
    ) -> exn::Result<T, DataFrameError> {
        let scoped = previous.is_some()
            || self.workspace_digest().is_some()
            || self.sandbox.has_execution_limits();
        let _scope = scoped
            .then(|| self.enter_workspace_execution(previous))
            .transpose()?;
        run(&ExecutionConfig {
            query_deadline: if scoped {
                goose_vector::QueryDeadline::current()
            } else {
                self.deadline()
            },
            scan_byte_budget: if scoped {
                ScanByteBudget::current()
            } else {
                self.scan_budget().clone()
            },
            query_hash: self.execution.query_hash.clone(),
            ..self.config.clone()
        })
    }

    fn explain_analyze_with_trace(
        &mut self,
        plan: LogicalPlan,
        mut sink: Option<SinkSpec>,
        verbose: bool,
        format: ExplainFormat,
    ) -> exn::Result<String, DataFrameError> {
        let created = match &mut sink {
            Some(spec) => self.create_assigned_table(spec, &plan.schema())?,
            None => None,
        };
        let result = self.explain_analyze_located(plan, sink, verbose, format);
        finish_created_table(created, result)
    }

    fn explain_analyze_located(
        &mut self,
        plan: LogicalPlan,
        sink: Option<SinkSpec>,
        verbose: bool,
        format: ExplainFormat,
    ) -> exn::Result<String, DataFrameError> {
        let _context = self.enter_context();
        let (sink, temp) = match sink {
            Some(spec) if spec.format == SinkFormat::Memory => (None, Some(spec)),
            other => (other, None),
        };
        let query = PlannedQuery {
            ctx: self,
            plan,
            sink: sink.clone(),
        };
        let (logical, trace, mut memo) = if verbose {
            let mut result = query.optimization_trace()?;
            let search = result.take_join_search();
            let memo = result.take_memo();
            (result.plan, search, memo)
        } else {
            let (opt, memo) = self.optimize_owned_plan_with_memo(query.plan.clone())?;
            (opt, Default::default(), memo)
        };
        let plan = query.plan;
        let sink_meta = sink.as_ref().map(|spec| (spec.clone(), plan.schema()));
        let (phys, catalog) =
            self.plan_optimized_with_sink_and_memo(&logical, sink.as_ref(), &mut memo, false)?;
        let estimates =
            goose_exec::CardinalityProfile::new_with_sink(&logical, sink.is_some(), self);
        let pruning = phys
            .scan_pruning(&catalog)
            .map_err(DataFrameError::from_exec)?;
        let (total_rows, profile) = if let Some(spec) = temp {
            let (batches, mut profile) = self.with_statement_config(None, sink_meta, |config| {
                self.execute_physical_with_catalog(config, &phys, catalog)
            })?;
            let total_rows: usize = batches.iter().map(|b| b.active_rows()).sum();
            let (_, info) = self.commit_temp_sink(&spec, plan.schema(), batches)?;
            profile.sink_summary = Some(info);
            (total_rows, profile)
        } else {
            self.with_statement_config(None, sink_meta, |config| {
                self.execute_physical_counting_with_catalog(config, &phys, catalog)
            })?
        };
        let mut tree = estimates.explain_tree(&profile, verbose, format, &pruning, |out, scans| {
            trace.append_to(out, scans)
        });
        tree.metric("output_rows", total_rows);
        if verbose {
            tree.children.insert(
                0,
                ExplainNode::new("Physical Plan").child(phys.explain_tree(&pruning)),
            );
        }
        Ok(tree.render_redacted(format, goose_io::redact_uri_in_text))
    }

    pub(crate) fn prepare_physical_stream(
        &self,
        config: &ExecutionConfig,
        plan: goose_exec::PhysicalPlan,
        schema: Schema,
        catalog: HashMap<String, Arc<dyn TableSource>>,
        pool: Option<Arc<goose_exec::MemoryPool>>,
    ) -> exn::Result<crate::stream::LazyStreamStart, DataFrameError> {
        let PhysicalResources { catalog, runtime } = self.execution_resources(&plan, catalog)?;
        let config = config.clone();
        let global = self.global.clone();
        let cancel = self.execution.cancel_flag.clone();
        let pool = pool.or_else(|| self.execution.query_pool.clone());
        Ok(Box::new(move || {
            let _global = global.enter();
            let _deadline = config.query_deadline.enter_for_host(Arc::clone(&global));
            let _budget = config.scan_byte_budget.enter();
            plan.register_scan_progress(&config.scan_byte_budget, &catalog);
            if !matches!(config.execution_mode, goose_exec::ExecutionMode::Local) {
                let coordinator = Coordinator::with_sink_runtime(runtime);
                let cancelled = cancel.unwrap_or_default();
                let dist_host = Arc::clone(&global);
                return RecordBatchStream::distributed(
                    schema,
                    dist_host,
                    cancelled.clone(),
                    config.query_deadline,
                    move |output| {
                        let _global = global.enter();
                        let _deadline = config.query_deadline.enter_for_host(Arc::clone(&global));
                        let _budget = config.scan_byte_budget.enter();
                        let (batches, profile) = coordinator
                            .execute_plan_with_options(
                                &plan,
                                &config,
                                &catalog,
                                goose_distributed::cluster::ExecuteOptions {
                                    cancel: Some(cancelled),
                                    output: Some(&output),
                                    ..Default::default()
                                },
                            )
                            .map_err(DataFrameError::from_distributed)?;
                        for batch in batches {
                            output(batch).map_err(DataFrameError::from_exec)?;
                        }
                        Ok(profile)
                    },
                );
            }
            let spill = runtime
                .open_spill_runtime()
                .map_err(DataFrameError::from_io)?;
            let mut context =
                goose_exec::ExecutionContext::local(&config, &catalog).with_sink_runtime(runtime);
            if let Some(flag) = cancel {
                context = context.with_shared_cancelled(flag);
            }
            context.memory_pool = pool;
            context.spill_runtime = spill;
            let stream = goose_exec::LocalStreamContext::capture_for_host(&context, global)
                .and_then(|resources| resources.open(plan, catalog))
                .map_err(DataFrameError::from_exec)?;
            Ok(RecordBatchStream::pull(schema, stream))
        }))
    }

    pub fn execute_physical<'a>(
        &self,
        plan: impl Into<StatementPlan<&'a goose_exec::PhysicalPlan>>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DataFrameError> {
        let _context = self.enter_context();
        let StatementPlan {
            plan,
            sink: _,
            state,
        } = plan.into();
        let sink = match plan {
            goose_exec::PhysicalPlan::Sink { spec, input } => Some((spec.clone(), input.schema())),
            _ => None,
        };
        self.with_statement_config(state.as_deref(), sink, |config| {
            let catalog = self.catalog_for_physical_plan(plan, false)?;
            self.execute_physical_with_catalog(config, plan, catalog)
        })
    }

    pub(crate) fn execute_physical_with_catalog(
        &self,
        config: &ExecutionConfig,
        plan: &goose_exec::PhysicalPlan,
        catalog: HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DataFrameError> {
        let _context = self.enter_context();
        let PhysicalResources { catalog, runtime } = self.execution_resources(plan, catalog)?;
        let output = Coordinator::with_sink_runtime(runtime)
            .execute_plan_cancellable(plan, config, &catalog, self.execution.cancel_flag.clone())
            .map_err(DataFrameError::from_distributed)?;
        if let goose_exec::PhysicalPlan::Sink { spec, .. } = plan {
            self.record_sink_commit(spec)?;
        }
        Ok(output)
    }

    /// Executes a physical plan and counts active output rows without retaining result batches
    /// in memory (used by `EXPLAIN ANALYZE` when no temporary table sink requires materialization).
    pub(crate) fn execute_physical_counting_with_catalog(
        &self,
        config: &ExecutionConfig,
        plan: &goose_exec::PhysicalPlan,
        catalog: HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<(usize, ExecutionProfile), DataFrameError> {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        let _context = self.enter_context();
        let PhysicalResources { catalog, runtime } = self.execution_resources(plan, catalog)?;
        let counted = Arc::new(AtomicUsize::new(0));
        let counter_ref = Arc::clone(&counted);
        let counting_sink: goose_exec::engine::RootOutput = Arc::new(move |batch: RowVector| {
            counter_ref.fetch_add(batch.active_rows(), Ordering::Relaxed);
            Ok(())
        });
        let (batches, profile) = Coordinator::with_sink_runtime(runtime)
            .execute_plan_with_options(
                plan,
                config,
                &catalog,
                goose_distributed::cluster::ExecuteOptions {
                    cancel: self.execution.cancel_flag.clone(),
                    output: Some(&counting_sink),
                    ..Default::default()
                },
            )
            .map_err(DataFrameError::from_distributed)?;
        if let goose_exec::PhysicalPlan::Sink { spec, .. } = plan {
            self.record_sink_commit(spec)?;
        }
        let residual: usize = batches.iter().map(|b| b.active_rows()).sum();
        Ok((counted.load(Ordering::Relaxed) + residual, profile))
    }

    fn execution_resources(
        &self,
        plan: &goose_exec::PhysicalPlan,
        catalog: HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<PhysicalResources, DataFrameError> {
        if let goose_exec::PhysicalPlan::Sink { spec, input } = plan {
            if spec.target_path.is_empty() {
                exn::bail!(DataFrameError::invalid_sql(
                    "The catalog of this table assigns its location during CREATE TABLE AS; run the statement instead of a prepared physical plan"
                ));
            }
            self.validate_sink_write(spec, &input.schema())?;
        }
        let credentials = if let goose_exec::PhysicalPlan::Sink { spec, .. } = plan {
            self.credentials_for_sink(&spec.target_path, spec.table_name.as_deref())
                .map_err(DataFrameError::from_io)?
        } else {
            self.default_credentials()
        };
        let io = goose_io::IoGlobalContext::of(&self.global);
        let mut runtime = goose_lakehouse::IoStorageProvider::for_host(
            Arc::clone(&self.global),
            Arc::clone(&io),
            credentials,
        )
        .with_spill_targets(self.spill_targets.clone())
        .with_format_registry(Arc::clone(&self.format_registry));
        if self.spill_targets.is_enabled() {
            runtime = runtime.with_spill_account(
                self.execution.spill_account.clone().unwrap_or_else(|| {
                    io.spill_governor()
                        .open_query(self.execution.cancel_flag.clone())
                }),
            );
        }
        if let goose_exec::PhysicalPlan::Sink { spec, .. } = plan {
            runtime = self.configure_sink_runtime(runtime, spec);
        }
        Ok(PhysicalResources {
            catalog,
            runtime: Arc::new(runtime),
        })
    }
}
