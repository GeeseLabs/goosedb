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

//! Multi-statement script preflight, dry-run query previews, and schema description.

use std::sync::Arc;

use goose_exec::PhysicalPlanner;
use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_sql::ContextStatement;
use goose_sql::SchemaProvider;
use goose_sql::SinkTableTarget;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;

use super::schema_provider::PivotDiscovery;
use crate::ControlError;
use crate::ControlPlane;
use crate::TableAccess;
use crate::catalog::CatalogState;

impl CatalogState {
    /// Applies a table change to this private catalog, so that later statements of a script
    /// bind against the changed columns or name.
    fn preview_table_change(&mut self, statement: &SqlStatement) -> exn::Result<(), ControlError> {
        let (SqlStatement::AlterTable { name, .. } | SqlStatement::RenameTable { name, .. }) =
            statement
        else {
            return Ok(());
        };
        let session = &self.session;
        let schema = session
            .table_schema_checked(name)
            .map_err(ControlError::from_sql)?;
        let Some(mut schema) = schema else {
            return Ok(());
        };
        let mut target = session
            .sink_target_checked(name)
            .map_err(ControlError::from_sql)?;
        let next_name = match statement {
            SqlStatement::AlterTable { change, .. } => {
                change.apply_to_schema(&mut schema);
                if let Some(target) = &mut target {
                    let columns = &mut target.options.iceberg_temporal_columns;
                    match change.as_ref() {
                        goose_ir::TableChange::AddColumn { name, ty, .. } => {
                            if let Some(temporal) = ty.temporal {
                                columns.insert(name.name.clone(), temporal);
                            }
                        }
                        goose_ir::TableChange::DropColumn { name, .. } => {
                            columns.retain(|col, _| !name.matches(col));
                        }
                        goose_ir::TableChange::RenameColumn { name, new_name } => {
                            if let Some(key) = columns.keys().find(|col| name.matches(col)).cloned()
                                && let Some(temporal) = columns.remove(&key)
                            {
                                columns.insert(new_name.name.clone(), temporal);
                            }
                        }
                        _ => {}
                    }
                }
                name.clone()
            }
            SqlStatement::RenameTable { new_name, .. } => {
                let renamed = session.renamed_table(name, new_name);
                self.session.unregister_table(name);
                self.registrations.remove(name);
                renamed
            }
            _ => unreachable!("matched above"),
        };
        let source = goose_io::MemoryTableSource::new(next_name.clone(), schema, Vec::new());
        self.registrations.remove(&next_name);
        self.session
            .register_table_with_sink_target(next_name, Arc::new(source), target);
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct QueryPreview {
    pub schema: Schema,
    pub read_only: bool,
    pub bytes: Option<u64>,
    pub known_bytes: u128,
    pub rows: Option<u64>,
    pub summary: String,
}

impl QueryPreview {
    fn inspect(
        &mut self,
        control: &ControlPlane,
        state: &CatalogState,
        statement: &SqlStatement,
    ) -> exn::Result<(), ControlError> {
        let session = &state.session;
        self.schema = session
            .describe_statement_schema(statement)
            .map_err(ControlError::from_dataframe)?;
        self.rows = None;
        let label = match statement {
            SqlStatement::Query(plan)
            | SqlStatement::Sink { input: plan, .. }
            | SqlStatement::Explain { plan, .. } => {
                let sink = match statement {
                    SqlStatement::Sink { spec, .. }
                    | SqlStatement::Explain {
                        sink: Some(spec), ..
                    } => Some(spec.as_ref()),
                    _ => None,
                };
                let (optimized, mut plan_memo) = session
                    .optimize_logical_with_memo(
                        goose_dataframe::context::StatementPlan::standalone(plan),
                    )
                    .map_err(ControlError::from_dataframe)?;
                let catalog = control.catalog_for_plan(session, &optimized, true)?;
                let planner =
                    PhysicalPlanner::new_with_stats(session.config(), &catalog, Some(session));
                let (physical, _, _) = planner
                    .plan_optional_sink_with_memo_and_trace(
                        &optimized,
                        sink,
                        &mut plan_memo,
                        1,
                        false,
                        false,
                    )
                    .map_err(ControlError::from_exec)?;
                let bytes = crate::cluster::estimate_logical_scan_bytes_with_stats(
                    &optimized,
                    &catalog,
                    Some(session),
                );
                self.known_bytes = self.known_bytes.saturating_add(u128::from(bytes));
                if let Some(cap) = goose_vector::ScanByteBudget::current()
                    .remaining()
                    .filter(|&cap| self.known_bytes > u128::from(cap))
                {
                    exn::bail!(ControlError::new(
                        ErrorCode::QuotaExceeded,
                        format!(
                            "Estimated scan of {} bytes exceeds max_scan_bytes {cap}",
                            self.known_bytes
                        ),
                    ));
                }
                self.bytes = self
                    .bytes
                    .and_then(|_| u64::try_from(self.known_bytes).ok());
                if matches!(statement, SqlStatement::Explain { .. }) {
                    // Materialized jobs expose the plan as one text row.
                    self.schema = Schema::new(vec![goose_ir::Field::new(
                        "plan",
                        goose_ir::DataType::Utf8,
                        false,
                    )]);
                    self.rows = Some(1);
                } else if sink.is_some() {
                    self.rows = Some(1);
                } else {
                    let estimate = goose_ir::stats::cardinality::estimate_with_evidence(
                        &optimized,
                        Some(session),
                        &Default::default(),
                        |_| None,
                    );
                    let rounded = estimate.output.costing_value().round();
                    self.rows = (!estimate.uses_default()
                        && rounded.is_finite()
                        && (0.0..18_446_744_073_709_551_616.0_f64).contains(&rounded))
                    .then_some(rounded as u64);
                }
                const MAX_SUMMARY_BYTES: usize = 4096;
                let tree = goose_io::redact_uri_in_text(&physical.display_tree());
                self.summary = tree[..tree.floor_char_boundary(MAX_SUMMARY_BYTES)]
                    .trim_end()
                    .to_owned();
                return Ok(());
            }
            SqlStatement::LoadSample(spec) => {
                control.prepare_sample_load(state, spec, false)?;
                self.bytes = None;
                "LoadSample"
            }
            SqlStatement::Context(command) => {
                self.bytes = None;
                match command.as_ref() {
                    ContextStatement::Optimize {
                        kind,
                        target,
                        options,
                    } => {
                        if control.jobs.options.read_only {
                            exn::bail!(ControlError::access_denied(
                                "Server is running in read-only mode; maintenance operations are disabled"
                            ));
                        }
                        if session.is_read_only() {
                            exn::bail!(ControlError::access_denied(
                                "Session is read-only; maintenance operations are disabled"
                            ));
                        }
                        let table_name = match target {
                            Some(goose_sql::ContextTarget::Name(parts)) => Some(parts.join(".")),
                            _ => None,
                        };
                        let (target, _) =
                            ControlPlane::plan_optimize(state, *kind, target.as_ref(), options)?;
                        control.check_maintain_output(
                            session,
                            table_name.as_deref(),
                            &target.location,
                        )?;
                        control.check_location(session, &target.location, TableAccess::Maintain)?;
                        control.validate_durable_output(&target.location)?;
                        "Optimize"
                    }
                    ContextStatement::RegisterTable { name, .. } => {
                        session
                            .plan_registration(name)
                            .map_err(ControlError::from_dataframe)?;
                        "RegisterTable"
                    }
                    ContextStatement::Use { .. } => "Use",
                    ContextStatement::SetRecursionDepth(_) => "SetRecursionDepth",
                    ContextStatement::ShowRecursionDepth => "ShowRecursionDepth",
                    ContextStatement::SetSandbox(_) => "SetSandbox",
                    ContextStatement::ShowSandbox => "ShowSandbox",
                    ContextStatement::ShowDatabases => "ShowDatabases",
                    ContextStatement::ShowSchemas { .. } => "ShowSchemas",
                    ContextStatement::ShowViewsFrom { .. } => "ShowViews",
                    ContextStatement::ShowTablesFrom { .. } => "ShowTables",
                }
            }
            SqlStatement::ShowViews => "ShowViews",
            SqlStatement::CreateView { .. } => "CreateView",
            SqlStatement::DropView { .. } => "DropView",
            SqlStatement::ShowTables => "ShowTables",
            SqlStatement::DescribeTable { .. } => "DescribeTable",
            SqlStatement::CreateTable { .. } => "CreateTable",
            SqlStatement::CloneTable { .. } => "CloneTable",
            SqlStatement::DropTable { .. } => {
                control.validate_purge(state, statement)?;
                "DropTable"
            }
            SqlStatement::CreateSchema { .. } => "CreateSchema",
            SqlStatement::DropSchema { .. } => "DropSchema",
            SqlStatement::AlterTable { .. } => "AlterTable",
            SqlStatement::RenameTable { .. } => "RenameTable",
            SqlStatement::Delete { table, explain, .. }
            | SqlStatement::Update { table, explain, .. }
            | SqlStatement::Merge { table, explain, .. } => {
                let write_label = match statement {
                    SqlStatement::Update { .. } => "Update",
                    SqlStatement::Merge { .. } => "Merge",
                    _ => "Delete",
                };
                self.bytes = None;
                if explain.is_none()
                    && let Some(location) = session
                        .dml_output_location(table)
                        .map_err(ControlError::from_dataframe)?
                {
                    control.check_output(session, Some(table), &location)?;
                    control.validate_durable_output(&location)?;
                }
                if explain.is_some() {
                    "Explain"
                } else {
                    write_label
                }
            }
            SqlStatement::NoOp { .. } => "NoOp",
            SqlStatement::DynamicPivot(_) => exn::bail!(ControlError::invalid_sql(
                "Dynamic PIVOT requires execution"
            )),
        };
        self.summary = label.into();
        Ok(())
    }
}

impl ControlPlane {
    /// Bind the whole script against a private catalog before starting its first write.
    /// Empty table descriptors let later statements refer to preceding creates without I/O.
    pub(crate) fn check_job_script(
        &self,
        bound: &goose_sql::BoundSql<'_>,
        mut result: Option<&mut QueryPreview>,
    ) -> exn::Result<(), ControlError> {
        let gate = self.catalog_update.read();
        self.sync_adhoc_epoch()?;
        let state = self.catalog.read_state();
        let mut preview = CatalogState {
            session: state.session.fork_for_inspection(),
            registrations: state.registrations.clone(),
            adhoc_epoch: state.adhoc_epoch,
            memory_epoch: state.memory_epoch,
        };
        drop(state);
        drop(gate);
        for (offset, sql) in bound.statements() {
            if result.is_some() && goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
            {
                exn::bail!(ControlError::timeout("Query planning timed out"));
            }
            self.validate_stateless_sql(sql)?;
            if preview.session.is_read_only() && goose_sql::validate_read_only_sql(sql).is_err() {
                exn::bail!(ControlError::in_script(
                    ControlError::access_denied(
                        "Session is read-only; only read-only queries are allowed",
                    )
                    .into(),
                    bound,
                    offset,
                ));
            }
            let provider = self.schema_provider(&preview, PivotDiscovery::Reject);
            let statement =
                preview
                    .session
                    .runtime_statement(sql_to_plan(sql, &provider).map_err(|e| {
                        ControlError::in_script(
                            self.adapt_stateless_error(ControlError::from_statement(e)),
                            bound,
                            offset,
                        )
                    })?);
            self.authorize_statement(&preview, &statement)?;
            self.validate_statement_output(&preview.session, &statement)?;
            preview
                .session
                .validate_statement_location(&statement)
                .map_err(ControlError::from_dataframe)?;
            if let Some(result) = &mut result {
                result
                    .inspect(self, &preview, &statement)
                    .map_err(|e| ControlError::in_script(e, bound, offset))?;
            }
            if let SqlStatement::Context(cmd) = &statement
                && matches!(
                    cmd.as_ref(),
                    ContextStatement::Use { .. }
                        | ContextStatement::SetSandbox(_)
                        | ContextStatement::SetRecursionDepth(_)
                )
            {
                preview
                    .session
                    .execute_context_statement((**cmd).clone())
                    .map_err(|e| {
                        ControlError::in_script(ControlError::from_dataframe(e), bound, offset)
                    })?;
                continue;
            }
            // The preview has its own session. Only TEMP view DDL is safe here:
            // subsequent statements can bind it without publishing catalog changes.
            if matches!(
                &statement,
                SqlStatement::CreateView {
                    temporary: true,
                    ..
                }
            ) || matches!(
                &statement,
                SqlStatement::DropView {
                    temporary: true,
                    ..
                }
            ) {
                preview
                    .session
                    .execute_direct_ddl_or_metadata(statement, |_| None)
                    .map_err(ControlError::from_dataframe)?;
                continue;
            }
            if let SqlStatement::AlterTable { .. } | SqlStatement::RenameTable { .. } = &statement {
                preview.preview_table_change(&statement)?;
                continue;
            }
            let created = match statement {
                SqlStatement::CreateTable {
                    name,
                    schema,
                    location,
                    format,
                    options,
                    partition_by,
                    conflict,
                    ..
                } => {
                    if conflict == goose_sql::CreateConflict::Ignore
                        && preview
                            .session
                            .catalog_table_exists(&name)
                            .map_err(ControlError::from_sql)?
                    {
                        continue;
                    }
                    Some((
                        name,
                        schema,
                        SinkTableTarget {
                            path: location,
                            format,
                            options: *options,
                            partition_by,
                        },
                    ))
                }
                SqlStatement::CloneTable {
                    name,
                    source,
                    location,
                    options,
                    conflict,
                    ..
                } => {
                    if conflict == goose_sql::CreateConflict::Ignore
                        && preview
                            .session
                            .catalog_table_exists(&name)
                            .map_err(ControlError::from_sql)?
                    {
                        continue;
                    }
                    let schema = preview
                        .session
                        .table_schema_checked(&source)
                        .map_err(ControlError::from_sql)?
                        .unwrap_or_else(|| goose_ir::Schema::new(Vec::new()));
                    Some((
                        name,
                        schema,
                        SinkTableTarget {
                            path: location,
                            format: SinkFormat::Iceberg,
                            options: *options,
                            partition_by: Vec::new(),
                        },
                    ))
                }
                SqlStatement::Sink {
                    ref spec,
                    ref input,
                } if spec.write_mode != goose_ir::SinkWriteMode::Append => {
                    spec.table_name.clone().map(|name| {
                        (
                            name,
                            input.schema(),
                            SinkTableTarget {
                                path: spec.target_path.clone(),
                                format: spec.format.clone(),
                                options: spec.options.clone(),
                                partition_by: spec.partition_by.clone(),
                            },
                        )
                    })
                }
                SqlStatement::DropTable { name, .. } => {
                    preview.session.unregister_table(&name);
                    preview.registrations.remove(&name);
                    None
                }
                _ => None,
            };
            if let Some((name, schema, target)) = created {
                let source = Arc::new(goose_io::MemoryTableSource::new(
                    name.clone(),
                    schema,
                    Vec::new(),
                ));
                preview.registrations.remove(&name);
                preview
                    .session
                    .register_table_with_sink_target(name, source, Some(target));
            }
        }
        Ok(())
    }

    /// Binds a statement and returns its result schema without executing a data scan.
    pub fn describe_sql_schema(&self, sql: &str) -> exn::Result<Option<Schema>, ControlError> {
        let _tenant = self.enter_tenant();
        let _context = self.global.enter();
        let _limits = self.enter_inspection_limits(None);
        let (control, state) = self.inspection_snapshot()?;
        let session = &state.session;
        let provider = control.schema_provider(&state, PivotDiscovery::Reject);
        let statement = session.runtime_statement(
            sql_to_plan(sql, &provider)
                .map_err(|e| control.adapt_stateless_error(ControlError::from_sql(e)))?,
        );
        control.authorize_statement(&state, &statement)?;
        control.validate_statement_output(&state.session, &statement)?;
        session
            .validate_statement_location(&statement)
            .map_err(ControlError::from_dataframe)?;
        session
            .describe_statement_schema(&statement)
            .map(Some)
            .map_err(ControlError::from_dataframe)
    }
}
