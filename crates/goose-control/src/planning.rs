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

use goose_ir::display::ExplainNode;
use goose_sql::ExplainOptions;

use super::*;
use crate::catalog::CatalogState;

enum PivotDiscovery<'a> {
    Execute,
    Reject,
    Defer(&'a std::cell::Cell<bool>),
}

struct ControlSchemaProvider<'a> {
    control: &'a ControlPlane,
    session: &'a SessionContext,
    state: &'a CatalogState,
    warehouse_dir: Option<&'a Path>,
    warehouse_location: Option<&'a str>,
    pivot_discovery: PivotDiscovery<'a>,
    query_read: bool,
    /// Set for statements about to run. Previews never change a catalog.
    create_namespaces: bool,
}

impl ControlSchemaProvider<'_> {
    fn check_source(&self, name: &str) -> exn::Result<(), goose_sql::SqlError> {
        self.control
            .check_table_location(self.state, name, TableAccess::Select)
            .map_err(|e| goose_sql::SqlError::new(e.code, e.message.clone()).into())
    }
}

impl SchemaProvider for ControlSchemaProvider<'_> {
    fn allow_temp_view_local_sources(&self) -> bool {
        self.session.allow_temp_view_local_sources()
    }

    fn bind_catalog_definition(
        &self,
        name: &str,
        sql: &str,
    ) -> exn::Result<Option<goose_ir::LogicalPlan>, goose_sql::SqlError> {
        self.validate_source_read()?;
        let plan = self.session.bind_catalog_definition(name, sql)?;
        if let Some(plan) = &plan {
            for source in plan.referenced_tables() {
                self.check_source(&source)?;
            }
        }
        Ok(plan)
    }
    fn candidate_table_names(&self, scope: &[String]) -> Vec<String> {
        if !self.query_read {
            return Vec::new();
        }
        self.session.candidate_table_names(scope)
    }

    fn validate_source_read(&self) -> exn::Result<(), goose_sql::SqlError> {
        if self.query_read {
            Ok(())
        } else {
            Err(goose_sql::SqlError::new(
                ErrorCode::AccessDenied,
                "Reading a source table requires query:read",
            )
            .into())
        }
    }

    fn sample_query(
        &self,
        dataset: &str,
        query_nr: i32,
    ) -> exn::Result<&'static str, goose_sql::SqlError> {
        self.session.sample_query(dataset, query_nr)
    }

    fn sample_dataset_tables(
        &self,
        dataset: &str,
    ) -> exn::Result<Option<&'static [&'static str]>, goose_sql::SqlError> {
        self.session.sample_dataset_tables(dataset)
    }

    fn validate_table_write(
        &self,
        name: &str,
        temporary: bool,
    ) -> exn::Result<(), goose_sql::SqlError> {
        self.control
            .check_table_location(self.state, name, TableAccess::Write)
            .map_err(|e| goose_sql::SqlError::new(e.code, e.message.clone()))?;
        self.session.validate_table_write(name, temporary)
    }

    fn has_custom_format(&self, name: &str) -> bool {
        self.session.has_custom_format(name)
    }

    fn table_schema(&self, name: &str) -> Option<Schema> {
        self.check_source(name).ok()?;
        self.session.table_schema(name)
    }

    fn catalog_table_exists(&self, name: &str) -> exn::Result<bool, goose_sql::SqlError> {
        self.check_source(name)?;
        self.session.catalog_table_exists(name)
    }

    fn table_schema_checked(&self, name: &str) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        self.check_source(name)?;
        self.session.table_schema_checked(name)
    }

    fn table_scan_schema_checked(
        &self,
        name: &str,
    ) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        self.check_source(name)?;
        self.session.table_scan_schema_checked(name)
    }

    fn resolve_table_function(
        &self,
        spec: &goose_sql::TableFunctionSpec,
    ) -> exn::Result<Option<goose_sql::ResolvedTableSource>, goose_sql::SqlError> {
        let key = SessionContext::table_function_source_key(spec)
            .map_err(|e| goose_sql::SqlError::new(e.code, e.message.clone()))?;
        self.check_source(&key)?;
        self.session.resolve_table_function(spec)
    }

    fn resolve_sample_fallback_table(
        &self,
        dataset: &str,
        table: &str,
    ) -> exn::Result<Option<goose_sql::ResolvedTableSource>, goose_sql::SqlError> {
        let name = format!("sample.{dataset}.{table}");
        self.check_source(&name)?;
        self.session.resolve_sample_fallback_table(dataset, table)
    }

    fn expand_views(
        &self,
        plan: &mut LogicalPlan,
        binder: &goose_sql::SqlBinder<'_>,
    ) -> exn::Result<(), goose_sql::SqlError> {
        self.session.expand_views(plan, binder)
    }

    fn discover_pivot_values(
        &self,
        plan: LogicalPlan,
    ) -> exn::Result<Vec<goose_ir::ScalarValue>, goose_sql::SqlError> {
        match self.pivot_discovery {
            PivotDiscovery::Execute => return self.session.discover_pivot_values(plan),
            PivotDiscovery::Defer(requested) => requested.set(true),
            PivotDiscovery::Reject => {}
        }
        exn::bail!(goose_sql::SqlError::invalid_sql(
            "The output columns of a dynamic PIVOT require execution",
        ));
    }

    fn sink_target(&self, name: &str) -> Option<SinkTableTarget> {
        self.sink_target_checked(name).ok().flatten()
    }

    fn sink_target_checked(
        &self,
        name: &str,
    ) -> exn::Result<Option<SinkTableTarget>, goose_sql::SqlError> {
        Ok(self.resolve_write_target(name)?.into_target())
    }

    fn resolve_write_target(
        &self,
        name: &str,
    ) -> exn::Result<goose_sql::SinkResolution, goose_sql::SqlError> {
        self.control
            .check_table_location(self.state, name, TableAccess::Write)
            .map_err(|e| goose_sql::SqlError::new(e.code, e.message.clone()))?;
        let rec = self.state.table_record(name);
        if let Some(rec) = rec {
            if rec.kind == TableKind::Temp {
                return self.session.resolve_write_target(name);
            }
            if self.session.external_locations(name).is_some()
                || matches!(rec.registration, crate::catalog::Registration::Other)
                || rec.pinned_snapshot_id().is_some()
                || (rec.kind == TableKind::Iceberg
                    && rec.location.trim_end_matches('/').ends_with(".json"))
            {
                return Ok(goose_sql::SinkResolution::ExistingNonWritable);
            }
            // Only the session registration knows whether the source owns a writable root.
            return self.session.resolve_write_target(&rec.name);
        }
        self.session.resolve_write_target(name)
    }

    fn default_table_format(&self) -> Option<SinkFormat> {
        self.session.default_table_format().or_else(|| {
            self.warehouse_location
                .filter(|loc| {
                    !goose_sample::is_sample_uri(loc) && goose_io::goose_db::is_goose_location(loc)
                })
                .map(|_| SinkFormat::Goose)
        })
    }

    fn default_table_format_for(&self, name: &str) -> Option<SinkFormat> {
        if self.session.runtime_mount_for_table(name).is_some() {
            return self.session.default_table_format_for(name);
        }
        self.default_table_format()
    }

    fn goose_table_for_overwrite(
        &self,
        name: &str,
        location: &str,
    ) -> exn::Result<Option<String>, goose_sql::SqlError> {
        self.control
            .check_output(self.session, Some(name), location)
            .map_err(|e| goose_sql::SqlError::new(e.code, e.message.clone()))?;
        self.session.goose_table_for_overwrite(name, location)
    }

    fn iceberg_catalog_for_create(
        &self,
        name: &str,
        location: &str,
        format: &SinkFormat,
        replace: bool,
    ) -> exn::Result<Option<goose_ir::plan::IcebergCatalogWrite>, goose_sql::SqlError> {
        self.control
            .check_output(self.session, Some(name), location)
            .map_err(|e| goose_sql::SqlError::new(e.code, e.message.clone()))?;
        self.session
            .iceberg_catalog_for_create(name, location, format, replace)
    }

    fn new_table_location(
        &self,
        name: &str,
        has_query: bool,
        create_namespace: bool,
    ) -> exn::Result<Option<String>, goose_sql::SqlError> {
        if self.session.runtime_mount_for_table(name).is_some() {
            return self.session.new_table_location(
                name,
                has_query,
                create_namespace && self.create_namespaces,
            );
        }
        Ok(self.default_table_location(name))
    }

    fn default_table_location(&self, name: &str) -> Option<String> {
        if self.session.runtime_mount_for_table(name).is_some()
            || self.session.runtime_context().database().is_some()
        {
            return self.session.default_table_location(name);
        }
        if let Some(loc) = self
            .warehouse_location
            .filter(|loc| !goose_sample::is_sample_uri(loc))
        {
            if self.default_table_format() == Some(SinkFormat::Goose) {
                return Some(loc.to_owned());
            }
            let trimmed = loc.trim_end_matches('/');
            return Some(format!("{trimmed}/{name}"));
        }
        self.warehouse_dir
            .map(|dir| dir.join(name).to_string_lossy().into_owned())
    }
}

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

/// Diagnostics requested by the caller that consumes the prepared statement.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PlanCapture {
    None,
    Trees,
    Trace,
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

pub struct PreparedSql {
    pub(super) referenced_tables: Option<Vec<String>>,
    pub(super) admission_trace: Option<goose_optimizer::JoinTrace>,
    pub(super) discovery_snapshot: Option<Arc<CatalogState>>,
    pub(super) explain: Option<ExplainOptions>,
    pub logical_tree: Option<Box<ExplainNode>>,
    pub optimized: goose_optimizer::PreRoutingPlan,
    pub sink: Option<Box<goose_ir::SinkSpec>>,
    pub bytes: u64,
}
pub enum PreparedStatement {
    Plan(PreparedSql),
    Direct(SqlStatement),
}
impl PreparedStatement {
    pub fn bytes(&self) -> u64 {
        match self {
            Self::Plan(p) => p.bytes,
            Self::Direct(_) => 0,
        }
    }
}
pub struct AdmissionPlan {
    pub prepared: PreparedStatement,
    pub(crate) sources: std::collections::HashMap<String, Arc<dyn goose_io::TableSource>>,
    pub(crate) memory_epoch: u64,
    pub(crate) adhoc_epoch: u64,
    pub(crate) cache_probe: Option<crate::result_cache::CacheProbe>,
}
impl AdmissionPlan {
    pub(super) fn valid_for(&self, state: &CatalogState) -> bool {
        if self.memory_epoch != state.memory_epoch || self.adhoc_epoch != state.adhoc_epoch {
            return false;
        }
        let effective = state.session.effective_catalog();
        self.sources.len() == effective.len()
            && self.sources.iter().all(|(name, source)| {
                effective
                    .get(name)
                    .is_some_and(|current| Arc::ptr_eq(current, source))
            })
    }
}

impl ControlPlane {
    pub(super) fn query_source_names(&self, sql: &str) -> Vec<String> {
        let state = self.catalog.read_state();
        if !self.principal.scopes.contains("query:read")
            || (state.registrations.is_empty() && state.session.workspace_digest().is_none())
        {
            return Vec::new();
        }
        let raw = match sql_to_plan(sql, &self.schema_provider(&state, PivotDiscovery::Reject)) {
            Ok(
                SqlStatement::Query(plan)
                | SqlStatement::Sink { input: plan, .. }
                | SqlStatement::Delete { plan, .. }
                | SqlStatement::Update { plan, .. }
                | SqlStatement::Merge { plan, .. },
            ) => plan.referenced_tables(),
            Ok(SqlStatement::CloneTable { source, .. }) => state.session.relation_sources(&source),
            Ok(_) => Vec::new(),
            Err(_) => goose_sql::statement_sources(sql)
                .map(|parsed| {
                    parsed
                        .sources
                        .into_iter()
                        .filter_map(|src| match src {
                            goose_sql::StatementSource::Table(parts) => Some(parts.join(".")),
                            _ => None,
                        })
                        .flat_map(|name| state.session.relation_sources(&name))
                        .collect()
                })
                .unwrap_or_default(),
        };
        let mut names = Vec::with_capacity(raw.len());
        for name in raw {
            if let Some((kind, query)) = name
                .strip_prefix("goose_scan://")
                .and_then(|s| s.split_once('?'))
                && matches!(
                    kind,
                    "iceberg_snapshot" | "iceberg_metadata" | "iceberg_diff"
                )
            {
                for (key, value) in query.split('&').filter_map(|p| p.split_once('=')) {
                    if goose_io::percent::decode_lossy(key) == "uri" {
                        let uri = goose_io::percent::decode_lossy(value);
                        if !uri.is_empty() && !uri.starts_with("goose_scan://") {
                            names.push(uri);
                        }
                    }
                }
            }
            names.push(name);
        }
        names
    }

    fn schema_provider<'a>(
        &'a self,
        state: &'a CatalogState,
        pivot_discovery: PivotDiscovery<'a>,
    ) -> ControlSchemaProvider<'a> {
        ControlSchemaProvider {
            control: self,
            session: &state.session,
            state,
            warehouse_dir: self.warehouse_dir.as_deref(),
            warehouse_location: self.warehouse_location.as_deref(),
            pivot_discovery,
            query_read: self.principal.scopes.contains("query:read"),
            create_namespaces: false,
        }
    }

    pub(super) fn prepare_discovered_sql(
        &self,
        sql: &str,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> exn::Result<(Arc<CatalogState>, PreparedStatement), ControlError> {
        let snapshot = {
            let _gate = self.catalog_update.read();
            self.sync_adhoc_epoch()?;
            Arc::new(self.snapshot_for_binding(cancel))
        };
        let mut prepared = self.prepare_sql(sql, &snapshot, PlanCapture::Trees)?;
        if let PreparedStatement::Plan(plan) = &mut prepared {
            plan.discovery_snapshot = Some(snapshot.clone());
        }
        Ok((snapshot, prepared))
    }

    pub(super) fn snapshot_for_binding(
        &self,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> CatalogState {
        let state = self.catalog.read_state();
        CatalogState {
            session: state.session.fork_for_discovery(cancel),
            registrations: state.registrations.clone(),
            adhoc_epoch: self
                .adhoc_write_epoch
                .load(std::sync::atomic::Ordering::Acquire),
            memory_epoch: state.memory_epoch,
        }
    }

    pub(super) fn check_discovery_snapshot(
        &self,
        snapshot: &CatalogState,
        plan: &LogicalPlan,
    ) -> exn::Result<(), ControlError> {
        let state = self.catalog.read_state();
        // A durable publication can replace the files behind an otherwise
        // identical descriptor. Registered memory sources have Arc identity.
        let changed = self
            .adhoc_write_epoch
            .load(std::sync::atomic::Ordering::Acquire)
            != snapshot.adhoc_epoch
            || plan.referenced_tables().iter().any(|name| {
                match (
                    snapshot.session.catalog().get(name),
                    state.session.catalog().get(name),
                ) {
                    (Some(old), Some(current)) => !Arc::ptr_eq(old, current),
                    (None, None) => false,
                    _ => true,
                }
            });
        if changed {
            exn::bail!(ControlError::cas_conflict(
                "Catalog changed during PIVOT discovery"
            ));
        }
        Ok(())
    }

    pub(super) fn inspection_snapshot(&self) -> exn::Result<(Self, CatalogState), ControlError> {
        let _gate = self.catalog_update.read();
        let control = self.catalog_context();
        control.sync_adhoc_epoch()?;
        let state = control.snapshot_for_binding(None);
        Ok((control, state))
    }

    pub(super) fn check_location(
        &self,
        session: &SessionContext,
        location: &str,
        access: TableAccess,
    ) -> exn::Result<(), ControlError> {
        self.check_resource(session, location, None, location, access)
    }

    pub(super) fn check_output(
        &self,
        session: &SessionContext,
        name: Option<&str>,
        location: &str,
    ) -> exn::Result<(), ControlError> {
        self.check_output_access(session, name, location, TableAccess::Write)
    }

    pub(super) fn check_maintain_output(
        &self,
        session: &SessionContext,
        name: Option<&str>,
        location: &str,
    ) -> exn::Result<(), ControlError> {
        self.check_output_access(session, name, location, TableAccess::Maintain)
    }

    fn check_output_access(
        &self,
        session: &SessionContext,
        name: Option<&str>,
        location: &str,
        access: TableAccess,
    ) -> exn::Result<(), ControlError> {
        let mount = name
            .and_then(|n| session.runtime_mount_for_table(n))
            .map(|(mount, _, _)| mount);
        // A catalog that has yet to assign the location stands for it. The assigned one is
        // checked before the first write.
        let location = match mount {
            Some(mount) if location.is_empty() => &mount.source,
            _ => location,
        };
        self.check_resource(
            session,
            name.unwrap_or(location),
            mount.map(|mount| mount.alias.as_str()),
            location,
            access,
        )
    }

    pub(super) fn check_resource(
        &self,
        session: &SessionContext,
        name: &str,
        alias: Option<&str>,
        location: &str,
        access: TableAccess,
    ) -> exn::Result<(), ControlError> {
        let location = location.trim();
        self.authorize_table(access, name, alias, Some(location))?;
        let opts = &self.jobs.options;
        let shuffle = self.cluster.shuffle_uri();
        for root in [
            shuffle.as_deref(),
            opts.state_uri.as_deref(),
            self.remote_spill_uri.as_deref(),
            opts.scratch_dir.as_deref().and_then(Path::to_str),
            opts.history_dir.as_deref().and_then(Path::to_str),
            opts.notebooks_dir.as_deref().and_then(Path::to_str),
            self.spill_dir.as_deref().and_then(Path::to_str),
        ]
        .into_iter()
        .flatten()
        {
            if authz::matches_location(root, location) {
                exn::bail!(ControlError::access_denied(
                    "Access to coordinator internal storage is denied"
                ));
            }
        }
        let host = self.operator_runtime();
        let local = session.runtime_context();
        // Unlike the denial checks, glob overlap alone never grants access.
        if alias.is_none()
            && goose_io::is_remote_uri(location)
            && self.has_table_policy()
            && !host
                .mounts()
                .iter()
                .chain(local.mounts().iter())
                .any(|mount| {
                    goose_dataframe::context::location_within_directory(&mount.source, location)
                })
        {
            exn::bail!(ControlError::access_denied(
                "Remote URI outside configured mounts"
            ));
        }
        if matches!(access, TableAccess::Write | TableAccess::Maintain) {
            for mount in host.mounts().iter().chain(local.mounts().iter()) {
                if mount.read_only && authz::matches_location(&mount.source, location) {
                    let verb = if access == TableAccess::Maintain {
                        "optimize"
                    } else {
                        "write into"
                    };
                    exn::bail!(ControlError::access_denied(format!(
                        "Cannot {verb} read-only mount '{}'",
                        mount.alias
                    )));
                }
            }
        }
        Ok(())
    }

    pub(super) fn check_table_location(
        &self,
        state: &CatalogState,
        name: &str,
        access: TableAccess,
    ) -> exn::Result<(), ControlError> {
        let session = &state.session;
        if let Some((kind, query)) = name
            .strip_prefix("goose_scan://")
            .and_then(|s| s.split_once('?'))
        {
            for (key, value) in query.split('&').filter_map(|p| p.split_once('=')) {
                if goose_io::percent::decode_lossy(key) == "uri" {
                    let uri = goose_io::percent::decode_lossy(value);
                    if matches!(kind, "iceberg_snapshot" | "iceberg_metadata")
                        && !uri.starts_with("goose_scan://")
                    {
                        self.check_table_location(state, &uri, access)?;
                    } else {
                        self.check_resource(session, name, None, &uri, access)?;
                    }
                }
            }
            return Ok(());
        }
        let mount = session
            .runtime_mount_for_table(name)
            .map(|(mount, _, _)| mount);
        let alias = mount.map(|mount| mount.alias.as_str());
        if let Some(locations) = session.external_locations(name) {
            for uri in locations {
                self.check_resource(session, name, None, uri, access)?;
            }
            return Ok(());
        }
        let canonical = session.canonical_registered_name(name).unwrap_or(name);
        if let Some(record) = state.registrations.get(canonical) {
            if canonical != name {
                self.check_resource(session, name, alias, &record.location, access)?;
            }
            return self.check_resource(session, canonical, alias, &record.location, access);
        }
        if let Some(path) = session.registered_table_location(canonical) {
            if canonical != name {
                self.check_resource(session, name, alias, path, access)?;
            }
            return self.check_resource(session, canonical, alias, path, access);
        }
        if let Some(mount) = mount {
            self.check_resource(session, name, alias, &mount.source, access)?;
            if let Some(path) = session.default_table_location(name) {
                self.check_resource(session, name, alias, &path, access)?;
            }
            return Ok(());
        }
        self.check_location(session, name, access)
    }

    /// Schema DDL needs write access to the schema by its qualified name.
    fn authorize_schema(
        &self,
        state: &CatalogState,
        name: &[String],
    ) -> exn::Result<(), ControlError> {
        let runtime = state.session.runtime_context();
        let (alias, schema) = match name {
            [alias, schema] => (Some(alias.as_str()), schema),
            [schema] => (runtime.database(), schema),
            // Execution rejects any other form.
            _ => return Ok(()),
        };
        let Some(mount) = alias.and_then(|alias| runtime.mounts().resolve(alias)) else {
            return Ok(());
        };
        self.check_resource(
            &state.session,
            &format!("{}.{schema}", mount.alias),
            Some(&mount.alias),
            &mount.source,
            TableAccess::Write,
        )
    }

    pub(super) fn authorize_statement(
        &self,
        state: &CatalogState,
        stmt: &SqlStatement,
    ) -> exn::Result<(), ControlError> {
        match stmt {
            SqlStatement::Query(plan)
            | SqlStatement::Sink { input: plan, .. }
            | SqlStatement::Explain { plan, .. } => {
                if let SqlStatement::Sink { spec, .. }
                | SqlStatement::Explain {
                    sink: Some(spec), ..
                } = stmt
                {
                    self.check_output(
                        &state.session,
                        spec.table_name.as_deref(),
                        &spec.target_path,
                    )?;
                }
                for name in plan.referenced_tables() {
                    self.check_table_location(state, &name, TableAccess::Select)?;
                }
            }
            SqlStatement::DescribeTable { table_name } => {
                self.check_table_location(state, table_name, TableAccess::Select)?
            }
            SqlStatement::CreateView { name, input, .. } => {
                self.check_table_location(state, name, TableAccess::Write)?;
                for source in input.referenced_tables() {
                    self.check_table_location(state, &source, TableAccess::Select)?;
                }
            }
            SqlStatement::DropView { name, .. }
            | SqlStatement::DropTable { name, .. }
            | SqlStatement::CreateTable { name, .. }
            | SqlStatement::AlterTable { name, .. } => {
                self.check_table_location(state, name, TableAccess::Write)?
            }
            SqlStatement::CloneTable { name, source, .. } => {
                self.check_table_location(state, name, TableAccess::Write)?;
                self.check_table_location(state, source, TableAccess::Select)?;
            }
            SqlStatement::Delete { table, plan, .. }
            | SqlStatement::Update { table, plan, .. }
            | SqlStatement::Merge { table, plan, .. } => {
                self.check_table_location(state, table, TableAccess::Write)?;
                for source in plan.referenced_tables() {
                    self.check_table_location(state, &source, TableAccess::Select)?;
                }
            }
            SqlStatement::RenameTable { name, new_name } => {
                self.check_table_location(state, name, TableAccess::Write)?;
                let renamed = state.session.renamed_table(name, new_name);
                self.check_table_location(state, &renamed, TableAccess::Write)?;
            }
            SqlStatement::CreateSchema { name, .. } | SqlStatement::DropSchema { name, .. } => {
                self.authorize_schema(state, name)?;
                if let SqlStatement::DropSchema { cascade: true, .. } = stmt {
                    let objects = state
                        .session
                        .schema_objects(name)
                        .map_err(ControlError::from_dataframe)?;
                    for object in objects {
                        self.check_table_location(state, &object, TableAccess::Write)?;
                    }
                }
            }
            SqlStatement::ShowViews | SqlStatement::ShowTables => {
                let runtime = state.session.runtime_context();
                if let Some(mount) = runtime
                    .database()
                    .and_then(|db| runtime.mounts().resolve(db))
                {
                    self.check_resource(
                        &state.session,
                        &mount.alias,
                        Some(&mount.alias),
                        &mount.source,
                        TableAccess::Show,
                    )?;
                }
            }
            SqlStatement::Context(command) => {
                use goose_sql::ContextStatement;
                let runtime = state.session.runtime_context();
                let alias = match command.as_ref() {
                    ContextStatement::RegisterTable { name, .. } => {
                        self.check_table_location(state, &name.join("."), TableAccess::Write)?;
                        None
                    }
                    ContextStatement::Optimize {
                        target: Some(goose_sql::ContextTarget::Location(path)),
                        ..
                    } => {
                        self.check_location(&state.session, path, TableAccess::Maintain)?;
                        None
                    }
                    ContextStatement::Optimize {
                        target: Some(goose_sql::ContextTarget::Name(parts)),
                        ..
                    } => {
                        self.check_table_location(state, &parts.join("."), TableAccess::Maintain)?;
                        None
                    }
                    ContextStatement::Optimize { target: None, .. } => runtime.database(),
                    ContextStatement::ShowSchemas { database } => {
                        database.as_deref().or(runtime.database())
                    }
                    ContextStatement::Use { database, .. }
                    | ContextStatement::ShowViewsFrom { database, .. }
                    | ContextStatement::ShowTablesFrom { database, .. } => Some(database.as_str()),
                    _ => None,
                };
                if let Some(mount) = alias.and_then(|a| runtime.mounts().resolve(a)) {
                    let access = if matches!(command.as_ref(), ContextStatement::Optimize { .. }) {
                        TableAccess::Maintain
                    } else {
                        TableAccess::Show
                    };
                    self.check_resource(
                        &state.session,
                        &mount.alias,
                        Some(&mount.alias),
                        &mount.source,
                        access,
                    )?;
                }
            }
            _ => {}
        }
        if !self.principal.scopes.contains("query:read")
            && match stmt {
                SqlStatement::Query(plan)
                | SqlStatement::Sink { input: plan, .. }
                | SqlStatement::Explain { plan, .. }
                | SqlStatement::Delete { plan, .. }
                | SqlStatement::Update { plan, .. }
                | SqlStatement::Merge { plan, .. } => !plan.referenced_tables().is_empty(),
                SqlStatement::CloneTable { .. } => true,
                _ => false,
            }
        {
            return Err(
                ControlError::access_denied("Reading a source table requires query:read").into(),
            );
        }
        Ok(())
    }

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
                    goose_sql::ContextStatement::SetSandbox(_)
                        | goose_sql::ContextStatement::SetRecursionDepth(_)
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

    pub(crate) fn check_job_statement(
        &self,
        sql: &str,
        read_only: bool,
    ) -> exn::Result<(), ControlError> {
        // Reject access violations and ambiguous serve outputs before allocating a job.
        let scopes = &self.principal.scopes;
        let options = &self.jobs.options;
        if read_only
            && scopes.contains("query:read")
            && !self.has_table_policy()
            && options.state_uri.is_none()
            && options.scratch_dir.is_none()
            && options.history_dir.is_none()
            && options.notebooks_dir.is_none()
            && self.spill_dir.is_none()
            && self.remote_spill_uri.is_none()
            && self.cluster.shuffle_uri().is_none()
        {
            return Ok(());
        }
        let state = self.catalog.read_state();
        let provider = self.schema_provider(&state, PivotDiscovery::Reject);
        match sql_to_plan(sql, &provider) {
            Ok(stmt) => {
                self.authorize_statement(&state, &stmt)?;
                self.validate_statement_output(&state.session, &stmt)
            }
            Err(err) if err.code == ErrorCode::AccessDenied => Err(ControlError::from_sql(err)),
            _ => Ok(()),
        }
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

    pub(super) fn prepare_sql(
        &self,
        sql: &str,
        state: &CatalogState,
        capture: PlanCapture,
    ) -> exn::Result<PreparedStatement, ControlError> {
        self.try_prepare_sql(sql, state, capture, true)?
            .ok_or_else(|| {
                ControlError::internal("PIVOT discovery was unexpectedly deferred").into()
            })
    }

    /// Returns None only when the binder actually needs data to resolve a PIVOT.
    /// Ordinary binding and explicit PIVOT value lists finish in one pass.
    pub(super) fn try_prepare_sql(
        &self,
        sql: &str,
        state: &CatalogState,
        capture: PlanCapture,
        discover: bool,
    ) -> exn::Result<Option<PreparedStatement>, ControlError> {
        let requested = std::cell::Cell::new(false);
        let session = &state.session;
        let mut provider = self.schema_provider(
            state,
            if discover {
                PivotDiscovery::Execute
            } else {
                PivotDiscovery::Defer(&requested)
            },
        );
        provider.create_namespaces = capture == PlanCapture::Trees;
        let statement = sql_to_plan(sql, &provider);
        if requested.get() {
            return Ok(None);
        }
        let bound = session.runtime_statement(
            statement.map_err(|e| self.adapt_stateless_error(ControlError::from_statement(e)))?,
        );
        if !discover && matches!(bound, SqlStatement::DynamicPivot(_)) {
            return Ok(None);
        }
        self.authorize_statement(state, &bound)?;
        let bound = session
            .resolve_dynamic_pivot(bound)
            .map_err(ControlError::from_dataframe)?;
        self.validate_statement_output(&state.session, &bound)?;
        session
            .validate_statement_location(&bound)
            .map_err(ControlError::from_dataframe)?;
        let (logical, sink, explain) = match bound {
            SqlStatement::DynamicPivot(_) => unreachable!("dynamic pivot resolved during binding"),
            SqlStatement::Query(plan) => (plan, None, None),
            SqlStatement::Sink { input, spec } => (input, Some(spec), None),
            SqlStatement::Explain {
                plan,
                sink,
                options,
            } => (plan, sink, Some(options)),
            direct @ (SqlStatement::ShowViews
            | SqlStatement::CreateView { .. }
            | SqlStatement::DropView { .. }
            | SqlStatement::Context(_)
            | SqlStatement::LoadSample(_)
            | SqlStatement::ShowTables
            | SqlStatement::DescribeTable { .. }
            | SqlStatement::CreateTable { .. }
            | SqlStatement::CloneTable { .. }
            | SqlStatement::DropTable { .. }
            | SqlStatement::CreateSchema { .. }
            | SqlStatement::DropSchema { .. }
            | SqlStatement::AlterTable { .. }
            | SqlStatement::RenameTable { .. }
            | SqlStatement::Delete { .. }
            | SqlStatement::Update { .. }
            | SqlStatement::Merge { .. }
            | SqlStatement::NoOp { .. }) => return Ok(Some(PreparedStatement::Direct(direct))),
        };
        self.prepare_logical_plan(logical, sink, explain, capture, session)
            .map(|plan| Some(PreparedStatement::Plan(plan)))
    }

    pub(super) fn prepare_sample_load(
        &self,
        state: &CatalogState,
        spec: &goose_sql::SampleLoadSpec,
        create_namespaces: bool,
    ) -> exn::Result<Vec<goose_dataframe::internal::SampleLoadTable>, ControlError> {
        let mut provider = self.schema_provider(state, PivotDiscovery::Reject);
        provider.create_namespaces = create_namespaces;
        let tables = state
            .session
            .plan_sample_load(spec, &provider)
            .map_err(ControlError::from_dataframe)?;
        for table in tables.iter().filter(|table| !table.skipped) {
            if table.sink.format != SinkFormat::Memory {
                self.check_output(
                    &state.session,
                    table.sink.table_name.as_deref(),
                    &table.sink.target_path,
                )?;
                self.validate_durable_output(&table.sink.target_path)?;
            }
        }
        if self.mode == "serve"
            && tables
                .iter()
                .any(|t| !t.skipped && t.sink.format == goose_ir::SinkFormat::Memory)
        {
            exn::bail!(crate::execution::stateless_temp_error());
        }
        Ok(tables)
    }

    pub(super) fn prepare_logical_plan(
        &self,
        logical: LogicalPlan,
        mut sink: Option<Box<goose_ir::SinkSpec>>,
        explain: Option<ExplainOptions>,
        capture: PlanCapture,
        session: &SessionContext,
    ) -> exn::Result<PreparedSql, ControlError> {
        if let Some(spec) = sink.as_deref_mut()
            && spec.format != goose_ir::SinkFormat::Memory
            && spec.format.custom_driver().is_none()
            && crate::catalog::is_relative_local_sink(&spec.target_path)
        {
            let resolved =
                goose_io::absolute_local_path(&spec.target_path).map_err(ControlError::from_io)?;
            spec.target_path = resolved
                .to_str()
                .ok_or_else(|| ControlError::invalid_sql("Sink path must be UTF-8"))?
                .to_owned();
            session
                .location_policy()
                .check_write_path(&spec.target_path)
                .map_err(ControlError::from_io)?;
        }
        // The optimizer takes ownership of the bound plan. Capture its original tree
        // only for callers that return it, before the first rewrite.
        let referenced_tables = Some(logical.referenced_tables());
        let logical_tree = (capture != PlanCapture::None).then(|| {
            let tree = logical.explain_tree();
            Box::new(match sink.as_ref() {
                Some(spec) => spec.explain_node(tree),
                None => tree,
            })
        });
        let need_rbo_trace = capture == PlanCapture::Trace
            || (capture != PlanCapture::None && explain.is_some_and(|options| options.verbose));
        session
            .prepare_statistics(&logical)
            .map_err(ControlError::from_dataframe)?;
        let optimized = session
            .optimizer()
            .optimize_pre_routing(logical, Some(session), need_rbo_trace)
            .map_err(ControlError::from)?;
        let effective_cat = session.effective_catalog();
        let bytes = crate::cluster::estimate_logical_scan_bytes_with_stats(
            &optimized.plan,
            &effective_cat,
            Some(session),
        );
        Ok(PreparedSql {
            referenced_tables,
            admission_trace: need_rbo_trace.then(goose_optimizer::JoinTrace::default),
            discovery_snapshot: None,
            explain,
            logical_tree,
            optimized,
            sink,
            bytes,
        })
    }
    pub(super) fn admission_plan(
        &self,
        sql: &str,
        cfg: &PoolConfig,
        cap: Option<u64>,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> exn::Result<(AdmissionPlan, crate::routing::WorkerDemand), ControlError> {
        let gate = self.catalog_update.read();
        self.sync_adhoc_epoch()?;
        let live = self.catalog.read_state();
        if let Some(prepared) = self.try_prepare_sql(sql, &live, PlanCapture::Trees, false)? {
            return self.route_admission(sql, &live, prepared, cfg, cap);
        }
        drop(live);
        drop(gate);
        let (snapshot, prepared) = self.prepare_discovered_sql(sql, cancel)?;
        self.route_admission(sql, &snapshot, prepared, cfg, cap)
    }

    fn route_admission(
        &self,
        sql: &str,
        state: &CatalogState,
        mut prepared: PreparedStatement,
        cfg: &PoolConfig,
        cap: Option<u64>,
    ) -> exn::Result<(AdmissionPlan, crate::routing::WorkerDemand), ControlError> {
        let bytes = prepared.bytes();
        if let Some(cap) = cap.filter(|&cap| bytes > cap) {
            exn::bail!(ControlError::new(
                ErrorCode::QuotaExceeded,
                format!("Estimated scan of {bytes} bytes exceeds max_scan_bytes {cap}"),
            ));
        }
        let sources = state.session.effective_catalog();
        let cache_probe = if self.result_cache.is_active()
            && let PreparedStatement::Plan(p) = &prepared
            && p.sink.is_none()
            && p.explain.is_none()
            && p.discovery_snapshot.is_none()
        {
            let out_schema = p.optimized.plan.schema();
            self.extract_result_cache_probe(sql, &p.optimized.plan, &out_schema, state, &sources)
        } else {
            None
        };
        let need = match &mut prepared {
            PreparedStatement::Plan(p) if !p.explain.is_some_and(|options| !options.analyze) => {
                let trace = p.admission_trace.take().map(std::cell::RefCell::new);
                let demand = self.worker_demand(
                    &p.optimized.plan,
                    p.sink.as_deref(),
                    bytes,
                    cfg,
                    state,
                    &state.session,
                    trace.as_ref(),
                );
                p.admission_trace = trace.map(std::cell::RefCell::into_inner);
                demand
            }
            _ => Default::default(),
        };
        Ok((
            AdmissionPlan {
                prepared,
                sources,
                memory_epoch: state.memory_epoch,
                adhoc_epoch: state.adhoc_epoch,
                cache_probe,
            },
            need,
        ))
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl ControlPlane {
    pub fn prepare_sql_for_test(
        &self,
        sql: &str,
        capture: PlanCapture,
    ) -> exn::Result<PreparedStatement, ControlError> {
        let state = self.catalog.read_state();
        self.prepare_sql(sql, &state, capture)
    }

    pub fn try_prepare_sql_for_test(
        &self,
        sql: &str,
        capture: PlanCapture,
        discover: bool,
    ) -> exn::Result<Option<PreparedStatement>, ControlError> {
        let state = self.catalog.read_state();
        self.try_prepare_sql(sql, &state, capture, discover)
    }

    pub fn admission_plan_for_test(
        &self,
        sql: &str,
        cfg: &PoolConfig,
        cap: Option<u64>,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> exn::Result<(AdmissionPlan, crate::routing::WorkerDemand), ControlError> {
        self.admission_plan(sql, cfg, cap, cancel)
    }
}
