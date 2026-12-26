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

mod ddl;
mod dml;
pub use dml::DmlExecutionRequest;
pub use dml::DmlKind;
pub use dml::DmlOutcome;
pub mod filter_sample;
mod information_schema;
mod metadata;
pub mod optimize;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use metadata::describe_fields_batch_for_test;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use scan_uri::scan_uri_key_for_test;
mod registration;
mod runtime;
mod sample_load;
mod sandbox;
mod scan_uri;
mod temporary;

use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_exec::Coordinator;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionProfile;
use goose_io::SinkCommitSummary;
use goose_io::TableSource;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::StatisticsProvider;
use goose_ir::TableStatistics;
use goose_ir::display::ExplainFormat;
use goose_ir::display::ExplainNode;
use goose_optimizer::Optimizer;
use goose_sql::SchemaProvider;
use goose_sql::SinkResolution;
use goose_sql::SinkTableTarget;
use goose_sql::SqlBinder;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use information_schema::InformationView;
pub use information_schema::is_information_schema_table;
pub use metadata::format_ir_data_type;
pub use optimize::MaintenanceCounts;
pub use optimize::OptimizeLocation;
pub use optimize::OptimizeOptions;
pub use optimize::optimize_output;
#[doc(hidden)]
pub use registration::StorageRevisions;
pub use runtime::MountedTable;
pub use runtime::RemoteView;
pub use runtime::RuntimeContext;
pub(crate) use runtime::finish_created_table;
pub use runtime::location_within_directory;
pub use runtime::settle_created_table;
pub use runtime::workspace_limits;
pub use sample_load::SampleLoadTable;
pub use sample_load::sample_load_output;
pub use sandbox::SandboxEffective;
pub use sandbox::SessionSandbox;

use self::ddl::build_ddl_status_batch;
pub(crate) use self::ddl::single_utf8_batch;
use crate::error::DataFrameError;
use crate::stream::PlannedQuery;
use crate::stream::RecordBatchStream;

// Bound column IDs belong to one plan. Scan positions, names, types and nullability
// must match across plans, including columns that the optimizer may prune later.
fn same_columns(left: &Schema, right: &Schema) -> bool {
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

/// A prepared plan, its optional sink target, its workspace bindings and its remaining scan
/// allowance. Clones share the same statement. Separately bound statements are independent.
#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct StatementPlan<P> {
    pub(crate) plan: P,
    pub(crate) sink: Option<SinkSpec>,
    pub(crate) state: Option<Arc<StatementState>>,
}

impl<P> StatementPlan<P> {
    /// Start a new statement from independently constructed IR.
    pub fn standalone(plan: P) -> Self {
        Self {
            plan,
            sink: None,
            state: None,
        }
    }

    /// Start a new sink statement from independently constructed IR.
    pub fn standalone_sink(plan: P, sink: SinkSpec) -> Self {
        Self {
            plan,
            sink: Some(sink),
            state: None,
        }
    }

    /// Transform a prepared plan without starting a new statement.
    pub fn map_plan<Q>(self, transform: impl FnOnce(P) -> Q) -> StatementPlan<Q> {
        StatementPlan {
            plan: transform(self.plan),
            sink: self.sink,
            state: self.state,
        }
    }

    /// Preserve bindings and scan charges across a fallible optimizer or planner.
    pub fn try_map_plan<Q, E>(
        self,
        transform: impl FnOnce(P) -> Result<Q, E>,
    ) -> Result<StatementPlan<Q>, E> {
        Ok(StatementPlan {
            plan: transform(self.plan)?,
            sink: self.sink,
            state: self.state,
        })
    }
}

impl StatementPlan<LogicalPlan> {
    /// Output schema produced when executing this statement (the sink summary schema for sink
    /// statements, otherwise the logical query output schema).
    pub fn schema(&self) -> Schema {
        if self.sink.is_some() {
            SinkSpec::output_schema()
        } else {
            self.plan.schema()
        }
    }
}

impl<P> std::ops::Deref for StatementPlan<P> {
    type Target = P;

    fn deref(&self) -> &P {
        &self.plan
    }
}

impl<'a, P> From<&'a StatementPlan<P>> for StatementPlan<&'a P> {
    fn from(value: &'a StatementPlan<P>) -> Self {
        Self {
            plan: &value.plan,
            sink: value.sink.clone(),
            state: value.state.clone(),
        }
    }
}

struct PhysicalResources {
    catalog: HashMap<String, Arc<dyn TableSource>>,
    runtime: Arc<dyn goose_vector::SinkRuntime>,
}

#[derive(Debug, Clone)]
#[expect(
    clippy::large_enum_variant,
    reason = "The public query result exposes the profile by value and avoids a separate allocation"
)]
pub enum SqlOutput {
    Rows {
        batches: Vec<RowVector>,
        schema: Schema,
        profile: ExecutionProfile,
    },
    Explain(String),
}

impl SqlOutput {
    pub fn sink_summary(&self) -> Option<&SinkCommitSummary> {
        match self {
            SqlOutput::Rows { profile, .. } => profile
                .sink_summary
                .as_ref()
                .and_then(SinkCommitSummary::from_commit_info_ref),
            SqlOutput::Explain(_) => None,
        }
    }
}

#[derive(Debug, Clone)]
enum TableStorageOwnership {
    Directory { location: String },
    Files { paths: Vec<String> },
    Memory,
    PinnedOrExternal { reason: &'static str },
}

type CatalogFilter = dyn Fn(&str, Option<&str>, Option<&str>, bool) -> bool + Send + Sync;

pub struct SessionContext {
    write_origin: goose_ir::WriteOriginWire,
    catalog_filter: Option<Arc<CatalogFilter>>,
    catalog_suggestions: bool,
    caller: Option<goose_io::auth::CallerIdentity>,
    tenant: goose_ir::TenantTag,
    global: Arc<goose_ir::GlobalContext>,
    pub(crate) config: ExecutionConfig,
    base_stage_mode: goose_ir::StageExecutionMode,
    pub(crate) query_pool: Option<Arc<goose_exec::MemoryPool>>,
    pub(crate) cancel_flag: Option<Arc<std::sync::atomic::AtomicBool>>,
    catalog: HashMap<String, Arc<dyn TableSource>>,
    inherited_tables: HashMap<String, Arc<dyn TableSource>>,
    catalog_revision: u64,
    inherited_revision: Option<u64>,
    // The baseline indexes the latest commit per location. Sessions need only
    // a cursor and the destinations committed during the current statement.
    storage_revisions: registration::StorageRevisions,
    // Prepared writes run through &self. Until the next mutable catalog update,
    // None hides a stale reader and Some supplies the new reader and sink together.
    pending_tables: parking_lot::RwLock<HashMap<String, Option<registration::CommittedTable>>>,
    storage_revision: u64,
    committed_locations: Option<parking_lot::Mutex<Vec<String>>>,
    pub(crate) format_registry: Arc<goose_io::FormatRegistry>,
    adhoc_sources: parking_lot::RwLock<HashMap<String, Arc<dyn TableSource>>>,
    // Statement in which each cached mounted catalog table last matched its catalog pointer.
    adhoc_checked: parking_lot::Mutex<HashMap<String, u64>>,
    statement_epoch: std::sync::atomic::AtomicU64,
    default_storage_credentials: goose_io::credentials::StorageCredentials,
    location_policy: goose_io::LocationPolicy,
    max_recursion_ceiling: Option<u64>,
    sink_targets: HashMap<String, SinkTableTarget>,
    // SQL readers follow commits. Independent API snapshots have no entry.
    sink_origins: HashMap<String, registration::SinkOrigin>,
    table_storage: HashMap<String, TableStorageOwnership>,
    stdin_buffer: Option<Arc<goose_io::StdinBuffer>>,
    read_only: bool,
    sandbox: SessionSandbox,
    runtime: Arc<RuntimeContext>,
    restricted_runtime: bool,
    workspace_baseline: Option<Arc<RuntimeContext>>,
    spill_dir: Option<PathBuf>,
    remote_spill_uri: Option<String>,
    optimizer: Optimizer,
    filter_samples: Arc<filter_sample::FilterSampleCache>,
}

impl Default for SessionContext {
    fn default() -> Self {
        Self::new()
    }
}

impl SessionContext {
    // The same file may belong to several mounts. A physical name is an
    // alias only when its qualification matches the path below one of them.
    fn directory_goose_aliases(&self, location: &str) -> Vec<String> {
        let mut aliases = Vec::new();
        for mount in self
            .runtime
            .mounts()
            .iter()
            .filter(|m| m.kind == goose_io::mounts::MountKind::Directory)
        {
            let Some(relative) = runtime::relative_location(&mount.source, location) else {
                continue;
            };
            let Some(stem) = relative.strip_suffix(".goose") else {
                continue;
            };
            let mut parts = stem.split('/');
            let Some(leaf) = parts.next_back().filter(|leaf| !leaf.is_empty()) else {
                continue;
            };
            if parts.any(|s| s.is_empty() || s.contains('.')) {
                continue;
            }
            aliases.push(leaf.to_owned());
            let qualified = stem.replace('/', ".");
            aliases.push(format!("{}.{qualified}", mount.alias));
            if qualified != leaf {
                aliases.push(qualified);
            }
        }
        aliases
    }

    fn matches_directory_goose_table(&self, location: &str, name: &str, physical: &str) -> bool {
        let aliases = self.directory_goose_aliases(location);
        [name, physical]
            .iter()
            .all(|n| aliases.iter().any(|alias| alias == n))
    }

    /// Supply the writer with the names proven by the executing workspace.
    /// Only the catalog being committed can select an anonymous COPY target.
    pub fn configure_sink_runtime(
        &self,
        runtime: goose_io::IoStorageProvider,
        spec: &SinkSpec,
    ) -> goose_io::IoStorageProvider {
        if spec.format == SinkFormat::Goose
            && spec.table_name.is_none()
            && spec.options.goose_table.is_none()
        {
            runtime.with_goose_aliases(self.directory_goose_aliases(&spec.target_path))
        } else {
            runtime
        }
    }

    fn resolve_sink_target(&self, name: &str) -> exn::Result<SinkResolution, goose_io::IoError> {
        use goose_io::mounts::MountKind;

        let mounted = self.runtime_mount_for_table(name);
        if is_information_schema_table(name) || self.view_schema(name).is_some() {
            return Ok(SinkResolution::ExistingNonWritable);
        }
        if self.registered_source(name).is_some() {
            let target = self.registered_target(name).filter(|_| {
                !mounted
                    .as_ref()
                    .is_some_and(|(mount, _, _)| mount.read_only)
            });
            return Ok(SinkResolution::existing(target));
        }
        let Some((mount, namespace, table)) = mounted else {
            return Ok(SinkResolution::Absent);
        };
        match mount.kind {
            MountKind::Iceberg | MountKind::IcebergRest if !mount.read_only => {
                let Some(table) = self.catalog_table(mount, namespace, table)? else {
                    return Ok(SinkResolution::Absent);
                };
                let source = goose_io::IcebergTableSource::open_location(
                    name,
                    &table.metadata_location,
                    None,
                    table.credentials,
                )?;
                let mut options = source.write_options()?;
                options.iceberg_catalog = Some(Box::new(table.binding));
                Ok(SinkResolution::ExistingWritable(Box::new(
                    SinkTableTarget {
                        path: source.table_location().to_owned(),
                        format: SinkFormat::Iceberg,
                        partition_by: source.partition_columns(),
                        options,
                    },
                )))
            }
            MountKind::Directory if !mount.read_only => {
                let Some(resolved) =
                    self.inspect_mount_table(&mount.alias, namespace, table, name)?
                else {
                    // A hidden namespace is occupied even though it has no readable table.
                    if let Some(path) = self.default_table_location(name)
                        && (self.is_active_namespace_root(mount, &path)?
                            || (!goose_io::is_remote_uri(&path)
                                && goose_io::local_path_from_location(&path)?.is_dir()))
                    {
                        return Ok(SinkResolution::ExistingNonWritable);
                    }
                    return Ok(SinkResolution::Absent);
                };
                if !runtime::location_within_directory(&mount.source, &resolved.location) {
                    return Ok(SinkResolution::ExistingNonWritable);
                }
                if let Some(parquet) = resolved
                    .source
                    .as_any()
                    .downcast_ref::<goose_io::ParquetTableSource>()
                    && goose_io::is_dedicated_dir_location(&resolved.location, parquet.keys())
                    && !goose_io::is_parquet_dataset(&resolved.location, parquet.keys())?
                {
                    return Ok(SinkResolution::ExistingNonWritable);
                }
                let target = registration::directory_sink_target(&resolved)?;
                if let Some(physical) = target
                    .as_ref()
                    .and_then(|t| t.options.goose_table.as_deref())
                    && physical != name
                    && !self.matches_directory_goose_table(&resolved.location, name, physical)
                {
                    return Ok(SinkResolution::ExistingNonWritable);
                }
                Ok(SinkResolution::existing(target))
            }
            _ => Ok(if self.mounted_table(name)?.is_some() {
                SinkResolution::ExistingNonWritable
            } else {
                SinkResolution::Absent
            }),
        }
    }
}

fn io_to_sql(err: exn::Exn<goose_io::IoError>) -> exn::Exn<goose_sql::SqlError> {
    let sql = goose_sql::SqlError::new(err.code, err.message.clone());
    err.raise(sql)
}

fn df_to_sql(err: exn::Exn<DataFrameError>) -> exn::Exn<goose_sql::SqlError> {
    let sql = goose_sql::SqlError::new(err.code, err.message.clone());
    err.raise(sql)
}

impl SchemaProvider for SessionContext {
    fn allow_temp_view_local_sources(&self) -> bool {
        self.temp_view_allows_local_sources()
    }

    fn candidate_table_names(&self, parts: &[String]) -> Vec<String> {
        use goose_io::mounts::MountKind;
        if !self.catalog_suggestions {
            return Vec::new();
        }
        let mut names: Vec<_> = self
            .catalog
            .keys()
            .chain(self.views().map(|(name, _)| name))
            .filter(|name| self.visible_table(name))
            .cloned()
            .collect();
        names.extend(
            [
                "information_schema.schemata",
                "information_schema.tables",
                "information_schema.columns",
            ]
            .map(str::to_owned),
        );
        let active = self.runtime.database();
        for mount in self.runtime.mounts().catalogs() {
            if !self.visible_mount(mount)
                || matches!(mount.kind, MountKind::IcebergRest | MountKind::Iceberg)
                || mount.is_delegated()
                || goose_io::is_remote_uri(&mount.source)
                || (mount.kind != MountKind::Sample
                    && self
                        .location_policy()
                        .check_read_path(&mount.source)
                        .is_err())
            {
                continue;
            }
            let namespace = match parts {
                [_, ns, _] => Some(ns.as_str()),
                [ns, _]
                    if active == Some(&mount.alias)
                        && self.runtime.mounts().resolve(ns).is_none() =>
                {
                    Some(ns.as_str())
                }
                [_] if active == Some(&mount.alias) => self.runtime.namespace(),
                _ => None,
            };
            let mut tables = self
                .list_mounted_tables(&mount.alias, namespace)
                .unwrap_or_default();
            if tables.is_empty() && namespace.is_some() {
                tables = self
                    .list_mounted_tables(&mount.alias, None)
                    .unwrap_or_default();
            }
            for (table, ns) in tables {
                if parts.len() == 2
                    && active == Some(&mount.alias)
                    && namespace == Some(ns.as_str())
                {
                    names.push(format!("{ns}.{table}"));
                }
                names.push(if ns == "default" && namespace != Some("default") {
                    format!("{}.{table}", mount.alias)
                } else {
                    format!("{}.{ns}.{table}", mount.alias)
                });
            }
        }
        names
    }

    fn sample_query(
        &self,
        dataset: &str,
        query_nr: i32,
    ) -> exn::Result<&'static str, goose_sql::SqlError> {
        goose_sample::lookup_sample_query(dataset, query_nr).map_err(io_to_sql)
    }

    fn sample_dataset_tables(
        &self,
        dataset: &str,
    ) -> exn::Result<Option<&'static [&'static str]>, goose_sql::SqlError> {
        goose_sample::sample_dataset_tables(dataset)
            .map(Some)
            .map_err(io_to_sql)
    }

    fn validate_table_write(
        &self,
        name: &str,
        temporary: bool,
    ) -> exn::Result<(), goose_sql::SqlError> {
        self.validate_workspace_write(name).map_err(df_to_sql)?;
        if is_information_schema_table(name) {
            exn::bail!(goose_sql::SqlError::invalid_sql(
                "The information_schema is read-only"
            ));
        }
        if (!temporary || name.contains('.'))
            && self
                .runtime_mount_for_table(name)
                .is_some_and(|(mount, _, _)| {
                    mount.kind == goose_io::mounts::MountKind::Sample && mount.sample().is_none()
                })
        {
            exn::bail!(goose_sql::SqlError::invalid_sql(
                "Cannot write to the read-only sample catalog"
            ));
        }
        Ok(())
    }

    fn bind_catalog_definition(
        &self,
        name: &str,
        sql: &str,
    ) -> exn::Result<Option<LogicalPlan>, goose_sql::SqlError> {
        self.catalog_definition(name, sql).map_err(df_to_sql)
    }
    fn has_custom_format(&self, name: &str) -> bool {
        self.format_driver(name).is_some()
    }

    fn table_schema(&self, name: &str) -> Option<Schema> {
        if is_information_schema_table(name) {
            return InformationView::named(name).map(|view| view.schema());
        }
        if let Some(schema) = self.view_schema(name) {
            return Some(schema.clone());
        }
        if let Some(ts) = self.registered_source(name) {
            return Some(ts.schema().clone());
        }
        self.resolve_adhoc_uri_source(name)
            .map(|ts| ts.schema().clone())
    }

    fn catalog_table_exists(&self, name: &str) -> exn::Result<bool, goose_sql::SqlError> {
        let _context = self.enter_context();
        if is_information_schema_table(name) {
            return Ok(InformationView::named(name).is_some());
        }
        Ok(self.view_schema(name).is_some()
            || self.registered_source(name).is_some()
            || self.mounted_table(name).map_err(io_to_sql)?.is_some())
    }

    fn table_schema_checked(&self, name: &str) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        self.checked_schema(name, |source| source.schema())
    }

    fn table_scan_schema_checked(
        &self,
        name: &str,
    ) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        self.checked_schema(name, |source| source.scan_schema())
    }

    fn resolve_table_function(
        &self,
        spec: &goose_sql::TableFunctionSpec,
    ) -> exn::Result<Option<goose_sql::ResolvedTableSource>, goose_sql::SqlError> {
        let key = scan_uri::encode_table_function_uri(spec).map_err(io_to_sql)?;
        let Some(source) = self
            .resolve_adhoc_uri_source_checked(&key)
            .map_err(io_to_sql)?
        else {
            return Ok(None);
        };
        Ok(Some(
            goose_sql::ResolvedTableSource::new(key, source.schema().clone())
                .with_scan_schema(source.scan_schema().clone()),
        ))
    }

    fn resolve_sample_fallback_table(
        &self,
        dataset: &str,
        table: &str,
    ) -> exn::Result<Option<goose_sql::ResolvedTableSource>, goose_sql::SqlError> {
        if !self
            .sample_dataset_tables(dataset)?
            .is_some_and(|tables| tables.contains(&table))
        {
            return Ok(None);
        }
        let name = format!("sample.{dataset}.{table}");
        let Some(schema) = self.table_schema_checked(&name)? else {
            return Ok(None);
        };
        let scan_schema = self
            .table_scan_schema_checked(&name)?
            .unwrap_or_else(|| schema.clone());
        Ok(Some(
            goose_sql::ResolvedTableSource::new(name, schema).with_scan_schema(scan_schema),
        ))
    }

    fn expand_views(
        &self,
        plan: &mut LogicalPlan,
        binder: &goose_sql::SqlBinder<'_>,
    ) -> exn::Result<(), goose_sql::SqlError> {
        self.expand_workspace_views(plan, binder)
            .map_err(df_to_sql)?;
        self.expand_dynamic_views(plan).map_err(df_to_sql)
    }

    fn discover_pivot_values(
        &self,
        plan: LogicalPlan,
    ) -> exn::Result<Vec<ScalarValue>, goose_sql::SqlError> {
        self.pivot_values(plan).map_err(df_to_sql)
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

    fn resolve_write_target(&self, name: &str) -> exn::Result<SinkResolution, goose_sql::SqlError> {
        self.resolve_sink_target(name).map_err(io_to_sql)
    }

    fn default_table_format(&self) -> Option<SinkFormat> {
        self.default_table_format_for("")
    }

    fn default_table_format_for(&self, name: &str) -> Option<SinkFormat> {
        let (mount, _, _) = self.runtime_mount_for_table(name)?;
        (!mount.read_only && mount.is_iceberg_catalog()).then_some(SinkFormat::Iceberg)
    }

    fn goose_table_for_overwrite(
        &self,
        name: &str,
        location: &str,
    ) -> exn::Result<Option<String>, goose_sql::SqlError> {
        self.validate_write_mount(Some(name)).map_err(df_to_sql)?;
        self.validate_write_location(location).map_err(df_to_sql)?;
        Ok(None)
    }

    fn iceberg_catalog_for_create(
        &self,
        name: &str,
        location: &str,
        format: &SinkFormat,
        replace: bool,
    ) -> exn::Result<Option<goose_ir::plan::IcebergCatalogWrite>, goose_sql::SqlError> {
        let Some((mount, namespace, table)) = self.runtime_mount_for_table(name) else {
            return Ok(None);
        };
        if !mount.is_iceberg_catalog() {
            return Ok(None);
        }
        if mount.read_only || *format != SinkFormat::Iceberg {
            exn::bail!(goose_sql::SqlError::invalid_sql(
                "A writable Iceberg mount and the Iceberg format are required"
            ));
        }
        if mount.kind == goose_io::mounts::MountKind::IcebergRest {
            return self
                .rest_table(mount, namespace, table)
                .and_then(|rest| rest.bind_create(location, replace))
                .map(Some)
                .map_err(io_to_sql);
        }
        let credentials = self
            .mount_credentials(mount, &mount.source)
            .map_err(io_to_sql)?;
        let id = runtime::directory_table_id(namespace, table);
        let catalog = goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
            &mount.source,
            credentials,
        )
        .map_err(io_to_sql)?;
        catalog
            .bind_write(&id.namespace, &id.name, location, replace)
            .map(Some)
            .map_err(io_to_sql)
    }

    fn default_table_location(&self, name: &str) -> Option<String> {
        use goose_io::mounts::MountKind;

        use self::runtime::safe_child;

        let (mount, namespace, table) = self.runtime_mount_for_table(name)?;
        if mount.read_only {
            return None;
        }
        match mount.kind {
            MountKind::Iceberg => {
                let id = runtime::directory_table_id(namespace, table);
                goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter::default_location(
                    &mount.source,
                    &id.namespace,
                    &id.name,
                )
                .ok()
            }
            MountKind::Directory => {
                let parent = self
                    .resolve_directory_namespace_root(mount, namespace)
                    .ok()?
                    .unwrap_or_else(|| mount.source.clone());
                safe_child(&parent, table).ok()
            }
            _ => None,
        }
    }

    fn new_table_location(
        &self,
        name: &str,
        has_query: bool,
        create_namespace: bool,
    ) -> exn::Result<Option<String>, goose_sql::SqlError> {
        use goose_io::mounts::MountKind;
        let Some((mount, namespace, table)) = self
            .runtime_mount_for_table(name)
            .filter(|(mount, _, _)| !mount.read_only)
        else {
            return Ok(self.default_table_location(name));
        };
        match mount.kind {
            // One request creates an empty table. Only a query writes files first.
            MountKind::IcebergRest if !has_query => Ok(Some(String::new())),
            MountKind::IcebergRest => self
                .rest_table(mount, namespace, table)
                .and_then(|rest| rest.assigned_location(create_namespace))
                .map(Some)
                .map_err(io_to_sql),
            MountKind::Iceberg => {
                let id = runtime::directory_table_id(namespace, table);
                self.mount_credentials(mount, &mount.source)
                    .and_then(|credentials| {
                        goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                            &mount.source,
                            credentials,
                        )
                    })
                    .and_then(|catalog| catalog.new_table_location(&id.namespace, &id.name))
                    .map(Some)
                    .map_err(io_to_sql)
            }
            _ => Ok(self.default_table_location(name)),
        }
    }

    fn read_only_catalog_for_table(&self, name: &str) -> Option<String> {
        let (mount, _, _) = self.runtime_mount_for_table(name)?;
        mount.read_only.then(|| mount.alias.clone())
    }
}

impl SessionContext {
    fn checked_schema(
        &self,
        name: &str,
        schema: impl Fn(&dyn TableSource) -> &Schema,
    ) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        if is_information_schema_table(name) {
            return Ok(InformationView::named(name).map(|view| view.schema()));
        }
        if let Some(schema) = self.workspace_view_schema(name) {
            return Ok(Some(schema.clone()));
        }
        if let Some(source) = self.registered_source(name) {
            self.check_registered_source_policy(name, source.as_ref())
                .map_err(io_to_sql)?;
            return Ok(Some(schema(source.as_ref()).clone()));
        }
        if let Some(view) = self.dynamic_view(name).map_err(df_to_sql)? {
            return Ok(Some(view.schema().with_qualifier(name)));
        }
        self.resolve_adhoc_uri_source_checked(name)
            .map(|source| source.map(|source| schema(source.as_ref()).clone()))
            .map_err(io_to_sql)
    }

    /// Statistics lookups may inspect sources already opened by binding.
    fn resident_source(&self, name: &str) -> Option<Arc<dyn TableSource>> {
        if is_information_schema_table(name) {
            return None;
        }
        self.registered_source(name)
            .or_else(|| self.adhoc_sources.read().get(name).cloned())
    }
}

impl StatisticsProvider for SessionContext {
    fn integer_bounds(&self, table: &str, column: &str) -> Option<(i128, i128)> {
        self.resident_source(table)?.integer_bounds(column)
    }

    fn column_stats(&self, table: &str, column: &str) -> Option<goose_ir::ColumnStatistics> {
        self.resident_source(table)?.column_stats(column)
    }

    fn distinct_estimate(
        &self,
        table: &str,
        column: &str,
    ) -> Option<goose_ir::stats::Estimate<u64>> {
        self.resident_source(table)?.distinct_estimate(column)
    }

    fn equi_join_distinct_estimate(
        &self,
        table: &str,
        column: &str,
    ) -> Option<goose_ir::stats::Estimate<u64>> {
        self.resident_source(table)?
            .equi_join_distinct_estimate(column)
    }

    fn equality_rows(
        &self,
        table: &str,
        column: &str,
        value: &goose_ir::ScalarValue,
    ) -> Option<f64> {
        self.resident_source(table)?
            .estimated_equality_rows(column, value)
    }

    fn column_distinct_count(&self, table: &str, column: &str) -> Option<u64> {
        self.resident_source(table)?
            .estimated_distinct_count(column)
    }

    fn sampled_selectivity(&self, table: &str, filters: &[goose_ir::Expr]) -> Option<f64> {
        let source = self.resident_source(table)?;
        let version = source.statistics_version()?;
        self.filter_samples.lookup(table, &version, filters)
    }

    fn ignored_statistics(&self, name: &str) -> Vec<&'static str> {
        self.resident_source(name)
            .map(|source| source.ignored_statistics().to_vec())
            .unwrap_or_default()
    }

    fn table_stats(&self, name: &str) -> Option<TableStatistics> {
        let ts = self.resident_source(name)?;
        Some(TableStatistics {
            num_rows: ts.estimated_row_count(),
            total_byte_size: ts.estimated_size_bytes(),
        })
    }
}

impl SessionContext {
    pub fn new() -> Self {
        Self::with_config(ExecutionConfig::default())
    }

    fn optimizer_for(config: &ExecutionConfig) -> Optimizer {
        let workers = config.planning_workers(1);
        Optimizer::for_worker_pool(workers, config.effective_broadcast_threshold_bytes(workers))
    }

    pub fn with_config(config: ExecutionConfig) -> Self {
        crate::register_allocator_purge_hook();
        let optimizer = Self::optimizer_for(&config);
        let global = goose_ir::GlobalContext::current();
        Self {
            catalog_filter: None,
            catalog_suggestions: true,
            caller: None,
            tenant: Default::default(),
            filter_samples: Arc::default(),
            global,
            base_stage_mode: config.stage_execution_mode,
            config,
            query_pool: None,
            cancel_flag: None,
            catalog: HashMap::new(),
            inherited_tables: HashMap::new(),
            catalog_revision: 0,
            inherited_revision: None,
            storage_revisions: Default::default(),
            pending_tables: Default::default(),
            storage_revision: 0,
            committed_locations: None,
            format_registry: Arc::default(),
            adhoc_sources: parking_lot::RwLock::new(HashMap::new()),
            adhoc_checked: Default::default(),
            statement_epoch: Default::default(),
            default_storage_credentials: Default::default(),
            location_policy: Default::default(),
            max_recursion_ceiling: None,
            sink_targets: HashMap::new(),
            sink_origins: HashMap::new(),
            table_storage: HashMap::new(),
            stdin_buffer: None,
            read_only: false,
            sandbox: SessionSandbox::default(),
            runtime: Arc::new(RuntimeContext::default()),
            write_origin: Default::default(),
            restricted_runtime: false,
            workspace_baseline: None,
            spill_dir: None,
            remote_spill_uri: None,
            optimizer,
        }
    }

    /// Filter SQL metadata and resolved mount locations. The final argument
    /// distinguishes a data scan from metadata enumeration.
    pub fn set_catalog_filter(
        &mut self,
        filter: impl Fn(&str, Option<&str>, Option<&str>, bool) -> bool + Send + Sync + 'static,
    ) {
        self.catalog_filter = Some(Arc::new(filter));
    }

    /// Return the path already bound to a registered table without probing a mount.
    pub fn registered_table_location(&self, name: &str) -> Option<&str> {
        self.sink_targets
            .get(name)
            .map(|target| target.path.as_str())
            .or_else(|| self.external_locations(name)?.first().map(String::as_str))
    }

    fn visible_table(&self, name: &str) -> bool {
        self.catalog_filter.as_ref().is_none_or(|filter| {
            let alias = self
                .runtime_mount_for_table(name)
                .map(|(m, _, _)| m.alias.as_str());
            filter(name, alias, self.registered_table_location(name), false)
        })
    }

    fn visible_mount(&self, mount: &goose_io::mounts::MountSpec) -> bool {
        self.catalog_filter.as_ref().is_none_or(|filter| {
            filter(&mount.alias, Some(&mount.alias), Some(&mount.source), false)
        })
    }

    /// Limits diagnostic name discovery to callers authorized to read the catalog.
    pub fn set_catalog_suggestions(&mut self, enabled: bool) {
        self.catalog_suggestions = enabled;
    }

    pub fn set_caller_identity(&mut self, caller: Option<goose_io::auth::CallerIdentity>) {
        self.caller = caller;
        self.clear_adhoc_sources();
    }

    pub fn with_tenant(mut self, tenant: goose_ir::TenantTag) -> Self {
        self.set_tenant(tenant);
        self
    }
    pub fn set_tenant(&mut self, tenant: goose_ir::TenantTag) {
        self.tenant = tenant;
    }
    pub fn tenant(&self) -> &goose_ir::TenantTag {
        &self.tenant
    }

    pub(crate) fn enter_context(
        &self,
    ) -> (
        goose_ir::GlobalContextGuard,
        Option<goose_ir::tenant::TenantScope>,
    ) {
        (
            self.global.enter(),
            (!self.tenant.is_default()).then(|| self.tenant.enter()),
        )
    }

    /// Uses explicit host inputs for subsequent operations on this session.
    pub fn with_global_context(mut self, global: Arc<goose_ir::GlobalContext>) -> Self {
        self.global = global;
        self.clear_adhoc_sources();
        self
    }

    pub fn global_context(&self) -> &Arc<goose_ir::GlobalContext> {
        &self.global
    }

    /// Explicitly collects an offline selectivity sample for `filters` on `table` and caches it
    /// under the source's current [`TableSource::statistics_version`].
    ///
    /// Planning never invokes this method; callers run it offline outside query planning.
    pub fn collect_filter_sample(
        &self,
        table: &str,
        filters: &[goose_ir::Expr],
    ) -> Option<filter_sample::VersionedFilterSample> {
        let _context = self.enter_context();
        let source = self.resident_source(table)?;
        self.filter_samples
            .collect(&self.global, table, source.as_ref(), filters)
    }

    /// Collects offline filter samples for all filtered table scans in `sql` and stores them
    /// under each table's current [`TableSource::statistics_version`].
    pub fn collect_filter_samples_for_sql(
        &self,
        sql: &str,
    ) -> exn::Result<Vec<filter_sample::VersionedFilterSample>, DataFrameError> {
        let _context = self.enter_context();
        let statement = self.query_logical_plan(sql)?;
        let mut targets: Vec<(String, Vec<goose_ir::Expr>)> = Vec::new();
        fn walk(plan: &LogicalPlan, out: &mut Vec<(String, Vec<goose_ir::Expr>)>) {
            match plan {
                LogicalPlan::TableScan(spec) if !spec.filters.is_empty() => {
                    out.push((spec.table_name.clone(), spec.filters.clone()));
                }
                LogicalPlan::Filter { predicate, input } => {
                    let (base, chained) =
                        goose_ir::stats::cardinality::filter_chain(input, predicate);
                    if let LogicalPlan::TableScan(spec) = base {
                        let mut combined = spec.filters.clone();
                        combined.extend(chained);
                        out.push((spec.table_name.clone(), combined));
                        return;
                    }
                    walk(base, out);
                }
                _ => {
                    plan.any_direct_expr(&mut |expr| {
                        match expr {
                            goose_ir::Expr::ScalarSubquery(sub)
                            | goose_ir::Expr::InSubquery { subquery: sub, .. }
                            | goose_ir::Expr::Exists { subquery: sub, .. } => walk(sub, out),
                            _ => {}
                        }
                        false
                    });
                    for child in plan.children() {
                        walk(child, out);
                    }
                }
            }
        }
        walk(&statement.plan, &mut targets);
        let mut collected = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for (table, filters) in targets {
            let terms = goose_exec::filter_sample::normalize_sample_filters(&filters);
            if terms.is_empty() {
                continue;
            }
            let key = (
                table.clone(),
                goose_exec::filter_sample::sample_predicate_key(&terms),
            );
            if seen.insert(key)
                && let Some(entry) = self.collect_filter_sample(&table, &terms)
            {
                collected.push(entry);
            }
        }
        Ok(collected)
    }

    /// Inserts a precomputed offline filter sample bound to `table_version`.
    pub fn insert_filter_sample(
        &self,
        table: impl Into<String>,
        table_version: impl Into<String>,
        filters: &[goose_ir::Expr],
        sample: goose_exec::filter_sample::FilterSample,
    ) -> Option<filter_sample::VersionedFilterSample> {
        self.filter_samples
            .insert(table.into(), table_version.into(), filters, sample)
    }

    /// Imports precomputed versioned filter samples (for example, exported from an offline job).
    pub fn import_filter_samples(
        &self,
        entries: impl IntoIterator<Item = filter_sample::VersionedFilterSample>,
    ) {
        self.filter_samples.import(entries);
    }

    /// Returns a deterministic snapshot of all cached versioned filter samples.
    pub fn cached_filter_samples(&self) -> Vec<filter_sample::VersionedFilterSample> {
        self.filter_samples.snapshot()
    }

    /// Clears all cached filter samples from this session and its forks.
    pub fn clear_filter_samples(&self) {
        self.filter_samples.clear();
    }

    pub(crate) fn is_restricted_runtime(&self) -> bool {
        self.restricted_runtime
    }

    pub(crate) fn with_session_read_only(mut self, read_only: bool) -> Self {
        self.read_only |= read_only;
        if self.read_only && !self.restricted_runtime {
            return self.with_restricted_runtime(true);
        }
        self
    }

    /// Restricts mutations through the SQL entry points of this session.
    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.set_read_only(read_only);
        self
    }

    pub fn set_read_only(&mut self, read_only: bool) {
        self.read_only = read_only || self.sandbox.read_only;
    }

    pub fn sandbox(&self) -> SessionSandbox {
        self.sandbox
    }

    pub(super) fn sandbox_effective(&self) -> SandboxEffective {
        let ws = self.runtime.workspace_limits();
        let mem = self
            .config
            .memory_limit_bytes
            .into_iter()
            .chain(self.config.remote_stage_memory_limit_bytes)
            .min()
            .map(|v| v as u64);
        let rec = self
            .max_recursion_ceiling
            .into_iter()
            .chain(ws.max_recursion_depth.filter(|&v| v > 0))
            .min();
        SandboxEffective {
            read_only: self.is_read_only(),
            deny_local: self.location_policy().is_local_denied(),
            max_scan_bytes: ws.max_scan_bytes,
            max_memory_bytes: mem,
            timeout_ms: ws.timeout_ms,
            max_recursion_depth: rec,
        }
    }

    /// Enforces `LocationPolicy` read checks on an already-registered table source when
    /// `SET sandbox_deny_local = true` (or local access denial) is active.
    pub(super) fn check_registered_source_policy(
        &self,
        name: &str,
        source: &dyn TableSource,
    ) -> exn::Result<(), goose_io::IoError> {
        if !self.sandbox.deny_local {
            return Ok(());
        }
        let policy = self.location_policy();
        if let Some(loc) = self.registered_table_location(name) {
            policy.check_read_path(loc)?;
        }
        if let Some(locs) = self.external_locations(name) {
            for loc in locs {
                policy.check_read_path(loc)?;
            }
        }
        let any = source.as_any();
        if let Some(parquet) = any.downcast_ref::<goose_io::ParquetTableSource>() {
            for key in parquet.keys() {
                policy.check_read_path(key)?;
            }
            for path in parquet.paths() {
                policy.check_read_path(&path.to_string_lossy())?;
            }
        } else if let Some(text) = any.downcast_ref::<goose_io::TextTableSource>() {
            for key in text.keys() {
                policy.check_read_path(key)?;
            }
        } else if let Some(goose) = any.downcast_ref::<goose_io::GooseTableSource>() {
            for key in goose.keys() {
                policy.check_read_path(key)?;
            }
        } else if let Some(avro) = any.downcast_ref::<goose_io::AvroTableSource>() {
            for key in avro.keys() {
                policy.check_read_path(key)?;
            }
        } else if let Some(iceberg) = any.downcast_ref::<goose_io::IcebergTableSource>() {
            policy.check_read_path(iceberg.table_location())?;
            if let Some(meta) = iceberg.metadata_location() {
                policy.check_read_path(meta)?;
            }
        } else if source.host_page_cache() {
            exn::bail!(goose_io::IoError::access_denied(
                "Local file access is denied by session sandbox"
            ));
        }
        Ok(())
    }

    pub(super) fn check_view_sources_policy(
        &self,
        name: &str,
    ) -> exn::Result<(), goose_io::IoError> {
        if !self.sandbox.deny_local {
            return Ok(());
        }
        let policy = self.location_policy();
        for dep in self.relation_sources(name) {
            if let Some(src) = self.registered_source(&dep) {
                self.check_registered_source_policy(&dep, src.as_ref())?;
            } else if !is_information_schema_table(&dep)
                && !goose_io::is_remote_uri(&dep)
                && !dep.starts_with("goose_scan://")
                && self.runtime_mount_for_table(&dep).is_none()
            {
                policy.check_read_path(&dep)?;
            }
        }
        Ok(())
    }

    pub(super) fn sandbox_rows(&self) -> Vec<Vec<ScalarValue>> {
        self.sandbox.rows(self.sandbox_effective())
    }

    /// Monotonically merges a connection-level `SessionSandbox` into this session and applies
    /// every active restriction (`read_only`, `deny_local`, memory/recursion caps).
    pub fn merge_sandbox(&mut self, incoming: sandbox::SessionSandbox) {
        self.sandbox.merge(incoming);
        self.enforce_sandbox_state();
    }

    fn enforce_sandbox_state(&mut self) {
        if self.sandbox.read_only {
            self.read_only = true;
        }
        if self.sandbox.deny_local {
            self.location_policy.deny_local_access();
            if self.runtime.workspace_policy().is_some() {
                Arc::make_mut(&mut self.runtime).deny_local_access();
            }
            self.clear_adhoc_sources();
        }
        if let Some(mem) = self.sandbox.max_memory_bytes {
            self.clamp_memory_limit(usize::try_from(mem).unwrap_or(usize::MAX));
        }
        if let Some(depth) = self.sandbox.max_recursion_depth {
            self.clamp_max_recursion_depth(depth);
        }
        if self.sandbox.locked && self.config.max_recursion_iterations > 0 {
            self.sandbox.max_recursion_depth = self
                .sandbox
                .max_recursion_depth
                .into_iter()
                .chain(Some(self.config.max_recursion_iterations))
                .min();
            self.clamp_max_recursion_depth(self.config.max_recursion_iterations);
        }
    }

    pub(super) fn apply_sandbox_update(
        &mut self,
        update: goose_sql::SandboxUpdate,
    ) -> exn::Result<(), DataFrameError> {
        let effective = self.sandbox_effective();
        self.sandbox.apply(update, effective)?;
        self.enforce_sandbox_state();
        Ok(())
    }

    pub fn set_stdin_available(&mut self, available: bool) {
        if available {
            self.stdin_buffer.get_or_insert_with(Arc::default);
        } else {
            self.stdin_buffer = None;
        }
        self.clear_adhoc_sources();
    }

    /// Clones registered tables and settings for an isolated request or connection.
    pub fn fork(&self) -> Self {
        let mut fork = Self {
            catalog_filter: self.catalog_filter.clone(),
            catalog_suggestions: self.catalog_suggestions,
            caller: self.caller.clone(),
            tenant: self.tenant.clone(),
            global: self.global.clone(),
            config: self.config.clone(),
            base_stage_mode: self.base_stage_mode,
            query_pool: None,
            cancel_flag: None,
            catalog: self.catalog.clone(),
            inherited_tables: Default::default(),
            catalog_revision: self.catalog_revision,
            inherited_revision: Some(self.catalog_revision),
            storage_revisions: Default::default(),
            pending_tables: self.pending_tables.read().clone().into(),
            storage_revision: self.storage_revision,
            committed_locations: None,
            format_registry: Arc::clone(&self.format_registry),
            adhoc_sources: Default::default(),
            adhoc_checked: Default::default(),
            statement_epoch: Default::default(),
            default_storage_credentials: self.default_storage_credentials.clone(),
            location_policy: self.location_policy.clone(),
            max_recursion_ceiling: self.max_recursion_ceiling,
            sink_targets: self.sink_targets.clone(),
            sink_origins: self.sink_origins.clone(),
            table_storage: self.table_storage.clone(),
            stdin_buffer: self.stdin_buffer.clone(),
            read_only: self.read_only,
            sandbox: self.sandbox,
            runtime: self.runtime.clone(),
            write_origin: self.write_origin.clone(),
            restricted_runtime: self.restricted_runtime,
            workspace_baseline: self.workspace_baseline.clone(),
            spill_dir: self.spill_dir.clone(),
            remote_spill_uri: self.remote_spill_uri.clone(),
            optimizer: Self::optimizer_for(&self.config),
            filter_samples: Arc::clone(&self.filter_samples),
        };
        fork.flush_pending_tables();
        fork.inherited_tables.clone_from(&fork.catalog);
        fork
    }

    /// Forks a planning session that ignores cached offline filter samples.
    #[doc(hidden)]
    pub fn fork_for_inspection(&self) -> Self {
        let mut session = self.fork();
        session.filter_samples = Arc::default();
        session
    }

    /// Forks a catalog for binding that may execute a data-dependent subquery.
    /// Its drivers participate in the request's scan, timeout and cancellation scopes.
    #[doc(hidden)]
    pub fn fork_for_discovery(&self, cancel: Option<Arc<std::sync::atomic::AtomicBool>>) -> Self {
        let mut session = self.fork();
        session.query_pool = self.query_pool.clone();
        let _deadline = self.config.query_deadline.enter();
        session.config.query_deadline = goose_vector::QueryDeadline::current();
        if let Some(budget) = goose_vector::ScanByteBudget::current_entered() {
            session.config.scan_byte_budget =
                budget.with_parent_limits(None, &[&self.config.scan_byte_budget]);
        }
        session.cancel_flag = cancel.or_else(|| self.cancel_flag.clone());
        session
    }

    /// Forks a session for executing a pre-bound direct DML statement outside the catalog lock,
    /// preserving any statement-scoped `adhoc_sources` (table functions, URI scans, time-travel
    /// scans, and metadata tables) created during binding.
    #[doc(hidden)]
    pub fn fork_for_direct_execution(
        &self,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> Self {
        let session = self.fork_for_discovery(cancel);
        *session.adhoc_sources.write() = self.adhoc_sources.read().clone();
        *session.adhoc_checked.lock() = self.adhoc_checked.lock().clone();
        session
    }

    /// Registers a driver for this session and future forks.
    pub fn register_format_driver(
        &mut self,
        driver: Arc<dyn goose_io::FormatDriver>,
    ) -> exn::Result<Option<Arc<dyn goose_io::FormatDriver>>, DataFrameError> {
        let previous = Arc::make_mut(&mut self.format_registry)
            .register(driver)
            .map_err(DataFrameError::from_io)?;
        self.clear_adhoc_sources();
        Ok(previous)
    }

    pub fn unregister_format_driver(
        &mut self,
        name: &str,
    ) -> Option<Arc<dyn goose_io::FormatDriver>> {
        let previous = Arc::make_mut(&mut self.format_registry).unregister(name);
        if previous.is_some() {
            self.clear_adhoc_sources();
        }
        previous
    }

    pub fn format_driver(&self, name: &str) -> Option<Arc<dyn goose_io::FormatDriver>> {
        let _context = self.enter_context();
        self.format_registry.resolve(name)
    }

    /// An empty catalog for building replacement table readers under the same host and grants.
    pub fn registration_context(&self) -> Self {
        let mut ctx = Self::with_config(self.config.clone())
            .with_global_context(self.global.clone())
            .with_location_policy(self.location_policy.clone());
        ctx.format_registry = self.format_registry.clone();
        ctx.default_storage_credentials = self.default_storage_credentials.clone();
        ctx.runtime = self.runtime.clone();
        ctx.sandbox = self.sandbox;
        ctx.read_only = self.read_only;
        ctx.restricted_runtime = self.restricted_runtime;
        ctx.workspace_baseline = self.workspace_baseline.clone();
        ctx.base_stage_mode = self.base_stage_mode;
        ctx
    }

    /// The custom formats registered for this session.
    pub fn format_registry(&self) -> &Arc<goose_io::FormatRegistry> {
        &self.format_registry
    }

    /// Copies a table and its write metadata from an operator bootstrap session.
    pub fn import_session_table(&mut self, name: &str, bootstrap: &Self) -> Option<SinkFormat> {
        bootstrap.catalog.get(name)?;
        self.copy_registration(bootstrap, name);
        Some(bootstrap.sink_targets.get(name)?.format.clone())
    }

    /// Publish a replacement reader after a SQL write or a catalog refresh.
    pub fn import_refreshed_table(&mut self, name: &str, staged: &Self, explicit_location: bool) {
        let owner = staged
            .sink_targets
            .get(name)
            .map(|target| self.sink_owner(name, &target.path, explicit_location));
        if let Some(target) = staged.sink_targets.get(name) {
            self.invalidate_mounted_readers(&target.path);
        }
        self.import_session_table(name, staged);
        if let Some(origin) = owner {
            if let Some(target) = self.sink_targets.get_mut(name) {
                target.options.explicit_location = explicit_location;
            }
            self.sink_origins.insert(name.into(), origin);
        }
    }

    pub fn with_spill_dir(mut self, spill_dir: impl Into<PathBuf>) -> Self {
        self.spill_dir = Some(spill_dir.into());
        self
    }

    pub fn spill_dir(&self) -> Option<&Path> {
        self.spill_dir.as_deref()
    }

    pub fn with_remote_spill_uri(mut self, remote_spill_uri: impl Into<String>) -> Self {
        self.remote_spill_uri = Some(remote_spill_uri.into());
        self
    }

    pub fn remote_spill_uri(&self) -> Option<&str> {
        self.remote_spill_uri.as_deref()
    }

    pub fn with_storage_credentials(
        mut self,
        credentials: goose_io::credentials::StorageCredentials,
    ) -> Self {
        self.location_policy = credentials.location_policy().clone();
        self.set_storage_credentials(credentials);
        self
    }

    pub fn set_storage_credentials(
        &mut self,
        credentials: goose_io::credentials::StorageCredentials,
    ) {
        self.default_storage_credentials = credentials.with_location_policy(Default::default());
        self.clear_adhoc_sources();
    }

    pub(super) fn default_credentials(&self) -> goose_io::credentials::StorageCredentials {
        let credentials = if self
            .runtime
            .workspace_posture()
            .is_some_and(|p| *p != goose_io::workspace::TrustPosture::TrustedHost)
        {
            Default::default()
        } else {
            self.default_storage_credentials.clone()
        };
        credentials.with_location_policy(self.location_policy().clone())
    }

    pub fn with_location_policy(mut self, policy: goose_io::LocationPolicy) -> Self {
        self.set_location_policy(policy);
        self
    }

    pub fn set_location_policy(&mut self, mut policy: goose_io::LocationPolicy) {
        if self.sandbox.deny_local {
            policy.deny_local_access();
        }
        if self.runtime.workspace_policy().is_some() {
            Arc::make_mut(&mut self.runtime).sync_workspace_denials(&policy);
            if self.sandbox.deny_local {
                Arc::make_mut(&mut self.runtime).deny_local_access();
            }
        }
        self.location_policy = policy;
        self.clear_adhoc_sources();
    }

    pub(in crate::context) fn temp_view_allows_local_sources(&self) -> bool {
        let local_disabled = matches!(
            &self.location_policy().local,
            goose_io::LocalPathPolicy::Confined { roots } if roots.is_empty()
        );
        let untrusted_workspace = self
            .runtime
            .workspace_posture()
            .is_some_and(|p| *p != goose_io::workspace::TrustPosture::TrustedHost);
        !local_disabled && !untrusted_workspace
    }

    pub fn location_policy(&self) -> &goose_io::LocationPolicy {
        self.runtime
            .workspace_policy()
            .unwrap_or(&self.location_policy)
    }

    /// Applies a per-request ceiling to the session and each of its scheduled stages.
    pub fn clamp_memory_limit(&mut self, ceiling: usize) {
        self.config.remote_stage_memory_limit_bytes = Some(
            self.config
                .remote_stage_memory_limit_bytes
                .map_or(ceiling, |current| current.min(ceiling)),
        );
        self.config.memory_limit_bytes = Some(
            self.config
                .memory_limit_bytes
                .map_or(ceiling, |current| current.min(ceiling)),
        );
    }

    /// Applies a monotonic recursion depth ceiling that SQL `SET` / `RESET max_recursion_depth`
    /// cannot disable (`0`) or raise.
    pub fn clamp_max_recursion_depth(&mut self, ceiling: u64) {
        let cap = ceiling.max(1);
        let eff = self.max_recursion_ceiling.map_or(cap, |cur| cur.min(cap));
        self.max_recursion_ceiling = Some(eff);
        if self.config.max_recursion_iterations == 0 || self.config.max_recursion_iterations > eff {
            self.config.max_recursion_iterations = eff;
        }
    }

    pub fn set_max_recursion_depth(&mut self, limit: u64) {
        self.config.max_recursion_iterations = match self.max_recursion_ceiling {
            Some(cap) if limit == 0 => cap,
            Some(cap) => limit.min(cap),
            None => limit,
        };
    }

    /// Overrides the workspace preference on a request-local session.
    pub fn set_stage_execution_mode(&mut self, mode: goose_ir::StageExecutionMode) {
        self.config.stage_execution_mode = mode;
    }

    pub fn config(&self) -> &ExecutionConfig {
        &self.config
    }

    /// Registrations at the last mutable catalog update. Use `effective_catalog`
    /// for execution, including any intervening prepared writes and URI bindings.
    pub fn catalog(&self) -> &HashMap<String, Arc<dyn TableSource>> {
        &self.catalog
    }

    pub fn optimizer(&self) -> &Optimizer {
        &self.optimizer
    }

    /// Prepare snapshot statistics once per referenced table, outside cost enumeration.
    #[doc(hidden)]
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
    #[doc(hidden)]
    pub fn optimize_logical<'a>(
        &self,
        plan: impl Into<StatementPlan<&'a LogicalPlan>>,
    ) -> exn::Result<StatementPlan<LogicalPlan>, DataFrameError> {
        self.optimize_logical_with_memo(plan).map(|(plan, _)| plan)
    }

    /// Plans a bound query and returns both the optimized logical plan and its warm
    /// [`goose_ir::memo::PlanMemo`] for zero-copy physical planning.
    #[doc(hidden)]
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

    #[doc(hidden)]
    pub fn scan_location_key(
        format: &str,
        location: &str,
        options: &std::collections::BTreeMap<String, String>,
    ) -> exn::Result<String, DataFrameError> {
        scan_uri::scan_uri_key(format, location, options).map_err(DataFrameError::from_io)
    }

    #[doc(hidden)]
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

    #[doc(hidden)]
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

    fn pivot_values(&self, plan: LogicalPlan) -> exn::Result<Vec<ScalarValue>, DataFrameError> {
        let query = PlannedQuery {
            ctx: self,
            plan,
            sink: None,
        };
        let mut values = Vec::new();
        for batch in query.execute_stream()? {
            let compact = batch?.compact();
            values.extend((0..compact.num_rows).map(|row| compact.column(0).get_scalar(row)));
        }
        Ok(values)
    }

    pub fn resolve_dynamic_pivot(
        &self,
        statement: SqlStatement,
    ) -> exn::Result<SqlStatement, DataFrameError> {
        if let SqlStatement::DynamicPivot(pivot) = statement {
            let values = self.pivot_values(pivot.discovery_plan())?;
            pivot.resolve(values).map_err(DataFrameError::from_sql)
        } else {
            Ok(statement)
        }
    }

    pub(crate) fn bound_sql(&self, query: &str) -> exn::Result<SqlStatement, DataFrameError> {
        self.bound_sql_with_params(query, None)
    }

    pub(crate) fn bound_sql_with_params(
        &self,
        query: &str,
        params: Option<&HashMap<&str, &ScalarValue>>,
    ) -> exn::Result<SqlStatement, DataFrameError> {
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
    pub fn runtime_statement(&self, mut statement: SqlStatement) -> SqlStatement {
        match &mut statement {
            SqlStatement::Sink { spec, .. }
            | SqlStatement::Explain {
                sink: Some(spec), ..
            } if spec.format == goose_ir::SinkFormat::Iceberg => {
                spec.options.write_origin = self.write_origin.clone()
            }
            SqlStatement::CreateTable {
                options,
                format: goose_ir::SinkFormat::Iceberg,
                ..
            }
            | SqlStatement::CloneTable { options, .. } => {
                options.write_origin = self.write_origin.clone()
            }
            _ => {}
        }
        statement
    }

    #[doc(hidden)]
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

    fn canonical_sink_location(spec: &SinkSpec) -> exn::Result<String, DataFrameError> {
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
                        "Stale prepared plan. The workspace, source schema or write target changed. Prepare the query again."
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
            metadata @ (SqlStatement::ShowViews
            | SqlStatement::ShowTables
            | SqlStatement::DescribeTable { .. }) => {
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

    pub(crate) fn effective_execution_limits(&self) -> goose_io::workspace::WorkspaceLimits {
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
        limits.max_recursion_depth = limits
            .max_recursion_depth
            .into_iter()
            .chain(self.sandbox.max_recursion_depth)
            .min();
        limits
    }

    pub(crate) fn enter_workspace_execution(
        &self,
        previous: Option<&ScanByteBudget>,
    ) -> exn::Result<impl Sized + use<>, DataFrameError> {
        let limits = self.effective_execution_limits();
        let host = self.config.query_deadline.enter();
        let deadline = goose_vector::QueryDeadline::after_ms(limits.timeout_ms).enter();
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
        let prev_hash = self.config.query_hash.take();
        match goose_exec::flow::resolve_config_checked() {
            goose_exec::flow::FlowSampleConfigResolution::Enabled(_) => {
                self.config.query_hash = Some(goose_exec::flow::hash_query_text(query));
            }
            goose_exec::flow::FlowSampleConfigResolution::Disabled => {}
            goose_exec::flow::FlowSampleConfigResolution::Invalid(msg) => {
                goose_io::execution_log::warn_message("flow_sampling_disabled", &msg);
            }
        }
        let result = self
            .bound_sql(query)
            .and_then(|stmt| self.execute_bound_etl_statement(stmt));
        self.config.query_hash = prev_hash;
        result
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
                    profile,
                })
            }
            SqlStatement::Sink { input, spec } => {
                if spec.format == SinkFormat::Memory {
                    let (batches, profile) = self.execute_temp_input(input, &spec)?;
                    return Ok(SqlOutput::Rows {
                        batches,
                        schema: SinkSpec::output_schema(),
                        profile,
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
                    profile,
                })
            }
            SqlStatement::Delete {
                table,
                file_col,
                pos_col,
                plan,
                explain,
            } => self.execute_delete(table, file_col, pos_col, plan, explain),
            SqlStatement::Update {
                table,
                file_col,
                pos_col,
                row_id_col,
                plan,
                explain,
            } => self.execute_update(table, file_col, pos_col, row_id_col, plan, explain),
            SqlStatement::Merge {
                table,
                file_col,
                pos_col,
                row_id_col,
                plan,
                explain,
                ..
            } => self.execute_merge(table, file_col, pos_col, row_id_col, plan, explain),
            SqlStatement::Explain {
                plan,
                sink,
                options,
            } => {
                let sink = sink.map(|spec| *spec);
                let result = if options.analyze {
                    self.explain_analyze_with_trace(plan, sink, options.verbose, options.format)
                } else {
                    PlannedQuery {
                        ctx: self,
                        plan,
                        sink,
                    }
                    .explain(options.verbose, options.format)
                };
                self.flush_pending_tables();
                result.map(SqlOutput::Explain)
            }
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
        if previous.is_none()
            && self.workspace_digest().is_none()
            && !self.sandbox.has_execution_limits()
        {
            return run(&self.config);
        }
        let _scope = self.enter_workspace_execution(previous)?;
        run(&ExecutionConfig {
            query_deadline: goose_vector::QueryDeadline::current(),
            scan_byte_budget: goose_vector::ScanByteBudget::current(),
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
        let (batches, mut profile) = self.with_statement_config(None, sink_meta, |config| {
            self.execute_physical_with_catalog(config, &phys, catalog)
        })?;
        let total_rows: usize = batches.iter().map(|b| b.active_rows()).sum();
        if let Some(spec) = temp {
            let (_, info) = self.commit_temp_sink(&spec, plan.schema(), batches)?;
            profile.sink_summary = Some(info);
        }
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

    pub(crate) fn execute_physical_stream(
        &self,
        config: &ExecutionConfig,
        plan: goose_exec::PhysicalPlan,
        schema: Schema,
        catalog: HashMap<String, Arc<dyn TableSource>>,
    ) -> exn::Result<RecordBatchStream, DataFrameError> {
        let _context = self.enter_context();
        if matches!(plan, goose_exec::PhysicalPlan::Sink { .. }) {
            let (batches, profile) = self.execute_physical_with_catalog(config, &plan, catalog)?;
            return Ok(RecordBatchStream::collected(schema, batches, profile));
        }
        let PhysicalResources { catalog, runtime } = self.execution_resources(&plan, catalog)?;
        plan.register_scan_progress(&config.scan_byte_budget, &catalog);
        if !matches!(config.execution_mode, goose_exec::ExecutionMode::Local) {
            let coordinator = Coordinator::with_sink_runtime(runtime);
            let config = config.clone();
            let global = self.global.clone();
            let tenant = self.tenant.clone();
            let cancelled = self.cancel_flag.clone().unwrap_or_default();
            return RecordBatchStream::distributed(
                schema,
                cancelled.clone(),
                config.query_deadline,
                move |output| {
                    let _global = global.enter();
                    let _tenant = tenant.enter();
                    let _deadline = config.query_deadline.enter();
                    let _budget = config.scan_byte_budget.enter();
                    let (batches, profile) = coordinator
                        .execute_plan_with_options(
                            &plan,
                            &config,
                            &catalog,
                            goose_exec::distributed::cluster::ExecuteOptions {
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
            goose_exec::ExecutionContext::local(config, &catalog).with_sink_runtime(runtime);
        if let Some(flag) = &self.cancel_flag {
            context = context.with_shared_cancelled(flag.clone());
        }
        context.memory_pool = self.query_pool.clone();
        context.spill_runtime = spill;
        let stream = goose_exec::LocalStreamContext::capture(&context)
            .and_then(|resources| resources.open(plan, catalog))
            .map_err(DataFrameError::from_exec)?;
        Ok(RecordBatchStream::pull(schema, stream))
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
            let mut names = plan.base_tables();
            names.sort_unstable();
            names.dedup();
            let catalog = self.catalog_for_plan_tables(&names, false)?;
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
            .execute_plan_cancellable(plan, config, &catalog, self.cancel_flag.clone())
            .map_err(DataFrameError::from_distributed)?;
        if let goose_exec::PhysicalPlan::Sink { spec, .. } = plan {
            self.record_sink_commit(spec)?;
        }
        Ok(output)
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
        let mut runtime = goose_io::IoStorageProvider::with_credentials(credentials)
            .with_spill_dir(self.spill_dir.clone())
            .with_remote_spill_uri(self.remote_spill_uri.clone())
            .with_format_registry(Arc::clone(&self.format_registry));
        if let goose_exec::PhysicalPlan::Sink { spec, .. } = plan {
            runtime = self.configure_sink_runtime(runtime, spec);
        }
        Ok(PhysicalResources {
            catalog,
            runtime: Arc::new(runtime),
        })
    }
}

pub(super) fn rows_output(batches: Vec<RowVector>, schema: Schema) -> SqlOutput {
    SqlOutput::Rows {
        batches,
        schema,
        profile: ExecutionProfile::default(),
    }
}

pub(super) fn ddl_status_output(msg: &str) -> exn::Result<SqlOutput, DataFrameError> {
    let (batches, schema) = build_ddl_status_batch(msg)?;
    Ok(rows_output(batches, schema))
}
