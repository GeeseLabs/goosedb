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
mod execution;
pub mod filter_sample;
mod information_schema;
mod metadata;
pub mod optimize;
mod provider;
mod registration;
mod runtime;
mod sample_load;
mod sandbox;
mod scan_uri;
mod system_schema;
mod temporary;

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

pub use dml::DmlExecutionRequest;
pub use dml::DmlKind;
pub use dml::DmlOutcome;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionProfile;
use goose_exec::flow::FlowSink;
use goose_io::TableSource;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_lakehouse::SinkCommitSummary;
use goose_optimizer::Optimizer;
use goose_sql::SinkTableTarget;
use goose_vector::RowVector;
pub use information_schema::BuiltinMetadataSchema;
pub(crate) use information_schema::builtin_metadata_readonly_error;
pub use information_schema::builtin_metadata_schema;
pub use information_schema::is_builtin_metadata_table;
pub(crate) use information_schema::is_information_schema_table;
#[cfg(feature = "test-utils")]
pub use metadata::describe_fields_batch_for_test;
pub use metadata::format_ir_data_type;
pub use optimize::MaintenanceCounts;
pub use optimize::OptimizeLocation;
pub use optimize::OptimizeOptions;
pub use optimize::optimize_output;
pub use registration::FileStamp;
pub use registration::RegisteredTableStamp;
pub use registration::StorageRevisions;
pub use registration::TableRegistrationKind;
pub use runtime::CatalogMetadata;
pub use runtime::MountedRelation;
pub use runtime::MountedTable;
pub use runtime::RemoteView;
pub use runtime::ResolvedRemoteSources;
pub use runtime::RuntimeContext;
pub(crate) use runtime::finish_created_table;
pub use runtime::location_within_directory;
pub use runtime::resolve_remote_sources;
pub use runtime::settle_created_table;
pub use runtime::workspace_limits;
pub use sample_load::SampleLoadTable;
pub use sample_load::sample_load_output;
pub use sandbox::SessionSandbox;
#[cfg(feature = "test-utils")]
pub use scan_uri::scan_uri_key_for_test;

use self::ddl::build_ddl_status_batch;
pub use self::ddl::single_utf8_batch;
pub(crate) use self::execution::StatementState;
use self::execution::same_columns;
use crate::error::DataFrameError;

/// A prepared plan, its optional sink target, its workspace bindings and its remaining scan
/// allowance. Clones share the same statement. Separately bound statements are independent.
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

#[derive(Debug, Clone)]
pub enum SqlOutput {
    Rows {
        batches: Vec<RowVector>,
        schema: Schema,
        profile: Box<ExecutionProfile>,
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
pub(crate) enum TableStorageOwnership {
    Directory { location: String },
    Files { paths: Vec<String> },
    Memory,
    PinnedOrExternal { reason: &'static str },
}

type CatalogFilter = dyn Fn(&str, Option<&str>, Option<&str>, bool) -> bool + Send + Sync;
type FileSnapshotCache = HashMap<String, (u64, Arc<dyn TableSource>)>;

type Sources = HashMap<String, Arc<dyn TableSource>>;

/// Both the current catalog and the inherited names can pin a registration
/// snapshot. A mutable catalog operation detaches only the map it updates.
#[derive(Default)]
struct Catalog(Arc<Sources>);

impl Catalog {
    fn share(&self) -> Self {
        Self(self.0.clone())
    }
}

impl std::ops::Deref for Catalog {
    type Target = Sources;

    fn deref(&self) -> &Sources {
        &self.0
    }
}

impl std::ops::DerefMut for Catalog {
    fn deref_mut(&mut self) -> &mut Sources {
        Arc::make_mut(&mut self.0)
    }
}

impl<'a> IntoIterator for &'a Catalog {
    type Item = (&'a String, &'a Arc<dyn TableSource>);
    type IntoIter = std::collections::hash_map::Iter<'a, String, Arc<dyn TableSource>>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl IntoIterator for Catalog {
    type Item = (String, Arc<dyn TableSource>);
    type IntoIter = std::collections::hash_map::IntoIter<String, Arc<dyn TableSource>>;

    fn into_iter(self) -> Self::IntoIter {
        Arc::unwrap_or_clone(self.0).into_iter()
    }
}

/// Session settings and registrations are shared until a catalog or setting changes.
#[derive(Clone)]
pub struct SessionSnapshot {
    write_origin: goose_ir::WriteOriginWire,
    commit_idempotency_key: Option<String>,
    catalog_filter: Option<Arc<CatalogFilter>>,
    catalog_suggestions: bool,
    caller: Option<goose_io::auth::CallerIdentity>,
    tenant: goose_ir::TenantTag,
    global: Arc<goose_ir::GlobalContext>,
    pub config: ExecutionConfig,
    pub catalog_revision: u64,
    storage_revision: u64,
    pub(crate) format_registry: Arc<goose_lakehouse::FormatRegistry>,
    default_storage_credentials: goose_io::credentials::StorageCredentials,
    location_policy: goose_io::LocationPolicy,
    max_recursion_ceiling: Option<u64>,
    sink_targets: HashMap<String, SinkTableTarget>,
    // SQL readers follow commits. Independent API snapshots have no entry.
    sink_origins: HashMap<String, registration::SinkOrigin>,
    table_storage: HashMap<String, TableStorageOwnership>,
    table_stamps: BTreeMap<String, RegisteredTableStamp>,
    stdin_buffer: Option<Arc<goose_io::StdinBuffer>>,
    read_only: bool,
    sandbox: SessionSandbox,
    runtime: Arc<RuntimeContext>,
    restricted_runtime: bool,
    workspace_baseline: Option<Arc<RuntimeContext>>,
    spill_targets: goose_ir::SpillTargets,
    optimizer: Arc<Optimizer>,
    filter_samples: Arc<filter_sample::FilterSampleCache>,
}

/// Execution inputs shared by the statements of one request. The physical
/// stream retains only these inputs and the sources referenced by its plan.
#[derive(Clone, Default)]
pub struct QueryExecution {
    pub query_pool: Option<Arc<goose_exec::MemoryPool>>,
    spill_account: Option<Arc<goose_io::QuerySpillAccount>>,
    cancel_flag: Option<Arc<std::sync::atomic::AtomicBool>>,
    pub scan_byte_budget: Option<goose_vector::ScanByteBudget>,
    pub query_deadline: goose_vector::QueryDeadline,
    pub query_hash: Option<String>,
}

impl QueryExecution {
    fn for_session(config: &ExecutionConfig) -> Self {
        Self {
            query_hash: config.query_hash.clone(),
            ..Self::default()
        }
    }

    pub fn flow_enabled() -> bool {
        match goose_exec::flow::resolve_config_checked() {
            goose_exec::flow::FlowSampleConfigResolution::Enabled(_) => true,
            goose_exec::flow::FlowSampleConfigResolution::Disabled => false,
            goose_exec::flow::FlowSampleConfigResolution::Invalid(msg) => {
                goose_io::execution_log::warn_message("flow_sampling_disabled", &msg);
                false
            }
        }
    }
}

/// A provider for binding and execution. A statement view shares the session
/// snapshot and starts with empty reader caches and its own execution inputs.
pub struct SessionContext {
    snapshot: Arc<SessionSnapshot>,
    pub execution: QueryExecution,
    inherited_revision: Option<u64>,
    catalog: Catalog,
    inherited_tables: Catalog,
    // Only the database baseline indexes commits by location.
    storage_revisions: registration::StorageRevisions,
    committed_locations: Option<parking_lot::Mutex<Vec<String>>>,
    // Prepared writes through &self overlay registrations until the next catalog update.
    pending_tables: parking_lot::RwLock<HashMap<String, Option<registration::CommittedTable>>>,
    file_snapshots: parking_lot::RwLock<FileSnapshotCache>,
    adhoc_sources: parking_lot::RwLock<HashMap<String, Arc<dyn TableSource>>>,
    adhoc_checked: parking_lot::Mutex<HashMap<String, u64>>,
    statement_epoch: std::sync::atomic::AtomicU64,
}

impl std::ops::Deref for SessionContext {
    type Target = SessionSnapshot;

    fn deref(&self) -> &Self::Target {
        &self.snapshot
    }
}

impl std::ops::DerefMut for SessionContext {
    fn deref_mut(&mut self) -> &mut Self::Target {
        Arc::make_mut(&mut self.snapshot)
    }
}

impl Default for SessionContext {
    fn default() -> Self {
        Self::new()
    }
}

const FLOW_SINK: FlowSink = FlowSink {
    open: open_flow_trace,
};

// Claim each path atomically so concurrent queries never mix JSONL records or truncate a trace.
fn open_flow_trace(path: &Path) -> std::io::Result<Box<dyn std::io::Write + Send>> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut suffix = 1u64;
    let mut candidate = path.to_owned();
    loop {
        match std::fs::File::create_new(&candidate) {
            Ok(file) => return Ok(Box::new(file)),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists && path.is_file() => {
                candidate = path.with_added_extension(suffix.to_string());
                suffix = suffix.wrapping_add(1);
            }
            Err(err) => return Err(err),
        }
    }
}

impl SessionContext {
    pub fn new() -> Self {
        let global = goose_ir::GlobalContext::builder_from_host().build();
        let config = ExecutionConfig::for_host(&global);
        Self::with_config_for_host(config, global)
    }

    pub fn new_for_host(global: Arc<goose_ir::GlobalContext>) -> Self {
        let config = ExecutionConfig::for_host(&global);
        Self::with_config_for_host(config, global)
    }

    fn optimizer_for(config: &ExecutionConfig) -> Optimizer {
        let workers = config.planning_workers(1);
        Optimizer::for_worker_pool(workers, config.effective_broadcast_threshold_bytes(workers))
    }

    pub fn with_config(config: ExecutionConfig) -> Self {
        Self::with_config_for_host(config, goose_ir::GlobalContext::builder_from_host().build())
    }

    /// Creates a session bound to an explicit host [`goose_ir::GlobalContext`].
    pub fn with_config_for_host(
        mut config: ExecutionConfig,
        global: Arc<goose_ir::GlobalContext>,
    ) -> Self {
        if config.host.is_none() {
            config.host = Some(Arc::clone(&global));
        }
        let optimizer = Self::optimizer_for(&config);
        global.extension_or_init(|_| FLOW_SINK);
        let snapshot = Arc::new(SessionSnapshot {
            catalog_filter: None,
            catalog_suggestions: true,
            caller: None,
            tenant: Default::default(),
            filter_samples: Arc::default(),
            global,
            config,
            catalog_revision: 0,
            storage_revision: 0,
            format_registry: Arc::default(),
            default_storage_credentials: Default::default(),
            location_policy: Default::default(),
            max_recursion_ceiling: None,
            sink_targets: HashMap::new(),
            sink_origins: HashMap::new(),
            table_storage: HashMap::new(),
            table_stamps: BTreeMap::new(),
            stdin_buffer: None,
            read_only: false,
            sandbox: SessionSandbox::default(),
            runtime: Arc::new(RuntimeContext::default()),
            write_origin: Default::default(),
            commit_idempotency_key: None,
            restricted_runtime: false,
            workspace_baseline: None,
            spill_targets: goose_ir::SpillTargets::default(),
            optimizer: Arc::new(optimizer),
        });
        let execution = QueryExecution::for_session(&snapshot.config);
        Self::from_snapshot(snapshot, execution, Catalog::default(), Catalog::default())
    }

    fn from_snapshot(
        snapshot: Arc<SessionSnapshot>,
        execution: QueryExecution,
        catalog: Catalog,
        inherited_tables: Catalog,
    ) -> Self {
        Self {
            snapshot,
            execution,
            catalog,
            inherited_revision: None,
            inherited_tables,
            storage_revisions: Default::default(),
            committed_locations: None,
            pending_tables: Default::default(),
            file_snapshots: Default::default(),
            adhoc_sources: Default::default(),
            adhoc_checked: Default::default(),
            statement_epoch: Default::default(),
        }
    }

    fn scan_budget(&self) -> &goose_vector::ScanByteBudget {
        self.execution
            .scan_byte_budget
            .as_ref()
            .unwrap_or(&self.config.scan_byte_budget)
    }

    fn deadline(&self) -> goose_vector::QueryDeadline {
        goose_vector::QueryDeadline::earliest(
            self.config.query_deadline,
            self.execution.query_deadline,
        )
    }

    pub fn query_execution(
        &self,
        cancel: Arc<std::sync::atomic::AtomicBool>,
        scans: goose_vector::ScanByteBudget,
    ) -> QueryExecution {
        let pool = goose_exec::MemoryPool::for_host(
            self.config.memory_limit_bytes.unwrap_or(usize::MAX),
            Arc::clone(&self.global),
        );
        let spill_account = self.spill_targets.is_enabled().then(|| {
            goose_io::IoGlobalContext::of(&self.global)
                .spill_governor()
                .open_query(Some(cancel.clone()))
        });
        QueryExecution {
            query_pool: Some(pool),
            spill_account,
            cancel_flag: Some(cancel),
            scan_byte_budget: Some(scans),
            query_deadline: goose_vector::QueryDeadline::current(),
            query_hash: None,
        }
    }

    pub fn statement_context(&self, query: QueryExecution) -> Self {
        let mut ctx = Self::from_snapshot(
            self.snapshot.clone(),
            query,
            self.catalog.share(),
            self.inherited_tables.share(),
        );
        ctx.inherited_revision = self.inherited_revision;
        ctx
    }

    pub fn execute_and_publish<T>(
        &mut self,
        mut statement: Self,
        run: impl FnOnce(&mut Self) -> T,
    ) -> T {
        statement.committed_locations = self.committed_locations.take();
        let result = run(&mut statement);
        // Even a failed write can have committed storage or invalidated readers.
        if !Arc::ptr_eq(&self.snapshot, &statement.snapshot) {
            self.file_snapshots.get_mut().clear();
            self.clear_adhoc_sources();
        }
        self.inherited_revision = statement.inherited_revision;
        self.committed_locations = statement.committed_locations;
        self.snapshot = statement.snapshot;
        self.catalog = statement.catalog;
        self.inherited_tables = statement.inherited_tables;
        self.pending_tables = statement.pending_tables;
        result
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
                .map(|mounted| mounted.mount.alias.as_str());
            filter(name, alias, self.registered_table_location(name), false)
        })
    }

    pub(crate) fn visible_in_mount(
        &self,
        mount: &goose_lakehouse::mounts::MountSpec,
        name: &str,
    ) -> bool {
        self.catalog_filter
            .as_ref()
            .is_none_or(|filter| filter(name, Some(&mount.alias), None, false))
    }

    fn visible_mount(&self, mount: &goose_lakehouse::mounts::MountSpec) -> bool {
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

    // Bridge the explicit host identity to operations on this session.
    pub fn enter_context(&self) -> impl Sized + use<> {
        self.global.enter()
    }

    /// Uses explicit host inputs for subsequent operations on this session.
    pub fn with_global_context(mut self, global: Arc<goose_ir::GlobalContext>) -> Self {
        global.extension_or_init(|_| FLOW_SINK);
        self.global = global;
        self.clear_adhoc_sources();
        self
    }

    pub fn global_context(&self) -> &Arc<goose_ir::GlobalContext> {
        &self.global
    }

    pub fn is_restricted_runtime(&self) -> bool {
        self.restricted_runtime
    }

    pub fn with_session_read_only(mut self, read_only: bool) -> Self {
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
        let mut fork = self.statement_context(QueryExecution::for_session(&self.config));
        fork.inherited_revision = Some(self.catalog_revision);
        *fork.pending_tables.get_mut() = self.pending_tables.read().clone();
        fork.flush_pending_tables();
        fork.inherited_tables = fork.catalog.share();
        fork
    }

    /// Forks a planning session that ignores cached offline filter samples.
    pub fn fork_for_inspection(&self) -> Self {
        let mut session = self.fork();
        session.filter_samples = Arc::default();
        session
    }

    /// Forks a catalog for binding that may execute a data-dependent subquery.
    /// Its drivers participate in the request's scan, timeout and cancellation scopes.
    pub fn fork_for_discovery(&self, cancel: Option<Arc<std::sync::atomic::AtomicBool>>) -> Self {
        let mut session = self.fork();
        session.execution = self.execution.clone();
        let _deadline = self
            .deadline()
            .enter_for_host(Arc::clone(self.global_context()));
        session.execution.query_deadline = goose_vector::QueryDeadline::current();
        if let Some(budget) = goose_vector::ScanByteBudget::current_entered() {
            session.execution.scan_byte_budget =
                Some(budget.with_parent_limits(None, &[self.scan_budget()]));
        }
        session.execution.cancel_flag = cancel.or_else(|| self.execution.cancel_flag.clone());
        session
    }

    /// Forks a session for executing a pre-bound direct DML statement outside the catalog lock,
    /// preserving any statement-scoped `adhoc_sources` (table functions, URI scans, time-travel
    /// scans, and metadata tables) created during binding.
    pub fn fork_for_direct_execution(
        &self,
        cancel: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> Self {
        let session = self.fork_for_discovery(cancel);
        *session.file_snapshots.write() = self.file_snapshots.read().clone();
        *session.adhoc_sources.write() = self.adhoc_sources.read().clone();
        *session.adhoc_checked.lock() = self.adhoc_checked.lock().clone();
        session
    }

    /// Registers a driver for this session and future forks.
    pub fn register_format_driver(
        &mut self,
        driver: Arc<dyn goose_lakehouse::FormatDriver>,
    ) -> exn::Result<Option<Arc<dyn goose_lakehouse::FormatDriver>>, DataFrameError> {
        let previous = Arc::make_mut(&mut self.format_registry)
            .register(driver)
            .map_err(DataFrameError::from_io)?;
        self.clear_adhoc_sources();
        Ok(previous)
    }

    pub fn unregister_format_driver(
        &mut self,
        name: &str,
    ) -> Option<Arc<dyn goose_lakehouse::FormatDriver>> {
        let previous = Arc::make_mut(&mut self.format_registry).unregister(name);
        if previous.is_some() {
            self.clear_adhoc_sources();
        }
        previous
    }

    pub fn format_driver(&self, name: &str) -> Option<Arc<dyn goose_lakehouse::FormatDriver>> {
        let _context = self.enter_context();
        self.format_registry.resolve(name)
    }

    /// An empty catalog for building replacement table readers under the same host and grants.
    pub fn registration_context(&self) -> Self {
        let mut ctx = Self::with_config_for_host(self.config.clone(), Arc::clone(&self.global))
            .with_location_policy(self.location_policy.clone());
        ctx.format_registry = self.format_registry.clone();
        ctx.default_storage_credentials = self.default_storage_credentials.clone();
        ctx.runtime = self.runtime.clone();
        ctx.sandbox = self.sandbox;
        ctx.read_only = self.read_only;
        ctx.restricted_runtime = self.restricted_runtime;
        ctx.workspace_baseline = self.workspace_baseline.clone();
        ctx
    }

    /// The custom formats registered for this session.
    pub fn format_registry(&self) -> &Arc<goose_lakehouse::FormatRegistry> {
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
        if let Some(stamp) = self.table_stamps.get_mut(name) {
            stamp.explicit_location = explicit_location;
        }
    }

    /// Returns all rich registration stamps currently attached to registered tables in this
    /// session.
    pub fn table_stamps(&self) -> &BTreeMap<String, RegisteredTableStamp> {
        &self.table_stamps
    }

    /// Returns the rich registration stamp for a registered table, if present.
    pub fn table_stamp(&self, name: &str) -> Option<&RegisteredTableStamp> {
        self.table_stamps.get(name)
    }

    /// Attaches or replaces the rich registration stamp for a registered table and advances
    /// `catalog_revision`.
    pub fn set_table_stamp(&mut self, name: impl Into<String>, stamp: RegisteredTableStamp) {
        self.table_stamps.insert(name.into(), stamp);
        self.catalog_changed();
    }

    /// Advances `catalog_revision` for external catalog/storage updates that affect query caching
    /// or admission validity.
    pub fn bump_catalog_revision(&mut self) {
        self.catalog_changed();
    }

    pub fn with_spill_targets(mut self, spill_targets: goose_ir::SpillTargets) -> Self {
        self.spill_targets = spill_targets;
        self
    }

    pub fn spill_targets(&self) -> &goose_ir::SpillTargets {
        &self.spill_targets
    }

    pub fn with_spill_dir(mut self, spill_dir: impl Into<PathBuf>) -> Self {
        self.spill_targets.spill_dir = Some(spill_dir.into());
        self
    }

    pub fn spill_dir(&self) -> Option<&Path> {
        self.spill_targets.spill_dir.as_deref()
    }

    pub fn with_remote_spill_uri(mut self, remote_spill_uri: impl Into<String>) -> Self {
        self.spill_targets.remote_spill_uri = Some(remote_spill_uri.into());
        self
    }

    pub fn remote_spill_uri(&self) -> Option<&str> {
        self.spill_targets.remote_spill_uri.as_deref()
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

    pub(crate) fn default_credentials(&self) -> goose_io::credentials::StorageCredentials {
        let credentials = if self
            .runtime
            .workspace_posture()
            .is_some_and(|p| *p != goose_lakehouse::workspace::TrustPosture::TrustedHost)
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

    pub(crate) fn temp_view_allows_local_sources(&self) -> bool {
        let local_disabled = matches!(
            &self.location_policy().local,
            goose_io::LocalPathPolicy::Confined { roots } if roots.is_empty()
        );
        let untrusted_workspace = self
            .runtime
            .workspace_posture()
            .is_some_and(|p| *p != goose_lakehouse::workspace::TrustPosture::TrustedHost);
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
}

pub(crate) fn rows_output(batches: Vec<RowVector>, schema: Schema) -> SqlOutput {
    SqlOutput::Rows {
        batches,
        schema,
        profile: Box::default(),
    }
}

pub(crate) fn ddl_status_output(msg: &str) -> exn::Result<SqlOutput, DataFrameError> {
    let (batches, schema) = build_ddl_status_batch(msg)?;
    Ok(rows_output(batches, schema))
}
