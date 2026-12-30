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
use goose_io::SinkCommitSummary;
use goose_io::TableSource;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_optimizer::Optimizer;
use goose_sql::SinkTableTarget;
use goose_vector::RowVector;
pub use information_schema::BuiltinMetadataSchema;
pub(crate) use information_schema::builtin_metadata_readonly_error;
pub use information_schema::builtin_metadata_schema;
pub use information_schema::is_builtin_metadata_table;
pub(crate) use information_schema::is_information_schema_table;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use metadata::describe_fields_batch_for_test;
pub use metadata::format_ir_data_type;
pub use optimize::MaintenanceCounts;
pub use optimize::OptimizeLocation;
pub use optimize::OptimizeOptions;
pub use optimize::optimize_output;
#[doc(hidden)]
pub use registration::StorageRevisions;
pub use runtime::MountedTable;
pub use runtime::RemoteView;
pub(crate) use runtime::ResolvedRemoteSources;
pub use runtime::RuntimeContext;
pub(crate) use runtime::finish_created_table;
pub use runtime::location_within_directory;
pub(crate) use runtime::resolve_remote_sources;
pub use runtime::settle_created_table;
pub use runtime::workspace_limits;
pub use sample_load::SampleLoadTable;
pub use sample_load::sample_load_output;
pub use sandbox::SessionSandbox;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use scan_uri::scan_uri_key_for_test;

use self::ddl::build_ddl_status_batch;
pub(crate) use self::ddl::single_utf8_batch;
pub(crate) use self::execution::StatementState;
use self::execution::same_columns;
use crate::error::DataFrameError;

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
enum TableStorageOwnership {
    Directory { location: String },
    Files { paths: Vec<String> },
    Memory,
    PinnedOrExternal { reason: &'static str },
}

type CatalogFilter = dyn Fn(&str, Option<&str>, Option<&str>, bool) -> bool + Send + Sync;
type FileSnapshotCache = HashMap<String, (u64, Arc<dyn TableSource>)>;

pub struct SessionContext {
    write_origin: goose_ir::WriteOriginWire,
    commit_idempotency_key: Option<String>,
    catalog_filter: Option<Arc<CatalogFilter>>,
    catalog_suggestions: bool,
    caller: Option<goose_io::auth::CallerIdentity>,
    tenant: goose_ir::TenantTag,
    global: Arc<goose_ir::GlobalContext>,
    pub(crate) config: ExecutionConfig,
    pub(crate) query_pool: Option<Arc<goose_exec::MemoryPool>>,
    pub(crate) spill_account: Option<Arc<goose_io::QuerySpillAccount>>,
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
    // Statement readers overlay registrations without changing ownership or sink bindings.
    file_snapshots: parking_lot::RwLock<FileSnapshotCache>,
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

const FLOW_SINK: FlowSink = FlowSink {
    open: open_flow_trace,
};

// Claim each path atomically so concurrent queries never mix JSONL records or truncate a trace.
fn open_flow_trace(path: &Path) -> std::io::Result<Box<dyn std::io::Write + Send>> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    static NEXT_SUFFIX: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let mut candidate = path.to_owned();
    loop {
        match std::fs::File::create_new(&candidate) {
            Ok(file) => return Ok(Box::new(file)),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists && path.is_file() => {
                let suffix = NEXT_SUFFIX.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                candidate = path.with_added_extension(suffix.to_string());
            }
            Err(err) => return Err(err),
        }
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
        global.extension_or_init(|_| FLOW_SINK);
        Self {
            catalog_filter: None,
            catalog_suggestions: true,
            caller: None,
            tenant: Default::default(),
            filter_samples: Arc::default(),
            global,
            config,
            query_pool: None,
            spill_account: None,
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
            file_snapshots: Default::default(),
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
            commit_idempotency_key: None,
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

    pub(in crate::context) fn visible_in_mount(
        &self,
        mount: &goose_io::mounts::MountSpec,
        name: &str,
    ) -> bool {
        self.catalog_filter
            .as_ref()
            .is_none_or(|filter| filter(name, Some(&mount.alias), None, false))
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
        global.extension_or_init(|_| FLOW_SINK);
        self.global = global;
        self.clear_adhoc_sources();
        self
    }

    pub fn global_context(&self) -> &Arc<goose_ir::GlobalContext> {
        &self.global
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
            query_pool: None,
            spill_account: None,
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
            file_snapshots: Default::default(),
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
            commit_idempotency_key: self.commit_idempotency_key.clone(),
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
        session.spill_account = self.spill_account.clone();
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
        *session.file_snapshots.write() = self.file_snapshots.read().clone();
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
}

pub(super) fn rows_output(batches: Vec<RowVector>, schema: Schema) -> SqlOutput {
    SqlOutput::Rows {
        batches,
        schema,
        profile: Box::default(),
    }
}

pub(super) fn ddl_status_output(msg: &str) -> exn::Result<SqlOutput, DataFrameError> {
    let (batches, schema) = build_ddl_status_batch(msg)?;
    Ok(rows_output(batches, schema))
}
