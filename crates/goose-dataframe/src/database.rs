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

mod ergonomics;
mod placement;
mod query;

use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

pub use ergonomics::FromScalar;
pub use ergonomics::IntoParam;
pub use ergonomics::IntoParams;
pub use ergonomics::Query;
pub use ergonomics::Row;
pub use ergonomics::RowIndex;
use goose_exec::ExecutionConfig;
use goose_io::ArrowArrayStream;
use goose_io::LocalFileStore;
use goose_io::LocationPolicy;
use goose_io::caching::CachingObjectStore;
use goose_io::caching::close_process_cache_in;
use goose_io::caching::install_process_cache_in;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::TenantTag;
use goose_lakehouse::workspace::CatalogSpec;
use goose_lakehouse::workspace::TrustPosture;
use goose_lakehouse::workspace::WorkspaceSpec;
use goose_session::CatalogMetadata;
use goose_session::SessionContext;
use goose_vector::RowVector;
use parking_lot::Mutex;
pub use query::QueryCancelHandle;
pub use query::QueryStream;
#[cfg(feature = "test-utils")]
pub use query::bind_params_for_test;

use self::query::QueryState;
use crate::DataFrameError;

#[non_exhaustive]
pub struct DatabaseOptions {
    host: Option<Arc<GlobalContext>>,
    /// Pre-parsed workspace specification applied before any `workspace_dsl` override.
    pub workspace: Option<WorkspaceSpec>,
    pub workspace_dsl: Option<String>,
    pub scratch_dir: Option<PathBuf>,
    cache_settings: Option<goose_io::CacheSettings>,
    pub num_threads: Option<usize>,
    pub memory_limit_bytes: Option<usize>,
    pub allow_local_paths: bool,
    pub allowed_local_roots: Vec<PathBuf>,
    pub location_policy: Option<LocationPolicy>,
    /// Trust posture governing workspace mounts and local/HTTP access policies.
    pub trust_posture: Option<TrustPosture>,
}

impl DatabaseOptions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets an explicit parent [`GlobalContext`] for the opened database instead of the
    /// default process host context.
    pub fn with_host(mut self, host: Arc<GlobalContext>) -> Self {
        self.host = Some(host);
        self
    }

    pub fn with_workspace(mut self, dsl: impl Into<String>) -> Self {
        self.workspace_dsl = Some(dsl.into());
        self
    }

    /// Sets a pre-parsed workspace specification for the opened database.
    pub fn with_workspace_spec(mut self, workspace: WorkspaceSpec) -> Self {
        self.workspace = Some(workspace);
        self
    }

    pub fn with_scratch_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.scratch_dir = Some(dir.into());
        self
    }

    /// Overrides the object-store cache budget and directory settings for the opened database.
    pub fn with_cache_settings(mut self, settings: goose_io::CacheSettings) -> Self {
        self.cache_settings = Some(settings);
        self
    }

    pub fn with_num_threads(mut self, num_threads: usize) -> Self {
        self.num_threads = Some(num_threads);
        self
    }

    pub fn with_memory_limit_bytes(mut self, bytes: usize) -> Self {
        self.memory_limit_bytes = Some(bytes);
        self
    }

    pub fn with_allow_local_paths(mut self, allow: bool) -> Self {
        self.allow_local_paths = allow;
        self
    }

    pub fn with_allowed_local_roots(mut self, roots: Vec<PathBuf>) -> Self {
        self.allowed_local_roots = roots;
        self
    }

    pub fn with_location_policy(mut self, policy: LocationPolicy) -> Self {
        self.location_policy = Some(policy);
        self
    }

    /// Sets the trust posture governing workspace mounts and local/HTTP access policies.
    pub fn with_trust_posture(mut self, posture: TrustPosture) -> Self {
        self.trust_posture = Some(posture);
        self
    }
}

impl Default for DatabaseOptions {
    fn default() -> Self {
        Self {
            host: None,
            workspace: None,
            workspace_dsl: None,
            scratch_dir: None,
            cache_settings: None,
            num_threads: None,
            memory_limit_bytes: None,
            allow_local_paths: true,
            allowed_local_roots: Vec::new(),
            location_policy: None,
            trust_posture: None,
        }
    }
}

#[non_exhaustive]
#[derive(Default)]
pub struct SessionOptions {
    pub memory_limit_bytes: Option<usize>,
    pub num_threads: Option<usize>,
    pub read_only: bool,
    pub tenant_id: Option<String>,
    /// Per-query timeout, capped by workspace limits. Zero expires immediately.
    pub timeout: Option<Duration>,
}

impl SessionOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_memory_limit_bytes(mut self, bytes: usize) -> Self {
        self.memory_limit_bytes = Some(bytes);
        self
    }

    pub fn with_num_threads(mut self, num_threads: usize) -> Self {
        self.num_threads = Some(num_threads);
        self
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn with_read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    pub fn with_tenant_id(mut self, tenant_id: impl Into<String>) -> Self {
        self.tenant_id = Some(tenant_id.into());
        self
    }
}

pub struct Database {
    global: Arc<GlobalContext>,
    baseline: Mutex<SessionContext>,
    creating: Mutex<HashSet<String>>,
    owns_cache: bool,
}

impl Database {
    /// Opens an in-memory embedded database with default [`DatabaseOptions`].
    pub fn in_memory() -> exn::Result<Arc<Self>, DataFrameError> {
        Self::open(":memory:", DatabaseOptions::default())
    }

    /// Opens an embedded database at `uri_or_path` (local path, directory, `sample://...`, or
    /// `:memory:`) with default [`DatabaseOptions`].
    pub fn open_default(uri_or_path: impl AsRef<Path>) -> exn::Result<Arc<Self>, DataFrameError> {
        let Some(text) = uri_or_path.as_ref().to_str() else {
            exn::bail!(DataFrameError::invalid_sql(
                "Database path must be valid UTF-8"
            ));
        };
        Self::open(text, DatabaseOptions::default())
    }

    pub fn open(
        uri_or_path: &str,
        mut opts: DatabaseOptions,
    ) -> exn::Result<Arc<Self>, DataFrameError> {
        let host = opts
            .host
            .take()
            .unwrap_or_else(|| GlobalContext::builder_from_host().build());
        Self::open_for_host(&host, uri_or_path, opts)
    }

    /// Opens an embedded database forked from an explicit parent [`GlobalContext`].
    pub fn open_for_host(
        host: &GlobalContext,
        uri_or_path: &str,
        opts: DatabaseOptions,
    ) -> exn::Result<Arc<Self>, DataFrameError> {
        crate::register_allocator_purge_hook();
        let global = goose_vector::ContainerMemory::fork_database_host(host);
        let _scope = global.enter();
        // Keep the baseline for table admission. A pool capped at the host ceiling
        // still has no tighter query budget.
        let memory_limit_bytes = opts.memory_limit_bytes.or_else(|| {
            goose_vector::ContainerMemory::current_for_host(&global).map(|host| host.limit())
        });
        let mut config =
            ExecutionConfig::for_host(&global).with_memory_limit_bytes(memory_limit_bytes);
        if let Some(n) = opts.num_threads {
            config = config.with_num_drivers(n);
        }
        let explicit_policy = opts.location_policy.is_some();
        let mut policy = opts.location_policy.unwrap_or_else(|| {
            if opts.allow_local_paths && opts.allowed_local_roots.is_empty() {
                LocationPolicy::default()
            } else {
                LocationPolicy::confined(Vec::new())
            }
        });
        if !opts.allow_local_paths {
            policy.local = goose_io::LocalPathPolicy::Confined { roots: Vec::new() };
        } else if !opts.allowed_local_roots.is_empty() {
            let roots = opts
                .allowed_local_roots
                .iter()
                .map(|root| {
                    let canonical = root.canonicalize().map_err(|e| {
                        DataFrameError::invalid_sql(format!(
                            "Cannot resolve allowed local root {}: {e}",
                            root.display()
                        ))
                    })?;
                    if !canonical.is_dir() {
                        exn::bail!(DataFrameError::invalid_sql(
                            "Allowed local root must be a directory"
                        ));
                    }
                    if explicit_policy {
                        policy
                            .local
                            .check_path(&canonical)
                            .map_err(DataFrameError::from_io)?;
                    }
                    Ok(canonical)
                })
                .collect::<exn::Result<Vec<_>, DataFrameError>>()?;
            policy.local = goose_io::LocalPathPolicy::Confined { roots };
        }
        let (mut restricted, posture) = match opts.trust_posture {
            Some(TrustPosture::UntrustedProject { root }) => {
                let canonical = goose_io::LocalPathPolicy::resolve_path(&root)
                    .map_err(DataFrameError::from_io)?;
                policy
                    .local
                    .check_path(&canonical)
                    .map_err(DataFrameError::from_io)?;
                policy.local = goose_io::LocalPathPolicy::Confined {
                    roots: vec![canonical.clone()],
                };
                policy.http = goose_io::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback;
                (true, TrustPosture::UntrustedProject { root: canonical })
            }
            Some(TrustPosture::RemoteUntrusted) => {
                policy.local = goose_io::LocalPathPolicy::Confined { roots: Vec::new() };
                policy.http = goose_io::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback;
                (true, TrustPosture::RemoteUntrusted)
            }
            None | Some(TrustPosture::TrustedHost) => {
                let restricted = policy != LocationPolicy::default();
                let posture = if restricted {
                    TrustPosture::RemoteUntrusted
                } else {
                    TrustPosture::TrustedHost
                };
                (restricted, posture)
            }
        };
        restricted |= policy != LocationPolicy::default();
        let mut ctx = SessionContext::with_config_for_host(config, Arc::clone(&global))
            .with_location_policy(policy);
        let mut workspace = opts.workspace.unwrap_or_default();
        if let Some(dsl) = opts.workspace_dsl {
            workspace =
                WorkspaceSpec::parse_embedded(&dsl, &posture).map_err(DataFrameError::from_io)?;
        }
        if matches!(posture, TrustPosture::UntrustedProject { .. }) {
            workspace.downgrade_untrusted_writes();
        }
        if !matches!(uri_or_path, "" | ":memory:") {
            if let std::collections::btree_map::Entry::Vacant(entry) =
                workspace.catalogs.entry("main".into())
            {
                let mount = goose_lakehouse::mounts::MountSpec::new(
                    uri_or_path,
                    Some("main".into()),
                    [],
                    ctx.location_policy(),
                )
                .map_err(DataFrameError::from_io)?;
                if matches!(posture, TrustPosture::RemoteUntrusted)
                    && restricted
                    && !goose_io::is_remote_uri(uri_or_path)
                {
                    // The host supplied this path and MountSpec checked its allowed roots.
                    ctx.install_database_mount(mount.with_restricted(true));
                } else {
                    entry.insert(
                        CatalogSpec::from_location(mount.kind, uri_or_path.into())
                            .map_err(DataFrameError::from_io)?,
                    );
                }
            }
            workspace
                .defaults
                .catalog
                .get_or_insert_with(|| "main".into());
        }
        ctx = ctx.with_restricted_runtime(restricted);
        ctx.apply_workspace(&workspace, posture.clone())?;
        let settings = opts.cache_settings.unwrap_or_else(|| {
            let defaults = goose_io::CacheSettings::for_host(&global);
            goose_io::CacheSettings {
                cache_disk_bytes: defaults.cache_disk_bytes.min(64 << 20),
                cache_memory_bytes: defaults.cache_memory_bytes.min(96 << 20),
                cache_l1_bytes: defaults.cache_l1_bytes.min(4 << 20),
                ..defaults
            }
        });
        settings.validate().map_err(DataFrameError::from_io)?;
        let cache_dir = settings
            .cache_dir
            .clone()
            .or_else(|| {
                opts.scratch_dir
                    .as_deref()
                    .and_then(goose_io::CacheSettings::implicit_cache_dir)
            })
            .filter(|_| !settings.disabled());
        if let Some(dir) = opts.scratch_dir {
            if dir.as_os_str().is_empty() || (dir.exists() && !dir.is_dir()) {
                exn::bail!(DataFrameError::invalid_sql(
                    "scratch_dir must be a directory"
                ));
            }
            let spill = dir.join("spill");
            goose_io::DiskSpillRuntime::reclaim_orphans(&spill).map_err(|e| {
                DataFrameError::invalid_sql(format!("Cannot recover scratch directory: {e}"))
            })?;
            ctx = ctx.with_spill_dir(spill);
        }
        if let Some(dir) = &cache_dir {
            if dir.as_os_str().is_empty() || (dir.exists() && !dir.is_dir()) {
                exn::bail!(DataFrameError::invalid_sql("cache_dir must be a directory"));
            }
            let dir_owned = dir.clone();
            let settings_owned = settings.clone();
            let inner_store: Arc<dyn goose_io::ObjectStore> = Arc::new(
                LocalFileStore::with_policy(ctx.location_policy().local.clone()),
            );
            let io = goose_io::IoGlobalContext::of(&global);
            let cache_host = Arc::clone(&global);
            let cache = goose_io::run_io_for_host(&global, &io, async move {
                CachingObjectStore::open_for_host(
                    cache_host,
                    &dir_owned,
                    &settings_owned,
                    inner_store,
                )
                .await
            })
            .map_err(DataFrameError::from_io)?;
            install_process_cache_in(&io, Arc::new(cache)).map_err(DataFrameError::from_io)?;
        }
        Ok(Arc::new(Self {
            global,
            baseline: Mutex::new(ctx),
            creating: Mutex::default(),
            owns_cache: cache_dir.is_some(),
        }))
    }

    /// Executes SQL in a fresh session and returns the last statement’s result.
    pub fn query(
        self: &Arc<Self>,
        sql: &str,
        params: &[(&str, ScalarValue)],
    ) -> exn::Result<QueryStream, DataFrameError> {
        self.session(SessionOptions::default())?.query(sql, params)
    }

    /// Starts a fluent [`Query`] builder executed in a fresh default session on this database.
    pub fn sql<'a>(self: &'a Arc<Self>, sql: &'a str) -> Query<'a> {
        Query::for_database(self, sql)
    }

    /// Executes SQL in a fresh default session with native Rust parameters via [`IntoParams`].
    pub fn query_with(
        self: &Arc<Self>,
        sql: &str,
        params: impl IntoParams,
    ) -> exn::Result<QueryStream, DataFrameError> {
        self.sql(sql).params(params).execute()
    }

    /// Opens a session with default [`SessionOptions`].
    pub fn default_session(self: &Arc<Self>) -> exn::Result<Session, DataFrameError> {
        self.session(SessionOptions::default())
    }

    /// Builds an embedded database from an engine catalog and execution configuration.
    pub fn from_context(mut ctx: SessionContext) -> Arc<Self> {
        crate::register_allocator_purge_hook();
        ctx.flush_pending_tables();
        let global = ctx.global_context().clone();
        Arc::new(Self {
            baseline: Mutex::new(ctx),
            creating: Mutex::default(),
            global,
            owns_cache: false,
        })
    }

    pub fn session(self: &Arc<Self>, opts: SessionOptions) -> exn::Result<Session, DataFrameError> {
        let mut ctx = self.baseline.lock().fork();
        if let Some(tenant_id) = opts.tenant_id.as_deref() {
            let tenant = TenantTag::new(tenant_id, ctx.tenant().weight())
                .map_err(|e| DataFrameError::invalid_sql(e.to_string()))?;
            ctx = ctx.with_tenant(tenant);
        }
        ctx = ctx.with_session_read_only(opts.read_only);
        let restricted = ctx.is_restricted_runtime();
        if let Some(n) = opts.num_threads {
            ctx.config.num_drivers = n.max(1);
        }
        if let Some(bytes) = opts.memory_limit_bytes {
            ctx.config.memory_limit_bytes = Some(bytes);
            ctx.config.remote_stage_memory_limit_bytes = Some(
                ctx.config
                    .remote_stage_memory_limit_bytes
                    .map_or(bytes, |limit| limit.min(bytes)),
            );
        }
        let state = Arc::new(QueryState::for_host(Arc::clone(&self.global)));
        let posture = match ctx.runtime_context().workspace_posture().cloned() {
            Some(p @ TrustPosture::UntrustedProject { .. }) => p,
            Some(TrustPosture::RemoteUntrusted) => TrustPosture::RemoteUntrusted,
            _ if restricted => TrustPosture::RemoteUntrusted,
            _ => TrustPosture::TrustedHost,
        };
        Ok(Session {
            db: self.clone(),
            table_budget: TableBudget::new(&ctx),
            ctx: Mutex::new(ctx),
            state: Mutex::new(state),
            timeout_ms: opts
                .timeout
                .map(|d| u64::try_from(d.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX)),
            cancel_epoch: AtomicU64::new(0),
            posture,
        })
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        let io = goose_io::IoGlobalContext::of(&self.global);
        io.spill_governor().drain_cleanup();
        if self.owns_cache {
            let io_run = Arc::clone(&io);
            let _ = goose_io::run_io_for_host(&self.global, &io_run, async move {
                close_process_cache_in(&io).await
            });
        }
    }
}

#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionProgressSnapshot {
    pub phase: String,
    pub current_stage: u64,
    pub total_stages: u64,
    pub splits_done: u64,
    pub splits_total: u64,
    pub rows_scanned: u64,
    pub bytes_scanned: u64,
    /// Storage bytes attributed to completed scan ranges, in the same units as the plan.
    pub completed_scan_bytes: u64,
    pub planned_scan_bytes: Option<u64>,
    /// Query executor thread CPU nanoseconds and worker CPU capacity.
    pub cpu: Option<(u64, u64)>,

    pub spilled_bytes: u64,
}

impl ExecutionProgressSnapshot {
    pub fn new(phase: String) -> Self {
        Self {
            phase,
            current_stage: 0,
            total_stages: 0,
            splits_done: 0,
            splits_total: 0,
            rows_scanned: 0,
            bytes_scanned: 0,
            completed_scan_bytes: 0,
            planned_scan_bytes: None,
            cpu: None,
            spilled_bytes: 0,
        }
    }
}

impl Default for ExecutionProgressSnapshot {
    fn default() -> Self {
        Self::new(QueryPhase::Idle.as_str().to_owned())
    }
}

/// Wire-stable query lifecycle phase exposed through `GooseProgress.phase` and
/// [`ExecutionProgressSnapshot::phase`].
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum QueryPhase {
    Idle = 0,
    Planning = 1,
    Running = 2,
    Succeeded = 3,
    Failed = 4,
    Cancelled = 5,
}

impl QueryPhase {
    pub(crate) const fn from_u8(raw: u8) -> Self {
        match raw {
            1 => Self::Planning,
            2 => Self::Running,
            3 => Self::Succeeded,
            4 => Self::Failed,
            5 => Self::Cancelled,
            _ => Self::Idle,
        }
    }

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Planning => "planning",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

/// Progress fields that are read with atomic loads only.
pub(crate) struct ProgressCounters {
    pub(crate) phase: QueryPhase,
    pub(crate) current_stage: u64,
    pub(crate) total_stages: u64,
    pub(crate) splits_done: u64,
    pub(crate) splits_total: u64,
    pub(crate) rows_scanned: u64,
    pub(crate) bytes_scanned: u64,
    pub(crate) spilled_bytes: u64,
}

/// Memory-table bytes still available to the session, published whenever its catalog
/// changes. Progress readers load it without waiting for a running statement, which
/// holds the session context and may hold the database catalog.
struct TableBudget(AtomicU64);

impl TableBudget {
    const UNLIMITED: u64 = u64::MAX;

    fn new(ctx: &SessionContext) -> Self {
        let budget = Self(AtomicU64::new(Self::UNLIMITED));
        budget.publish(ctx);
        budget
    }

    fn publish(&self, ctx: &SessionContext) {
        let remaining = ctx
            .remaining_table_bytes()
            .map_or(Self::UNLIMITED, |bytes| bytes as u64);
        self.0.store(remaining, Ordering::Release);
    }

    fn remaining(&self) -> Option<usize> {
        match self.0.load(Ordering::Acquire) {
            Self::UNLIMITED => None,
            bytes => Some(bytes as usize),
        }
    }
}

pub struct Session {
    posture: TrustPosture,
    db: Arc<Database>,
    ctx: Mutex<SessionContext>,
    state: Mutex<Arc<QueryState>>,
    timeout_ms: Option<u64>,
    cancel_epoch: AtomicU64,
    table_budget: TableBudget,
}

impl Session {
    /// Starts a fluent [`Query`] builder bound to this session.
    pub fn sql<'a>(&'a self, sql: &'a str) -> Query<'a> {
        Query::for_session(self, sql)
    }

    /// Executes SQL on this session with native Rust parameters via [`IntoParams`].
    pub fn query_with(
        &self,
        sql: &str,
        params: impl IntoParams,
    ) -> exn::Result<QueryStream, DataFrameError> {
        self.sql(sql).params(params).execute()
    }

    /// Cancel the most recently started query. Earlier streams retain their own handles.
    pub fn cancel(&self) {
        let state = {
            let current = self.state.lock();
            self.cancel_epoch.fetch_add(1, Ordering::Release);
            current.clone()
        };
        state.cancel();
    }

    pub(crate) fn cancel_epoch(&self) -> u64 {
        self.cancel_epoch.load(Ordering::Acquire)
    }

    /// Reports the current query without waiting for the statement that runs it.
    pub fn progress(&self) -> ExecutionProgressSnapshot {
        let state = self.current_query();
        let counters = state.counters();
        let (completed_scan_bytes, planned_scan_bytes) = state.scans.scan_bytes();
        ExecutionProgressSnapshot {
            completed_scan_bytes,
            planned_scan_bytes,
            cpu: state.scans.query_cpu(),
            phase: counters.phase.as_str().to_owned(),
            total_stages: counters.total_stages,
            current_stage: counters.current_stage,
            splits_done: counters.splits_done,
            splits_total: counters.splits_total,
            rows_scanned: counters.rows_scanned,
            bytes_scanned: counters.bytes_scanned,
            spilled_bytes: counters.spilled_bytes,
        }
    }

    /// Reads the progress counters with atomic loads. Unlike [`Session::progress`], this
    /// skips the scan-plan and CPU ledgers that executor threads update under a lock.
    pub(crate) fn progress_counters(&self) -> ProgressCounters {
        self.current_query().counters()
    }

    /// The generation lock guards only a pointer swap, never planning or execution.
    fn current_query(&self) -> Arc<QueryState> {
        self.state.lock().clone()
    }

    /// Reports whether a statement holds both the session context and the database catalog.
    #[cfg(feature = "test-utils")]
    pub fn statement_holds_catalog_for_test(&self) -> bool {
        self.ctx.try_lock().is_none() && self.db.baseline.try_lock().is_none()
    }

    /// Returns a clone of the session's active workspace specification.
    pub fn workspace(&self) -> WorkspaceSpec {
        self.ctx.lock().workspace().clone()
    }

    pub fn current_catalog(&self) -> Option<String> {
        self.ctx
            .lock()
            .runtime_context()
            .database()
            .map(str::to_owned)
    }

    pub fn current_namespace(&self) -> Option<String> {
        self.ctx
            .lock()
            .runtime_context()
            .namespace()
            .map(str::to_owned)
    }

    /// Reports whether `name` resolves to a catalog table, view, or built-in metadata view
    /// without falling back to ad-hoc file path scanning.
    pub fn catalog_table_exists(&self, name: &str) -> exn::Result<bool, DataFrameError> {
        use goose_sql::SchemaProvider;
        self.ctx
            .lock()
            .catalog_table_exists(name)
            .map_err(DataFrameError::from_sql)
    }

    /// Captures the session catalog before inspecting external mounts without holding session
    /// locks.
    pub fn catalog_metadata(&self) -> CatalogMetadata {
        let snapshot = {
            let mut ctx = self.ctx.lock();
            let shared = self.db.baseline.lock();
            ctx.refresh_shared_catalog(&shared);
            self.table_budget.publish(&ctx);
            ctx.fork()
        };
        snapshot.catalog_metadata()
    }

    /// Marks whether standard input is available to table-reading SQL statements in this session.
    pub fn set_stdin_available(&self, available: bool) {
        self.ctx.lock().set_stdin_available(available);
    }

    /// Sets the write-origin provenance attached to catalog mutations executed in this session.
    pub fn set_write_origin(&self, origin: goose_ir::WriteOriginWire) {
        self.ctx.lock().set_write_origin(origin);
    }

    /// Returns the content digest of the session's active workspace, if any.
    #[cfg(feature = "test-utils")]
    pub fn workspace_digest(&self) -> Option<String> {
        self.ctx.lock().workspace_digest().map(str::to_owned)
    }

    /// Applies `spec` to this session under an explicit `TrustPosture`.
    #[cfg(feature = "test-utils")]
    pub fn apply_workspace(
        &self,
        spec: &goose_lakehouse::workspace::WorkspaceSpec,
        posture: goose_lakehouse::workspace::TrustPosture,
    ) -> exn::Result<(), DataFrameError> {
        self.apply_workspace_with_posture(spec, posture)
    }

    fn apply_workspace_with_posture(
        &self,
        spec: &goose_lakehouse::workspace::WorkspaceSpec,
        posture: goose_lakehouse::workspace::TrustPosture,
    ) -> exn::Result<(), DataFrameError> {
        let mut ctx = self.ctx.lock();
        let _global = self.db.global.enter();
        let shared = self.db.baseline.lock();
        ctx.apply_workspace_with_catalog(spec, posture, Some(&shared))?;
        self.table_budget.publish(&ctx);
        Ok(())
    }

    /// Applies a pre-parsed workspace specification under this session's trust posture.
    pub fn apply_workspace_spec(&self, spec: &WorkspaceSpec) -> exn::Result<(), DataFrameError> {
        self.apply_workspace_with_posture(spec, self.posture.clone())
    }

    pub fn set_workspace(&self, dsl: &str) -> exn::Result<(), DataFrameError> {
        let spec =
            WorkspaceSpec::parse_embedded(dsl, &self.posture).map_err(DataFrameError::from_io)?;
        self.apply_workspace_spec(&spec)
    }

    /// Register session-local batches, inferring the schema from the first batch.
    /// An empty iterator or inconsistent schema leaves the previous table intact.
    pub fn register(
        &self,
        name: &str,
        batches: impl IntoIterator<Item = RowVector>,
    ) -> exn::Result<(), DataFrameError> {
        let name = name.trim();
        if name.is_empty() {
            exn::bail!(DataFrameError::invalid_sql("Table name must not be empty"));
        }
        let _global = self.db.global.enter();
        let mut check = self.ctx.lock().memory_table_budget(name);
        let mut rows = Vec::<RowVector>::new();
        for batch in batches {
            if rows
                .first()
                .is_some_and(|first| !first.schema.same_layout(&batch.schema))
                || batch
                    .selection
                    .as_ref()
                    .is_some_and(|s| s.len() != batch.num_rows)
            {
                exn::bail!(DataFrameError::new(
                    ErrorCode::TypeMismatch,
                    "Inconsistent table batch"
                ));
            }
            SessionContext::validate_memory_batch(&batch, &batch.schema)?;
            let batch = batch.into_compact();
            check(&batch).map_err(DataFrameError::from_io)?;
            rows.push(batch);
        }
        let first = rows
            .first()
            .ok_or_else(|| DataFrameError::invalid_sql("Expected at least one table batch"))?;
        let source = Arc::new(goose_io::MemoryTableSource::new(
            name,
            (*first.schema).clone(),
            rows,
        ));
        // The iterator may have modified the session while producing batches.
        let mut ctx = self.ctx.lock();
        ctx.check_memory_table_size(name, source.batches())?;
        ctx.register_table(name, source);
        self.table_budget.publish(&ctx);
        Ok(())
    }

    /// Takes ownership of an Arrow C Stream, including its release callback.
    ///
    /// # Safety
    /// The stream and its callbacks must satisfy the Arrow C Stream Interface.
    pub unsafe fn import_arrow_stream(
        &self,
        name: &str,
        mut stream: ArrowArrayStream,
    ) -> exn::Result<(), DataFrameError> {
        let name = name.trim();
        if name.is_empty() {
            exn::bail!(DataFrameError::invalid_sql("Table name must not be empty"));
        }
        let _global = self.db.global.enter();
        let check = self.ctx.lock().memory_table_budget(name);
        // SAFETY: The caller guarantees the stream contract and transfers ownership.
        let (schema, batches) =
            unsafe { goose_io::arrow_ffi::import_arrow_stream_checked(&mut stream, check) }
                .map_err(DataFrameError::from_io)?;

        // Callbacks may have changed the session catalog while producing batches.
        let mut ctx = self.ctx.lock();
        ctx.check_memory_table_size(name, &batches)?;
        ctx.register_memory(name, schema, batches);
        self.table_budget.publish(&ctx);
        Ok(())
    }

    /// Returns the memory-table budget published when the session catalog last changed.
    pub(crate) fn remaining_table_bytes(&self) -> Option<usize> {
        self.table_budget.remaining()
    }

    pub(crate) fn query_binding_budget(
        &self,
    ) -> impl FnMut(&RowVector) -> exn::Result<(), goose_io::IoError> + use<> {
        self.ctx.lock().memory_table_budget("")
    }
}

#[cfg(feature = "test-utils")]
impl Database {
    pub fn global_for_test(&self) -> &Arc<GlobalContext> {
        &self.global
    }

    pub fn baseline_location_policy_for_test(&self) -> LocationPolicy {
        self.baseline.lock().location_policy().clone()
    }

    pub fn baseline_memory_limit_bytes_for_test(&self) -> Option<usize> {
        self.baseline.lock().config.memory_limit_bytes
    }
}

#[cfg(feature = "test-utils")]
impl Session {
    pub fn tenant_for_test(&self) -> TenantTag {
        self.ctx.lock().tenant().clone()
    }

    pub fn posture_for_test(&self) -> TrustPosture {
        self.posture.clone()
    }

    pub fn database_for_test(&self) -> &Arc<Database> {
        &self.db
    }

    pub fn remaining_table_bytes_for_test(&self) -> Option<usize> {
        self.remaining_table_bytes()
    }
}
