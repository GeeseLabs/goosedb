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
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionProfile;
use goose_exec::StreamCancelHandle;
use goose_io::ArrowArrayStream;
use goose_io::LocationPolicy;
use goose_io::caching::CachingObjectStore;
use goose_io::caching::LocalFileStore;
use goose_io::caching::close_process_cache;
use goose_io::caching::install_process_cache;
use goose_io::workspace::CatalogSpec;
use goose_io::workspace::TrustPosture;
use goose_io::workspace::WorkspaceSpec;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TenantTag;
use goose_sql::SqlStatement;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use parking_lot::Mutex;

use crate::DataFrameError;
use crate::context::SessionContext;
use crate::context::SqlOutput;
use crate::stream::PlannedQuery;
use crate::stream::RecordBatchStream;

#[non_exhaustive]
pub struct DatabaseOptions {
    #[doc(hidden)]
    pub workspace: Option<WorkspaceSpec>,
    pub workspace_dsl: Option<String>,
    pub scratch_dir: Option<PathBuf>,
    #[doc(hidden)]
    pub cache_settings: Option<goose_io::CacheSettings>,
    pub num_threads: Option<usize>,
    pub memory_limit_bytes: Option<usize>,
    pub allow_local_paths: bool,
    pub allowed_local_roots: Vec<PathBuf>,
    pub location_policy: Option<LocationPolicy>,
    #[doc(hidden)]
    pub trust_posture: Option<TrustPosture>,
}

impl DatabaseOptions {
    pub fn new() -> Self {
        Self::default()
    }

    #[doc(hidden)]
    pub fn with_workspace(mut self, workspace: WorkspaceSpec) -> Self {
        self.workspace = Some(workspace);
        self
    }

    pub fn with_workspace_dsl(mut self, dsl: impl Into<String>) -> Self {
        self.workspace_dsl = Some(dsl.into());
        self
    }

    pub fn with_scratch_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.scratch_dir = Some(dir.into());
        self
    }

    #[doc(hidden)]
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

    #[doc(hidden)]
    pub fn with_trust_posture(mut self, posture: TrustPosture) -> Self {
        self.trust_posture = Some(posture);
        self
    }
}

impl Default for DatabaseOptions {
    fn default() -> Self {
        Self {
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

/// Names and schemas for local catalog completion. Each name retains its SQL identifier components.
#[doc(hidden)]
#[derive(Default)]
pub struct CatalogMetadata {
    pub databases: Vec<String>,
    pub tables: std::collections::BTreeMap<Vec<String>, Schema>,
}

pub struct Database {
    global: Arc<GlobalContext>,
    baseline: Mutex<SessionContext>,
    owns_cache: bool,
}

impl Database {
    pub fn open(
        uri_or_path: &str,
        opts: DatabaseOptions,
    ) -> exn::Result<Arc<Self>, DataFrameError> {
        crate::register_allocator_purge_hook();
        let global = goose_vector::ContainerMemory::fork_database_host(&GlobalContext::current());
        let _scope = global.enter();
        let memory_limit_bytes = opts
            .memory_limit_bytes
            .or_else(|| global.default_memory_limit_bytes());
        let mut config = ExecutionConfig::default().with_memory_limit_bytes(memory_limit_bytes);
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
        let mut ctx = SessionContext::with_config(config).with_location_policy(policy);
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
                let mount = goose_io::mounts::MountSpec::new(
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
            let defaults = goose_io::CacheSettings::default();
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
            let cache = goose_io::run_io(async move {
                CachingObjectStore::open(&dir_owned, &settings_owned, inner_store).await
            })
            .map_err(DataFrameError::from_io)?;
            install_process_cache(Arc::new(cache)).map_err(DataFrameError::from_io)?;
        }
        Ok(Arc::new(Self {
            global,
            baseline: Mutex::new(ctx),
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

    /// Builds an embedded database from an engine catalog and execution configuration.
    #[doc(hidden)]
    pub fn from_context(mut ctx: SessionContext) -> Arc<Self> {
        ctx.flush_pending_tables();
        let global = ctx.global_context().clone();
        Arc::new(Self {
            baseline: Mutex::new(ctx),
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
            ctx.config = ctx.config.with_num_drivers(n);
        }
        if let Some(bytes) = opts.memory_limit_bytes {
            ctx.config.memory_limit_bytes = Some(bytes);
            ctx.config.remote_stage_memory_limit_bytes = Some(
                ctx.config
                    .remote_stage_memory_limit_bytes
                    .map_or(bytes, |limit| limit.min(bytes)),
            );
        }
        let state = Arc::new(QueryState::default());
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
        if self.owns_cache {
            let _scope = self.global.enter();
            let _ = goose_io::run_io(close_process_cache());
        }
    }
}

#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionProgressSnapshot<P = String> {
    pub phase: P,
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

impl<P> ExecutionProgressSnapshot<P> {
    pub fn new(phase: P) -> Self {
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

impl Default for ExecutionProgressSnapshot<String> {
    fn default() -> Self {
        Self::new("idle".to_owned())
    }
}

const PHASES: [&str; 6] = [
    "idle",
    "planning",
    "running",
    "succeeded",
    "failed",
    "cancelled",
];

/// Progress fields that are read with atomic loads only.
pub(crate) struct ProgressCounters {
    pub(crate) phase: u8,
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

struct QueryState {
    deadline: goose_vector::QueryDeadline,
    stream: Mutex<Option<RecordBatchStream>>,
    active: Arc<Mutex<Option<StreamCancelHandle>>>,
    phase: AtomicU8,
    cancel: Arc<AtomicBool>,
    scans: ScanByteBudget,
    spilled: AtomicU64,
    stages: AtomicU64,
}

impl Default for QueryState {
    fn default() -> Self {
        let cancel = Arc::<AtomicBool>::default();
        Self {
            deadline: goose_vector::QueryDeadline::current(),
            stream: Mutex::new(None),
            active: Arc::default(),
            phase: 0.into(),
            scans: ScanByteBudget::tracked_with_cancellation(None, Some(cancel.clone())),
            cancel,
            spilled: 0.into(),
            stages: 0.into(),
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
            phase: PHASES[usize::from(counters.phase)].to_owned(),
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
    #[doc(hidden)]
    pub fn statement_holds_catalog_for_test(&self) -> bool {
        self.ctx.try_lock().is_none() && self.db.baseline.try_lock().is_none()
    }

    #[doc(hidden)]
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

    /// Captures the session catalog before inspecting external mounts without holding session
    /// locks.
    #[doc(hidden)]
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

    #[doc(hidden)]
    pub fn set_stdin_available(&self, available: bool) {
        self.ctx.lock().set_stdin_available(available);
    }

    #[doc(hidden)]
    pub fn workspace_digest(&self) -> Option<String> {
        self.ctx.lock().workspace_digest().map(str::to_owned)
    }

    #[doc(hidden)]
    pub fn apply_workspace(
        &self,
        spec: &goose_io::workspace::WorkspaceSpec,
        posture: goose_io::workspace::TrustPosture,
    ) -> exn::Result<(), DataFrameError> {
        let mut ctx = self.ctx.lock();
        let _global = self.db.global.enter();
        let _tenant = ctx.tenant().enter();
        let shared = self.db.baseline.lock();
        ctx.apply_workspace_with_catalog(spec, posture, Some(&shared))?;
        self.table_budget.publish(&ctx);
        Ok(())
    }

    #[doc(hidden)]
    pub fn set_workspace(&self, spec: &WorkspaceSpec) -> exn::Result<(), DataFrameError> {
        self.apply_workspace(spec, self.posture.clone())
    }

    pub fn apply_workspace_text(&self, text: &str) -> exn::Result<(), DataFrameError> {
        let spec =
            WorkspaceSpec::parse_embedded(text, &self.posture).map_err(DataFrameError::from_io)?;
        self.set_workspace(&spec)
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
            batch
                .validate_schema(&batch.schema)
                .map_err(|e| DataFrameError::new(e.code, e.message.clone()))?;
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
        let mut ctx = self.ctx.lock();
        let _global = self.db.global.enter();
        let _tenant = ctx.tenant().enter();
        // SAFETY: The caller guarantees the stream contract and transfers ownership.
        let registered = unsafe { ctx.register_arrow_c_stream(name, &mut stream) };
        self.table_budget.publish(&ctx);
        registered
    }

    pub fn query(
        &self,
        sql: &str,
        params: &[(&str, ScalarValue)],
    ) -> exn::Result<QueryStream, DataFrameError> {
        self.query_with_tables(sql, params, Vec::new(), self.cancel_epoch(), None)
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
            if ctx.catalog().contains_key(&table.name) {
                continue;
            }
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
        let _deadline = goose_vector::QueryDeadline::after_ms(timeout).enter();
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
        state.phase.store(1, Ordering::Release);
        let budget = state.scans.clone();
        let _scan = budget.enter();
        budget.set_cpu_capacity(ctx.config.num_drivers);
        let old_budget = std::mem::replace(&mut ctx.config.scan_byte_budget, budget);
        let old_deadline = std::mem::replace(
            &mut ctx.config.query_deadline,
            goose_vector::QueryDeadline::current(),
        );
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
        let mut execute = |range: std::ops::Range<usize>, scoped| {
            let bound = bind_params(&sql[range.clone()], params)
                .map_err(|e| DataFrameError::remap_sql(e, sql, |s| s.offset(range.start)))?;
            guard.ctx.config.query_hash =
                flow_active.then(|| goose_exec::flow::hash_query_text(&bound.sql));
            self.execute_one(guard.ctx, &state, &bound.sql, scoped)
                .map_err(|e| {
                    DataFrameError::remap_sql(e, sql, |s| {
                        bound.original_span(s).offset(range.start)
                    })
                })
        };
        for range in prior {
            let (mut stream, _, _) = execute(range, false)?;
            state.start_pull(|| stream.try_for_each(|batch| batch.map(drop)))?;
        }
        let (stream, explain, eager) = execute(last, scoped)?;
        if eager {
            state.phase.store(3, Ordering::Release);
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
            let tightened_deadline = goose_vector::QueryDeadline::earliest(
                ctx.config.query_deadline,
                goose_vector::QueryDeadline::after_ms(limits.timeout_ms),
            );
            ctx.config.query_deadline = tightened_deadline;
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
        let statement = ctx.bound_sql(sql)?;
        drop(shared);
        if scoped && !matches!(&statement, SqlStatement::Query(_)) {
            exn::bail!(DataFrameError::invalid_sql(
                "Table bindings apply to a read query"
            ));
        }
        state.stages.store(1, Ordering::Release);
        state.phase.store(2, Ordering::Release);
        state.check_running()?;
        match statement {
            SqlStatement::Query(plan) => {
                let stream = PlannedQuery {
                    ctx,
                    plan,
                    sink: None,
                }
                .prepare_lazy_stream()?;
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
                    } => (schema, batches, profile, None),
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

struct QuerySetup<'a> {
    ctx: &'a mut SessionContext,
    state: &'a QueryState,
    /// Absent when the context is a fork that carries per-query table bindings.
    table_budget: Option<&'a TableBudget>,
    old_cancel: Option<Arc<AtomicBool>>,
    old_budget: ScanByteBudget,
    old_deadline: goose_vector::QueryDeadline,
    old_query_hash: Option<String>,
    armed: bool,
}

impl Drop for QuerySetup<'_> {
    fn drop(&mut self) {
        self.ctx.query_pool = None;
        self.ctx.cancel_flag = self.old_cancel.take();
        self.ctx.config.scan_byte_budget = std::mem::take(&mut self.old_budget);
        self.ctx.config.query_deadline = self.old_deadline;
        self.ctx.config.query_hash = self.old_query_hash.take();
        if let Some(budget) = self.table_budget {
            budget.publish(self.ctx);
        }
        if self.armed {
            let cancelled = self.state.cancel.load(Ordering::Acquire);
            self.state
                .phase
                .store(if cancelled { 5 } else { 4 }, Ordering::Release);
        }
    }
}

impl QueryState {
    fn check_running(&self) -> exn::Result<(), DataFrameError> {
        if self.cancel.load(Ordering::Acquire) {
            exn::bail!(DataFrameError::new(ErrorCode::Cancelled, "Query cancelled"));
        }
        if self.deadline.remaining_ns() == Some(0) {
            exn::bail!(DataFrameError::new(
                ErrorCode::Timeout,
                "Query deadline expired"
            ));
        }
        Ok(())
    }

    fn cancel(&self) {
        self.cancel.store(true, Ordering::Release);
        let active = self.active.lock().clone();
        if let Some(handle) = active {
            handle.request_cancel();
        }
        let _ = self
            .phase
            .compare_exchange(2, 5, Ordering::AcqRel, Ordering::Acquire);
    }

    fn start_pull<T>(&self, pull: impl FnOnce() -> T) -> T {
        StreamCancelHandle::with_registration(self.cancel.clone(), self.active.clone(), pull)
    }

    fn counters(&self) -> ProgressCounters {
        let (splits_total, splits_done, rows_scanned, bytes_scanned) =
            self.scans.progress().unwrap_or_default();
        let terminal_stages = self.stages.load(Ordering::Acquire);
        let (current, total, spilled) = self.scans.stage_progress();
        ProgressCounters {
            phase: self.phase.load(Ordering::Acquire),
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

fn bind_params<'a>(
    sql: &'a str,
    params: &[(&str, ScalarValue)],
) -> exn::Result<goose_sql::BoundSql<'a>, DataFrameError> {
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
    if !sql.contains(['$', ':']) {
        return Ok(goose_sql::BoundSql::borrowed(sql));
    }
    goose_sql::bind_named_literals_mapped(sql, |name| {
        let value = values.get(name).ok_or_else(|| {
            goose_sql::SqlError::invalid_sql(format!("Missing parameter '{name}'"))
        })?;
        let ty = match value.data_type() {
            DataType::Null => return Ok("NULL".into()),
            DataType::Boolean => "BOOLEAN",
            DataType::Int8 => "TINYINT",
            DataType::Int16 => "SMALLINT",
            DataType::Int32 => "INTEGER",
            DataType::Int64 => "BIGINT",
            DataType::UInt8 => "UINT8",
            DataType::UInt16 => "UINT16",
            DataType::UInt32 => "UINT32",
            DataType::UInt64 => "UINT64",
            DataType::Float32 => "REAL",
            DataType::Float64 => "DOUBLE",
            DataType::Date32 => "DATE",
            DataType::TimestampMicros => "TIMESTAMP",
            DataType::Utf8 => "VARCHAR",
            DataType::Variant => "VARIANT",
            DataType::Binary => "BINARY",
            DataType::Decimal(p, s) => {
                goose_ir::decimal::decimal_type(p.into(), s.into())
                    .map_err(|e| goose_sql::SqlError::invalid_sql(e.to_string()))?;
                &format!("DECIMAL({p},{s})")
            }
            other => {
                return Err(goose_sql::SqlError::invalid_sql(format!(
                    "Unsupported parameter type {other}"
                ))
                .into());
            }
        };
        if matches!(value, ScalarValue::Null(_)) {
            return Ok(format!("CAST(NULL AS {ty})"));
        }
        let text = value.to_string();
        if matches!(value, ScalarValue::Binary(_)) {
            return Ok(format!("unhex('{}')", &text[2..]));
        }
        if matches!(value, ScalarValue::Int64(n) if *n >= 0)
            || matches!(value, ScalarValue::Boolean(_))
        {
            return Ok(text);
        }
        let literal = text.replace('\'', "''");
        if matches!(value, ScalarValue::Utf8(_)) {
            return Ok(format!("'{literal}'"));
        }
        if matches!(value, ScalarValue::Variant(_)) {
            return Ok(format!("parse_json('{literal}')"));
        }
        Ok(format!("CAST('{literal}' AS {ty})"))
    })
    .map_err(DataFrameError::from_sql)
}

pub struct QueryStream {
    tracks_progress: bool,
    tenant: TenantTag,
    pool: Arc<goose_exec::MemoryPool>,
    schema: Schema,
    finished: bool,
    profile: Option<ExecutionProfile>,
    explain: Option<String>,
    db: Arc<Database>,
    state: Arc<QueryState>,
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
    fn finish(&mut self, phase: u8) {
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
            self.state.phase.store(phase, Ordering::Release);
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
            profile,
        })
    }
    #[doc(hidden)]
    pub fn collect_with_profile(
        mut self,
    ) -> exn::Result<(Vec<RowVector>, ExecutionProfile), DataFrameError> {
        let mut collector = goose_exec::engine::BoundedBatchCollector::new(self.pool.clone());
        while let Some(batch) = self.next_batch()? {
            if let Err(error) = collector.extend([batch]) {
                self.finish(4);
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
            let item = self
                .state
                .start_pull(|| self.state.stream.lock().as_mut().and_then(Iterator::next));
            // Cancellation or timeout can occur during a blocking pull.
            if self.tracks_progress {
                self.state.check_running()?;
            }
            item.transpose()
        };
        let item = pull().transpose();
        match &item {
            None => self.finish(3),
            Some(Err(e)) => self.finish(if e.code == ErrorCode::Cancelled { 5 } else { 4 }),
            Some(Ok(_)) => {}
        }
        item
    }
}

impl Drop for QueryStream {
    fn drop(&mut self) {
        self.finish(5);
    }
}

mod placement {
    //! Decide where to bind an entire statement before resolving any physical table.
    use goose_io::workspace::RemoteRoute;
    use goose_sql::StatementSource;

    use super::*;

    /// EXPLAIN PLACEMENT belongs to the client session. It never runs the target SQL.
    pub(super) fn explain_target(sql: &str) -> Option<&str> {
        let mut rest = goose_sql::strip_leading_sql_comments(sql);
        for keyword in ["explain", "placement"] {
            let (word, tail) = rest.split_at_checked(keyword.len())?;
            if !word.eq_ignore_ascii_case(keyword)
                || tail.starts_with(|c: char| c.is_alphanumeric() || c == '_')
            {
                return None;
            }
            rest = goose_sql::strip_leading_sql_comments(tail);
        }
        Some(rest)
    }

    impl Session {
        /// Return the remote compute binding or None for local execution.
        /// The caller owns the HTTP transport and credentials.
        #[doc(hidden)]
        pub fn remote_route(&self, sql: &str) -> exn::Result<Option<RemoteRoute>, DataFrameError> {
            resolve(&self.ctx.lock(), sql)
        }

        /// Prepare SQL and the wire `WorkspaceSpec` for a resolved remote route:
        /// expands deferred remote workspace views and qualifies unqualified references
        /// using `defaults.catalog` so standard queries do not require `workspace:override`.
        #[doc(hidden)]
        pub fn prepare_remote_sql(
            &self,
            sql: &str,
            route: &RemoteRoute,
        ) -> exn::Result<(String, WorkspaceSpec), DataFrameError> {
            let ctx = self.ctx.lock();
            let spec = ctx.workspace();
            let known_catalogs: std::collections::BTreeSet<String> =
                spec.catalogs.keys().cloned().collect();
            let session_tables: std::collections::BTreeSet<String> =
                ctx.catalog().keys().cloned().collect();
            let remote_views: std::collections::BTreeMap<String, String> = ctx
                .remote_views()
                .iter()
                .filter(|v| v.endpoint == route.endpoint && v.auth == route.auth)
                .map(|v| (v.name.clone(), v.sql.clone()))
                .collect();
            let prepared = goose_sql::prepare_remote_sql(
                sql,
                &goose_sql::RemoteRewriteContext {
                    default_db: route.workspace.defaults.catalog.as_deref(),
                    known_catalogs: &known_catalogs,
                    session_tables: &session_tables,
                    remote_views: &remote_views,
                },
            )
            .map_err(DataFrameError::from_sql)?;
            let mut wire_workspace = route.workspace.clone();
            if prepared.default_db_applied {
                wire_workspace.defaults.catalog = None;
            }
            Ok((prepared.sql, wire_workspace))
        }

        pub(super) fn explain_placement(
            &self,
            target: &str,
        ) -> exn::Result<QueryStream, DataFrameError> {
            if target.is_empty() {
                exn::bail!(DataFrameError::invalid_sql(
                    "Missing statement after EXPLAIN PLACEMENT"
                ));
            }
            let ctx = self.ctx.lock();
            let route = resolve(&ctx, target)?;
            let json = WorkspaceSpec::placement_json(route.as_ref());
            let (batches, schema) = crate::context::single_utf8_batch("placement", &json)?;
            // Introspection must not interrupt a prior query or replace its progress.
            let state = Arc::new(QueryState::default());
            *state.stream.lock() = Some(RecordBatchStream::collected(
                schema.clone(),
                batches,
                ExecutionProfile::default(),
            ));
            Ok(QueryStream {
                tracks_progress: false,
                tenant: ctx.tenant().clone(),
                pool: ctx.config.memory_limit_bytes.map_or_else(
                    goose_exec::MemoryPool::unbounded,
                    goose_exec::MemoryPool::new,
                ),
                schema,
                finished: false,
                profile: None,
                explain: None,
                db: self.db.clone(),
                state,
            })
        }
    }

    pub(super) fn resolve(
        ctx: &SessionContext,
        sql: &str,
    ) -> exn::Result<Option<RemoteRoute>, DataFrameError> {
        let spec = ctx.workspace();
        if !spec.catalogs.values().any(|m| m.remote_target().is_some())
            || explain_target(sql).is_some()
        {
            return Ok(None);
        }
        let sources = goose_sql::statement_sources(sql).map_err(DataFrameError::from_sql)?;
        let default = spec
            .defaults
            .catalog
            .as_deref()
            .and_then(|n| n.split('.').next());
        let mut local = false;
        let mut target_route: Option<(String, Option<String>)> = None;
        let mut read_only_catalog: Option<String> = None;
        for source in &sources.sources {
            // Deferred remote views route to their backing remote catalog.
            if let StatementSource::Table(parts) = source
                && let [name] = parts.as_slice()
                && !ctx.catalog().contains_key(name)
                && let Some(rv) = ctx
                    .remote_views()
                    .iter()
                    .find(|v| v.name == *name || v.name.eq_ignore_ascii_case(name))
            {
                if let Some(ro) = &rv.read_only_catalog {
                    read_only_catalog = Some(ro.clone());
                }
                let target = (rv.endpoint.clone(), rv.auth.clone());
                if target_route
                    .replace(target.clone())
                    .is_some_and(|other| other != target)
                {
                    exn::bail!(DataFrameError::invalid_sql(
                        "Query spans multiple remote catalog targets. Run each part separately"
                    ));
                }
                continue;
            }
            // Session tables shadow the default catalog. Explicit mount names
            // take precedence over namespaces of the default catalog.
            let catalog = match source {
                StatementSource::Local => None,
                StatementSource::Catalog(name) => name.as_deref().or(default),
                StatementSource::Table(parts) => match parts.as_slice() {
                    [name]
                        if ctx.catalog().contains_key(name) || name.contains(['/', '\\', ':']) =>
                    {
                        None
                    }
                    [_] => default,
                    [name, _] if name == "information_schema" || name == "sample" => None,
                    [name, _] if !spec.catalogs.contains_key(name) => default,
                    [name, _] | [name, _, _] => Some(name.as_str()),
                    _ => None,
                },
            };
            let Some((name, binding, (endpoint, auth))) = catalog.and_then(|name| {
                let binding = spec.catalogs.get(name)?;
                Some((name, binding, binding.remote_target()?))
            }) else {
                local = true;
                continue;
            };
            if binding.is_read_only() {
                read_only_catalog = Some(name.to_owned());
            }
            let target = (
                endpoint.trim_end_matches('/').to_owned(),
                auth.filter(|a| *a != "none").map(str::to_owned),
            );
            if target_route
                .replace(target.clone())
                .is_some_and(|other| other != target)
            {
                exn::bail!(DataFrameError::invalid_sql(
                    "Query spans multiple remote catalog targets. Run each part separately"
                ));
            }
        }
        if local && target_route.is_some() {
            exn::bail!(DataFrameError::invalid_sql(
                "Query mixes local and remote sources. No data was transferred. Run each part separately"
            ));
        }
        if !sources.read_only && target_route.is_some() {
            if ctx.is_read_only() {
                exn::bail!(DataFrameError::access_denied(
                    "The session or workspace is read-only"
                ));
            }
            if let Some(name) = read_only_catalog {
                exn::bail!(DataFrameError::access_denied(format!(
                    "Remote catalog '{name}' is read-only. Set read_only = false on [catalogs.{name}] to allow writes"
                )));
            }
        }
        Ok(target_route.map(|(endpoint, auth)| spec.remote_route(&endpoint, auth.as_deref())))
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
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
#[doc(hidden)]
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

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn bind_params_for_test<'a>(
    sql: &'a str,
    params: &[(&str, ScalarValue)],
) -> exn::Result<std::borrow::Cow<'a, str>, DataFrameError> {
    bind_params(sql, params).map(|bound| bound.sql)
}
