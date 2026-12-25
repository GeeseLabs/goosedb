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

//! Stateless SQL coordination, session overlays, worker routing, and protocol gateways.

pub mod authz;
pub use authz::CatalogAccessPolicy;
pub use authz::CatalogAccessRule;
pub use authz::CatalogPolicyAuthorizer;
pub use authz::TableAccess;
pub use authz::TableAuthorizer;
pub use authz::TableResource;
pub mod catalog;
pub mod cluster;
mod direct;
pub mod error;
mod execution;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod fuzzing;
pub mod history;
pub mod jobs;
pub mod notebooks;
pub use error::ControlError;
pub use error::ErrorEnvelope;
pub use goose_sql::ContextStatement;
pub use goose_sql::PreparedRemoteSql;
pub use goose_sql::RemoteRewriteContext;
pub use goose_sql::parse_context_sql;
pub use goose_sql::prepare_remote_sql;
pub use goose_sql::split_sql_prefix;
pub use goose_sql::split_sql_statement_ranges;
pub use goose_sql::split_sql_statements;
pub use goose_sql::validate_read_only_sql;
pub use goose_sql::validate_sql_syntax;
pub use jobs::AuthState;
pub use jobs::BearerToken;
pub use jobs::ClusterTokens;
pub use jobs::DEFAULT_MAX_INPUT_BYTES;
pub use jobs::DEFAULT_MAX_INPUT_ROWS;
pub use jobs::JobLimits;
pub use jobs::JobManager;
pub use jobs::JobOptions;
pub use jobs::JobRecord;
pub use jobs::JobRequest;
pub use jobs::JobState;
pub use jobs::JobStore;
pub use jobs::JobStoreTier;
pub use jobs::MemoryJobStore;
pub use notebooks::SourceVersionDriftDto;
pub use notebooks::SourceVersionDto;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod catalog_refresh;
#[cfg(not(feature = "test-utils"))]
mod catalog_refresh;
mod http_client;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod http_protocol;
#[cfg(not(feature = "test-utils"))]
mod http_protocol;
pub mod http_server;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod local_admission;
#[cfg(not(feature = "test-utils"))]
mod local_admission;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod metrics;
#[cfg(not(feature = "test-utils"))]
mod metrics;
pub mod pgwire;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod planning;
#[cfg(not(feature = "test-utils"))]
mod planning;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod pool;
#[cfg(not(feature = "test-utils"))]
mod pool;
pub mod profile_v1;
pub mod result_cache;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod routing;
#[cfg(not(feature = "test-utils"))]
mod routing;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod worker_bootstrap;
#[cfg(not(feature = "test-utils"))]
mod worker_bootstrap;
pub mod worker_channel;
pub mod workspace_api;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

pub use catalog::CatalogView;
pub use catalog::ControlCatalog;
pub use catalog::FieldDto;
pub use catalog::FileDiagnosticDto;
pub use catalog::IcebergSnapshotDto;
pub use catalog::SMALL_FILE_THRESHOLD_BYTES;
pub use catalog::TableKind;
pub use catalog::TableMaintenanceReport;
pub use catalog::TableRecord;
pub use cluster::BUILD_VERSION;
pub use cluster::ClusterMetrics;
pub use cluster::ClusterSnapshot;
pub use cluster::ClusterState;
pub use cluster::DEFAULT_SCALE_OUT_THRESHOLD_BYTES;
pub use cluster::ENGINE_VERSION;
pub use cluster::GIT_SHA;
pub use cluster::WORKER_PROTOCOL_VERSION;
pub use cluster::WorkerEntry;
pub use cluster::WorkerLifecycleState;
pub use cluster::estimate_logical_scan_bytes;
pub use cluster::estimate_physical_scan_bytes;
use fastant::Instant;
use goose_dataframe::SessionContext;
pub use goose_dataframe::context::OptimizeOptions;
use goose_exec::Coordinator;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::PhysicalPlanner;
use goose_io::ParquetEncodeReport;
use goose_io::SinkCommitSummary;
use goose_ir::ErrorCode;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_sql::SchemaProvider;
use goose_sql::SinkTableTarget;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;
use goose_vector::RowVector;
pub use history::MetricsDto;
pub use history::ProfileNodeDto;
pub use history::QueryHistory;
pub use history::QueryRecord;
pub use history::QueryStatus;
pub use history::RboTraceDto;
pub use history::RoutingMode;
pub use history::ShuffleProfileDto;
pub use history::aggregate_bytes_scanned;
pub use history::batches_to_json_rows;
pub use history::execution_profile_to_dto;
pub use history::metrics_to_dto;
pub use history::now_epoch_ms;
pub use history::profile_node_to_dto;
pub use history::rbo_trace_to_dtos;
pub use history::scalar_to_json;
pub use http_client::HttpResponse;
pub use http_client::http_post_json;
pub use http_client::http_request;
pub use http_client::http_request_with_timeout;
pub use http_server::HttpControlServer;
pub use http_server::LocalDataFile;
pub use http_server::LocalFilesResponse;
pub use http_server::scan_local_data_files;
pub use pgwire::PgWireServer;
pub use pool::PoolConfig;
pub use pool::PoolGuard;
pub use result_cache::ResultCacheConfig;
pub use result_cache::ResultCacheStats;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
pub use worker_bootstrap::WorkerBootstrapDto;
pub use worker_bootstrap::detect_advertise_host;
pub use worker_bootstrap::discover_worker_bootstrap;
pub use worker_bootstrap::format_host_port;
pub use worker_bootstrap::is_usable_advertise_ip;
pub use worker_bootstrap::parse_coordinator_urls;
pub use workspace_api::LocalWorkspaceSource;
pub use workspace_api::PutWorkspaceRequest;
pub use workspace_api::PutWorkspaceResponse;
pub use workspace_api::REDACTED_SECRET_PLACEHOLDER;
pub use workspace_api::RemoteWorkspaceSource;
pub use workspace_api::WorkspaceCandidateCheck;
pub use workspace_api::WorkspaceChangeDto;
pub use workspace_api::WorkspaceDocumentResponse;
pub use workspace_api::WorkspaceLoad;
pub use workspace_api::WorkspaceSource;
pub use workspace_api::WorkspaceSourceDocument;
pub use workspace_api::WorkspaceValidator;
pub use workspace_api::workspace_sha256_hex;

#[derive(Clone)]
pub struct ControlPlaneConfig {
    pub allow_local_paths: bool,
    pub allowed_local_roots: Vec<PathBuf>,
    pub location_grants: Vec<goose_io::policy::LocationGrant>,
    pub cors_allow_origins: Vec<String>,
    pub mode: String,
    /// Host explicitly advertised to direct workers for shared query scan budgets.
    pub coordinator_advertise_host: Option<String>,
    pub scale_out_threshold_bytes: u64,
    pub num_threads: usize,
    pub max_history: usize,
    pub warehouse_dir: Option<PathBuf>,
    /// Optional unified warehouse location URI (`./lake`, `file:///...`, `s3://bucket/lake`,
    /// `gs://...`, `az://...`) used for unqualified `CREATE TABLE` / `CTAS` targets.
    pub warehouse_location: Option<String>,
    /// Default scoped storage credentials used for remote object-storage sinks, discovery, and
    /// compaction when a table does not carry its own vended grants.
    pub default_storage_credentials: goose_io::credentials::StorageCredentials,
    /// Local coordinator memory ceiling. Each remote worker has an independent budget.
    pub memory_limit_bytes: Option<usize>,
    /// Distributed shuffle transfer strategy (`Auto` / `DirectTcp` / `ObjectStore`).
    pub shuffle_mode: goose_exec::ShuffleMode,
    /// Inter-worker TCP shuffle wire compression policy (`Auto` / `Always` / `Never`).
    pub shuffle_wire_compression: goose_exec::ShuffleWireCompression,
    /// Optional object-store shuffle root URI (e.g. `s3://bucket/_goose_shuffle`). When `None`
    /// and `warehouse_location` is a remote URI, defaults to
    /// `<warehouse_location>/_goose_shuffle`.
    pub shuffle_uri: Option<String>,
    /// Optional operator-only storage credentials used exclusively for distributed object-store
    /// shuffle. Never exposed to user SQL sessions or catalog mounts.
    pub shuffle_credentials: Option<goose_io::credentials::StorageCredentials>,
    pub state_credentials: Option<goose_io::credentials::StorageCredentials>,
    /// Optional explicit local spill directory (`<scratch_dir>/spill`) enabling external operator
    /// spill (`Sort`, `HashAgg`, `HashJoin`). `None` by default (100% zero-disk).
    pub spill_dir: Option<PathBuf>,
    /// Optional remote object-store spill root URI (e.g. `s3://bucket/_goose_spill`) enabling
    /// tiered or diskless remote operator spill.
    pub remote_spill_uri: Option<String>,
    /// Optional slow-query logging threshold in milliseconds. Completed queries whose wall time
    /// meets or exceeds this threshold emit a structured warning and increment
    /// `goose_slow_queries_total`.
    pub slow_query_threshold_ms: Option<u64>,
    /// Optional local directory exposed to the workbench file browser (`GET /api/v1/local-files`).
    pub local_files_root: Option<PathBuf>,
    /// Bounded memory result cache for deterministic read-only queries.
    pub result_cache: ResultCacheConfig,
    /// Port of the PostgreSQL protocol listener, which binds the HTTP listener's address.
    /// Port 0 selects a free port and `None` disables the listener.
    pub pg_port: Option<u16>,
}

impl std::fmt::Debug for ControlPlaneConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ControlPlaneConfig")
            .field("mode", &self.mode)
            .field("allow_local_paths", &self.allow_local_paths)
            .field(
                "warehouse_location",
                &self.warehouse_location.as_deref().map(goose_io::redact_uri),
            )
            .field("num_threads", &self.num_threads)
            .field("memory_limit_bytes", &self.memory_limit_bytes)
            .field("shuffle_mode", &self.shuffle_mode)
            .field("shuffle_wire_compression", &self.shuffle_wire_compression)
            .field(
                "shuffle_uri",
                &self.shuffle_uri.as_deref().map(goose_io::redact_uri),
            )
            .field(
                "remote_spill_uri",
                &self.remote_spill_uri.as_deref().map(goose_io::redact_uri),
            )
            .field("slow_query_threshold_ms", &self.slow_query_threshold_ms)
            .finish_non_exhaustive()
    }
}

impl Default for ControlPlaneConfig {
    fn default() -> Self {
        let cpus = goose_ir::GlobalContext::current().available_parallelism();
        Self {
            allow_local_paths: false,
            allowed_local_roots: Vec::new(),
            location_grants: Vec::new(),
            cors_allow_origins: Vec::new(),
            mode: "serve".into(),
            coordinator_advertise_host: None,
            scale_out_threshold_bytes: DEFAULT_SCALE_OUT_THRESHOLD_BYTES,
            num_threads: cpus,
            max_history: 200,
            warehouse_dir: None,
            warehouse_location: None,
            default_storage_credentials: Default::default(),
            memory_limit_bytes: None,
            shuffle_mode: goose_exec::ShuffleMode::Auto,
            shuffle_wire_compression: goose_exec::ShuffleWireCompression::Auto,
            shuffle_uri: None,
            shuffle_credentials: None,
            state_credentials: None,
            spill_dir: None,
            remote_spill_uri: None,
            slow_query_threshold_ms: None,
            local_files_root: None,
            result_cache: ResultCacheConfig::default(),
            pg_port: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExplainResponse {
    pub logical_plan: String,
    pub optimized_plan: String,
    pub physical_plan: String,
    pub rbo_trace: Vec<RboTraceDto>,
    pub estimated_scan_bytes: u64,
    pub recommended_routing: RoutingMode,
}

#[derive(Debug, Clone)]
pub struct QueryExecutionResponse {
    // Executed statements supply bound inputs, including an empty list for constants
    // and catalog listings. Responses reconstructed from job history may omit them.
    pub(crate) referenced_tables: Option<Vec<String>>,
    pub(crate) committed: bool,
    pub query_id: String,
    pub routing_mode: RoutingMode,
    pub wall_ms: f64,
    pub schema: Schema,
    pub batches: Vec<RowVector>,
    pub columns: Vec<FieldDto>,
    pub rows: Vec<Vec<Value>>,
    pub total_rows: usize,
    pub truncated: bool,
    pub bytes_scanned: u64,
    pub spilled_bytes: u64,
    pub pruned_row_groups: u64,
    pub pruned_files: u64,
    pub file_counts_incomplete: bool,
    /// Whether the rows came from the coordinator result cache without a scan.
    pub result_cache_hit: bool,
    pub logical_plan: String,
    pub optimized_plan: String,
    pub physical_plan: String,
    pub rbo_trace: Vec<RboTraceDto>,
    pub profile: Option<ProfileNodeDto>,
    pub sink_summary: Option<SinkCommitSummary>,
    pub explain_text: Option<String>,
}

impl QueryExecutionResponse {
    fn empty(query_id: &str, routing_mode: RoutingMode, wall_ms: f64) -> Self {
        Self {
            referenced_tables: None,
            committed: false,
            query_id: query_id.into(),
            routing_mode,
            wall_ms,
            schema: Schema::empty(),
            batches: vec![],
            columns: vec![],
            rows: vec![],
            total_rows: 0,
            truncated: false,
            bytes_scanned: 0,
            spilled_bytes: 0,
            pruned_row_groups: 0,
            pruned_files: 0,
            file_counts_incomplete: false,
            result_cache_hit: false,
            logical_plan: String::new(),
            optimized_plan: String::new(),
            physical_plan: String::new(),
            rbo_trace: vec![],
            profile: None,
            sink_summary: None,
            explain_text: None,
        }
    }

    /// Returns a consolidated white-box `ParquetEncodeReport` across all written sink shards.
    pub fn aggregated_encode_report(&self) -> Option<ParquetEncodeReport> {
        self.sink_summary
            .as_ref()?
            .aggregated_encode_report(self.wall_ms)
    }
}

/// Operator configuration snapshotted once when a request or connection begins.
#[derive(Default)]
struct InstanceBaseline {
    runtime: Arc<goose_dataframe::internal::RuntimeContext>,
    local_roots: Vec<(String, PathBuf)>,
    remote_grants: Vec<(String, goose_io::policy::LocationGrant)>,
    tables: Option<SessionContext>,
}

#[derive(Clone, Default)]
struct ServerGeneration {
    version: u64,
    baseline: Arc<InstanceBaseline>,
    auth: Arc<AuthState>,
    access: Option<Arc<CatalogAccessPolicy>>,
    rpc_auth: Option<goose_exec::distributed::transport::RpcAuthToken>,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct ReloadSummary {
    pub reloaded: bool,
    pub mounts: usize,
    pub static_tokens: usize,
    pub cluster_tokens: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub restart_required_fields: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// Receives the exact remote snapshot under the reload lock. Local loaders resolve their own paths.
pub type WorkspaceReloader =
    dyn Fn(Option<&str>) -> exn::Result<ReloadSummary, ControlError> + Send + Sync;
pub type Reloader = dyn Fn() -> exn::Result<ReloadSummary, ControlError> + Send + Sync;

/// Unified Control Plane facade coordinating live catalog, RBO/physical planner,
/// adaptive scale-up/scale-out routing, query history, and white-box telemetry.
#[derive(Clone)]
pub struct ControlPlane {
    principal: Arc<goose_io::auth::Principal>,
    caller: Option<goose_io::auth::CallerIdentity>,
    tenant: Option<goose_ir::TenantTag>,
    global: Arc<goose_ir::GlobalContext>,
    coordinator: Arc<Coordinator>,
    pub jobs: Arc<JobManager>,
    pub catalog: ControlCatalog,
    request_generation: Option<ServerGeneration>,
    reloader: Option<Arc<WorkspaceReloader>>,
    workspace_source: Option<Arc<dyn WorkspaceSource>>,
    workspace_profile: Option<String>,
    workspace_validator: Option<Arc<WorkspaceValidator>>,
    reload_lock: Arc<parking_lot::Mutex<Option<String>>>,
    operator_runtime: Option<Arc<goose_dataframe::internal::RuntimeContext>>,
    table_authorizer: Option<Arc<dyn TableAuthorizer>>,
    overlay: bool,
    pub history: Arc<QueryHistory>,
    pub cluster: Arc<ClusterState>,
    result_cache: Arc<result_cache::ResultCache>,
    draining: Arc<std::sync::atomic::AtomicBool>,
    /// Client requests for jobs and their results.
    pub job_requests: Arc<http_server::JobRequests>,
    coordinator_http_url: Arc<parking_lot::RwLock<Option<String>>>,
    spilled_bytes: Arc<std::sync::atomic::AtomicU64>,
    query_metrics: Arc<metrics::QueryMetrics>,
    pub(crate) cors_allow_origins: Arc<[String]>,
    pub mode: String,
    pub warehouse_dir: Option<PathBuf>,
    pub warehouse_location: Option<String>,
    pub spill_dir: Option<PathBuf>,
    pub remote_spill_uri: Option<String>,
    pub slow_query_threshold_ms: Option<u64>,
    pub local_files_root: Option<PathBuf>,
    pg_port: Option<u16>,
    pub default_storage_credentials: goose_io::credentials::StorageCredentials,
    shuffle_credentials: Option<goose_io::credentials::StorageCredentials>,
    state_credentials: Option<goose_io::credentials::StorageCredentials>,
    catalog_update: Arc<CatalogGate>,
    adhoc_write_epoch: Arc<std::sync::atomic::AtomicU64>,
}

#[derive(Default)]
struct CatalogGate {
    // Shared by every overlay. Publish destination revisions under the snapshot gate.
    storage: parking_lot::RwLock<goose_dataframe::context::StorageRevisions>,
    // Serialize binding and execution of mutations while staged output is private.
    writer: parking_lot::Mutex<()>,
    // Readers hold a consistent view across storage publication and catalog refresh.
    snapshot: parking_lot::RwLock<()>,
}

impl CatalogGate {
    fn read(&self) -> parking_lot::RwLockReadGuard<'_, ()> {
        self.snapshot.read()
    }

    fn write(
        &self,
    ) -> (
        parking_lot::MutexGuard<'_, ()>,
        parking_lot::RwLockWriteGuard<'_, ()>,
    ) {
        (self.writer.lock(), self.snapshot.write())
    }
}

fn parse_tenant(id: Option<&str>) -> Result<goose_ir::TenantTag, ControlError> {
    goose_ir::TenantTag::new(
        id.unwrap_or(goose_ir::tenant::DEFAULT_TENANT_ID),
        goose_ir::tenant::DEFAULT_TENANT_WEIGHT,
    )
    .map_err(|e| ControlError::invalid_sql(e.to_string()))
}

fn spawn_blocking<F, T>(run: F) -> tokio::task::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let global = goose_ir::GlobalContext::current();
    let tenant = goose_ir::TenantTag::current();
    tokio::task::spawn_blocking(move || {
        let _tenant = tenant.enter();
        let _context = global.enter();
        run()
    })
}

/// Runs a local control-plane cancellation or timeout stop on a dedicated thread pool isolated
/// from both query execution and remote object-store I/O.
pub(crate) async fn spawn_control_cancel<F, T>(run: F) -> Result<T, &'static str>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    crate::jobs::spawn_control_cancel(run).await
}

/// Runs a durable control-plane store lookup on a dedicated I/O pool isolated from both query
/// execution and local in-memory job cancellation.
pub(crate) async fn spawn_control_io_blocking<F, T>(run: F) -> Result<T, &'static str>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    crate::jobs::spawn_control_io_blocking(run).await
}

/// Schedules a fire-and-forget cancellation (e.g., on PGWire disconnect) on the dedicated cancel
/// pool so saturated query threads cannot delay cancellation.
pub(crate) fn submit_control_cancel(run: impl FnOnce() + Send + 'static) {
    crate::jobs::submit_control_cancel(run);
}

impl ControlPlane {
    pub fn new(cfg: ControlPlaneConfig) -> Self {
        let effective_shuffle_uri = cfg.shuffle_uri.clone().or_else(|| {
            cfg.warehouse_location
                .as_deref()
                .filter(|loc| goose_io::is_remote_uri(loc))
                .map(|loc| format!("{}/_goose_shuffle", loc.trim_end_matches('/')))
        });
        let mut exec_cfg = ExecutionConfig::default()
            .with_num_drivers(cfg.num_threads.max(1))
            .with_memory_limit_bytes(cfg.memory_limit_bytes);
        exec_cfg.shuffle_mode = cfg.shuffle_mode;
        exec_cfg.shuffle_wire_compression = cfg.shuffle_wire_compression;
        exec_cfg.shuffle_uri = effective_shuffle_uri.clone();
        let mut location_policy = if cfg.allow_local_paths {
            let mut policy = goose_io::LocationPolicy::default();
            if !matches!(cfg.mode.as_str(), "cli" | "sql") {
                policy.http = goose_io::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback;
            }
            policy
        } else {
            let roots = cfg
                .allowed_local_roots
                .iter()
                .chain(&cfg.warehouse_dir)
                .chain(&cfg.local_files_root)
                .filter_map(|path| path.canonicalize().ok())
                .collect();
            goose_io::LocationPolicy::confined(roots)
        };
        if !cfg.location_grants.is_empty() {
            location_policy = location_policy.with_grants(cfg.location_grants.clone());
            if location_policy.has_remote_grant_enforcement()
                && let Some(loc) = cfg
                    .warehouse_location
                    .as_deref()
                    .filter(|loc| goose_io::is_remote_uri(loc))
                && let Ok(wh_grant) = goose_io::policy::LocationGrant::remote(
                    goose_io::policy::GrantMode::ReadWrite,
                    loc,
                )
            {
                location_policy.extend_grants([wh_grant]);
            }
        }
        let catalog = ControlCatalog::new(exec_cfg).with_location_policy(location_policy);
        if !cfg.default_storage_credentials.is_empty() {
            catalog.set_default_storage_credentials(cfg.default_storage_credentials.clone());
        }
        let sink_runtime: Arc<dyn goose_vector::SinkRuntime> = Arc::new(
            goose_io::IoStorageProvider::with_credentials(cfg.default_storage_credentials.clone())
                .with_spill_dir(cfg.spill_dir.clone())
                .with_remote_spill_uri(cfg.remote_spill_uri.clone()),
        );
        let cluster = Arc::new(ClusterState::new(cfg.scale_out_threshold_bytes));
        cluster.set_shuffle_uri(effective_shuffle_uri);
        Self {
            principal: Arc::new(goose_io::auth::Principal::operator()),
            caller: None,
            tenant: Default::default(),
            global: goose_ir::GlobalContext::current(),
            coordinator: Arc::new(
                Coordinator::with_sink_runtime(sink_runtime)
                    .with_worker_activity(cluster.clone())
                    .with_advertise_host(cfg.coordinator_advertise_host),
            ),
            jobs: Arc::new(JobManager::in_memory(Arc::new(MemoryJobStore::new(
                cfg.max_history,
            )))),
            catalog,
            request_generation: None,
            reloader: None,
            workspace_source: None,
            workspace_profile: None,
            workspace_validator: None,
            reload_lock: Arc::default(),
            operator_runtime: None,
            table_authorizer: None,
            overlay: false,
            history: Arc::new(QueryHistory::new(cfg.max_history)),
            cluster,
            result_cache: Arc::new(result_cache::ResultCache::new(cfg.result_cache)),
            draining: Arc::default(),
            job_requests: Arc::default(),
            coordinator_http_url: Arc::default(),
            spilled_bytes: Default::default(),
            query_metrics: Arc::default(),
            cors_allow_origins: cfg.cors_allow_origins.into(),
            mode: cfg.mode,
            warehouse_dir: cfg.warehouse_dir,
            warehouse_location: cfg.warehouse_location,
            spill_dir: cfg.spill_dir,
            remote_spill_uri: cfg.remote_spill_uri,
            slow_query_threshold_ms: cfg.slow_query_threshold_ms,
            local_files_root: cfg.local_files_root,
            pg_port: cfg.pg_port,
            default_storage_credentials: cfg.default_storage_credentials,
            shuffle_credentials: cfg.shuffle_credentials,
            state_credentials: cfg.state_credentials,
            catalog_update: Arc::default(),
            adhoc_write_epoch: Arc::default(),
        }
    }

    pub fn with_tenant(mut self, tenant: goose_ir::TenantTag) -> Self {
        self.tenant = Some(tenant);
        self
    }
    pub fn tenant(&self) -> goose_ir::TenantTag {
        self.tenant
            .clone()
            .unwrap_or_else(goose_ir::TenantTag::current)
    }
    pub fn session_overlay_with_tenant(&self, tenant: goose_ir::TenantTag) -> Self {
        self.session_overlay().with_tenant(tenant)
    }
    fn enter_tenant(&self) -> Option<goose_ir::TenantScope> {
        self.tenant.as_ref().map(goose_ir::TenantTag::enter)
    }

    /// Uses an explicit host context for requests and new SQL session overlays.
    pub fn with_global_context(mut self, global: Arc<goose_ir::GlobalContext>) -> Self {
        self.catalog = self.catalog.fork_with_global_context(global.clone());
        self.global = global;
        self
    }

    pub fn global_context(&self) -> &Arc<goose_ir::GlobalContext> {
        &self.global
    }

    pub fn result_cache_stats(&self) -> ResultCacheStats {
        self.result_cache.stats()
    }

    pub fn clear_result_cache(&self) {
        self.result_cache.clear();
    }

    fn baseline(&self) -> Arc<InstanceBaseline> {
        self.request_generation
            .as_ref()
            .map(|g| g.baseline.clone())
            .unwrap_or_else(|| self.cluster.generation.read().baseline.clone())
    }

    fn auth_state(&self) -> Arc<AuthState> {
        self.request_generation
            .as_ref()
            .map(|g| g.auth.clone())
            .unwrap_or_else(|| self.cluster.generation.read().auth.clone())
    }

    pub(crate) fn access_policy(&self) -> Option<Arc<CatalogAccessPolicy>> {
        self.request_generation
            .as_ref()
            .map(|g| g.access.clone())
            .unwrap_or_else(|| self.cluster.generation.read().access.clone())
    }

    /// Installs or clears the server-owned catalog access policy on the current generation.
    pub fn set_access_policy(&self, policy: Option<CatalogAccessPolicy>) {
        let mut generation = self.cluster.generation.write();
        generation.access = policy.map(Arc::new);
        generation.version = generation.version.wrapping_add(1);
    }

    /// Pin credentials and workspace together before verifying a request, including
    /// when a JWT key lookup suspends the request across a reload.
    fn request_snapshot(&self) -> Self {
        let mut control = self.clone();
        control.request_generation = Some(self.cluster.generation.read().clone());
        control
    }

    pub(crate) fn is_generation_current(&self, cached: &ControlPlane) -> bool {
        let live_version = self.cluster.generation.read().version;
        cached
            .request_generation
            .as_ref()
            .is_some_and(|g| g.version == live_version)
    }

    pub fn with_reloader(self, reload: Arc<Reloader>) -> Self {
        self.with_workspace_reloader(Arc::new(move |_| reload()))
    }

    pub fn with_workspace_reloader(mut self, reload: Arc<WorkspaceReloader>) -> Self {
        self.reloader = Some(reload);
        self
    }

    pub fn with_workspace_source(
        mut self,
        source: Arc<dyn WorkspaceSource>,
        profile: Option<String>,
    ) -> Self {
        self.workspace_source = Some(source);
        self.workspace_profile = profile;
        self
    }

    pub fn with_workspace_file(self, path: PathBuf, profile: Option<String>) -> Self {
        self.with_workspace_source(Arc::new(LocalWorkspaceSource::new(path)), profile)
    }

    pub fn with_workspace_validator(mut self, validator: Arc<WorkspaceValidator>) -> Self {
        self.workspace_validator = Some(validator);
        self
    }

    pub fn workspace_source(&self) -> Option<&Arc<dyn WorkspaceSource>> {
        self.workspace_source.as_ref()
    }

    pub fn has_remote_workspace(&self) -> bool {
        self.workspace_source()
            .is_some_and(|source| source.local_path().is_none())
    }

    pub(crate) fn workspace_profile(&self) -> Option<&str> {
        self.workspace_profile.as_deref()
    }

    pub(crate) fn workspace_validator(&self) -> Option<&Arc<WorkspaceValidator>> {
        self.workspace_validator.as_ref()
    }

    pub(crate) fn has_reloader(&self) -> bool {
        self.reloader.is_some()
    }

    /// Seed polling with the version actually used to build the initial catalog.
    pub fn set_workspace_etag(&self, etag: String) {
        *self.reload_lock.lock() = Some(etag);
    }

    pub fn reload(&self) -> exn::Result<ReloadSummary, ControlError> {
        let mut active = self.reload_lock.lock();
        if self.has_remote_workspace() {
            return self
                .reload_source(&mut active, None)?
                .ok_or_else(|| ControlError::internal("Missing workspace snapshot").into());
        }
        self.reload_unlocked(None)
    }

    /// Serialize the conditional GET and publication with HTTP edits. Failed
    /// reloads leave the active validator intact so the next poll can retry.
    pub fn poll_workspace(&self) -> exn::Result<Option<ReloadSummary>, ControlError> {
        let mut active = self.reload_lock.lock();
        let previous = active.clone();
        self.reload_source(&mut active, previous.as_deref())
    }

    fn reload_source(
        &self,
        active: &mut Option<String>,
        previous: Option<&str>,
    ) -> exn::Result<Option<ReloadSummary>, ControlError> {
        let Some(source) = self.workspace_source() else {
            return Ok(None);
        };
        let WorkspaceLoad::Loaded(doc) = source.load_if_changed(previous)? else {
            return Ok(None);
        };
        let remote = self.has_remote_workspace().then_some(doc.content.as_str());
        let summary = self.reload_unlocked(remote)?;
        *active = Some(doc.etag);
        Ok(Some(summary))
    }

    pub(crate) fn reload_unlocked(
        &self,
        remote: Option<&str>,
    ) -> exn::Result<ReloadSummary, ControlError> {
        let _context = self.global.enter();
        let reload = self
            .reloader
            .as_ref()
            .ok_or_else(|| ControlError::conflict("Server reload is not configured"))?;
        reload(remote)
    }

    /// Detects `Goosefile.toml` table or view declarations shadowed by existing shared catalog
    /// tables (which take precedence in session overlays).
    pub fn shadowed_workspace_warnings(
        &self,
        spec: &goose_io::workspace::WorkspaceSpec,
    ) -> Vec<String> {
        let shared = self.catalog.read_session();
        let shared_catalog = shared.catalog();
        if shared_catalog.is_empty() {
            return Vec::new();
        }
        let mut lower_map: std::collections::BTreeMap<String, String> =
            std::collections::BTreeMap::new();
        for existing in shared_catalog.keys() {
            lower_map
                .entry(existing.to_ascii_lowercase())
                .or_insert_with(|| existing.clone());
        }
        let mut warnings = Vec::new();
        for (kind, name) in spec
            .tables
            .keys()
            .map(|n| ("table", n))
            .chain(spec.views.keys().map(|n| ("view", n)))
        {
            let existing = if shared_catalog.contains_key(name) {
                Some(name.as_str())
            } else {
                lower_map
                    .get(&name.to_ascii_lowercase())
                    .map(String::as_str)
            };
            if let Some(existing) = existing {
                warnings.push(format!(
                    "Workspace {kind} '{name}' is shadowed by existing shared catalog table '{existing}'; shared catalog takes precedence over Goosefile declaration"
                ));
            }
        }
        warnings
    }

    /// Validates that a proposed auth/access transition does not weaken active authentication
    /// or catalog access control.
    pub fn check_auth_transition(
        &self,
        auth: &AuthState,
        access: Option<&Option<CatalogAccessPolicy>>,
    ) -> exn::Result<(), ControlError> {
        let generation = self.cluster.generation.read();
        if (generation.auth.requires_auth() && !auth.requires_auth())
            || (generation.auth.cluster_auth.count() > 0 && auth.cluster_auth.count() == 0)
        {
            exn::bail!(ControlError::invalid_sql(
                "Reload cannot disable client or cluster authentication"
            ));
        }
        if let Some(next_access) = access
            && generation.access.is_some()
            && next_access.is_none()
        {
            exn::bail!(ControlError::invalid_sql(
                "Reload cannot disable catalog access control"
            ));
        }
        Ok(())
    }

    /// Stage all fallible work before publishing the new server generation.
    pub fn reload_server(
        &self,
        warehouse: Option<&str>,
        spec: &goose_io::workspace::WorkspaceSpec,
        auth: AuthState,
        access: Option<CatalogAccessPolicy>,
    ) -> exn::Result<ReloadSummary, ControlError> {
        let baseline = self.prepare_baseline(warehouse, Some(spec))?;
        let warnings = self.shadowed_workspace_warnings(spec);
        let summary = ReloadSummary {
            reloaded: true,
            mounts: baseline.runtime.mounts().iter().count(),
            static_tokens: auth.static_count(),
            cluster_tokens: auth.cluster_auth.count(),
            restart_required_fields: Vec::new(),
            warnings,
        };
        self.publish_auth(auth, Some(baseline), Some(access))?;
        self.invalidate_adhoc_epoch();
        Ok(summary)
    }

    /// Applies a complete operator workspace bootstrap and returns a [`ReloadSummary`]
    /// using the active generation's authentication token counts.
    pub fn reload_workspace_with_summary(
        &self,
        warehouse: Option<&str>,
        spec: Option<&goose_io::workspace::WorkspaceSpec>,
    ) -> exn::Result<ReloadSummary, ControlError> {
        let baseline = self.prepare_baseline(warehouse, spec)?;
        let warnings = spec
            .map(|s| self.shadowed_workspace_warnings(s))
            .unwrap_or_default();
        let mounts = baseline.runtime.mounts().iter().count();
        let (static_tokens, cluster_tokens) = {
            let mut generation = self.cluster.generation.write();
            generation.baseline = Arc::new(baseline);
            generation.version = generation.version.wrapping_add(1);
            (
                generation.auth.static_count(),
                generation.auth.cluster_auth.count(),
            )
        };
        self.invalidate_adhoc_epoch();
        Ok(ReloadSummary {
            reloaded: true,
            mounts,
            static_tokens,
            cluster_tokens,
            restart_required_fields: Vec::new(),
            warnings,
        })
    }

    fn publish_auth(
        &self,
        auth: AuthState,
        baseline: Option<InstanceBaseline>,
        access: Option<Option<CatalogAccessPolicy>>,
    ) -> exn::Result<(), ControlError> {
        let mut generation = self.cluster.generation.write();
        if baseline.is_some()
            && ((generation.auth.requires_auth() && !auth.requires_auth())
                || (generation.auth.cluster_auth.count() > 0 && auth.cluster_auth.count() == 0))
        {
            exn::bail!(ControlError::invalid_sql(
                "Reload cannot disable client or cluster authentication"
            ));
        }
        if let Some(ref next_access) = access
            && generation.access.is_some()
            && next_access.is_none()
        {
            exn::bail!(ControlError::invalid_sql(
                "Reload cannot disable catalog access control"
            ));
        }
        let mut rpc_auth = auth.cluster_auth.rpc_auth();
        if rpc_auth.is_none() && auth.requires_auth() {
            // Without provisioned worker keys, reject all worker HTTP calls and
            // keep coordinator-owned RPC listeners private.
            rpc_auth = Some(goose_exec::distributed::transport::RpcAuthToken::new(
                goose_io::auth::generate_dev_token().map_err(ControlError::from_io)?,
            ));
        }
        self.coordinator.set_rpc_auth(rpc_auth.clone());
        generation.rpc_auth = rpc_auth;
        generation.auth = Arc::new(auth);
        if let Some(baseline) = baseline {
            generation.baseline = Arc::new(baseline);
        }
        if let Some(access) = access {
            generation.access = access.map(Arc::new);
        }
        generation.version = generation.version.wrapping_add(1);
        Ok(())
    }

    /// Applies a complete operator bootstrap and publishes it only after every statement succeeds.
    pub fn reload_workspace(
        &self,
        warehouse: Option<&str>,
        spec: Option<&goose_io::workspace::WorkspaceSpec>,
    ) -> exn::Result<(), ControlError> {
        let baseline = self.prepare_baseline(warehouse, spec)?;
        let mut generation = self.cluster.generation.write();
        generation.baseline = Arc::new(baseline);
        generation.version = generation.version.wrapping_add(1);
        drop(generation);
        self.invalidate_adhoc_epoch();
        Ok(())
    }

    fn prepare_baseline(
        &self,
        warehouse: Option<&str>,
        spec: Option<&goose_io::workspace::WorkspaceSpec>,
    ) -> exn::Result<InstanceBaseline, ControlError> {
        let _context = self.global.enter();
        let _tenant = self.enter_tenant();
        let mut session = self
            .catalog
            .read_session()
            .fork()
            .with_runtime_context(Arc::default());
        let (denied_local, denied_remote) = self.internal_storage_denials();
        session.set_location_policy(
            goose_io::LocationPolicy::default()
                .with_denied_local_roots(denied_local)
                .with_denied_remote_prefixes(denied_remote),
        );
        use goose_io::mounts::MountKind;
        use goose_io::workspace::CatalogSpec;
        use goose_io::workspace::TrustPosture;
        let mut full = spec.cloned().unwrap_or_default();
        if full.catalogs.values().any(|m| m.remote_target().is_some()) {
            exn::bail!(ControlError::invalid_sql(
                "Remote catalog bindings are client-only. Configure the storage mount on the coordinator"
            ));
        }
        if let Some(location) = warehouse {
            let inferred = goose_io::mounts::MountSpec::new(
                location,
                Some("main".into()),
                [],
                session.location_policy(),
            )
            .map_err(ControlError::from_io)?;
            full.catalogs.entry("main".into()).or_insert(
                CatalogSpec::from_location(inferred.kind, location.into())
                    .map_err(ControlError::from_io)?,
            );
            full.defaults.catalog.get_or_insert_with(|| "main".into());
        }
        let posture = if self.has_remote_workspace() {
            TrustPosture::RemoteUntrusted
        } else {
            TrustPosture::TrustedHost
        };
        session
            .apply_workspace(&full, posture)
            .map_err(ControlError::from_dataframe)?;
        let runtime = session.runtime_context();
        let mut local_roots = Vec::new();
        let mut remote_grants = Vec::new();
        for mount in runtime.mounts().iter() {
            if matches!(mount.kind, MountKind::Directory | MountKind::Iceberg) {
                if goose_io::is_remote_uri(&mount.source) {
                    let mode = if mount.read_only {
                        goose_io::policy::GrantMode::Read
                    } else {
                        goose_io::policy::GrantMode::ReadWrite
                    };
                    if let Ok(grant) = goose_io::policy::LocationGrant::remote(mode, &mount.source)
                    {
                        remote_grants.push((mount.alias.clone(), grant));
                    }
                } else {
                    let path = goose_io::local_path_from_location(&mount.source)
                        .map_err(ControlError::from_io)?;
                    local_roots.push((
                        mount.alias.clone(),
                        goose_io::LocalPathPolicy::resolve_path(&path)
                            .map_err(ControlError::from_io)?,
                    ));
                }
            }
        }
        Ok(InstanceBaseline {
            runtime,
            local_roots,
            remote_grants,
            tables: Some(session),
        })
    }

    // Call under the reader or writer gate so no publication can race binding.
    fn sync_adhoc_epoch(&self) -> exn::Result<(), ControlError> {
        let epoch = self
            .adhoc_write_epoch
            .load(std::sync::atomic::Ordering::Acquire);
        self.catalog
            .sync_adhoc_epoch(epoch, &self.catalog_update.storage)
    }

    fn invalidate_adhoc_epoch(&self) {
        self.publish_storage_changes(std::iter::empty());
    }

    fn publish_storage_changes(&self, paths: impl IntoIterator<Item = String>) {
        self.catalog.clear_adhoc_sources();
        let mut history = self.catalog_update.storage.write();
        let epoch = self
            .adhoc_write_epoch
            .fetch_add(1, std::sync::atomic::Ordering::Release)
            + 1;
        for path in paths {
            history.record(path, epoch);
        }
        self.result_cache.clear();
    }

    fn internal_storage_denials(&self) -> (Vec<PathBuf>, Vec<String>) {
        let mut denied_local = Vec::new();
        let mut denied_remote = Vec::new();
        let mut push_uri = |raw: &str| {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return;
            }
            if goose_io::is_remote_uri(trimmed) {
                denied_remote.push(trimmed.to_owned());
            } else if let Ok(path) = goose_io::local_path_from_location(trimmed)
                && let Ok(resolved) = goose_io::LocalPathPolicy::resolve_path(&path)
            {
                denied_local.push(resolved);
            }
        };
        if let Some(shuffle) = self.cluster.shuffle_uri() {
            push_uri(&shuffle);
        }
        let opts = &self.jobs.options;
        if let Some(state_uri) = opts.state_uri.as_deref() {
            push_uri(state_uri);
        }
        if let Some(remote_spill) = self.remote_spill_uri.as_deref() {
            push_uri(remote_spill);
        }
        for dir in [
            opts.scratch_dir.as_deref(),
            opts.history_dir.as_deref(),
            opts.notebooks_dir.as_deref(),
            self.spill_dir.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            if let Ok(resolved) = goose_io::LocalPathPolicy::resolve_path(dir) {
                denied_local.push(resolved);
            }
        }
        denied_local.sort();
        denied_local.dedup();
        denied_remote.sort();
        denied_remote.dedup();
        (denied_local, denied_remote)
    }

    /// Creates an isolated SQL session using the current operator baseline.
    pub fn session_overlay(&self) -> Self {
        let baseline = self.baseline();
        let mut overlay = self.clone();
        overlay.overlay = true;
        overlay.operator_runtime = Some(Arc::clone(&baseline.runtime));
        let mut excluded_local_roots = Vec::new();
        let permitted_local_roots: Vec<PathBuf> = if overlay.has_table_policy() {
            let policy = overlay.table_policy();
            if let Some(warehouse_dir) = self.warehouse_dir.as_deref() {
                let resolved = goose_io::LocalPathPolicy::resolve_path(warehouse_dir)
                    .unwrap_or_else(|_| warehouse_dir.to_path_buf());
                let wh_str = resolved.to_string_lossy();
                if policy
                    .authorize(
                        &self.principal,
                        TableAccess::Select,
                        &TableResource {
                            table_name: "*",
                            mount_alias: Some("main"),
                            location: Some(wh_str.as_ref()),
                        },
                    )
                    .is_err()
                {
                    excluded_local_roots.push(resolved);
                }
            }
            baseline
                .local_roots
                .iter()
                .filter(|(alias, root)| {
                    let root_str = root.to_string_lossy();
                    policy
                        .authorize(
                            &self.principal,
                            TableAccess::Select,
                            &TableResource {
                                table_name: "*",
                                mount_alias: Some(alias.as_str()),
                                location: Some(root_str.as_ref()),
                            },
                        )
                        .is_ok()
                })
                .map(|(_, root)| root.clone())
                .collect()
        } else {
            baseline
                .local_roots
                .iter()
                .map(|(_, root)| root.clone())
                .collect()
        };
        let can_write =
            !self.jobs.options.read_only && self.principal.scopes.contains("query:write");
        let permitted_remote_grants: Vec<goose_io::policy::LocationGrant> =
            if overlay.has_table_policy() {
                let policy = overlay.table_policy();
                baseline
                    .remote_grants
                    .iter()
                    .filter_map(|(alias, grant)| {
                        let goose_io::policy::GrantTarget::Remote(ref loc) = grant.target else {
                            return None;
                        };
                        let resource = TableResource {
                            table_name: "*",
                            mount_alias: Some(alias.as_str()),
                            location: Some(loc.as_str()),
                        };
                        if policy
                            .authorize(&self.principal, TableAccess::Select, &resource)
                            .is_err()
                        {
                            return None;
                        }
                        let mode = if can_write
                            && grant.mode.permits_write()
                            && policy
                                .authorize(&self.principal, TableAccess::Write, &resource)
                                .is_ok()
                        {
                            goose_io::policy::GrantMode::ReadWrite
                        } else {
                            goose_io::policy::GrantMode::Read
                        };
                        Some(goose_io::policy::LocationGrant {
                            mode,
                            target: grant.target.clone(),
                        })
                    })
                    .collect()
            } else {
                baseline
                    .remote_grants
                    .iter()
                    .map(|(_, grant)| {
                        let mode = if can_write {
                            grant.mode
                        } else {
                            grant.mode.min(goose_io::policy::GrantMode::Read)
                        };
                        goose_io::policy::LocationGrant {
                            mode,
                            target: grant.target.clone(),
                        }
                    })
                    .collect()
            };
        let (denied_local, denied_remote) = self.internal_storage_denials();
        overlay.catalog = self.catalog.fork_for_session(
            baseline.runtime.clone(),
            catalog::SessionPolicyOverlay {
                local_roots: &permitted_local_roots,
                excluded_local_roots: &excluded_local_roots,
                remote_grants: &permitted_remote_grants,
                denied_local_roots: &denied_local,
                denied_remote_prefixes: &denied_remote,
            },
            baseline.tables.as_ref(),
            !matches!(self.mode.as_str(), "cli" | "sql"),
        );
        {
            let mut state = overlay.catalog.write_state();
            state.session.set_caller_identity(self.caller.clone());
            if overlay.has_table_policy() {
                let policy = overlay.table_policy();
                let principal = self.principal.clone();
                let locations: std::collections::BTreeMap<_, _> = state
                    .registrations
                    .iter()
                    .map(|(name, stamp)| (name.clone(), stamp.location.clone()))
                    .collect();
                state
                    .session
                    .set_catalog_filter(move |table_name, mount_alias, location, scan| {
                        let access = if scan {
                            TableAccess::Select
                        } else {
                            TableAccess::Show
                        };
                        let location =
                            location.or_else(|| locations.get(table_name).map(String::as_str));
                        policy
                            .authorize(
                                &principal,
                                access,
                                &TableResource {
                                    table_name,
                                    mount_alias,
                                    location,
                                },
                            )
                            .is_ok()
                    });
            }
            state
                .session
                .set_catalog_suggestions(self.principal.scopes.contains("query:read"));
        }
        overlay
    }

    fn query_read_limits(
        &self,
        overlay: Option<&goose_io::workspace::WorkspaceSpec>,
        submission: Option<std::num::NonZeroU32>,
    ) -> exn::Result<goose_vector::ReadLimits, ControlError> {
        let host = self.operator_runtime();
        let mut limits = host.read_limits().map_err(ControlError::from_io)?;
        limits.intersect(
            self.catalog
                .read_session()
                .runtime_context()
                .read_limits()
                .map_err(ControlError::from_io)?,
        );
        if let Some(workspace) = overlay {
            limits.intersect(workspace.read_limits().map_err(ControlError::from_io)?);
        }
        limits.max_inflight = limits.max_inflight.into_iter().chain(submission).min();
        Ok(limits)
    }

    fn configure_shuffle(&self, config: &mut ExecutionConfig) -> exn::Result<(), ControlError> {
        let goose_exec::ExecutionMode::DistributedTcp { ref worker_addrs } = config.execution_mode
        else {
            return Ok(());
        };
        let tunnel_multi = worker_addrs.len() > 1
            && worker_addrs
                .iter()
                .any(|addr| goose_exec::distributed::transport::is_tunnel_addr(addr));
        if config.shuffle_mode == goose_exec::ShuffleMode::Auto && tunnel_multi {
            config.shuffle_mode = goose_exec::ShuffleMode::ObjectStore;
        }
        let needs_remote_shuffle = match config.shuffle_mode {
            goose_exec::ShuffleMode::ObjectStore => true,
            goose_exec::ShuffleMode::Auto => config
                .shuffle_uri
                .as_deref()
                .is_some_and(|uri| !uri.trim().is_empty()),
            goose_exec::ShuffleMode::DirectTcp => false,
        };
        if !needs_remote_shuffle {
            return Ok(());
        }
        let Some(root) = config.shuffle_uri.as_deref() else {
            return Ok(());
        };
        if !goose_io::is_remote_uri(root) {
            exn::bail!(ControlError::invalid_sql(
                "shuffle_uri must be a remote object-store URI (for example s3://bucket/_goose_shuffle); use scratch_dir for local node spill and cache"
            ));
        }
        let credentials = match self.shuffle_credentials.as_ref().filter(|c| !c.is_empty()) {
            Some(creds) => creds.clone(),
            None => {
                let runtime = self.operator_runtime();
                match runtime.secrets().for_operator_location(root) {
                    Some(secret) => secret
                        .storage_credentials(root)
                        .map_err(ControlError::from_io)?,
                    None => self.default_storage_credentials.clone(),
                }
            }
        };
        config.shuffle_credentials = credentials
            .wire_entries_for_root(root)
            .map_err(ControlError::from_io)?;
        Ok(())
    }

    /// Registers a format for this coordinator and the sessions created from it.
    pub fn register_format_driver(
        &self,
        driver: Arc<dyn goose_io::FormatDriver>,
    ) -> exn::Result<Option<Arc<dyn goose_io::FormatDriver>>, ControlError> {
        let _update = self.catalog_update.write();
        self.catalog
            .write_state()
            .session
            .register_format_driver(driver)
            .map_err(ControlError::from_dataframe)
    }

    pub fn unregister_format_driver(&self, name: &str) -> Option<Arc<dyn goose_io::FormatDriver>> {
        let _update = self.catalog_update.write();
        self.catalog
            .write_state()
            .session
            .unregister_format_driver(name)
    }

    pub fn format_driver(&self, name: &str) -> Option<Arc<dyn goose_io::FormatDriver>> {
        self.catalog.read_session().format_driver(name)
    }

    pub(crate) fn enter_inspection_limits(&self, timeout_ms: Option<u64>) -> impl Drop {
        struct Limits<D, B>(D, B);
        impl<D, B> Drop for Limits<D, B> {
            fn drop(&mut self) {}
        }

        let timeout = timeout_ms
            .into_iter()
            .chain(self.jobs.options.default_timeout_ms)
            .chain(self.principal.quota.max_timeout_ms)
            .min();
        let deadline = goose_vector::QueryDeadline::after_ms(timeout).enter();
        let current = goose_vector::ScanByteBudget::current();
        let budget = if current.remaining().is_none() && current.progress().is_none() {
            Some(
                goose_vector::ScanByteBudget::new(
                    self.jobs
                        .options
                        .default_max_scan_bytes
                        .into_iter()
                        .chain(self.principal.quota.max_scan_bytes)
                        .min(),
                )
                .enter(),
            )
        } else {
            None
        };
        Limits(deadline, budget)
    }

    fn apply_remote_workspace(
        &self,
        spec: &goose_io::workspace::WorkspaceSpec,
    ) -> exn::Result<(), ControlError> {
        if spec == &goose_io::workspace::WorkspaceSpec::default() {
            return Ok(());
        }
        self.authorize_workspace(spec)?;
        if !self.principal.scopes.contains("query:read")
            && (!spec.tables.is_empty() || !spec.views.is_empty())
        {
            exn::bail!(ControlError::access_denied(
                "Binding workspace relations requires query:read"
            ));
        }
        let mut state = self.catalog.write_state();
        for (name, table) in &spec.tables {
            for uri in table.uri.as_ref() {
                self.check_resource(&state.session, name, None, uri, TableAccess::Select)?;
            }
        }
        state
            .session
            .apply_workspace(spec, goose_io::workspace::TrustPosture::RemoteUntrusted)
            .map_err(ControlError::from_dataframe)
    }

    pub fn apply_workspace(
        &self,
        spec: &goose_io::workspace::WorkspaceSpec,
        posture: goose_io::workspace::TrustPosture,
    ) -> exn::Result<(), ControlError> {
        self.catalog
            .write_state()
            .session
            .apply_workspace(spec, posture)
            .map_err(ControlError::from_dataframe)?;
        Ok(())
    }

    pub fn with_job_store(
        mut self,
        store: Arc<dyn JobStore>,
        mut options: JobOptions,
    ) -> exn::Result<Self, ControlError> {
        if options.job_store_tier == JobStoreTier::ObjectStore
            && let Some(root) = options.state_uri.as_deref()
            && options.state_credentials.is_none()
        {
            options.state_credentials = Some(match &self.state_credentials {
                Some(creds) => creds.clone(),
                None => match self
                    .baseline()
                    .runtime
                    .secrets()
                    .for_operator_location(root)
                {
                    Some(secret) => secret
                        .storage_credentials(root)
                        .map_err(ControlError::from_io)?,
                    None => self.default_storage_credentials.clone(),
                },
            });
        }
        if options.history_dir.is_none() {
            options.history_dir = options
                .scratch_dir
                .as_ref()
                .filter(|dir| !dir.as_os_str().is_empty())
                .map(|dir| dir.join("history"));
        }
        if let Some(dir) = &options.history_dir {
            if dir.as_os_str().is_empty() || dir.to_str().is_none() {
                exn::bail!(ControlError::invalid_request(
                    "Expected a non-empty UTF-8 query history path"
                ));
            }
            self.history = Arc::new(
                QueryHistory::open(dir, self.history.max_entries).map_err(|e| {
                    ControlError::internal(format!("Cannot open query history: {e}"))
                })?,
            );
        }
        if let Some(job) = store.list(None, 1).first() {
            jobs::resume_after(&job.job_id);
        }
        let auth = options.take_auth();
        self.jobs = Arc::new(JobManager::new(store, options)?);
        self.publish_auth(auth, None, None)?;
        self.cluster
            .set_coordinator_id(self.jobs.coordinator_id().to_owned());
        Ok(self)
    }

    pub fn begin_drain(&self) {
        self.draining
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn set_coordinator_http_url(&self, url: String) {
        *self.coordinator_http_url.write() = Some(url);
    }

    pub(crate) fn worker_bootstrap(&self) -> WorkerBootstrapDto {
        WorkerBootstrapDto {
            status: "ok".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            mode: self.mode.clone(),
            draining: self.is_draining(),
            coordinator_http_url: self.coordinator_http_url.read().clone(),
        }
    }

    /// Resolves a data source without registering it in the catalog.
    pub fn inspect_source(
        &self,
        location: &str,
    ) -> exn::Result<Arc<dyn goose_vector::TableSource>, ControlError> {
        let _context = self.global.enter();
        let _tenant = self.enter_tenant();
        let _limits = self.enter_inspection_limits(None);
        self.check_location(&self.catalog.read_session(), location, TableAccess::Select)?;
        self.catalog
            .read_session()
            .inspect_adhoc_location(location)
            .map_err(ControlError::from_io)?
            .ok_or_else(|| {
                ControlError::table_not_found("No source at the requested location").into()
            })
    }

    /// Whether remote workers may register and connect to this control plane.
    ///
    /// Local workbench sessions (`goose ui`) run unauthenticated on loopback and never accept
    /// remote worker registrations or outbound worker tunnels.
    pub fn allows_remote_workers(&self) -> bool {
        self.mode != "ui"
    }

    /// Registers a catalog-free stateless worker in cluster state after a single `Ping`/`Pong`
    /// health probe (O(1) join with zero catalog lock and zero per-table RPCs).
    pub fn register_worker(
        &self,
        worker_id: String,
        rpc_addr: String,
        http_addr: Option<String>,
        cpu_cores: usize,
    ) -> exn::Result<WorkerEntry, ControlError> {
        self.register_worker_instance(
            worker_id,
            rpc_addr,
            http_addr,
            cpu_cores,
            None,
            cluster::WorkerBuildInfo::current(),
        )
    }

    fn register_worker_instance(
        &self,
        worker_id: String,
        rpc_addr: String,
        http_addr: Option<String>,
        cpu_cores: usize,
        expected_instance: Option<u64>,
        build: cluster::WorkerBuildInfo,
    ) -> exn::Result<WorkerEntry, ControlError> {
        use goose_exec::distributed::protocol::WireMessage;
        let _context = self.global.enter();
        let _tenant = self.enter_tenant();
        if !self.allows_remote_workers() {
            exn::bail!(ControlError::access_denied(
                "Remote worker registration is disabled in ui mode"
            ));
        }
        ClusterState::validate_worker_endpoint(&worker_id, &rpc_addr)?;
        let observed = self.cluster.registration_snapshot(&worker_id);
        let auth = self.cluster.rpc_auth();
        let _scope = goose_exec::distributed::transport::RpcAuthScope::enter(auth.as_ref());
        let probe = goose_exec::distributed::transport::send_rpc(&rpc_addr, &WireMessage::ping())
            .map_err(ControlError::from_distributed)
            .and_then(|response| match response {
                WireMessage::Pong {
                    instance_id,
                    slot_capacity,
                    ..
                } => Ok((instance_id, slot_capacity)),
                _ => Err(ControlError::transport(
                    "Worker did not acknowledge the registration probe",
                )
                .into()),
            });
        let (instance_id, capacity) = probe.inspect_err(|_| {
            if let Some(entry) = observed.as_ref().filter(|entry| {
                entry.rpc_addr == rpc_addr
                    && expected_instance.is_none_or(|id| id == entry.instance_id)
            }) {
                self.cluster.invalidate_worker(entry);
            }
        })?;
        if expected_instance.is_some_and(|expected| expected != instance_id) {
            exn::bail!(ControlError::cas_conflict(
                "Worker instance changed during join"
            ));
        }
        let entry = self
            .cluster
            .start_worker_registration(cluster::DirectWorkerRegistration {
                worker_id,
                rpc_addr,
                http_addr,
                cpu_cores,
                slot_capacity: capacity as usize,
                instance_id,
                observed_generation: observed.map(|entry| entry.generation),
                build,
            })?;
        self.cluster.finish_worker_registration(&entry)
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn parse_tenant_for_test(id: Option<&str>) -> Result<goose_ir::TenantTag, ControlError> {
    parse_tenant(id)
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl QueryExecutionResponse {
    pub fn committed_for_test(&self) -> bool {
        self.committed
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl ControlPlane {
    pub fn set_caller_for_test(&mut self, caller: Option<goose_io::auth::CallerIdentity>) {
        self.caller = caller;
    }

    pub fn has_tenant_for_test(&self) -> bool {
        self.tenant.is_some()
    }

    pub fn principal_mut_for_test(&mut self) -> &mut Arc<goose_io::auth::Principal> {
        &mut self.principal
    }

    pub fn auth_state_for_test(&self) -> Arc<AuthState> {
        self.auth_state()
    }

    pub fn request_snapshot_for_test(&self) -> Self {
        self.request_snapshot()
    }

    pub fn configure_shuffle_for_test(
        &self,
        config: &mut ExecutionConfig,
    ) -> exn::Result<(), ControlError> {
        self.configure_shuffle(config)
    }

    pub fn enter_inspection_limits_for_test(&self, timeout_ms: Option<u64>) -> impl Drop {
        self.enter_inspection_limits(timeout_ms)
    }

    pub fn lock_catalog_update_read_for_test(&self) -> impl Drop + '_ {
        self.catalog_update.read()
    }

    pub fn is_catalog_update_locked_for_test(&self) -> bool {
        self.catalog_update.snapshot.try_read().is_none()
    }
}
