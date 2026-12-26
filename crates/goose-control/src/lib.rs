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
pub mod catalog;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod catalog_refresh;
#[cfg(not(feature = "test-utils"))]
mod catalog_refresh;
pub mod cluster;
mod config;
mod direct;
pub mod error;
mod execution;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod fuzzing;
pub mod history;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod http_protocol;
#[cfg(not(feature = "test-utils"))]
mod http_protocol;
pub mod http_server;
pub mod jobs;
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
pub mod notebooks;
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
mod reload;
pub mod result_cache;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod routing;
#[cfg(not(feature = "test-utils"))]
mod routing;
mod session;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod worker_bootstrap;
#[cfg(not(feature = "test-utils"))]
mod worker_bootstrap;
pub mod worker_channel;
pub mod workspace_api;

use std::path::PathBuf;
use std::sync::Arc;

pub use authz::CatalogAccessPolicy;
pub use authz::CatalogAccessRule;
pub use authz::CatalogPolicyAuthorizer;
pub use authz::TableAccess;
pub use authz::TableAuthorizer;
pub use authz::TableResource;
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
pub use cluster::DEFAULT_MAX_RETIRED_WORKERS;
pub use cluster::DEFAULT_SCALE_OUT_THRESHOLD_BYTES;
pub use cluster::ENGINE_VERSION;
pub use cluster::GIT_SHA;
pub use cluster::WORKER_PROTOCOL_VERSION;
pub use cluster::WorkerEntry;
pub use cluster::WorkerLifecycleState;
pub use cluster::estimate_logical_scan_bytes;
pub use cluster::estimate_physical_scan_bytes;
pub use config::ControlPlaneConfig;
pub use config::ExplainResponse;
pub use config::QueryExecutionResponse;
pub use config::ReloadSummary;
pub use config::Reloader;
pub use config::ServerReloader;
pub use config::WorkspaceReloader;
pub use error::ControlError;
pub use error::ErrorEnvelope;
use goose_dataframe::SessionContext;
pub use goose_dataframe::context::OptimizeOptions;
use goose_exec::Coordinator;
#[cfg(feature = "test-utils")]
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_ir::ErrorCode;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
pub use goose_sql::ContextStatement;
pub use goose_sql::PreparedRemoteSql;
pub use goose_sql::RemoteRewriteContext;
use goose_sql::SqlStatement;
pub use goose_sql::edit_distance;
pub use goose_sql::is_plain_query_sql;
pub use goose_sql::job_function_calls;
pub use goose_sql::parse_context_sql;
pub use goose_sql::prepare_remote_sql;
pub use goose_sql::split_sql_prefix;
pub use goose_sql::split_sql_statement_ranges;
pub use goose_sql::split_sql_statements;
pub use goose_sql::validate_read_only_sql;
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
pub use history::now_epoch_ms;
pub(crate) use history::rbo_trace_to_dtos;
pub use history::scalar_to_json;
pub use http_protocol::HttpResponse;
pub use http_protocol::http_post_json;
pub use http_protocol::http_request;
pub(crate) use http_protocol::http_request_with_timeout;
pub use http_server::HttpControlServer;
pub use http_server::LocalDataFile;
pub use http_server::LocalFilesResponse;
pub use http_server::scan_local_data_files;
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
pub use pgwire::PgWireServer;
pub use pool::PoolConfig;
pub use pool::PoolGuard;
pub(crate) use reload::ServerGeneration;
pub use result_cache::ResultCacheConfig;
pub use result_cache::ResultCacheStats;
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
pub(crate) enum ReloadHandler {
    Workspace(Arc<WorkspaceReloader>),
    Server(Arc<ServerReloader>),
}

/// Unified Control Plane facade coordinating live catalog, RBO/physical planner,
/// adaptive scale-up/scale-out routing, query history, and white-box telemetry.
#[derive(Clone)]
pub struct ControlPlane {
    pub(crate) principal: Arc<goose_io::auth::Principal>,
    pub(crate) caller: Option<goose_io::auth::CallerIdentity>,
    pub(crate) tenant: Option<goose_ir::TenantTag>,
    pub(crate) global: Arc<goose_ir::GlobalContext>,
    pub(crate) coordinator: Arc<Coordinator>,
    pub jobs: Arc<JobManager>,
    pub catalog: ControlCatalog,
    pub(crate) request_generation: Option<ServerGeneration>,
    pub(crate) reloader: Option<ReloadHandler>,
    pub(crate) workspace_profile: Option<String>,
    pub(crate) workspace_validator: Option<Arc<WorkspaceValidator>>,
    pub(crate) reload_lock: Arc<parking_lot::Mutex<Option<WorkspaceSourceDocument>>>,
    pub(crate) operator_runtime: Option<Arc<goose_dataframe::internal::RuntimeContext>>,
    pub(crate) table_authorizer: Option<Arc<dyn TableAuthorizer>>,
    pub(crate) overlay: bool,
    pub history: Arc<QueryHistory>,
    pub cluster: Arc<ClusterState>,
    pub(crate) result_cache: Arc<result_cache::ResultCache>,
    pub(crate) draining: Arc<std::sync::atomic::AtomicBool>,
    /// Client requests for jobs and their results.
    pub job_requests: Arc<http_server::JobRequests>,
    pub(crate) coordinator_http_url: Arc<parking_lot::RwLock<Option<String>>>,
    pub(crate) spilled_bytes: Arc<std::sync::atomic::AtomicU64>,
    pub(crate) query_metrics: Arc<metrics::QueryMetrics>,
    pub(crate) cors_allow_origins: Arc<[String]>,
    pub mode: String,
    pub warehouse_dir: Option<PathBuf>,
    pub warehouse_location: Option<String>,
    pub spill_dir: Option<PathBuf>,
    pub remote_spill_uri: Option<String>,
    pub slow_query_threshold_ms: Option<u64>,
    pub local_files_root: Option<PathBuf>,
    pub(crate) pg_port: Option<u16>,
    pub default_storage_credentials: goose_io::credentials::StorageCredentials,
    pub(crate) shuffle_credentials: Option<goose_io::credentials::StorageCredentials>,
    pub(crate) state_credentials: Option<goose_io::credentials::StorageCredentials>,
    pub(crate) catalog_update: Arc<CatalogGate>,
    pub(crate) adhoc_write_epoch: Arc<std::sync::atomic::AtomicU64>,
}

#[derive(Default)]
pub(crate) struct CatalogGate {
    // Shared by every overlay. Publish destination revisions under the snapshot gate.
    pub(crate) storage: parking_lot::RwLock<goose_dataframe::context::StorageRevisions>,
    // Serialize binding and execution of mutations while staged output is private.
    pub(crate) writer: parking_lot::Mutex<()>,
    // Readers hold a consistent view across storage publication and catalog refresh.
    pub(crate) snapshot: parking_lot::RwLock<()>,
}

impl CatalogGate {
    pub(crate) fn read(&self) -> parking_lot::RwLockReadGuard<'_, ()> {
        self.snapshot.read()
    }

    pub(crate) fn write(
        &self,
    ) -> (
        parking_lot::MutexGuard<'_, ()>,
        parking_lot::RwLockWriteGuard<'_, ()>,
    ) {
        (self.writer.lock(), self.snapshot.write())
    }
}

pub(crate) fn parse_tenant(id: Option<&str>) -> Result<goose_ir::TenantTag, ControlError> {
    goose_ir::TenantTag::new(
        id.unwrap_or(goose_ir::tenant::DEFAULT_TENANT_ID),
        goose_ir::tenant::DEFAULT_TENANT_WEIGHT,
    )
    .map_err(|e| ControlError::invalid_sql(e.to_string()))
}

/// Acquire the lease before submission. A rejected or discarded task releases
/// it even if the executor never invokes the closure.
pub fn background_reconcile_task(
    inflight: &Arc<std::sync::atomic::AtomicBool>,
    spill_due: bool,
) -> Option<impl FnOnce() + Send + 'static + use<>> {
    use std::sync::atomic::Ordering;
    if !spill_due
        && goose_exec::ExecGlobalContext::current().pending_shuffle_cleanups() == 0
        && goose_io::IoGlobalContext::current().pending_segment_aborts() == 0
    {
        return None;
    }
    struct ResetGuard(Arc<std::sync::atomic::AtomicBool>);
    impl Drop for ResetGuard {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Release);
        }
    }
    inflight
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .ok()?;
    let guard = ResetGuard(inflight.clone());
    Some(move || {
        let _reset = guard;
        let io = goose_io::IoGlobalContext::current();
        if spill_due {
            let count = io.spill_governor().reconcile_cleanup();
            if count > 0 {
                log::info!("Reconciled {count} deferred spill files");
            }
        }
        let count = goose_exec::ExecGlobalContext::current().reconcile_shuffle_cleanup_due();
        if count > 0 {
            log::info!("Reconciled {count} deferred remote shuffle jobs");
        }
        io.reconcile_aborted_uploads_due();
    })
}

pub(crate) fn spawn_blocking<F, T>(run: F) -> tokio::task::JoinHandle<T>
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

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn parse_tenant_for_test(id: Option<&str>) -> Result<goose_ir::TenantTag, ControlError> {
    parse_tenant(id)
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
