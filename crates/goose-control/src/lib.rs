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

#[cfg(feature = "test-utils")]
pub mod authz;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod authz;
pub mod catalog;
#[cfg(feature = "test-utils")]
pub mod catalog_refresh;
#[cfg(not(feature = "test-utils"))]
mod catalog_refresh;
#[cfg(feature = "test-utils")]
pub mod cluster;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod cluster;
mod config;
mod direct;
pub mod error;
mod execution;
#[cfg(feature = "test-utils")]
pub mod fuzzing;
#[cfg(feature = "test-utils")]
pub mod history;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod history;
#[cfg(feature = "test-utils")]
pub mod http_protocol;
#[cfg(not(feature = "test-utils"))]
mod http_protocol;
pub mod http_server;
pub mod jobs;
#[cfg(feature = "test-utils")]
pub mod local_admission;
#[cfg(not(feature = "test-utils"))]
mod local_admission;
#[cfg(feature = "test-utils")]
pub mod metrics;
#[cfg(not(feature = "test-utils"))]
mod metrics;
pub mod pgwire;
#[cfg(feature = "test-utils")]
pub mod planning;
#[cfg(not(feature = "test-utils"))]
mod planning;
#[cfg(feature = "test-utils")]
pub mod pool;
#[cfg(not(feature = "test-utils"))]
mod pool;
pub mod profile_v1;
mod reload;
#[cfg(feature = "test-utils")]
pub mod result_cache;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod result_cache;
#[cfg(feature = "test-utils")]
pub mod routing;
#[cfg(not(feature = "test-utils"))]
mod routing;
mod session;
#[cfg(feature = "test-utils")]
pub mod worker_bootstrap;
#[cfg(not(feature = "test-utils"))]
mod worker_bootstrap;
pub mod worker_channel;
pub(crate) mod workspace_source;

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
pub use catalog::TableKind;
pub use catalog::TableRecord;
pub use cluster::BUILD_VERSION;
pub use cluster::ClusterMetrics;
pub use cluster::ClusterSnapshot;
pub use cluster::ClusterState;
pub use cluster::DEFAULT_MAX_RETIRED_WORKERS;
pub use cluster::ENGINE_VERSION;
pub use cluster::GIT_SHA;
pub use cluster::WORKER_PROTOCOL_VERSION;
pub use cluster::WorkerEntry;
pub use cluster::WorkerLifecycleState;
#[cfg(feature = "test-utils")]
pub use cluster::estimate_logical_scan_bytes;
#[cfg(feature = "test-utils")]
pub use cluster::estimate_physical_scan_bytes;
pub use config::ControlPlaneConfig;
pub use config::ExplainResponse;
pub use config::QueryExecutionResponse;
pub use config::ReloadSummary;
pub use config::Reloader;
pub use config::ServerReloader;
pub use config::UiFocusTarget;
pub use config::WorkspaceReloader;
pub use error::ControlError;
pub use error::ErrorEnvelope;
use goose_distributed::Coordinator;
#[cfg(feature = "test-utils")]
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_ir::ErrorCode;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_session::SessionContext;
pub use goose_session::context::OptimizeOptions;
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
#[cfg(feature = "test-utils")]
pub use history::now_epoch_ms;
pub(crate) use history::rbo_trace_to_dtos;
pub use history::scalar_to_json;
pub use http_protocol::HttpResponse;
pub use http_protocol::http_post_json;
pub use http_protocol::http_request;
pub(crate) use http_protocol::http_request_with_timeout;
pub use http_server::HttpControlServer;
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
pub use jobs::StreamingSha256;
pub use pgwire::PgWireServer;
pub use pool::PoolConfig;
pub use pool::PoolGuard;
pub(crate) use reload::ServerGeneration;
pub use result_cache::ResultCacheConfig;
pub use result_cache::ResultCacheStats;
pub use worker_bootstrap::WorkerBootstrapDto;
pub use worker_bootstrap::detect_advertise_host;
pub use worker_bootstrap::detect_advertise_host_for_host;
pub use worker_bootstrap::discover_worker_bootstrap;
pub use worker_bootstrap::format_host_port;
pub use worker_bootstrap::is_usable_advertise_ip;
pub use worker_bootstrap::parse_coordinator_urls;
pub use workspace_source::LocalWorkspaceSource;
pub use workspace_source::RemoteWorkspaceSource;
pub use workspace_source::WorkspaceLoad;
pub use workspace_source::WorkspaceSource;
pub use workspace_source::WorkspaceSourceDocument;
pub use workspace_source::workspace_sha256_hex;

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
    pub catalog: ControlCatalog,
    pub(crate) request_generation: Option<ServerGeneration>,
    pub(crate) operator_runtime: Option<Arc<goose_session::RuntimeContext>>,
    pub(crate) overlay: bool,
    instance: Arc<ControlInstance>,
}

impl std::ops::Deref for ControlPlane {
    type Target = ControlInstance;

    fn deref(&self) -> &Self::Target {
        &self.instance
    }
}

// Configuration builders and direct field writes detach only the modified facade.
impl std::ops::DerefMut for ControlPlane {
    fn deref_mut(&mut self) -> &mut Self::Target {
        Arc::make_mut(&mut self.instance)
    }
}

/// Resources shared by the coordinator and its request and SQL session overlays.
#[derive(Clone)]
pub struct ControlInstance {
    portal_pool: std::sync::OnceLock<Arc<goose_exec::MemoryPool>>,
    cancel_pool: Arc<jobs::ControlPool>,
    io_pool: Arc<jobs::ControlPool>,
    pub(crate) global: Arc<goose_ir::GlobalContext>,
    pub(crate) coordinator: Arc<Coordinator>,
    pub jobs: Arc<JobManager>,
    pub(crate) reloader: Option<ReloadHandler>,
    pub(crate) reload_lock: Arc<parking_lot::Mutex<Option<WorkspaceSourceDocument>>>,
    pub(crate) table_authorizer: Option<Arc<dyn TableAuthorizer>>,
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
    pub(crate) pg_port: Option<u16>,
    pub ui_focus: Option<UiFocusTarget>,
    pub default_storage_credentials: goose_io::credentials::StorageCredentials,
    pub(crate) shuffle_credentials: Option<goose_io::credentials::StorageCredentials>,
    pub(crate) state_credentials: Option<goose_io::credentials::StorageCredentials>,
    pub(crate) catalog_update: Arc<CatalogGate>,
    pub(crate) adhoc_write_epoch: Arc<std::sync::atomic::AtomicU64>,
}

impl ControlInstance {
    /// Returns the configured local and remote external-spill locations.
    pub fn spill_targets(&self) -> goose_ir::SpillTargets {
        goose_ir::SpillTargets::new(self.spill_dir.clone(), self.remote_spill_uri.clone())
    }
}

#[derive(Default)]
pub(crate) struct CatalogGate {
    // Shared by every overlay. Publish destination revisions under the snapshot gate.
    pub(crate) storage: parking_lot::RwLock<goose_session::context::StorageRevisions>,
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

/// Workload scheduling class mapped onto the shared [`goose_ir::WfqClock`] across
/// job admission, morsel execution, distributed worker pools, and weighted I/O.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkloadClass {
    /// Latency-sensitive point queries, metadata inspection, and short interactive reads.
    Interactive,
    /// Mutating DML/DDL, bulk loads, and heavy batch scans.
    Batch,
    /// Background or explicit table maintenance (`OPTIMIZE`, auto-compaction, spill cleanup).
    Maintain,
}

impl WorkloadClass {
    pub const INTERACTIVE_WEIGHT: u32 = 32;
    pub const BATCH_WEIGHT: u32 = 8;
    pub const MAINTAIN_WEIGHT: u32 = 1;
    /// Estimated scan byte threshold above which a read-only query steps down from
    /// `Interactive` to `Batch` WFQ priority (`64 MiB`).
    pub const BATCH_SCAN_THRESHOLD_BYTES: u64 = 64 << 20;

    pub const fn weight(self) -> u32 {
        match self {
            Self::Interactive => Self::INTERACTIVE_WEIGHT,
            Self::Batch => Self::BATCH_WEIGHT,
            Self::Maintain => Self::MAINTAIN_WEIGHT,
        }
    }

    pub const fn suffix(self) -> &'static str {
        match self {
            Self::Interactive => "interactive",
            Self::Batch => "batch",
            Self::Maintain => "maintain",
        }
    }

    /// Derives the WFQ scheduling [`goose_ir::TenantTag`] for `base` in this workload class.
    ///
    /// Uses a distinct `<tenant>:<class>` lane identifier for every tenant so concurrent
    /// interactive, batch/DML, and maintenance work from the same tenant never shares one
    /// `vruntime` bucket or overwrites another class's weight in [`goose_ir::WfqClock`]. External
    /// caller identity is preserved for authorization, result caching, query history, and
    /// `metrics::tenant_utilizations` telemetry aggregation.
    pub fn scheduling_tenant(self, base: &goose_ir::TenantTag) -> goose_ir::TenantTag {
        let weight = if base.weight() == goose_ir::tenant::DEFAULT_TENANT_WEIGHT {
            self.weight()
        } else {
            let scaled = u64::from(base.weight())
                .saturating_mul(u64::from(self.weight()))
                .saturating_add(u64::from(goose_ir::tenant::DEFAULT_TENANT_WEIGHT) / 2)
                / u64::from(goose_ir::tenant::DEFAULT_TENANT_WEIGHT);
            scaled.clamp(
                u64::from(goose_ir::tenant::MIN_TENANT_WEIGHT),
                u64::from(goose_ir::tenant::MAX_TENANT_WEIGHT),
            ) as u32
        };
        let (stripped, _) = Self::strip_lane_suffix(base.id());
        let suffix = self.suffix();
        let max_prefix = goose_ir::tenant::MAX_TENANT_ID_LEN - suffix.len() - 1;
        let prefix = &stripped[..stripped.len().min(max_prefix)];
        let lane_id = format!("{prefix}:{suffix}");
        goose_ir::TenantTag::new(lane_id, weight).unwrap_or_else(|_| base.clone())
    }

    /// Strips a workload scheduling lane suffix (`:interactive`, `:batch`, `:maintain`) back to
    /// the external tenant identifier and its [`WorkloadClass`], if present.
    pub fn strip_lane_suffix(id: &str) -> (&str, Option<Self>) {
        if let Some(base) = id.strip_suffix(":interactive") {
            (base, Some(Self::Interactive))
        } else if let Some(base) = id.strip_suffix(":batch") {
            (base, Some(Self::Batch))
        } else if let Some(base) = id.strip_suffix(":maintain") {
            (base, Some(Self::Maintain))
        } else {
            (id, None)
        }
    }

    /// Classifies a SQL script for queue admission prior to full physical planning.
    pub fn for_sql_script(
        sql: &str,
        stage_mode: Option<goose_ir::StageExecutionMode>,
        ephemeral: bool,
    ) -> Self {
        if ephemeral {
            return Self::Interactive;
        }
        let statements = goose_sql::split_sql_statements(sql);
        if statements.is_empty() {
            return Self::Interactive;
        }
        let mut all_read_only = true;
        let mut any_maintain = false;
        let mut any_non_maintain_write = false;
        for stmt in &statements {
            if goose_sql::validate_read_only_sql(stmt).is_err() {
                all_read_only = false;
                if matches!(
                    goose_sql::parse_context_sql(stmt),
                    Ok(Some(goose_sql::ContextStatement::Optimize { .. }))
                ) {
                    any_maintain = true;
                } else {
                    any_non_maintain_write = true;
                }
            }
        }
        if any_maintain && !any_non_maintain_write {
            Self::Maintain
        } else if !all_read_only || stage_mode == Some(goose_ir::StageExecutionMode::Batch) {
            Self::Batch
        } else {
            Self::Interactive
        }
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
#[cfg(feature = "test-utils")]
pub fn background_reconcile_task(
    inflight: &Arc<std::sync::atomic::AtomicBool>,
    spill_due: bool,
) -> Option<impl FnOnce() + Send + 'static + use<>> {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    background_reconcile_task_for_host(&host, inflight, spill_due)
}

/// Builds a non-overlapping background reconciliation task bound to an explicit host context.
pub fn background_reconcile_task_for_host(
    host: &Arc<goose_ir::GlobalContext>,
    inflight: &Arc<std::sync::atomic::AtomicBool>,
    spill_due: bool,
) -> Option<impl FnOnce() + Send + 'static + use<>> {
    use std::sync::atomic::Ordering;
    let pending_shuffle = host
        .extension::<goose_distributed::DistributedGlobalContext>()
        .map_or(0, |dist| dist.pending_shuffle_cleanups());
    let pending_aborts = host
        .extension::<goose_io::IoGlobalContext>()
        .map_or(0, |io| io.pending_segment_aborts());
    if !spill_due && pending_shuffle == 0 && pending_aborts == 0 {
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
    let host = Arc::clone(host);
    Some(move || {
        let _reset = guard;
        let _context = host.enter();
        let io = goose_io::IoGlobalContext::of(&host);
        if spill_due {
            let count = io.spill_governor().reconcile_cleanup();
            if count > 0 {
                log::info!("Reconciled {count} deferred spill files");
            }
        }
        if let Some(dist) = host.extension::<goose_distributed::DistributedGlobalContext>() {
            let count = dist.reconcile_shuffle_cleanup_due_for_host(&host);
            if count > 0 {
                log::info!("Reconciled {count} deferred remote shuffle jobs");
            }
        }
        io.reconcile_aborted_uploads_due();
    })
}

pub(crate) fn spawn_blocking<F, T>(
    global: &Arc<goose_ir::GlobalContext>,
    run: F,
) -> tokio::task::JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let global = Arc::clone(global);
    tokio::task::spawn_blocking(move || {
        let _context = global.enter();
        run()
    })
}

/// Parses an optional tenant identifier into a [`goose_ir::TenantTag`] for integration tests.
#[cfg(feature = "test-utils")]
pub fn parse_tenant_for_test(id: Option<&str>) -> Result<goose_ir::TenantTag, ControlError> {
    parse_tenant(id)
}

#[cfg(feature = "test-utils")]
impl ControlPlane {
    pub fn set_caller_for_test(&mut self, caller: Option<goose_io::auth::CallerIdentity>) {
        self.caller = caller;
    }

    pub fn portal_pool_for_test(&self) -> &Arc<goose_exec::MemoryPool> {
        self.portal_pool()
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
