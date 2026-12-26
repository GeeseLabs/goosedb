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

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use asyncband::shutdown as async_shutdown;
use goose_control::AuthState;
use goose_control::BearerToken;
use goose_control::ClusterTokens;
use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use goose_control::OptimizeOptions;
use goose_control::PgWireServer;
use goose_control::pgwire::serve_listeners;
use goose_io::workspace::TrustPosture as WorkspacePosture;
use goose_io::workspace::WorkspaceSpec;

use crate::cli::ServeArgs;
use crate::cli::ShuffleCompressionArg;
use crate::cli::ShuffleModeArg;
use crate::config;
use crate::config::ByteSize;
use crate::config::ServerConfigFile;
use crate::error::CliError;
use crate::platform::ShutdownSignal;
use crate::platform::close_cache;
use crate::platform::default_threads;
use crate::platform::open_cache;
use crate::platform::prepare_local_warehouse;
use crate::platform::resolve_default_timeout;
use crate::platform::resolve_drain_timeout;
use crate::platform::resolve_idle_exit;
use crate::platform::resolve_memory_limit_bytes;
use crate::platform::resolve_node_cache_settings;
use crate::platform::resolve_optional_threads;
use crate::platform::resolve_scratch_dir;
use crate::platform::resolve_size;
use crate::platform::resolve_string;
use crate::platform::resolve_usize;
use crate::workspace;

const AUTO_COMPACT_INTERVAL_SECS: u64 = 60;
const SPILL_RECONCILE_INTERVAL_SECS: u64 = 30;

pub struct ResolvedServeConfig {
    allow_local_paths: bool,
    pub grants: Vec<goose_io::policy::LocationGrant>,
    read_only: bool,
    cors_allow_origins: Vec<String>,
    warehouse: Option<String>,
    pub http_addr: String,
    pub pg_port: Option<u16>,
    scratch_dir: Option<PathBuf>,
    auto_compact: bool,
    shuffle_mode: ShuffleModeArg,
    shuffle_compression: ShuffleCompressionArg,
    shuffle_uri: Option<String>,
    pub remote_spill_uri: Option<String>,
    pub slow_query_ms: Option<u64>,
    pub max_concurrent_jobs: Option<usize>,
    pub max_queued_jobs: Option<usize>,
    pub state_uri: Option<String>,
    pub job_store_tier: goose_control::JobStoreTier,
    default_timeout_ms: Option<u64>,
    default_max_scan_bytes: Option<u64>,
    max_cell_input_rows: Option<usize>,
    max_cell_input_bytes: Option<usize>,
    notebooks_dir: Option<PathBuf>,
    drain_timeout: Duration,
    pub idle_exit: Option<Duration>,
    pub bearer: Option<String>,
    cluster_tokens: ClusterTokens,
    access_policy: Option<goose_control::CatalogAccessPolicy>,
    pub common_threads: Option<usize>,
    pub memory_limit_bytes: Option<usize>,
    pub result_cache: goose_control::ResultCacheConfig,
    cache: goose_io::caching::CacheSettings,
    pub pool: goose_control::PoolConfig,
}

fn parse_cors_origins(
    args: &ServeArgs,
    file: &ServerConfigFile,
) -> exn::Result<Vec<String>, CliError> {
    let origins = if !args.cors_allow_origin.is_empty() {
        args.cors_allow_origin.clone()
    } else if let Some(value) = config::non_empty_env("GOOSE_CORS_ALLOW_ORIGIN") {
        value.split(',').map(str::to_owned).collect()
    } else {
        file.server.cors_allow_origins.clone()
    };
    let policy = goose_io::HttpUrlPolicy::default();
    origins
        .into_iter()
        .map(|raw| {
            let origin = raw.trim();
            let parsed = policy.validate_http_url(origin).map_err(|_| {
                CliError::invalid_arg(
                    "Each CORS origin must be a specific HTTP(S) origin; wildcard is rejected",
                )
            })?;
            if parsed.origin().ascii_serialization() != origin {
                exn::bail!(CliError::invalid_arg(
                    "A CORS origin must contain only a scheme, host and optional port",
                ));
            }
            Ok(origin.to_owned())
        })
        .collect()
}

fn resolve_pool_config(
    args: &ServeArgs,
    file: &ServerConfigFile,
) -> exn::Result<goose_control::PoolConfig, CliError> {
    let mut pool = goose_control::PoolConfig {
        auto_slots_per_worker: true,
        ..Default::default()
    };
    if let Some(sz) = resolve_size(
        args.scale_out_threshold,
        "GOOSE_SCALE_OUT_THRESHOLD",
        file.pool.scale_out_threshold,
    )? {
        pool.scale_out_threshold_bytes = sz.as_u64();
    }
    pool.max_local_scan_bytes = resolve_size(
        args.max_local_scan,
        "GOOSE_MAX_LOCAL_SCAN",
        file.pool.max_local_scan,
    )?
    .map(|size| size.as_u64());
    pool.validate().map_err(CliError::from_control)?;
    Ok(pool)
}

pub fn resolve_serve_config(
    args: &ServeArgs,
    file: &ServerConfigFile,
) -> exn::Result<ResolvedServeConfig, CliError> {
    let allow_local_paths = config::resolve_allow_local_paths(
        args.allow_local_paths,
        file.server.allow_local_paths.unwrap_or(false),
    )?;
    let grants = config::resolve_grants(&args.grants, &file.server.grants)?;
    let read_only = config::resolve_bool_env(
        args.read_only,
        "GOOSE_READ_ONLY",
        file.server.read_only.unwrap_or(false),
    )?;
    let cors_allow_origins = parse_cors_origins(args, file)?;
    let warehouse = resolve_string(
        args.effective_catalog(),
        "GOOSE_CATALOG",
        file.server.catalog.as_deref(),
    );
    let http_addr = resolve_string(
        args.http.as_deref(),
        "GOOSE_HTTP_ADDR",
        file.server.http.as_deref(),
    )
    .unwrap_or_else(|| "127.0.0.1:8080".into());
    let pg_port = resolve_usize(
        args.pg_port.map(usize::from),
        "GOOSE_PG_PORT",
        file.server.pg_port.map(usize::from),
    )?
    .map(|port| {
        u16::try_from(port)
            .map_err(|_| CliError::invalid_arg("The PostgreSQL port must be at most 65535"))
    })
    .transpose()?;
    let scratch_dir = resolve_scratch_dir(
        args.common.scratch_dir.as_deref(),
        file.server.scratch_dir.as_deref(),
    );

    let state_uri = resolve_string(
        args.state_uri.as_deref(),
        "GOOSE_STATE_URI",
        file.server.state_uri.as_deref(),
    );
    let tier = resolve_string(
        args.job_store_tier.as_deref(),
        "GOOSE_JOB_STORE_TIER",
        file.server.job_store_tier.as_deref(),
    );
    let job_store_tier = goose_control::JobStoreTier::resolve(
        tier.as_deref().unwrap_or("auto"),
        scratch_dir.as_deref(),
        state_uri.as_deref(),
    )
    .map_err(CliError::invalid_arg)?;

    let auto_compact = args.auto_compact || file.server.auto_compact.unwrap_or(false);
    let shuffle_mode = if let Some(value) = args.shuffle_mode {
        value
    } else if let Some(raw) = config::non_empty_env("GOOSE_SHUFFLE_MODE") {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" => ShuffleModeArg::Auto,
            "direct_tcp" | "direct-tcp" => ShuffleModeArg::DirectTcp,
            "object_store" | "object-store" => ShuffleModeArg::ObjectStore,
            other => {
                exn::bail!(CliError::invalid_arg(format!(
                    "Invalid GOOSE_SHUFFLE_MODE '{other}' (expected auto, direct_tcp, or object_store)"
                )));
            }
        }
    } else {
        file.server.shuffle_mode.unwrap_or(ShuffleModeArg::Auto)
    };
    let shuffle_compression = if let Some(value) = args.shuffle_compression {
        value
    } else if let Some(raw) = config::non_empty_env("GOOSE_SHUFFLE_COMPRESSION") {
        parse_shuffle_compression_env(&raw)?
    } else {
        file.server
            .shuffle_compression
            .unwrap_or(ShuffleCompressionArg::Auto)
    };
    let shuffle_uri = args
        .shuffle_uri
        .clone()
        .or_else(|| config::non_empty_env("GOOSE_SHUFFLE_URI"))
        .or_else(|| file.server.shuffle_uri.clone());
    if let Some(uri) = shuffle_uri.as_deref()
        && !goose_io::is_remote_uri(uri)
    {
        exn::bail!(CliError::invalid_arg(
            "--shuffle-uri must be a remote object-store URI (for example s3://bucket/_goose_shuffle); use --scratch-dir for local node spill and cache"
        ));
    }
    let remote_spill_uri = args
        .remote_spill_uri
        .clone()
        .or_else(|| config::non_empty_env("GOOSE_REMOTE_SPILL_URI"))
        .or_else(|| file.server.remote_spill_uri.clone());
    if let Some(uri) = remote_spill_uri.as_deref()
        && !goose_io::is_remote_uri(uri)
    {
        exn::bail!(CliError::invalid_arg(
            "--remote-spill-uri must be a remote object-store URI (for example s3://bucket/_goose_spill); use --scratch-dir for local node spill"
        ));
    }
    let slow_query_ms = resolve_usize(
        args.slow_query_ms
            .map(|ms| usize::try_from(ms).unwrap_or(usize::MAX)),
        "GOOSE_SLOW_QUERY_MS",
        file.server
            .slow_query_ms
            .map(|ms| usize::try_from(ms).unwrap_or(usize::MAX)),
    )?
    .map(|ms| ms as u64);
    let max_concurrent_jobs = resolve_usize(
        args.max_concurrent_jobs,
        "GOOSE_MAX_CONCURRENT_JOBS",
        file.server.max_concurrent_jobs,
    )?;
    if max_concurrent_jobs == Some(0) {
        exn::bail!(CliError::invalid_arg(
            "max-concurrent-jobs must be greater than zero"
        ));
    }
    let max_queued_jobs = resolve_usize(
        args.max_queued_jobs,
        "GOOSE_MAX_QUEUED_JOBS",
        file.server.max_queued_jobs,
    )?;

    let default_timeout_ms =
        resolve_default_timeout(args.default_timeout, file.server.default_timeout)?
            .map(|duration| {
                duration
                    .checked_millis()
                    .ok_or_else(|| CliError::invalid_arg("Default timeout too large"))
            })
            .transpose()?;
    let default_max_scan_bytes = resolve_size(
        args.default_max_scan,
        "GOOSE_DEFAULT_MAX_SCAN",
        file.server.default_max_scan,
    )?
    .map(ByteSize::as_u64);
    let max_cell_input_rows = resolve_usize(
        args.max_cell_input_rows,
        "GOOSE_MAX_CELL_INPUT_ROWS",
        file.server.max_cell_input_rows,
    )?;
    if max_cell_input_rows == Some(0) {
        exn::bail!(CliError::invalid_arg(
            "max-cell-input-rows must be greater than zero"
        ));
    }
    let max_cell_input_bytes = resolve_size(
        args.max_cell_input_bytes,
        "GOOSE_MAX_CELL_INPUT_BYTES",
        file.server.max_cell_input,
    )?
    .map(|b| usize::try_from(b.as_u64()).unwrap_or(usize::MAX));
    if max_cell_input_bytes == Some(0) {
        exn::bail!(CliError::invalid_arg(
            "max-cell-input-bytes must be greater than zero"
        ));
    }
    let notebooks_dir = args
        .notebooks_dir
        .clone()
        .or_else(|| config::non_empty_env("GOOSE_NOTEBOOKS_DIR").map(PathBuf::from))
        .or_else(|| file.server.notebooks_dir.clone());

    let drain_timeout = resolve_drain_timeout(args.drain_timeout, file.server.drain_timeout)?;
    let idle_exit = resolve_idle_exit(args.idle_exit, file.server.idle_exit)?;
    let bearer = config::resolve_bearer_credential(
        args.token.as_deref(),
        args.token_file.as_deref(),
        || file.auth_credential(),
    )?;

    let common_threads = resolve_optional_threads(args.common.threads, file.execution.threads)?;
    let pool = resolve_pool_config(args, file)?;
    // Coordinator local execution uses its own memory envelope rather than dividing by
    // remote workers' slot concurrency.
    let memory_limit_bytes =
        resolve_memory_limit_bytes(args.common.memory_limit, file.execution.memory_limit, 1)?;
    let result_cache = goose_control::ResultCacheConfig::for_server(
        resolve_size(
            args.result_cache_bytes,
            "GOOSE_RESULT_CACHE_BYTES",
            file.server.result_cache_bytes,
        )?
        .map(ByteSize::as_usize)
        .transpose()?,
        memory_limit_bytes,
    );
    let cache = resolve_node_cache_settings(&args.cache, &file.cache, scratch_dir.as_deref())?;

    Ok(ResolvedServeConfig {
        allow_local_paths,
        grants,
        read_only,
        cors_allow_origins,
        warehouse,
        http_addr,
        pg_port,
        scratch_dir,
        auto_compact,
        shuffle_mode,
        shuffle_compression,
        shuffle_uri,
        remote_spill_uri,
        slow_query_ms,
        max_concurrent_jobs,
        max_queued_jobs,
        state_uri,
        job_store_tier,
        default_timeout_ms,
        default_max_scan_bytes,
        max_cell_input_rows,
        max_cell_input_bytes,
        notebooks_dir,
        drain_timeout,
        idle_exit,
        cluster_tokens: cluster_tokens(args, &file.auth)?,
        access_policy: config::load_access_policy(&file.access)?,
        bearer,
        common_threads,
        memory_limit_bytes,
        result_cache,
        cache,
        pool,
    })
}

/// A client that waited for a job sends the request for its result within this time.
const RESULT_PICKUP: Duration = Duration::from_secs(1);

/// Refuse new jobs, then wait for running ones and for their clients to fetch the results:
/// stopping the HTTP server closes open connections.
pub(crate) async fn drain_coordinator(control: &ControlPlane, drain_timeout: Duration) {
    control.begin_drain();
    let deadline = tokio::time::Instant::now() + drain_timeout;
    while tokio::time::Instant::now() < deadline {
        if control.cluster.active_queries() == 0
            && control.jobs.active_job_count() == 0
            && control.job_requests.quiet_for(RESULT_PICKUP)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    control.jobs.cancel_all();
}

pub(crate) async fn wait_for_coordinator_idle(idle_exit: Option<Duration>, control: ControlPlane) {
    let Some(exit_after) = idle_exit else {
        return std::future::pending().await;
    };
    let mut idle_since: Option<tokio::time::Instant> = None;
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if control.cluster.active_queries() == 0
            && control.jobs.active_job_count() == 0
            && control.job_requests.quiet_for(Duration::ZERO)
        {
            let since = *idle_since.get_or_insert_with(tokio::time::Instant::now);
            let elapsed = Duration::from_millis(control.cluster.idle_elapsed_ms());
            if since.elapsed() >= exit_after && elapsed >= exit_after {
                return;
            }
        } else {
            idle_since = None;
        }
    }
}

pub(crate) async fn reload_workspace_blocking(
    control: ControlPlane,
    warehouse: Option<String>,
    spec: WorkspaceSpec,
) -> exn::Result<(), CliError> {
    tokio::task::spawn_blocking(move || control.reload_workspace(warehouse.as_deref(), Some(&spec)))
        .await
        .map_err(|error| CliError::internal(format!("Workspace task failed: {error}")))?
        .map_err(CliError::from_control)
}

fn serve_sleep(duration: Duration) -> tokio::time::Sleep {
    tokio::time::sleep(duration)
}

fn spawn_auto_compact(
    control: ControlPlane,
    interval_secs: u64,
    watch: async_shutdown::ShutdownWatch,
) -> tokio::task::JoinHandle<()> {
    let interval = Duration::from_secs(interval_secs.max(1));
    tokio::spawn(async move {
        loop {
            tokio::select! {
                biased;
                _ = watch.shutdown_requested() => break,
                _ = serve_sleep(interval) => {
                    if control.cluster.active_queries() > 0 {
                        continue;
                    }
                    let ctrl = control.clone();
                    let compact = tokio::task::spawn_blocking(move || {
                        for rec in ctrl.catalog_view().tables {
                            if !matches!(
                                rec.kind,
                                goose_control::TableKind::Iceberg
                            ) || rec.pinned_snapshot_id().is_some()
                            {
                                continue;
                            }
                            if ctrl.cluster.active_queries() > 0 {
                                break;
                            }
                            if let Ok(rep) = ctrl.catalog_maintenance(&rec.name)
                                && rep.compaction_recommended
                                    && let Err(e) = ctrl.optimize_table(
                                        &rec.name,
                                        &OptimizeOptions::default(),
                                    ) {
                                        log::warn!(
                                            "Auto-compact skipped for '{}': {e}",
                                            rec.name
                                        );
                                    }
                        }
                    })
                    .await;
                    if let Err(error) = compact {
                        log::warn!("Auto-compact task failed: {error}");
                    }
                }
            }
        }
    })
}

const WATCH_POLL_INTERVAL: Duration = Duration::from_millis(500);
const REMOTE_POLL_INTERVAL: Duration = Duration::from_secs(5);

pub(crate) struct ReloadWatchSpec {
    pub enabled: bool,
    pub extra_paths: Vec<PathBuf>,
}

fn extra_files_fingerprint(paths: &[PathBuf]) -> Vec<(PathBuf, Option<String>)> {
    paths
        .iter()
        .map(|path| {
            let hash = std::fs::read_to_string(path)
                .ok()
                .map(|text| goose_control::workspace_sha256_hex(&text));
            (path.clone(), hash)
        })
        .collect()
}

/// Poll object storage at most once every five seconds. Local configuration
/// files keep their shorter interval even alongside a remote workspace.
pub(crate) fn spawn_reloader_task(
    control: ControlPlane,
    #[cfg(unix)] mut hup: tokio::signal::unix::Signal,
    watch_spec: ReloadWatchSpec,
    shutdown: async_shutdown::ShutdownWatch,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let source = control.workspace_source();
        let watch_active =
            watch_spec.enabled && (source.is_some() || !watch_spec.extra_paths.is_empty());
        if watch_spec.enabled && !watch_active {
            log::warn!("--watch enabled, but no workspace or configuration file is attached");
        }
        let remote = control.has_remote_workspace();
        if watch_active
            && let Some(src) = source
            && !remote
            && let Ok(goose_control::WorkspaceLoad::Loaded(doc)) = src.load_if_changed(None)
        {
            control.set_workspace_etag(doc.etag);
        }
        let mut last_extra = if watch_active {
            extra_files_fingerprint(&watch_spec.extra_paths)
        } else {
            Vec::new()
        };
        let clock = goose_ir::GlobalContext::current();
        let mut last_poll = clock.monotonic_ns();
        let mut last_spill_reconcile = clock.monotonic_ns();
        let spill_reconcile_interval = Duration::from_secs(SPILL_RECONCILE_INTERVAL_SECS);
        let bg_reconcile_inflight = Arc::new(std::sync::atomic::AtomicBool::new(false));
        loop {
            #[cfg(unix)]
            let signal = hup.recv();
            #[cfg(not(unix))]
            let signal = std::future::pending::<Option<()>>();
            let has_pending_shuffle =
                goose_exec::ExecGlobalContext::current().pending_shuffle_cleanups() > 0
                    || goose_io::IoGlobalContext::current().pending_segment_aborts() > 0;
            let poll_delay = if watch_active || has_pending_shuffle {
                WATCH_POLL_INTERVAL
            } else {
                Duration::from_secs(2)
            };
            let reason = tokio::select! {
                biased;
                _ = shutdown.shutdown_requested() => break,
                Some(()) = signal => "sighup",
                _ = serve_sleep(poll_delay) => {
                    if watch_active {
                        "watch"
                    } else {
                        "spill_reconcile"
                    }
                }
            };
            let now = clock.monotonic_ns();
            let spill_due = Duration::from_nanos(now.saturating_sub(last_spill_reconcile))
                >= spill_reconcile_interval;
            if spill_due {
                last_spill_reconcile = now;
            }
            let shuffle_due = goose_exec::ExecGlobalContext::current().pending_shuffle_cleanups()
                > 0
                || goose_io::IoGlobalContext::current().pending_segment_aborts() > 0;
            if (spill_due || shuffle_due)
                && bg_reconcile_inflight
                    .compare_exchange(
                        false,
                        true,
                        std::sync::atomic::Ordering::AcqRel,
                        std::sync::atomic::Ordering::Acquire,
                    )
                    .is_ok()
            {
                let inflight = Arc::clone(&bg_reconcile_inflight);
                goose_exec::ExecGlobalContext::current().spawn_background_reconcile(move || {
                    struct ResetGuard(Arc<std::sync::atomic::AtomicBool>);
                    impl Drop for ResetGuard {
                        fn drop(&mut self) {
                            self.0.store(false, std::sync::atomic::Ordering::Release);
                        }
                    }
                    let _reset = ResetGuard(inflight);
                    if spill_due {
                        let reconciled = goose_io::IoGlobalContext::current()
                            .spill_governor()
                            .reconcile_cleanup();
                        if reconciled > 0 {
                            log::info!(
                                "Spill governor reconciled {reconciled} deferred spill file(s)"
                            );
                        }
                    }
                    let shuffle_reconciled =
                        goose_exec::ExecGlobalContext::current().reconcile_shuffle_cleanup_due();
                    if shuffle_reconciled > 0 {
                        log::info!(
                            "Shuffle cleanup reconciled {shuffle_reconciled} deferred remote shuffle job(s)"
                        );
                    }
                    let _ = goose_io::IoGlobalContext::current().reconcile_aborted_uploads_due();
                });
            }
            if reason == "spill_reconcile" {
                continue;
            }
            let mut poll = reason == "watch";
            if poll && !watch_spec.extra_paths.is_empty() {
                let next = extra_files_fingerprint(&watch_spec.extra_paths);
                poll = next == last_extra;
                last_extra = next;
            }
            let elapsed = Duration::from_nanos(now.saturating_sub(last_poll));
            if poll && (source.is_none() || (remote && elapsed < REMOTE_POLL_INTERVAL)) {
                continue;
            }
            last_poll = now;
            let ctrl = control.clone();
            match tokio::task::spawn_blocking(move || {
                if poll {
                    ctrl.poll_workspace()
                } else {
                    ctrl.reload().map(Some)
                }
            })
            .await
            {
                Ok(Ok(None)) => continue,
                Ok(Ok(Some(summary))) => {
                    log::info!("Reloaded server configuration ({reason}): {summary:?}");
                    if !summary.restart_required_fields.is_empty() {
                        log::warn!(
                            "Reload ({reason}) detected startup-only setting changes requiring restart: {}",
                            summary.restart_required_fields.join(", ")
                        );
                    }
                }
                Ok(Err(error)) => {
                    log::warn!(
                        "Configuration reload ({reason}) rejected (keeping previous configuration): {error}"
                    );
                }
                Err(error) => {
                    log::warn!(
                        "Configuration reload task ({reason}) failed (keeping previous configuration): {error}"
                    );
                }
            }
        }
    })
}

pub(crate) fn format_restart_warning(fields: &[String]) -> Option<String> {
    if fields.is_empty() {
        return None;
    }
    Some(format!(
        "Restart required for changed startup-only settings: {}",
        fields.join(", ")
    ))
}

#[derive(Clone, PartialEq)]
struct StartupServeSnapshot {
    http_addr: String,
    pg_port: Option<u16>,
    read_only: bool,
    allow_local_paths: bool,
    grants: Vec<goose_io::policy::LocationGrant>,
    cors_allow_origins: Vec<String>,
    warehouse: Option<String>,
    scratch_dir: Option<PathBuf>,
    auto_compact: bool,
    shuffle_mode: ShuffleModeArg,
    shuffle_compression: ShuffleCompressionArg,
    shuffle_uri: Option<String>,
    remote_spill_uri: Option<String>,
    slow_query_ms: Option<u64>,
    max_concurrent_jobs: Option<usize>,
    max_queued_jobs: Option<usize>,
    state_uri: Option<String>,
    job_store_tier: goose_control::JobStoreTier,
    default_timeout_ms: Option<u64>,
    default_max_scan_bytes: Option<u64>,
    effective_max_cell_input_rows: usize,
    effective_max_cell_input_bytes: usize,
    notebooks_dir: Option<PathBuf>,
    drain_timeout: Duration,
    idle_exit: Option<Duration>,
    threads: Option<usize>,
    memory_limit_bytes: Option<usize>,
    result_cache: goose_control::ResultCacheConfig,
    cache_dir: Option<PathBuf>,
    cache_disk_bytes: u64,
    cache_memory_bytes: usize,
    scale_out_threshold_bytes: u64,
    max_local_scan_bytes: Option<u64>,
}

impl StartupServeSnapshot {
    fn from_resolved(resolved: &ResolvedServeConfig, spec: &WorkspaceSpec) -> Self {
        Self {
            http_addr: resolved.http_addr.clone(),
            pg_port: resolved.pg_port,
            read_only: resolved.read_only,
            allow_local_paths: resolved.allow_local_paths,
            grants: resolved.grants.clone(),
            cors_allow_origins: resolved.cors_allow_origins.clone(),
            warehouse: resolved.warehouse.clone(),
            scratch_dir: resolved.scratch_dir.clone(),
            auto_compact: resolved.auto_compact,
            shuffle_mode: resolved.shuffle_mode,
            shuffle_compression: resolved.shuffle_compression,
            shuffle_uri: resolved.shuffle_uri.clone(),
            remote_spill_uri: resolved.remote_spill_uri.clone(),
            slow_query_ms: resolved.slow_query_ms,
            max_concurrent_jobs: resolved.max_concurrent_jobs,
            max_queued_jobs: resolved.max_queued_jobs,
            state_uri: resolved.state_uri.clone(),
            job_store_tier: resolved.job_store_tier,
            default_timeout_ms: resolved.default_timeout_ms,
            default_max_scan_bytes: resolved.default_max_scan_bytes,
            effective_max_cell_input_rows: resolved
                .max_cell_input_rows
                .or(spec.limits.max_cell_input_rows)
                .unwrap_or(goose_control::DEFAULT_MAX_INPUT_ROWS),
            effective_max_cell_input_bytes: resolved
                .max_cell_input_bytes
                .or(spec.limits.max_cell_input_bytes)
                .unwrap_or(goose_control::DEFAULT_MAX_INPUT_BYTES),
            notebooks_dir: resolved.notebooks_dir.clone(),
            drain_timeout: resolved.drain_timeout,
            idle_exit: resolved.idle_exit,
            threads: resolved.common_threads,
            memory_limit_bytes: resolved.memory_limit_bytes,
            result_cache: resolved.result_cache.clone(),
            cache_dir: resolved.cache.cache_dir.clone(),
            cache_disk_bytes: resolved.cache.cache_disk_bytes,
            cache_memory_bytes: resolved.cache.cache_memory_bytes,
            scale_out_threshold_bytes: resolved.pool.scale_out_threshold_bytes,
            max_local_scan_bytes: resolved.pool.max_local_scan_bytes,
        }
    }

    fn diff(&self, next: &Self) -> Vec<String> {
        let mut changed = Vec::new();
        if self.http_addr != next.http_addr {
            changed.push("server.http".into());
        }
        if self.pg_port != next.pg_port {
            changed.push("server.pg_port".into());
        }
        if self.read_only != next.read_only {
            changed.push("server.read_only".into());
        }
        if self.allow_local_paths != next.allow_local_paths {
            changed.push("server.allow_local_paths".into());
        }
        if self.grants != next.grants {
            changed.push("server.grants".into());
        }
        if self.cors_allow_origins != next.cors_allow_origins {
            changed.push("server.cors_allow_origins".into());
        }
        if self.warehouse != next.warehouse {
            changed.push("server.catalog".into());
        }
        if self.scratch_dir != next.scratch_dir {
            changed.push("server.scratch_dir".into());
        }
        if self.auto_compact != next.auto_compact {
            changed.push("server.auto_compact".into());
        }
        if self.shuffle_mode != next.shuffle_mode {
            changed.push("server.shuffle_mode".into());
        }
        if self.shuffle_compression != next.shuffle_compression {
            changed.push("server.shuffle_compression".into());
        }
        if self.shuffle_uri != next.shuffle_uri {
            changed.push("server.shuffle_uri".into());
        }
        if self.remote_spill_uri != next.remote_spill_uri {
            changed.push("server.remote_spill_uri".into());
        }
        if self.slow_query_ms != next.slow_query_ms {
            changed.push("server.slow_query_ms".into());
        }
        if self.max_concurrent_jobs != next.max_concurrent_jobs {
            changed.push("server.max_concurrent_jobs".into());
        }
        if self.max_queued_jobs != next.max_queued_jobs {
            changed.push("server.max_queued_jobs".into());
        }
        if self.state_uri != next.state_uri {
            changed.push("server.state_uri".into());
        }
        if self.job_store_tier != next.job_store_tier {
            changed.push("server.job_store_tier".into());
        }
        if self.default_timeout_ms != next.default_timeout_ms {
            changed.push("server.default_timeout".into());
        }
        if self.default_max_scan_bytes != next.default_max_scan_bytes {
            changed.push("server.default_max_scan".into());
        }
        if self.effective_max_cell_input_rows != next.effective_max_cell_input_rows {
            changed.push("limits.max_cell_input_rows".into());
        }
        if self.effective_max_cell_input_bytes != next.effective_max_cell_input_bytes {
            changed.push("limits.max_cell_input".into());
        }
        if self.notebooks_dir != next.notebooks_dir {
            changed.push("server.notebooks_dir".into());
        }
        if self.drain_timeout != next.drain_timeout {
            changed.push("server.drain_timeout".into());
        }
        if self.idle_exit != next.idle_exit {
            changed.push("server.idle_exit".into());
        }
        if self.threads != next.threads {
            changed.push("execution.threads".into());
        }
        if self.memory_limit_bytes != next.memory_limit_bytes {
            changed.push("execution.memory_limit".into());
        }
        if self.result_cache != next.result_cache {
            changed.push("server.result_cache_bytes".into());
        }
        if self.cache_dir != next.cache_dir {
            changed.push("cache.cache_dir".into());
        }
        if self.cache_disk_bytes != next.cache_disk_bytes {
            changed.push("cache.cache_disk".into());
        }
        if self.cache_memory_bytes != next.cache_memory_bytes {
            changed.push("cache.cache_memory".into());
        }
        if self.scale_out_threshold_bytes != next.scale_out_threshold_bytes {
            changed.push("pool.scale_out_threshold".into());
        }
        if self.max_local_scan_bytes != next.max_local_scan_bytes {
            changed.push("pool.max_local_scan".into());
        }
        changed
    }
}

fn cluster_tokens(
    args: &ServeArgs,
    auth: &config::AuthSection,
) -> exn::Result<ClusterTokens, CliError> {
    let tokens = config::cluster_credentials(args.cluster_token_file.as_deref(), auth)?
        .into_iter()
        .map(BearerToken::new)
        .collect::<exn::Result<Vec<_>, ControlError>>()
        .map_err(CliError::from_control)?;
    Ok(ClusterTokens::new(tokens))
}

struct ServerAuth {
    authenticator: Option<goose_control::jobs::Authenticator>,
    dev_secret: Option<String>,
    insecure: bool,
}

fn server_auth(
    args: &ServeArgs,
    auth: &config::AuthSection,
    has_bearer_token: bool,
    existing_dev_secret: Option<&str>,
) -> exn::Result<ServerAuth, CliError> {
    use goose_control::jobs::Authenticator;
    use goose_io::auth::JwtClaimsPolicy;
    use goose_io::auth::JwtVerifier;
    use goose_io::auth::Principal;
    use goose_io::auth::StaticTokens;
    let string = |name, value: &Option<String>| resolve_string(None, name, value.as_deref());
    let insecure = config::insecure_no_auth(args.insecure_no_auth)?;
    let env_key = config::non_empty_env("GOOSE_HMAC_SECRET");
    let env_file = config::non_empty_env("GOOSE_HMAC_SECRET_FILE").map(PathBuf::from);
    let (hmac_secret, hmac_file) = if env_key.is_some() || env_file.is_some() {
        (env_key, env_file)
    } else {
        (auth.hmac_secret.clone(), auth.hmac_secret_file.clone())
    };
    let hmac_issuer = string("GOOSE_HMAC_ISSUER", &auth.hmac_issuer);
    let hmac_audience = string("GOOSE_HMAC_AUDIENCE", &auth.hmac_audience);
    let oidc_uri = string("GOOSE_OIDC_JWKS_URI", &auth.oidc_jwks_uri);
    let oidc_issuer = string("GOOSE_OIDC_ISSUER", &auth.oidc_issuer);
    let oidc_audience = string("GOOSE_OIDC_AUDIENCE", &auth.oidc_audience);
    let tenant_claim = string("GOOSE_TENANT_CLAIM", &auth.tenant_claim);
    let hmac_mode = hmac_secret.is_some()
        || hmac_file.is_some()
        || hmac_issuer.is_some()
        || hmac_audience.is_some();
    let oidc_mode = oidc_uri.is_some() || oidc_issuer.is_some() || oidc_audience.is_some();
    if [
        has_bearer_token,
        !auth.tokens.is_empty(),
        hmac_mode,
        oidc_mode,
        args.dev_token,
        insecure,
    ]
    .into_iter()
    .filter(|mode| *mode)
    .count()
        > 1
    {
        return Err(CliError::invalid_arg("Choose one client authentication mode: static, scoped static, HMAC, OIDC, --dev-token or --insecure-no-auth").into());
    }
    if tenant_claim.is_some() && !(hmac_mode || oidc_mode) {
        return Err(CliError::invalid_arg("tenant_claim requires JWT authentication").into());
    }
    if tenant_claim.as_ref().is_some_and(|v| v.trim().is_empty()) {
        return Err(CliError::invalid_arg("tenant_claim must be nonempty").into());
    }
    let policy = |issuer: Option<String>,
                  audience: Option<String>|
     -> exn::Result<JwtClaimsPolicy, CliError> {
        let required = |s: Option<String>| {
            s.filter(|v| !v.trim().is_empty()).ok_or_else(|| {
                CliError::invalid_arg("JWT authentication requires issuer and audience")
            })
        };
        Ok(JwtClaimsPolicy {
            issuer: required(issuer)?,
            audience: required(audience)?,
            tenant_claim: tenant_claim.unwrap_or_else(|| "tenant".into()),
        })
    };
    let mut dev_secret = None;
    let authenticator = if hmac_mode {
        let secret = match (hmac_secret, hmac_file) {
            (Some(secret), None) => secret,
            (None, Some(file)) => config::read_token(&file)?,
            _ => {
                return Err(CliError::invalid_arg(
                    "Configure one of hmac_secret or hmac_secret_file",
                )
                .into());
            }
        };
        Some(Authenticator::Jwt(
            JwtVerifier::hmac(policy(hmac_issuer, hmac_audience)?, secret.as_bytes())
                .map_err(CliError::from_io)?,
        ))
    } else if oidc_mode {
        let uri = oidc_uri
            .ok_or_else(|| CliError::invalid_arg("OIDC authentication requires oidc_jwks_uri"))?;
        Some(Authenticator::Jwt(
            JwtVerifier::oidc(policy(oidc_issuer, oidc_audience)?, &uri)
                .map_err(CliError::from_io)?,
        ))
    } else if args.dev_token || !auth.tokens.is_empty() {
        let mut table = StaticTokens::default();
        let supported = Principal::operator().scopes;
        for entry in &auth.tokens {
            let scopes = match &entry.scopes {
                Some(scopes) if scopes.is_subset(&supported) => scopes.clone(),
                Some(_) => {
                    return Err(CliError::invalid_arg(
                        "Unknown static token scope; valid scopes are: query:read, query:maintain, query:write, cluster:admin, metrics:read, workspace:override, notebook:read, notebook:write",
                    )
                    .into());
                }
                None if entry.roles.is_empty() => supported.clone(),
                None => entry
                    .roles
                    .iter()
                    .filter(|r| supported.contains(*r))
                    .cloned()
                    .collect(),
            };
            let principal = Principal {
                subject: entry.subject.clone(),
                tenant: entry.tenant.clone(),
                roles: entry.roles.clone(),
                scopes,
                quota: entry.quota.clone(),
            };
            match (&entry.token, &entry.sha256) {
                (Some(token), None) => table.add(token, principal),
                (None, Some(hex)) => {
                    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                        return Err(CliError::invalid_arg("Expected 64 SHA-256 hex digits").into());
                    }
                    let mut hash = [0; 32];
                    for (i, byte) in hash.iter_mut().enumerate() {
                        *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16)
                            .map_err(|_| CliError::invalid_arg("Invalid token digest"))?;
                    }
                    table.add_digest(hash, principal)
                }
                _ => {
                    return Err(CliError::invalid_arg(
                        "Each scoped token needs exactly one token or sha256",
                    )
                    .into());
                }
            }
            .map_err(CliError::from_io)?;
        }
        if args.dev_token {
            let secret = match existing_dev_secret {
                Some(secret) => secret.to_owned(),
                None => goose_io::auth::generate_dev_token().map_err(CliError::from_io)?,
            };
            table
                .add(&secret, Principal::operator())
                .map_err(CliError::from_io)?;
            dev_secret = Some(secret);
        }
        Some(Authenticator::Static(table))
    } else {
        None
    };
    Ok(ServerAuth {
        authenticator,
        dev_secret,
        insecure,
    })
}

// Memory is a server execution setting. Extract it from the root TOML
// document, then let the workspace loader resolve includes, paths and profiles.
async fn serve_workspace(
    remote: Option<&str>,
    location: Option<&str>,
    args: &ServeArgs,
    file_memory_limit: Option<ByteSize>,
) -> exn::Result<(WorkspaceSpec, Option<usize>), CliError> {
    let profile = args.profile.as_deref();
    let posture = WorkspacePosture::TrustedHost;
    let loaded = workspace::load_server(location, profile, remote).await;
    let error = match loaded {
        Ok(spec) => return Ok((spec, None)),
        Err(error) => error,
    };
    let Some(local) = location.filter(|uri| remote.is_none() && !goose_io::is_remote_uri(uri))
    else {
        return Err(error);
    };
    let path = goose_io::local_path_from_location(local).map_err(CliError::from_io)?;
    use goose_io::workspace::WorkspaceFormat;
    if !matches!(WorkspaceFormat::from_path(&path), Ok(WorkspaceFormat::Toml)) {
        return Err(error);
    }
    let source = workspace::read_local_script(&path)?;
    let Ok(mut doc) = toml::from_str::<toml::Table>(&source) else {
        return Err(error);
    };
    let Some(value) = doc
        .get_mut("limits")
        .and_then(toml::Value::as_table_mut)
        .and_then(|table| table.remove("memory"))
    else {
        return Err(error);
    };
    let bytes: ByteSize = value
        .try_into()
        .map_err(|_| CliError::invalid_arg("Expected a byte size for limits.memory"))?;
    let memory = bytes.as_usize()?;
    if memory == 0 {
        exn::bail!(CliError::invalid_arg("limits.memory must be positive"));
    }
    let document = toml::to_string(&doc)
        .map_err(|_| CliError::invalid_arg("Cannot encode server workspace"))?;
    let selected = workspace::profile(profile);
    let _context = goose_ir::GlobalContext::builder_from_host()
        .host_file(&path, document)
        .build()
        .enter();
    let spec = goose_io::workspace::load_from_path(path, selected.as_deref(), posture)
        .map_err(CliError::from_io)?
        .spec;
    let server_memory_configured = resolve_size(
        args.common.memory_limit,
        "GOOSE_MEMORY_LIMIT",
        file_memory_limit,
    )?
    .is_some();
    Ok((spec, (!server_memory_configured).then_some(memory)))
}

fn parse_serve_workspace_text(
    source: &str,
    path: &std::path::Path,
    args: &ServeArgs,
    file_memory_limit: Option<ByteSize>,
) -> exn::Result<(WorkspaceSpec, Option<usize>), CliError> {
    let selected = workspace::profile(args.profile.as_deref());
    let posture = WorkspacePosture::TrustedHost;
    let first_attempt = {
        let _context = goose_ir::GlobalContext::builder_from_host()
            .host_file(path, source)
            .build()
            .enter();
        goose_io::workspace::load_from_path(path, selected.as_deref(), posture.clone())
    };
    let error = match first_attempt {
        Ok(loaded) => return Ok((loaded.spec, None)),
        Err(error) => CliError::from_io(error),
    };
    let Ok(mut doc) = toml::from_str::<toml::Table>(source) else {
        return Err(error);
    };
    let Some(value) = doc
        .get_mut("limits")
        .and_then(toml::Value::as_table_mut)
        .and_then(|table| table.remove("memory"))
    else {
        return Err(error);
    };
    let bytes: ByteSize = value
        .try_into()
        .map_err(|_| CliError::invalid_arg("Expected a byte size for limits.memory"))?;
    let memory = bytes.as_usize()?;
    if memory == 0 {
        exn::bail!(CliError::invalid_arg("limits.memory must be positive"));
    }
    let document = toml::to_string(&doc)
        .map_err(|_| CliError::invalid_arg("Cannot encode server workspace"))?;
    let _context = goose_ir::GlobalContext::builder_from_host()
        .host_file(path, document)
        .build()
        .enter();
    let spec = goose_io::workspace::load_from_path(path, selected.as_deref(), posture)
        .map_err(CliError::from_io)?
        .spec;
    let server_memory_configured = resolve_size(
        args.common.memory_limit,
        "GOOSE_MEMORY_LIMIT",
        file_memory_limit,
    )?
    .is_some();
    Ok((spec, (!server_memory_configured).then_some(memory)))
}

fn attach_reloader(
    control: ControlPlane,
    args: Arc<ServeArgs>,
    warehouse: Option<String>,
    dev_secret: Option<String>,
    startup_snapshot: StartupServeSnapshot,
) -> ControlPlane {
    // Capture the facade before installing callbacks to avoid reference cycles.
    let target = control.clone();
    let validator_target = control.clone();
    let validator_args = args.clone();
    let validator_dev_secret = dev_secret.clone();
    let validator_startup = startup_snapshot.clone();
    let runtime = tokio::runtime::Handle::current();

    let control = control.with_workspace_validator(Arc::new(move |candidate_text, path_opt| {
        let load = || -> exn::Result<goose_control::WorkspaceCandidateCheck, CliError> {
            let file = config::layers::Settings::load(&validator_args.files, true)?.file;
            let resolved_next = resolve_serve_config(&validator_args, &file)?;
            let bearer = config::resolve_bearer_credential(
                validator_args.token.as_deref(),
                validator_args.token_file.as_deref(),
                || file.auth_credential(),
            )?;
            let server = server_auth(
                &validator_args,
                &file.auth,
                bearer.is_some(),
                validator_dev_secret.as_deref(),
            )?;
            let auth = AuthState {
                auth: bearer
                    .map(BearerToken::new)
                    .transpose()
                    .map_err(CliError::from_control)?,
                authenticator: server.authenticator,
                cluster_auth: cluster_tokens(&validator_args, &file.auth)?,
            };
            let access = config::load_access_policy(&file.access)?;
            validator_target
                .check_auth_transition(&auth, Some(&access))
                .map_err(CliError::from_control)?;

            let (spec, memory) = if let Some(path) = path_opt {
                parse_serve_workspace_text(
                    candidate_text,
                    path,
                    &validator_args,
                    file.execution.memory_limit,
                )?
            } else {
                (
                    workspace::parse_remote(candidate_text, validator_args.profile.as_deref())?,
                    None,
                )
            };
            let next_snapshot = StartupServeSnapshot::from_resolved(&resolved_next, &spec);
            let restart_required_fields = validator_startup.diff(&next_snapshot);
            let warnings = format_restart_warning(&restart_required_fields)
                .into_iter()
                .collect();
            Ok(goose_control::WorkspaceCandidateCheck {
                spec: Some(spec),
                memory_limit: memory,
                restart_required_fields,
                warnings,
            })
        };
        load().map_err(|error| {
            let detail = goose_io::redact_uri_in_text(&error.message);
            ControlError::invalid_request(detail).into()
        })
    }));

    control.with_workspace_reloader(Arc::new(move |remote| {
        let load = || -> exn::Result<_, CliError> {
            let file = config::layers::Settings::load(&args.files, true)?.file;
            let resolved_next = resolve_serve_config(&args, &file)?;
            let bearer = config::resolve_bearer_credential(
                args.token.as_deref(),
                args.token_file.as_deref(),
                || file.auth_credential(),
            )?;
            let server = server_auth(&args, &file.auth, bearer.is_some(), dev_secret.as_deref())?;
            let auth = AuthState {
                auth: bearer
                    .map(BearerToken::new)
                    .transpose()
                    .map_err(CliError::from_control)?,
                authenticator: server.authenticator,
                cluster_auth: cluster_tokens(&args, &file.auth)?,
            };
            let access = config::load_access_policy(&file.access)?;
            let path = workspace::location(args.workspace.clone(), file.server.workspace, false)?;
            let (spec, memory) = runtime.block_on(serve_workspace(
                remote,
                path.as_deref(),
                &args,
                file.execution.memory_limit,
            ))?;
            let next_snapshot = StartupServeSnapshot::from_resolved(&resolved_next, &spec);
            let restart_required_fields = startup_snapshot.diff(&next_snapshot);
            Ok((spec, memory, auth, access, restart_required_fields))
        };
        let (spec, memory, auth, access, restart_required_fields) = load().map_err(|error| {
            let detail = goose_io::redact_uri_in_text(&error.message);
            log::warn!(
                "Server configuration reload rejected ({}): {detail}",
                error.code
            );
            ControlError::invalid_request(format!("Cannot reload server configuration: {detail}"))
        })?;
        target
            .workspace_loader(memory)
            .reload_server(warehouse.as_deref(), &spec, auth, access)
            .map(|mut summary| {
                summary.restart_required_fields = restart_required_fields;
                if let Some(warning) = format_restart_warning(&summary.restart_required_fields) {
                    summary.warnings.push(warning);
                }
                summary
            })
            .inspect(|summary| {
                if !summary.restart_required_fields.is_empty() {
                    log::warn!(
                        "Server reload completed, but startup-only settings require restart: {}",
                        summary.restart_required_fields.join(", ")
                    );
                }
                goose_io::execution_log::event("configuration_reloaded", || {
                    serde_json::json!({
                        "mounts": summary.mounts,
                        "static_tokens": summary.static_tokens,
                        "cluster_tokens": summary.cluster_tokens,
                        "restart_required_fields": summary.restart_required_fields,
                    })
                });
            })
            .map_err(|error| {
                let detail = goose_io::redact_uri_in_text(&error.message);
                log::warn!("Server reload rejected ({}): {detail}", error.code);
                ControlError::invalid_request(format!("Server reload rejected: {detail}")).into()
            })
    }))
}

pub(crate) async fn run(args: ServeArgs) -> exn::Result<(), CliError> {
    let server_file = config::layers::Settings::load(&args.files, true)?.file;
    if server_file.auth.token.is_some() {
        crate::output::stderr_line(format_args!(
            "Warning: plaintext [auth].token in server configuration; use token_file or a scoped token hash."
        ))?;
    }
    let mut resolved = resolve_serve_config(&args, &server_file)?;

    let ServerAuth {
        authenticator,
        dev_secret,
        insecure,
    } = server_auth(&args, &server_file.auth, resolved.bearer.is_some(), None)?;
    if authenticator.is_none() && resolved.bearer.is_none() && !insecure {
        let addr = tokio::net::lookup_host(&resolved.http_addr)
            .await
            .map_err(|_| CliError::invalid_arg("Invalid HTTP bind address"))?
            .next()
            .ok_or_else(|| CliError::invalid_arg("Missing HTTP bind address"))?;
        if !addr.ip().to_canonical().is_loopback() {
            return Err(CliError::auth_required("Non-loopback HTTP requires [auth], --token-file, --dev-token or explicit --insecure-no-auth").into());
        }
        resolved.http_addr = addr.to_string();
    }
    open_cache(&resolved.cache, "coordinator").await?;

    let warehouse_dir = prepare_local_warehouse(resolved.warehouse.as_deref(), true)?;
    // A positional local warehouse is configured on the coordinator. Workers need its
    // absolute location even when launched from another project directory.
    let warehouse_location = match resolved.warehouse.as_deref() {
        Some(location)
            if location != ":memory:"
                && !goose_sample::is_sample_uri(location)
                && !goose_io::is_remote_uri(location) =>
        {
            let path = goose_io::local_path_from_location(location).map_err(CliError::from_io)?;
            Some(
                std::path::absolute(path)
                    .map_err(|e| {
                        CliError::invalid_arg(format!("Cannot resolve local warehouse: {e}"))
                    })?
                    .to_string_lossy()
                    .into_owned(),
            )
        }
        _ => resolved.warehouse.clone(),
    };
    let workspace_path =
        workspace::location(args.workspace.clone(), server_file.server.workspace, false)?;
    let binding =
        crate::workspace::ServerWorkspace::open(workspace_path.as_deref(), resolved.read_only)
            .await?;
    let (spec, memory) = serve_workspace(
        binding.text(),
        workspace_path.as_deref(),
        &args,
        server_file.execution.memory_limit,
    )
    .await?;
    #[cfg(unix)]
    let hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
        .map_err(|error| CliError::internal(format!("Cannot register reload signal: {error}")))?;

    let threshold_bytes = resolved.pool.scale_out_threshold_bytes;
    let advertised_host = config::non_empty_env("GOOSE_ADVERTISE_HOST")
        .map(|host| host.trim().to_owned())
        .filter(|host| !host.is_empty());
    let threads = resolved.common_threads.unwrap_or_else(default_threads);
    let config = ControlPlaneConfig {
        mode: "serve".into(),
        coordinator_advertise_host: advertised_host.clone(),
        allow_local_paths: resolved.allow_local_paths,
        location_grants: resolved.grants.clone(),
        cors_allow_origins: resolved.cors_allow_origins.clone(),
        scale_out_threshold_bytes: threshold_bytes,
        num_threads: threads,
        memory_limit_bytes: resolved.memory_limit_bytes,
        result_cache: resolved.result_cache.clone(),
        warehouse_dir,
        warehouse_location: warehouse_location.clone(),
        shuffle_mode: resolved.shuffle_mode.into(),
        shuffle_wire_compression: resolved.shuffle_compression.into(),
        shuffle_uri: resolved.shuffle_uri.clone(),
        spill_dir: resolved.scratch_dir.as_ref().map(|d| d.join("spill")),
        remote_spill_uri: resolved.remote_spill_uri.clone(),
        slow_query_threshold_ms: resolved.slow_query_ms,
        pg_port: resolved.pg_port,
        ..Default::default()
    };
    if let Some(dir) = &config.spill_dir {
        goose_io::DiskSpillRuntime::reclaim_orphans(dir)
            .map_err(|e| CliError::invalid_arg(format!("Cannot recover scratch directory: {e}")))?;
    }
    let control = binding.attach(ControlPlane::new(config), args.profile.as_deref());

    let startup_snapshot = StartupServeSnapshot::from_resolved(&resolved, &spec);
    let watch_enabled = args.watch;
    let mut watch_extra_paths = Vec::new();
    if let Some(cfg) = &args.files.config {
        watch_extra_paths.push(cfg.clone());
    } else if !args.files.no_config && std::path::Path::new("goose.toml").is_file() {
        watch_extra_paths.push(PathBuf::from("goose.toml"));
    }

    let ws_max_rows = spec.limits.max_cell_input_rows;
    let ws_max_bytes = spec.limits.max_cell_input_bytes;
    let notebooks_dir = resolved.notebooks_dir.clone().or_else(|| {
        workspace_path.as_deref().and_then(|raw| {
            if goose_io::is_remote_uri(raw) {
                return None;
            }
            let p = PathBuf::from(raw);
            let parent = p
                .parent()
                .filter(|d| !d.as_os_str().is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("."));
            Some(parent.join("notebooks"))
        })
    });
    let mut jobs = goose_control::JobOptions {
        authenticator,
        insecure_no_auth: insecure,
        read_only: resolved.read_only,
        default_timeout_ms: resolved.default_timeout_ms,
        default_max_scan_bytes: resolved.default_max_scan_bytes,
        max_upload_bytes: args.max_upload_bytes.map(|size| size.0),
        max_input_rows: resolved
            .max_cell_input_rows
            .or(ws_max_rows)
            .unwrap_or(goose_control::DEFAULT_MAX_INPUT_ROWS),
        max_input_bytes: resolved
            .max_cell_input_bytes
            .or(ws_max_bytes)
            .unwrap_or(goose_control::DEFAULT_MAX_INPUT_BYTES),
        notebooks_dir,
        history_dir: args.history_dir.clone(),
        scratch_dir: resolved.scratch_dir.clone(),
        state_uri: resolved.state_uri.clone(),
        job_store_tier: resolved.job_store_tier,
        max_concurrent_jobs: resolved.max_concurrent_jobs,
        max_queued_jobs: resolved.max_queued_jobs,
        ..Default::default()
    };
    if let Some(token) = resolved.bearer.clone() {
        jobs.auth = Some(goose_control::BearerToken::new(token).map_err(CliError::from_control)?);
    }
    jobs.cluster_auth = std::mem::take(&mut resolved.cluster_tokens);
    reload_workspace_blocking(
        control.workspace_loader(memory),
        warehouse_location.clone(),
        spec,
    )
    .await?;
    control.set_access_policy(resolved.access_policy.clone());
    let store = std::sync::Arc::new(goose_control::MemoryJobStore::new(200));
    let control = control
        .with_job_store(store, jobs)
        .map_err(CliError::from_control)?;

    let control = attach_reloader(
        control,
        Arc::new(args),
        warehouse_location.clone(),
        dev_secret.clone(),
        startup_snapshot,
    );

    let http_server = HttpControlServer::bind(&resolved.http_addr, control.clone())
        .await
        .map_err(CliError::from_control)?;

    let pg_server = PgWireServer::bind_beside(&http_server, &control)
        .await
        .map_err(CliError::from_control)?;

    let bound_http = http_server.local_addr();
    let listen_addr = bound_http.to_string();
    crate::execution_log::startup(
        "serve",
        None,
        threads,
        || {
            let session = control.catalog.read_session();
            let cfg = session.config();
            crate::execution_log::StartupMemory {
                limit: cfg.memory_limit_bytes,
                stage: cfg.remote_stage_memory_limit_bytes,
                shuffle: None,
                worker_pool: None,
            }
        },
        resolved.scratch_dir.as_deref(),
        crate::execution_log::StartupNetwork {
            listen_addr: Some(&listen_addr),
            coordinator_url: None,
            rpc_addr: None,
        },
    );
    log::info!(
        "Goose coordinator started: mode={} engine_version={} git_sha={} protocol_version={} listen_addr={} threads={} memory_limit_bytes={:?}",
        control.mode,
        goose_control::ENGINE_VERSION,
        goose_control::GIT_SHA,
        goose_control::WORKER_PROTOCOL_VERSION,
        listen_addr,
        threads,
        resolved.memory_limit_bytes,
    );
    if insecure {
        const WARNING: &str = "WARN: --insecure-no-auth allows unauthenticated access to Goose";
        eprintln!("{WARNING}");
        log::warn!("{WARNING}");
    }
    let default_adv_host = advertised_host
        .unwrap_or_else(|| goose_control::detect_advertise_host(Some(bound_http.ip())));
    let local_http_url = format!(
        "http://{}",
        goose_control::format_host_port(&default_adv_host, bound_http.port())
    );
    control.set_coordinator_http_url(local_http_url.clone());

    let _pool = control
        .cluster
        .start_pool(resolved.pool)
        .map_err(CliError::from_control)?;

    if let Some(secret) = dev_secret {
        eprintln!("Goose temporary client token: {secret}");
    }
    let workspace_hint = if workspace_path.is_none()
        && warehouse_location.is_none()
        && goose_ir::GlobalContext::current()
            .host_file_is_regular(std::path::Path::new("Goosefile"))
    {
        "\n  Workspace Hint     : ./Goosefile detected (pass -w Goosefile to load it)"
    } else {
        ""
    };
    let access_summary = match &resolved.access_policy {
        Some(policy) => {
            let mode = if policy.default_deny {
                "deny-by-default"
            } else {
                "allow-by-default"
            };
            let count = policy.catalogs.len();
            let noun = if count == 1 { "rule" } else { "rules" };
            format!("{mode} ({count} catalog {noun})")
        }
        None => "open (no [access] policy)".to_owned(),
    };
    // A parent can request shutdown as soon as it observes the listening address.
    let shutdown_signal = ShutdownSignal::install();
    let pg_summary = match &pg_server {
        Some(server) => {
            let addr = server.local_addr();
            log::info!("PostgreSQL listener started: listen_addr={addr}");
            format!("  PostgreSQL clients : {addr}\n")
        }
        None => String::new(),
    };
    crate::output::stderr_line(format_args!(
        "Goose {} ({}) listening:\n\
         \x20 Console & HTTP API : http://{bound_http}/\n{pg_summary}  Worker join        : goose worker --join {local_http_url}\n  Execution          : {threads} threads, {} memory\n  Catalog access     : {access_summary}{workspace_hint}",
        goose_control::BUILD_VERSION,
        control.mode,
        crate::output::memory_limit(resolved.memory_limit_bytes),
    ))?;

    let (shutdown, guard) = async_shutdown::new();
    let watch_http = guard.watch();
    let h_compact = resolved
        .auto_compact
        .then(|| spawn_auto_compact(control.clone(), AUTO_COMPACT_INTERVAL_SECS, guard.watch()));

    let mut h_http = tokio::spawn(serve_listeners(http_server, pg_server, watch_http));
    let reload = spawn_reloader_task(
        control.clone(),
        #[cfg(unix)]
        hup,
        ReloadWatchSpec {
            enabled: watch_enabled,
            extra_paths: watch_extra_paths,
        },
        guard.watch(),
    );

    let jobs = control.jobs.clone();
    let http_result = tokio::select! {
        result = &mut h_http => {
            jobs.cancel_all();
            shutdown.request_shutdown();
            result
        }
        _ = wait_for_coordinator_idle(resolved.idle_exit, control.clone()) => {
            let idle = resolved.idle_exit.map(goose_ir::DurationSpec::from_duration).unwrap_or_else(|| goose_ir::DurationSpec::from_secs(0));
            log::info!("Goose {} idle for {idle}; draining and exiting cleanly.", control.mode);
            eprintln!("Goose {} idle for {idle}; draining and exiting cleanly.", control.mode);
            drain_coordinator(&control, resolved.drain_timeout).await;
            shutdown.request_shutdown();
            h_http.await
        }
        () = jobs.lease_lost() => {
            // A newer coordinator owns the state root. Draining would only attempt
            // writes that now fail, so stop serving and exit with an error.
            eprintln!("Goose {} lost its state root to a newer coordinator; exiting.", control.mode);
            jobs.cancel_all();
            shutdown.request_shutdown();
            let _ = h_http.await;
            Ok(Err(exn::Exn::new(ControlError::cas_conflict(
                "Coordinator lease was taken by a newer coordinator",
            ))))
        }
        _ = shutdown_signal.wait() => {
            log::info!("Shutting down Goose {}...", control.mode);
            eprintln!("Shutting down Goose {}...", control.mode);
            drain_coordinator(&control, resolved.drain_timeout).await;
            shutdown.request_shutdown();
            h_http.await
        }
    };
    let _ = reload.await;
    if let Some(handle) = h_compact {
        let _ = handle.await;
    }
    let _ = goose_io::IoGlobalContext::current()
        .spill_governor()
        .reconcile_cleanup();
    let _ = goose_io::IoGlobalContext::current().reconcile_aborted_uploads();
    let _ = goose_exec::ExecGlobalContext::current().reconcile_shuffle_cleanup();
    close_cache().await?;
    http_result
        .map_err(|e| CliError::internal(format!("HTTP server task failed: {e}")))?
        .map_err(CliError::from_control)?;
    Ok(())
}

pub fn parse_shuffle_compression_env(raw: &str) -> exn::Result<ShuffleCompressionArg, CliError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "auto" => Ok(ShuffleCompressionArg::Auto),
        "always" | "on" | "true" | "1" => Ok(ShuffleCompressionArg::Always),
        "never" | "off" | "false" | "0" => Ok(ShuffleCompressionArg::Never),
        other => exn::bail!(CliError::invalid_arg(format!(
            "Invalid GOOSE_SHUFFLE_COMPRESSION={other:?}; expected auto, always/on, or never/off"
        ))),
    }
}
