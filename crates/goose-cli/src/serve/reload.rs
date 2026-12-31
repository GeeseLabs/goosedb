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

//! Shared SIGHUP / file-watch reloader, workspace validation, memory-limit stripping, and
//! background auto-compaction across `serve`, `ui`, and `flock`.

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use asyncband::shutdown as async_shutdown;
use goose_control::AuthState;
use goose_control::BearerToken;
use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_lakehouse::workspace::TrustPosture as WorkspacePosture;
use goose_lakehouse::workspace::WorkspaceSpec;

use crate::cli::ConfigFiles;
use crate::cli::ServeArgs;
use crate::config;
use crate::config::ByteSize;
use crate::error::CliError;
use crate::execution_log::ConsoleLog;
use crate::platform::BackgroundReconciler;
use crate::platform::resolve_size;
use crate::serve::auth::cluster_tokens;
use crate::serve::auth::server_auth;
use crate::serve::config::ResolvedServeConfig;
use crate::serve::config::StartupServeSnapshot;
use crate::serve::config::resolve_serve_config_with_console;
use crate::workspace;

const SPILL_RECONCILE_INTERVAL_SECS: u64 = 30;
const WATCH_POLL_INTERVAL: Duration = Duration::from_millis(500);
const REMOTE_POLL_INTERVAL: Duration = Duration::from_secs(5);

#[cfg(unix)]
pub(crate) fn register_hangup() -> exn::Result<tokio::signal::unix::Signal, CliError> {
    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).map_err(|error| {
        CliError::internal(format!("Cannot register reload signal: {error}")).into()
    })
}

pub(crate) fn watch_extra_paths(
    ctx: &goose_ir::GlobalContext,
    files: &ConfigFiles,
) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    if let Some(cfg) = &files.config {
        paths.push(cfg.clone());
    } else if let Some(cfg) = config::non_empty_env_in(ctx, "GOOSE_SERVER_CONFIG")
        .or_else(|| config::non_empty_env_in(ctx, "GOOSE_CONFIG"))
    {
        paths.push(PathBuf::from(cfg));
    }
    paths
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

pub(crate) struct SimpleReloaderConfig {
    pub(crate) label: &'static str,
    pub(crate) warehouse: Option<String>,
}

/// Installs live reloader callbacks for `ui` and managed `flock` servers.
pub(crate) fn attach_simple_reloader<R>(
    control: ControlPlane,
    config: SimpleReloaderConfig,
    load_spec: R,
) -> ControlPlane
where
    R: Fn(Option<&str>) -> exn::Result<(WorkspaceSpec, Vec<String>), CliError>
        + Send
        + Sync
        + 'static,
{
    let SimpleReloaderConfig { label, warehouse } = config;
    let reload_target = control.clone();

    control.with_workspace_reloader(Arc::new(move |remote| {
        let (spec, restart_required_fields) = load_spec(remote).map_err(|error| {
            let detail = goose_io::redact_uri_in_text(&error.message);
            log::warn!(
                "{label} configuration reload rejected ({}): {detail}",
                error.code
            );
            ControlError::invalid_request(format!("Cannot reload {label} configuration: {detail}"))
        })?;
        reload_target
            .reload_workspace_with_summary(warehouse.as_deref(), Some(&spec))
            .map(|mut summary| {
                summary.restart_required_fields = restart_required_fields;
                if let Some(warning) = format_restart_warning(&summary.restart_required_fields) {
                    summary.warnings.push(warning);
                }
                summary
            })
            .map_err(|error| {
                let detail = goose_io::redact_uri_in_text(&error.message);
                log::warn!("{label} reload rejected ({}): {detail}", error.code);
                ControlError::invalid_request(format!("{label} reload rejected: {detail}")).into()
            })
    }))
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

pub(crate) async fn reconcile_shutdown_blocking(
    ctx: &Arc<goose_ir::GlobalContext>,
) -> exn::Result<(), CliError> {
    let host = Arc::clone(ctx);
    tokio::task::spawn_blocking(move || {
        let _host = host.enter();
        crate::platform::reconcile_shutdown(&host);
    })
    .await
    .map_err(|e| CliError::internal(format!("Spill cleanup failed: {e}")).into())
}

pub(crate) fn serve_sleep(duration: Duration) -> tokio::time::Sleep {
    tokio::time::sleep(duration)
}

pub(crate) fn spawn_auto_compact(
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
                    if control.is_draining() {
                        break;
                    }
                    // Cooperatively yield this maintenance tick when interactive or queued
                    // foreground jobs are present.
                    if control.cluster.active_queries() > 0
                        || control.jobs.running_job_count() > 0
                        || control.jobs.queued_job_count() > 0
                    {
                        continue;
                    }
                    if let Err(error) = control.auto_compact_if_idle().await
                        && !control.is_draining()
                    {
                        log::warn!("Auto-compact task failed: {error}");
                    }
                }
            }
        }
    })
}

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
    ctx: &Arc<goose_ir::GlobalContext>,
    control: ControlPlane,
    #[cfg(unix)] mut hup: tokio::signal::unix::Signal,
    watch_spec: ReloadWatchSpec,
    shutdown: async_shutdown::ShutdownWatch,
) -> tokio::task::JoinHandle<()> {
    let clock = Arc::clone(ctx);
    tokio::spawn(async move {
        let watch_active = watch_spec.enabled
            && (control.workspace_source().is_some() || !watch_spec.extra_paths.is_empty());
        if watch_spec.enabled && !watch_active {
            log::warn!("--watch enabled, but no workspace or configuration file is attached");
        }
        let mut last_extra = if watch_active {
            extra_files_fingerprint(&watch_spec.extra_paths)
        } else {
            Vec::new()
        };
        let mut last_poll = clock.monotonic_ns();
        let mut last_spill_reconcile = clock.monotonic_ns();
        let spill_reconcile_interval = Duration::from_secs(SPILL_RECONCILE_INTERVAL_SECS);
        let reconciler = BackgroundReconciler::new();
        loop {
            #[cfg(unix)]
            let signal = hup.recv();
            #[cfg(not(unix))]
            let signal = std::future::pending::<Option<()>>();
            let has_pending_shuffle = clock
                .extension::<goose_distributed::DistributedGlobalContext>()
                .is_some_and(|dist| dist.pending_shuffle_cleanups() > 0)
                || clock
                    .extension::<goose_io::IoGlobalContext>()
                    .is_some_and(|io| io.pending_segment_aborts() > 0);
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
            reconciler.maybe_spawn(&clock, spill_due, None);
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
            if poll
                && control
                    .workspace_source()
                    .is_none_or(|src| src.local_path().is_none() && elapsed < REMOTE_POLL_INTERVAL)
            {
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

/// Strips server-only `[limits].memory` from a local TOML workspace document when initial loading
/// rejects it as an unknown workspace field, then reloads the document with host includes/profiles.
fn extract_workspace_memory_limit(
    ctx: &goose_ir::GlobalContext,
    source: &str,
    path: &Path,
    args: &ServeArgs,
    file_memory_limit: Option<ByteSize>,
    original_error: exn::Exn<CliError>,
) -> exn::Result<(WorkspaceSpec, Option<usize>), CliError> {
    let Ok(mut doc) = toml::from_str::<toml::Table>(source) else {
        return Err(original_error);
    };
    let Some(value) = doc
        .get_mut("limits")
        .and_then(toml::Value::as_table_mut)
        .and_then(|table| table.remove("memory"))
    else {
        return Err(original_error);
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
    let selected = workspace::profile(ctx, args.profile.as_deref());
    let overlay = goose_ir::GlobalContext::builder_from_host()
        .host_file(path, document)
        .build();
    let _context = overlay.enter();
    let spec = goose_lakehouse::workspace::load_from_path(
        path,
        selected.as_deref(),
        WorkspacePosture::TrustedHost,
    )
    .map_err(CliError::from_io)?
    .spec;
    let server_memory_configured = resolve_size(
        ctx,
        args.common.memory_limit,
        "GOOSE_MEMORY_LIMIT",
        file_memory_limit,
    )?
    .is_some();
    Ok((spec, (!server_memory_configured).then_some(memory)))
}

// Memory is a server execution setting. Extract it from the root TOML
// document, then let the workspace loader resolve includes, paths and profiles.
pub(crate) async fn serve_workspace(
    ctx: &goose_ir::GlobalContext,
    snapshot: Option<(&Arc<dyn goose_control::WorkspaceSource>, &str)>,
    args: &ServeArgs,
    file_memory_limit: Option<ByteSize>,
    console: ConsoleLog,
) -> exn::Result<(WorkspaceSpec, Option<usize>), CliError> {
    let profile = args.profile.as_deref();
    let posture = WorkspacePosture::TrustedHost;
    let local = snapshot.and_then(|(src, text)| src.local_path().map(|path| (path, text)));
    let Some((path, source)) = local else {
        let remote = snapshot.map(|(_, text)| text);
        return Ok((
            workspace::load_server_with_console(ctx, None, profile, remote, console).await?,
            None,
        ));
    };
    let selected = workspace::profile(ctx, profile);
    let overlay = goose_ir::GlobalContext::builder_from_host()
        .host_file(path, source)
        .build();
    let _context = overlay.enter();
    let loaded = workspace::parse_local_file_with_console(
        &overlay,
        path,
        selected.as_deref(),
        posture,
        console,
    );
    let error = match loaded {
        Ok(spec) => return Ok((spec, None)),
        Err(error) => error,
    };
    if !matches!(
        goose_lakehouse::workspace::WorkspaceFormat::from_path(path),
        Ok(goose_lakehouse::workspace::WorkspaceFormat::Toml)
    ) {
        return Err(error);
    }
    extract_workspace_memory_limit(ctx, source, path, args, file_memory_limit, error)
}

struct ServeReloadConfig {
    file: config::ServerConfigFile,
    resolved: ResolvedServeConfig,
    auth: AuthState,
    access: Option<goose_control::CatalogAccessPolicy>,
}

fn load_serve_reload_config(
    ctx: &goose_ir::GlobalContext,
    args: &ServeArgs,
    files: &ConfigFiles,
    dev_secret: Option<&str>,
    console: ConsoleLog,
) -> exn::Result<ServeReloadConfig, CliError> {
    let file = config::layers::Settings::load_in(ctx, files, true)?.file;
    let resolved = resolve_serve_config_with_console(ctx, args, &file, console)?;
    let bearer = config::resolve_bearer_credential_with_console(
        ctx,
        args.token.as_deref(),
        args.token_file.as_deref(),
        || file.auth_credential_with_console(ctx, console),
        console,
    )?;
    let server = server_auth(ctx, args, &file.auth, bearer.is_some(), dev_secret, console)?;
    let auth = AuthState {
        auth: bearer
            .map(BearerToken::new)
            .transpose()
            .map_err(CliError::from_control)?,
        authenticator: server.authenticator,
        cluster_auth: cluster_tokens(ctx, args, &file.auth, console)?,
    };
    let access = config::load_access_policy(&file.auth)?;
    Ok(ServeReloadConfig {
        file,
        resolved,
        auth,
        access,
    })
}

#[expect(clippy::too_many_arguments, reason = "internal reloader wiring")]
pub(crate) fn attach_reloader(
    ctx: &Arc<goose_ir::GlobalContext>,
    control: ControlPlane,
    args: Arc<ServeArgs>,
    files: ConfigFiles,
    warehouse: Option<String>,
    dev_secret: Option<String>,
    startup_snapshot: StartupServeSnapshot,
    console: ConsoleLog,
) -> ControlPlane {
    // Capture the facade before installing callbacks to avoid reference cycles.
    let target = control.clone();
    let runtime = tokio::runtime::Handle::current();
    let ctx = Arc::clone(ctx);

    control.with_server_reloader(Arc::new(move |snapshot| {
        let load = || -> exn::Result<_, CliError> {
            let reloaded =
                load_serve_reload_config(&ctx, &args, &files, dev_secret.as_deref(), console)?;
            let binding = if snapshot.is_none() {
                let path = workspace::location_in(
                    &ctx,
                    args.workspace.clone(),
                    reloaded.file.server.workspace,
                    workspace::Fallback::Configured,
                )?;
                runtime.block_on(workspace::ServerWorkspace::open(&ctx, path.as_deref()))?
            } else {
                workspace::ServerWorkspace::default()
            };
            let (spec, memory) = runtime.block_on(serve_workspace(
                &ctx,
                snapshot.or_else(|| binding.snapshot()),
                &args,
                reloaded.file.execution.memory_limit,
                console,
            ))?;
            let next_snapshot = StartupServeSnapshot::from_resolved(&reloaded.resolved);
            let restart_required_fields = startup_snapshot.diff(&next_snapshot);
            Ok((
                spec,
                memory,
                reloaded.auth,
                reloaded.access,
                restart_required_fields,
                binding,
            ))
        };
        let (spec, memory, auth, access, fields, binding) = load().map_err(|error| {
            let detail = goose_io::redact_uri_in_text(&error.message);
            log::warn!(
                "Server configuration reload rejected ({}): {detail}",
                error.code
            );
            ControlError::invalid_request(format!("Cannot reload server configuration: {detail}"))
        })?;
        let source = snapshot.map(|(src, _)| src.clone()).or(binding.source);
        target
            .workspace_loader(memory)
            .reload_server_with_source(warehouse.as_deref(), &spec, auth, access, source)
            .map(|mut summary| {
                summary.restart_required_fields = fields;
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
            .map(|summary| (summary, binding.document))
            .map_err(|error| {
                let detail = goose_io::redact_uri_in_text(&error.message);
                log::warn!("Server reload rejected ({}): {detail}", error.code);
                ControlError::invalid_request(format!("Server reload rejected: {detail}")).into()
            })
    }))
}
