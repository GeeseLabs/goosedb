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
use goose_control::OptimizeOptions;
use goose_io::workspace::TrustPosture as WorkspacePosture;
use goose_io::workspace::WorkspaceSpec;

use super::auth::cluster_tokens;
use super::auth::server_auth;
use super::config::StartupServeSnapshot;
use super::config::resolve_serve_config;
use crate::cli::ConfigFiles;
use crate::cli::ServeArgs;
use crate::config;
use crate::config::ByteSize;
use crate::error::CliError;
use crate::platform::BackgroundReconciler;
use crate::platform::resolve_size;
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

pub(crate) fn watch_extra_paths(files: &ConfigFiles) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    if let Some(cfg) = &files.config {
        paths.push(cfg.clone());
    } else if !files.no_config && Path::new("goose.toml").is_file() {
        paths.push(PathBuf::from("goose.toml"));
    }
    paths
}

pub(crate) fn default_notebooks_dir(workspace_path: Option<&str>) -> Option<PathBuf> {
    workspace_path.and_then(|raw| {
        if goose_io::is_remote_uri(raw) {
            return None;
        }
        let parent = Path::new(raw)
            .parent()
            .filter(|d| !d.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        Some(parent.join("notebooks"))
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

pub(crate) fn check_cell_input_restart_fields(
    spec: &WorkspaceSpec,
    startup_rows: usize,
    startup_bytes: usize,
    restart_required_fields: &mut Vec<String>,
) {
    if spec
        .limits
        .max_cell_input_rows
        .unwrap_or(goose_control::DEFAULT_MAX_INPUT_ROWS)
        != startup_rows
    {
        restart_required_fields.push("limits.max_cell_input_rows".into());
    }
    if spec
        .limits
        .max_cell_input_bytes
        .unwrap_or(goose_control::DEFAULT_MAX_INPUT_BYTES)
        != startup_bytes
    {
        restart_required_fields.push("limits.max_cell_input".into());
    }
}

pub(crate) fn parse_workspace_candidate(
    candidate_text: &str,
    path_opt: Option<&Path>,
    profile: Option<&str>,
) -> exn::Result<WorkspaceSpec, ControlError> {
    if let Some(path) = path_opt {
        let _ctx = goose_ir::GlobalContext::builder_from_host()
            .host_file(path, candidate_text)
            .build()
            .enter();
        goose_io::workspace::load_from_path(path, profile, WorkspacePosture::TrustedHost)
            .map(|loaded| loaded.spec)
            .map_err(|e| {
                ControlError::invalid_request(goose_io::redact_uri_in_text(&e.message)).into()
            })
    } else {
        workspace::parse_remote(candidate_text, profile).map_err(|e| {
            ControlError::invalid_request(goose_io::redact_uri_in_text(&e.message)).into()
        })
    }
}

pub(crate) struct SimpleReloaderConfig {
    pub(crate) label: &'static str,
    pub(crate) profile: Option<String>,
    pub(crate) warehouse: Option<String>,
    pub(crate) startup_cell_rows: usize,
    pub(crate) startup_cell_bytes: usize,
}

/// Installs workspace validator and live reloader callbacks for `ui` and managed `flock` servers.
pub(crate) fn attach_simple_reloader<V, R>(
    control: ControlPlane,
    config: SimpleReloaderConfig,
    extra_restart_fields: V,
    load_spec: R,
) -> ControlPlane
where
    V: Fn() -> exn::Result<Vec<String>, CliError> + Send + Sync + 'static,
    R: Fn(Option<&str>) -> exn::Result<(WorkspaceSpec, Vec<String>), CliError>
        + Send
        + Sync
        + 'static,
{
    let SimpleReloaderConfig {
        label,
        profile,
        warehouse,
        startup_cell_rows,
        startup_cell_bytes,
    } = config;
    let reload_target = control.clone();
    let validator_profile = profile;
    let control = control.with_workspace_validator(Arc::new(move |candidate_text, path_opt| {
        let mut restart_required_fields = extra_restart_fields()
            .map_err(|e| ControlError::invalid_request(goose_io::redact_uri_in_text(&e.message)))?;
        let spec =
            parse_workspace_candidate(candidate_text, path_opt, validator_profile.as_deref())?;
        check_cell_input_restart_fields(
            &spec,
            startup_cell_rows,
            startup_cell_bytes,
            &mut restart_required_fields,
        );
        let warnings = format_restart_warning(&restart_required_fields)
            .into_iter()
            .collect();
        Ok(goose_control::WorkspaceCandidateCheck {
            spec: Some(spec),
            memory_limit: None,
            restart_required_fields,
            warnings,
        })
    }));

    control.with_workspace_reloader(Arc::new(move |remote| {
        let (spec, mut restart_required_fields) = load_spec(remote).map_err(|error| {
            let detail = goose_io::redact_uri_in_text(&error.message);
            log::warn!(
                "{label} configuration reload rejected ({}): {detail}",
                error.code
            );
            ControlError::invalid_request(format!("Cannot reload {label} configuration: {detail}"))
        })?;
        check_cell_input_restart_fields(
            &spec,
            startup_cell_rows,
            startup_cell_bytes,
            &mut restart_required_fields,
        );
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

fn serve_sleep(duration: Duration) -> tokio::time::Sleep {
    tokio::time::sleep(duration)
}

pub(super) fn spawn_auto_compact(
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
                                )
                            {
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
        let reconciler = BackgroundReconciler::new();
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
            reconciler.maybe_spawn(spill_due, None);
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

/// Strips server-only `[limits].memory` from a local TOML workspace document when initial loading
/// rejects it as an unknown workspace field, then reloads the document with host includes/profiles.
fn extract_workspace_memory_limit(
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
    let selected = workspace::profile(args.profile.as_deref());
    let _context = goose_ir::GlobalContext::builder_from_host()
        .host_file(path, document)
        .build()
        .enter();
    let spec = goose_io::workspace::load_from_path(
        path,
        selected.as_deref(),
        WorkspacePosture::TrustedHost,
    )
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

// Memory is a server execution setting. Extract it from the root TOML
// document, then let the workspace loader resolve includes, paths and profiles.
pub(super) async fn serve_workspace(
    remote: Option<&str>,
    location: Option<&str>,
    args: &ServeArgs,
    file_memory_limit: Option<ByteSize>,
) -> exn::Result<(WorkspaceSpec, Option<usize>), CliError> {
    let loaded = workspace::load_server(location, args.profile.as_deref(), remote).await;
    let error = match loaded {
        Ok(spec) => return Ok((spec, None)),
        Err(error) => error,
    };
    let Some(local) = location.filter(|uri| remote.is_none() && !goose_io::is_remote_uri(uri))
    else {
        return Err(error);
    };
    let path = goose_io::local_path_from_location(local).map_err(CliError::from_io)?;
    if !matches!(
        goose_io::workspace::WorkspaceFormat::from_path(&path),
        Ok(goose_io::workspace::WorkspaceFormat::Toml)
    ) {
        return Err(error);
    }
    let source = workspace::read_local_script(&path)?;
    extract_workspace_memory_limit(&source, &path, args, file_memory_limit, error)
}

fn parse_serve_workspace_text(
    source: &str,
    path: &Path,
    args: &ServeArgs,
    file_memory_limit: Option<ByteSize>,
) -> exn::Result<(WorkspaceSpec, Option<usize>), CliError> {
    let selected = workspace::profile(args.profile.as_deref());
    let first_attempt = {
        let _context = goose_ir::GlobalContext::builder_from_host()
            .host_file(path, source)
            .build()
            .enter();
        goose_io::workspace::load_from_path(
            path,
            selected.as_deref(),
            WorkspacePosture::TrustedHost,
        )
    };
    let error = match first_attempt {
        Ok(loaded) => return Ok((loaded.spec, None)),
        Err(error) => CliError::from_io(error),
    };
    extract_workspace_memory_limit(source, path, args, file_memory_limit, error)
}

struct ServeReloadConfig {
    file: config::ServerConfigFile,
    resolved: super::config::ResolvedServeConfig,
    auth: AuthState,
    access: Option<goose_control::CatalogAccessPolicy>,
}

fn load_serve_reload_config(
    args: &ServeArgs,
    dev_secret: Option<&str>,
) -> exn::Result<ServeReloadConfig, CliError> {
    let file = config::layers::Settings::load(&args.files, true)?.file;
    let resolved = resolve_serve_config(args, &file)?;
    let bearer = config::resolve_bearer_credential(
        args.token.as_deref(),
        args.token_file.as_deref(),
        || file.auth_credential(),
    )?;
    let server = server_auth(args, &file.auth, bearer.is_some(), dev_secret)?;
    let auth = AuthState {
        auth: bearer
            .map(BearerToken::new)
            .transpose()
            .map_err(CliError::from_control)?,
        authenticator: server.authenticator,
        cluster_auth: cluster_tokens(args, &file.auth)?,
    };
    let access = config::load_access_policy(&file.access)?;
    Ok(ServeReloadConfig {
        file,
        resolved,
        auth,
        access,
    })
}

pub(super) fn attach_reloader(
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
            let reloaded =
                load_serve_reload_config(&validator_args, validator_dev_secret.as_deref())?;
            validator_target
                .check_auth_transition(&reloaded.auth, Some(&reloaded.access))
                .map_err(CliError::from_control)?;

            let (spec, memory) = if let Some(path) = path_opt {
                parse_serve_workspace_text(
                    candidate_text,
                    path,
                    &validator_args,
                    reloaded.file.execution.memory_limit,
                )?
            } else {
                (
                    workspace::parse_remote(candidate_text, validator_args.profile.as_deref())?,
                    None,
                )
            };
            let next_snapshot = StartupServeSnapshot::from_resolved(&reloaded.resolved, &spec);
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
            let reloaded = load_serve_reload_config(&args, dev_secret.as_deref())?;
            let path = workspace::location(
                args.workspace.clone(),
                reloaded.file.server.workspace,
                false,
            )?;
            let (spec, memory) = runtime.block_on(serve_workspace(
                remote,
                path.as_deref(),
                &args,
                reloaded.file.execution.memory_limit,
            ))?;
            let next_snapshot = StartupServeSnapshot::from_resolved(&reloaded.resolved, &spec);
            let restart_required_fields = startup_snapshot.diff(&next_snapshot);
            Ok((
                spec,
                memory,
                reloaded.auth,
                reloaded.access,
                restart_required_fields,
            ))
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
