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

use std::net::SocketAddr;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use asyncband::shutdown as async_shutdown;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use goose_control::JobOptions;
use goose_control::MemoryJobStore;
use goose_control::scan_local_data_files;
use goose_io::workspace::WorkspaceSpec;

use crate::cli::UiArgs;
use crate::config;
use crate::config::ServerConfigFile;
use crate::error::CliError;
use crate::platform::prepare_local_warehouse;
use crate::platform::resolve_memory_limit_bytes;
use crate::platform::resolve_scratch_dir;
use crate::platform::resolve_threads;
use crate::platform::wait_for_shutdown_signal;
use crate::serve;

const DEFAULT_UI_PORT: u16 = 8080;
const UI_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

pub struct ResolvedUiConfig {
    pub threads: usize,
    pub memory_limit_bytes: Option<usize>,
    pub scratch_dir: Option<PathBuf>,
    pub read_only: bool,
}

pub fn resolve_ui_config(
    args: &UiArgs,
    file: &ServerConfigFile,
) -> exn::Result<ResolvedUiConfig, CliError> {
    let threads = resolve_threads(args.threads, file.execution.threads)?;
    let memory_limit_bytes =
        resolve_memory_limit_bytes(args.memory_limit, file.execution.memory_limit, 1)?;
    let scratch_dir = resolve_scratch_dir(
        args.scratch_dir.as_deref(),
        file.server.scratch_dir.as_deref(),
    );
    let read_only = config::resolve_bool_env(
        args.read_only,
        "GOOSE_READ_ONLY",
        file.server.read_only.unwrap_or(false),
    )?;
    Ok(ResolvedUiConfig {
        threads,
        memory_limit_bytes,
        scratch_dir,
        read_only,
    })
}

struct ResolvedMount {
    files_root: PathBuf,
    warehouse_location: Option<String>,
    focused_file: Option<PathBuf>,
}

fn resolve_ui_mount(
    raw_path: Option<PathBuf>,
    raw_catalog: Option<String>,
) -> exn::Result<ResolvedMount, CliError> {
    if let Some(catalog) = raw_catalog {
        if catalog == ":memory:"
            || goose_io::is_remote_uri(&catalog)
            || goose_sample::is_sample_uri(&catalog)
        {
            let cwd = std::env::current_dir().map_err(|e| {
                CliError::invalid_arg(format!("Cannot read current directory: {e}"))
            })?;
            let files_root = cwd.canonicalize().unwrap_or(cwd);
            return Ok(ResolvedMount {
                files_root,
                warehouse_location: Some(catalog),
                focused_file: None,
            });
        }
        let dir = prepare_local_warehouse(Some(&catalog), true)?
            .ok_or_else(|| CliError::invalid_arg(format!("Invalid catalog path: {catalog}")))?;
        let canonical = dir.canonicalize().unwrap_or(dir);
        let canon_str = canonical.to_string_lossy().into_owned();
        return Ok(ResolvedMount {
            files_root: canonical,
            warehouse_location: Some(canon_str),
            focused_file: None,
        });
    }
    let target = match raw_path {
        Some(path) => path,
        None => std::env::current_dir()
            .map_err(|e| CliError::invalid_arg(format!("Cannot read current directory: {e}")))?,
    };
    if !target.exists() {
        exn::bail!(CliError::invalid_arg(format!(
            "Path does not exist: {}",
            target.display()
        )));
    }
    let canonical = target.canonicalize().map_err(|e| {
        CliError::invalid_arg(format!(
            "Cannot resolve local path '{}': {e}",
            target.display()
        ))
    })?;

    if canonical.is_dir() {
        Ok(ResolvedMount {
            files_root: canonical,
            warehouse_location: None,
            focused_file: None,
        })
    } else {
        let parent = canonical
            .parent()
            .map(Path::to_path_buf)
            .ok_or_else(|| CliError::invalid_arg("Cannot determine parent directory for file"))?;
        Ok(ResolvedMount {
            files_root: parent,
            warehouse_location: None,
            focused_file: Some(canonical),
        })
    }
}

async fn bind_loopback_http(
    port: Option<u16>,
    control: ControlPlane,
) -> exn::Result<HttpControlServer, CliError> {
    if let Some(port) = port {
        let addr = format!("127.0.0.1:{port}");
        return HttpControlServer::bind(&addr, control)
            .await
            .map_err(CliError::from_control);
    }
    let preferred = format!("127.0.0.1:{DEFAULT_UI_PORT}");
    match HttpControlServer::bind(&preferred, control.clone()).await {
        Ok(server) => Ok(server),
        Err(_) => HttpControlServer::bind("127.0.0.1:0", control)
            .await
            .map_err(CliError::from_control),
    }
}

fn has_desktop_session() -> bool {
    #[cfg(target_os = "linux")]
    {
        let global = goose_ir::GlobalContext::current();
        global.env_var("DISPLAY").is_some_and(|v| !v.is_empty())
            || global
                .env_var("WAYLAND_DISPLAY")
                .is_some_and(|v| !v.is_empty())
    }
    #[cfg(any(target_os = "macos", target_os = "windows"))]
    {
        true
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        false
    }
}

fn try_open_browser(url: &str) -> bool {
    if !has_desktop_session() {
        return false;
    }
    #[cfg(target_os = "macos")]
    let mut cmd = {
        let mut c = Command::new("open");
        c.arg(url);
        c
    };
    #[cfg(target_os = "windows")]
    let mut cmd = {
        let mut c = Command::new("cmd");
        c.args(["/C", "start", "", url]);
        c
    };
    #[cfg(all(unix, not(target_os = "macos")))]
    let mut cmd = {
        let mut c = Command::new("xdg-open");
        c.arg(url);
        c
    };
    #[cfg(not(any(unix, target_os = "windows")))]
    {
        let _ = url;
        return false;
    }

    #[cfg(any(unix, target_os = "windows"))]
    Command::spawn(
        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null()),
    )
    .is_ok()
}

fn format_memory_label(bytes: Option<usize>) -> String {
    const MIB: usize = 1024 * 1024;
    const GIB: usize = 1024 * MIB;
    match bytes {
        None => "auto".into(),
        Some(b) if b >= GIB && b % GIB == 0 => format!("{} GiB", b / GIB),
        Some(b) if b >= MIB => format!("{} MiB", b / MIB),
        Some(b) => format!("{b} B"),
    }
}

pub async fn run(args: UiArgs) -> exn::Result<(), CliError> {
    let file = config::layers::Settings::load(&args.files, false)?.file;
    let resolved = resolve_ui_config(&args, &file)?;
    let mount = resolve_ui_mount(args.path.clone(), args.catalog.clone())?;
    let workspace_arg = args
        .workspace
        .clone()
        .or_else(|| config::non_empty_env("GOOSE_WORKSPACE"))
        .or_else(|| file.server.workspace.clone());
    let profile_arg = args
        .profile
        .clone()
        .or_else(|| config::non_empty_env("GOOSE_PROFILE"));
    let has_workspace = workspace_arg.is_some();
    let workspace_spec = if has_workspace {
        crate::workspace::load_with_profile(
            workspace_arg.as_deref(),
            profile_arg.as_deref(),
            goose_io::workspace::TrustPosture::TrustedHost,
        )
        .await?
    } else {
        WorkspaceSpec::default()
    };
    let startup_cell_rows = workspace_spec
        .limits
        .max_cell_input_rows
        .unwrap_or(goose_control::DEFAULT_MAX_INPUT_ROWS);
    let startup_cell_bytes = workspace_spec
        .limits
        .max_cell_input_bytes
        .unwrap_or(goose_control::DEFAULT_MAX_INPUT_BYTES);
    let local_workspace_path = workspace_arg
        .as_deref()
        .filter(|raw| !goose_io::is_remote_uri(raw))
        .map(|raw| goose_io::local_path_from_location(raw).map_err(CliError::from_io))
        .transpose()?;
    #[cfg(unix)]
    let hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
        .map_err(|error| CliError::internal(format!("Cannot register reload signal: {error}")))?;
    let notebooks_dir = workspace_arg
        .as_deref()
        .filter(|w| !goose_io::is_remote_uri(w))
        .and_then(|w| Path::new(w).parent())
        .map(|parent| parent.join("notebooks"));
    let threads = resolved.threads;
    let memory_limit_bytes = resolved.memory_limit_bytes;
    let warehouse_dir = prepare_local_warehouse(mount.warehouse_location.as_deref(), true)?;
    let spill_dir = resolved.scratch_dir.as_ref().map(|d| d.join("spill"));
    if let Some(dir) = &spill_dir {
        goose_io::DiskSpillRuntime::reclaim_orphans(dir)
            .map_err(|e| CliError::invalid_arg(format!("Cannot recover scratch directory: {e}")))?;
    }

    let config = ControlPlaneConfig {
        mode: "ui".into(),
        allow_local_paths: false,
        allowed_local_roots: vec![mount.files_root.clone()],
        local_files_root: Some(mount.files_root.clone()),
        num_threads: threads,
        memory_limit_bytes,
        warehouse_dir,
        warehouse_location: mount.warehouse_location.clone(),
        spill_dir,
        ..Default::default()
    };
    let control = ControlPlane::new(config);
    if mount.warehouse_location.is_some() || has_workspace {
        serve::reload_workspace_blocking(
            control.clone(),
            mount.warehouse_location.clone(),
            workspace_spec,
        )
        .await?;
    }

    let jobs = JobOptions {
        read_only: resolved.read_only,
        max_input_rows: startup_cell_rows,
        max_input_bytes: startup_cell_bytes,
        scratch_dir: resolved.scratch_dir.clone(),
        notebooks_dir,
        ..Default::default()
    };
    let mut control = control
        .with_job_store(Arc::new(MemoryJobStore::new(200)), jobs)
        .map_err(CliError::from_control)?;

    let watch_enabled = args.watch;
    let mut watch_extra_paths = Vec::new();
    if let Some(cfg) = &args.files.config {
        watch_extra_paths.push(cfg.clone());
    } else if !args.files.no_config && Path::new("goose.toml").is_file() {
        watch_extra_paths.push(PathBuf::from("goose.toml"));
    }

    if let Some(ref path) = local_workspace_path {
        control = control.with_workspace_file(path.clone(), profile_arg.clone());
    }
    let startup_ui_read_only = resolved.read_only;
    let startup_ui_threads = resolved.threads;
    let startup_ui_memory = resolved.memory_limit_bytes;
    let startup_ui_scratch = resolved.scratch_dir.clone();
    let ui_args_shared = Arc::new(args);
    let validator_args = ui_args_shared.clone();
    let validator_profile = profile_arg.clone();
    let validator_scratch = startup_ui_scratch.clone();
    control = control.with_workspace_validator(Arc::new(move |candidate_text, path_opt| {
        let file = config::layers::Settings::load(&validator_args.files, false)
            .map_err(|e| goose_control::ControlError::invalid_request(e.message.clone()))?
            .file;
        let next_cfg = resolve_ui_config(&validator_args, &file)
            .map_err(|e| goose_control::ControlError::invalid_request(e.message.clone()))?;
        let spec = if let Some(path) = path_opt {
            let _ctx = goose_ir::GlobalContext::builder_from_host()
                .host_file(path, candidate_text)
                .build()
                .enter();
            goose_io::workspace::load_from_path(
                path,
                validator_profile.as_deref(),
                goose_io::workspace::TrustPosture::TrustedHost,
            )
            .map(|loaded| loaded.spec)
            .map_err(|e| {
                goose_control::ControlError::invalid_request(goose_io::redact_uri_in_text(
                    &e.message,
                ))
            })?
        } else {
            crate::workspace::parse_text(
                candidate_text,
                goose_io::workspace::TrustPosture::TrustedHost,
            )
            .map_err(|e| {
                goose_control::ControlError::invalid_request(goose_io::redact_uri_in_text(
                    &e.message,
                ))
            })?
        };
        let mut restart_required_fields = Vec::new();
        if next_cfg.read_only != startup_ui_read_only {
            restart_required_fields.push("server.read_only".into());
        }
        if next_cfg.threads != startup_ui_threads {
            restart_required_fields.push("execution.threads".into());
        }
        if next_cfg.memory_limit_bytes != startup_ui_memory {
            restart_required_fields.push("execution.memory_limit".into());
        }
        if next_cfg.scratch_dir != validator_scratch {
            restart_required_fields.push("server.scratch_dir".into());
        }
        if spec
            .limits
            .max_cell_input_rows
            .unwrap_or(goose_control::DEFAULT_MAX_INPUT_ROWS)
            != startup_cell_rows
        {
            restart_required_fields.push("limits.max_cell_input_rows".into());
        }
        if spec
            .limits
            .max_cell_input_bytes
            .unwrap_or(goose_control::DEFAULT_MAX_INPUT_BYTES)
            != startup_cell_bytes
        {
            restart_required_fields.push("limits.max_cell_input".into());
        }
        let warnings = serve::format_restart_warning(&restart_required_fields)
            .into_iter()
            .collect();
        Ok(goose_control::WorkspaceCandidateCheck {
            spec: Some(spec),
            memory_limit: None,
            restart_required_fields,
            warnings,
        })
    }));

    let reload_target = control.clone();
    let reload_args = ui_args_shared.clone();
    let reload_warehouse = mount.warehouse_location.clone();
    let reload_profile = profile_arg.clone();
    let reload_rt = tokio::runtime::Handle::current();
    let control = control.with_reloader(Arc::new(move || {
        let load = || -> exn::Result<(WorkspaceSpec, Vec<String>), CliError> {
            let file = config::layers::Settings::load(&reload_args.files, false)?.file;
            let next_cfg = resolve_ui_config(&reload_args, &file)?;
            let ws_arg = reload_args
                .workspace
                .clone()
                .or_else(|| config::non_empty_env("GOOSE_WORKSPACE"))
                .or_else(|| file.server.workspace.clone());
            let spec = if ws_arg.is_some() {
                reload_rt.block_on(crate::workspace::load_with_profile(
                    ws_arg.as_deref(),
                    reload_profile.as_deref(),
                    goose_io::workspace::TrustPosture::TrustedHost,
                ))?
            } else {
                WorkspaceSpec::default()
            };
            let mut restart_required_fields = Vec::new();
            if next_cfg.read_only != startup_ui_read_only {
                restart_required_fields.push("server.read_only".into());
            }
            if next_cfg.threads != startup_ui_threads {
                restart_required_fields.push("execution.threads".into());
            }
            if next_cfg.memory_limit_bytes != startup_ui_memory {
                restart_required_fields.push("execution.memory_limit".into());
            }
            if next_cfg.scratch_dir != startup_ui_scratch {
                restart_required_fields.push("server.scratch_dir".into());
            }
            if spec
                .limits
                .max_cell_input_rows
                .unwrap_or(goose_control::DEFAULT_MAX_INPUT_ROWS)
                != startup_cell_rows
            {
                restart_required_fields.push("limits.max_cell_input_rows".into());
            }
            if spec
                .limits
                .max_cell_input_bytes
                .unwrap_or(goose_control::DEFAULT_MAX_INPUT_BYTES)
                != startup_cell_bytes
            {
                restart_required_fields.push("limits.max_cell_input".into());
            }
            Ok((spec, restart_required_fields))
        };
        let (spec, restart_required_fields) = load().map_err(|error| {
            let detail = goose_io::redact_uri_in_text(&error.message);
            log::warn!(
                "UI configuration reload rejected ({}): {detail}",
                error.code
            );
            goose_control::ControlError::invalid_request(format!(
                "Cannot reload workbench configuration: {detail}"
            ))
        })?;
        reload_target
            .reload_workspace_with_summary(reload_warehouse.as_deref(), Some(&spec))
            .map(|mut summary| {
                summary.restart_required_fields = restart_required_fields;
                if let Some(warning) =
                    serve::format_restart_warning(&summary.restart_required_fields)
                {
                    summary.warnings.push(warning);
                }
                summary
            })
            .map_err(|error| {
                let detail = goose_io::redact_uri_in_text(&error.message);
                log::warn!("UI reload rejected ({}): {detail}", error.code);
                goose_control::ControlError::invalid_request(format!(
                    "Workbench reload rejected: {detail}"
                ))
                .into()
            })
    }));

    let http_server = bind_loopback_http(ui_args_shared.port, control.clone()).await?;
    let bound: SocketAddr = http_server.local_addr();
    debug_assert!(
        bound.ip().is_loopback(),
        "goose ui must bind loopback only, got {bound}"
    );
    let url = format!("http://{bound}/");
    control.set_coordinator_http_url(format!("http://{bound}"));

    let discovered = scan_local_data_files(&mount.files_root);
    let file_note = match discovered.files.len() {
        0 => "no local data files found yet".to_owned(),
        1 => "1 data file discovered".to_owned(),
        n if discovered.truncated => format!("{n}+ data files discovered"),
        n => format!("{n} data files discovered"),
    };
    let focused_note = mount
        .focused_file
        .as_ref()
        .map(|f| format!("\n  Selected   : {}", f.display()))
        .unwrap_or_default();
    let spill_note = if resolved.scratch_dir.is_some() {
        "disk spill enabled"
    } else {
        "in-memory"
    };

    eprintln!(
        "GooseDB {} local workbench (loopback only):\n\
         \x20 URL        : {url}\n\
         \x20 Directory  : {} ({file_note}){focused_note}\n\
         \x20 Engine     : {threads} threads, {} memory ({spill_note})\n\
         \x20 Press Ctrl+C to stop.",
        env!("CARGO_PKG_VERSION"),
        mount.files_root.display(),
        format_memory_label(memory_limit_bytes),
    );

    if !ui_args_shared.no_open {
        let _ = try_open_browser(&url);
    }

    let (shutdown, guard) = async_shutdown::new();
    let watch = guard.watch();
    let h_reload = serve::spawn_reloader_task(
        control.clone(),
        #[cfg(unix)]
        hup,
        serve::ReloadWatchSpec {
            enabled: watch_enabled,
            source: local_workspace_path.map(|p| {
                Arc::new(goose_control::LocalWorkspaceSource::new(p))
                    as Arc<dyn goose_control::WorkspaceSource>
            }),
            extra_paths: watch_extra_paths,
        },
        guard.watch(),
    );
    let server_fut = http_server.serve(watch);
    tokio::pin!(server_fut);

    let result = tokio::select! {
        res = &mut server_fut => {
            shutdown.request_shutdown();
            res
        }
        _ = wait_for_shutdown_signal() => {
            eprintln!("Shutting down GooseDB local workbench...");
            crate::serve::drain_coordinator(&control, UI_DRAIN_TIMEOUT).await;
            shutdown.request_shutdown();
            server_fut.await
        }
    };
    let _ = h_reload.await;

    result.map_err(CliError::from_control)?;
    Ok(())
}
