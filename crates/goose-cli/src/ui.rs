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
use std::process::Child;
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
use crate::config::ByteSize;
use crate::config::ServerConfigFile;
use crate::error::CliError;
use crate::platform::ShutdownSignal;
use crate::platform::prepare_local_warehouse;
use crate::platform::reconcile_shutdown;
use crate::platform::resolve_memory_limit_bytes;
use crate::platform::resolve_scratch_dir;
use crate::platform::resolve_threads;
use crate::serve;

const DEFAULT_UI_PORT: u16 = 8080;
const UI_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub struct ResolvedUiConfig {
    pub threads: usize,
    pub memory_limit_bytes: Option<usize>,
    pub scratch_dir: Option<PathBuf>,
    pub read_only: bool,
}

impl ResolvedUiConfig {
    fn diff_startup(&self, next: &Self) -> Vec<String> {
        let mut fields = Vec::new();
        if next.read_only != self.read_only {
            fields.push("server.read_only".into());
        }
        if next.threads != self.threads {
            fields.push("execution.threads".into());
        }
        if next.memory_limit_bytes != self.memory_limit_bytes {
            fields.push("execution.memory_limit".into());
        }
        if next.scratch_dir != self.scratch_dir {
            fields.push("server.scratch_dir".into());
        }
        fields
    }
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

fn try_open_browser(url: &str) -> Option<Child> {
    if !has_desktop_session() {
        return None;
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
        return None;
    }

    #[cfg(any(unix, target_os = "windows"))]
    Command::spawn(
        cmd.stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null()),
    )
    .ok()
}

pub(crate) async fn run(args: UiArgs) -> exn::Result<(), CliError> {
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
    let binding =
        crate::workspace::ServerWorkspace::open(workspace_arg.as_deref(), resolved.read_only)
            .await?;
    let has_workspace = workspace_arg.is_some();
    let workspace_spec = if has_workspace {
        crate::workspace::load_server(
            workspace_arg.as_deref(),
            profile_arg.as_deref(),
            binding.text(),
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
    #[cfg(unix)]
    let hup = serve::reload::register_hangup()?;
    let notebooks_dir = serve::reload::default_notebooks_dir(workspace_arg.as_deref());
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
    let control = binding.attach(ControlPlane::new(config), profile_arg.as_deref());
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
    let control = control
        .with_job_store(Arc::new(MemoryJobStore::new(200)), jobs)
        .map_err(CliError::from_control)?;

    let watch_enabled = args.watch;
    let watch_extra_paths = serve::reload::watch_extra_paths(&args.files);

    let startup_cfg = resolved.clone();
    let ui_args_shared = Arc::new(args);
    let validator_args = ui_args_shared.clone();
    let validator_startup = startup_cfg.clone();
    let reload_args = ui_args_shared.clone();
    let reload_profile = profile_arg.clone();
    let reload_rt = tokio::runtime::Handle::current();
    let control = serve::reload::attach_simple_reloader(
        control,
        serve::reload::SimpleReloaderConfig {
            label: "Workbench",
            profile: profile_arg,
            warehouse: mount.warehouse_location.clone(),
            startup_cell_rows,
            startup_cell_bytes,
        },
        move || {
            let file = config::layers::Settings::load(&validator_args.files, false)?.file;
            let next_cfg = resolve_ui_config(&validator_args, &file)?;
            Ok(validator_startup.diff_startup(&next_cfg))
        },
        move |remote| {
            let file = config::layers::Settings::load(&reload_args.files, false)?.file;
            let next_cfg = resolve_ui_config(&reload_args, &file)?;
            let ws_arg = reload_args
                .workspace
                .clone()
                .or_else(|| config::non_empty_env("GOOSE_WORKSPACE"))
                .or_else(|| file.server.workspace.clone());
            let spec = if ws_arg.is_some() {
                reload_rt.block_on(crate::workspace::load_server(
                    ws_arg.as_deref(),
                    reload_profile.as_deref(),
                    remote,
                ))?
            } else {
                WorkspaceSpec::default()
            };
            Ok((spec, startup_cfg.diff_startup(&next_cfg)))
        },
    );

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
    let memory_label = memory_limit_bytes
        .map(|b| ByteSize(b as u64).to_string())
        .unwrap_or_else(|| "auto".into());

    // Install SIGTERM before printing the readiness URL so callers that signal immediately
    // after reading the URL trigger graceful drain and cleanup.
    let shutdown_signal = ShutdownSignal::install();
    eprintln!(
        "GooseDB {} local workbench (loopback only):\n\
         \x20 URL        : {url}\n\
         \x20 Directory  : {} ({file_note}){focused_note}\n\
         \x20 Engine     : {threads} threads, {memory_label} memory ({spill_note})\n\
         \x20 Press Ctrl+C to stop.",
        env!("CARGO_PKG_VERSION"),
        mount.files_root.display(),
    );

    let mut browser_child = if !ui_args_shared.no_open {
        try_open_browser(&url)
    } else {
        None
    };

    let (shutdown, guard) = async_shutdown::new();
    let watch = guard.watch();
    let h_reload = serve::spawn_reloader_task(
        control.clone(),
        #[cfg(unix)]
        hup,
        serve::ReloadWatchSpec {
            enabled: watch_enabled,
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
        _ = shutdown_signal.wait() => {
            eprintln!("Shutting down GooseDB local workbench...");
            crate::serve::drain_coordinator(&control, UI_DRAIN_TIMEOUT).await;
            shutdown.request_shutdown();
            server_fut.await
        }
    };
    let _ = h_reload.await;
    reconcile_shutdown();
    if let Some(mut child) = browser_child.take() {
        let _ = child.try_wait();
    }

    result.map_err(CliError::from_control)?;
    Ok(())
}
