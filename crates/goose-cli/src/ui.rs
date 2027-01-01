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

//! Thin local-only preset over `serve --open` that mounts a target file, directory, or catalog
//! into an ephemeral in-memory `WorkspaceSpec` on loopback and opens the embedded Runtime Console.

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
use goose_lakehouse::workspace::CatalogSpec;
use goose_lakehouse::workspace::WorkspaceSpec;

use crate::cli::UiArgs;
use crate::config;
use crate::config::ByteSize;
use crate::config::ServerConfigFile;
use crate::error::CliError;
use crate::internal_sql::RelationSource;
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
            fields.push("execution.scratch_dir".into());
        }
        fields
    }
}

pub fn resolve_ui_config(
    ctx: &goose_ir::GlobalContext,
    args: &UiArgs,
    file: &ServerConfigFile,
) -> exn::Result<ResolvedUiConfig, CliError> {
    let threads = resolve_threads(ctx, args.threads, file.execution.threads)?;
    let memory_limit_bytes =
        resolve_memory_limit_bytes(ctx, args.memory_limit, file.execution.memory_limit, 1)?;
    let scratch_dir = resolve_scratch_dir(
        ctx,
        args.scratch_dir.as_deref(),
        file.execution.scratch_dir.as_deref(),
    );
    let read_only = config::resolve_bool_env(
        ctx,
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
    root: PathBuf,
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
            || goose_io::is_sample_uri(&catalog)
        {
            let cwd = std::env::current_dir().map_err(|e| {
                CliError::invalid_arg(format!("Cannot read current directory: {e}"))
            })?;
            return Ok(ResolvedMount {
                root: cwd.canonicalize().unwrap_or(cwd),
                warehouse_location: Some(catalog),
                focused_file: None,
            });
        }
        let dir = prepare_local_warehouse(Some(&catalog), true)?
            .ok_or_else(|| CliError::invalid_arg(format!("Invalid catalog path: {catalog}")))?;
        let canonical = dir.canonicalize().unwrap_or(dir);
        let canon_str = canonical.to_string_lossy().into_owned();
        return Ok(ResolvedMount {
            root: canonical,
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
            root: canonical,
            warehouse_location: None,
            focused_file: None,
        })
    } else {
        let parent = canonical
            .parent()
            .map(Path::to_path_buf)
            .ok_or_else(|| CliError::invalid_arg("Cannot determine parent directory for file"))?;
        Ok(ResolvedMount {
            root: parent,
            warehouse_location: None,
            focused_file: Some(canonical),
        })
    }
}

/// Overlays the local target file or directory onto an ephemeral in-memory `WorkspaceSpec` so
/// tables and views appear directly in `system.*` metadata queries without exposing host filesystem
/// scans.
fn mount_local_target(
    spec: &mut WorkspaceSpec,
    mount: &ResolvedMount,
    read_only: bool,
) -> exn::Result<(), CliError> {
    if mount.warehouse_location.is_some() {
        return Ok(());
    }
    let root_uri = mount.root.to_string_lossy().into_owned();
    if !spec.catalogs.contains_key("local") {
        let inferred = goose_lakehouse::mounts::MountSpec::new(
            &root_uri,
            Some("local".into()),
            [],
            &goose_io::LocationPolicy::default(),
        )
        .map_err(CliError::from_io)?;
        let mut catalog =
            CatalogSpec::from_location(inferred.kind, root_uri).map_err(CliError::from_io)?;
        if read_only {
            match &mut catalog {
                CatalogSpec::Directory { read_only: ro, .. }
                | CatalogSpec::Iceberg { read_only: ro, .. }
                | CatalogSpec::IcebergRest { read_only: ro, .. } => *ro = true,
                _ => {}
            }
        }
        spec.catalogs.insert("local".into(), catalog);
        spec.defaults.catalog.get_or_insert_with(|| "local".into());
    }
    if let Some(file) = &mount.focused_file {
        let source = RelationSource::file(&file.to_string_lossy(), None);
        bind_file_explore_views(spec, file, &source);
    }
    Ok(())
}

fn sanitized_file_stem(path: &Path) -> Option<String> {
    let mut name = path.file_name()?.to_string_lossy().into_owned();
    for suffix in [".gz", ".zst"] {
        if let Some(stripped) = name.strip_suffix(suffix)
            && !stripped.is_empty()
        {
            name = stripped.to_owned();
            break;
        }
    }
    let stem = Path::new(&name).file_stem()?.to_string_lossy();
    let mut cleaned = String::new();
    let mut last_sep = false;
    for ch in stem.chars() {
        if ch.is_ascii_alphanumeric() {
            cleaned.push(ch.to_ascii_lowercase());
            last_sep = false;
        } else if !last_sep {
            cleaned.push('_');
            last_sep = true;
        }
    }
    let trimmed = cleaned.trim_matches('_');
    if trimmed.is_empty() {
        return None;
    }
    let normalized = if trimmed.starts_with(|c: char| c.is_ascii_digit()) {
        format!("_{trimmed}")
    } else {
        trimmed.to_owned()
    };
    (normalized != "_").then_some(normalized)
}

fn bind_file_explore_views(spec: &mut WorkspaceSpec, path: &Path, source_sql: &RelationSource) {
    let stem = sanitized_file_stem(path);
    for name in ["_"].into_iter().chain(stem.as_deref()) {
        if !crate::stdin_sniff::workspace_has_relation(spec, name) {
            source_sql.all().temp_view(name).bind(spec);
        }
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

fn has_desktop_session(ctx: &goose_ir::GlobalContext) -> bool {
    #[cfg(target_os = "linux")]
    {
        ctx.env_var("DISPLAY").is_some_and(|v| !v.is_empty())
            || ctx
                .env_var("WAYLAND_DISPLAY")
                .is_some_and(|v| !v.is_empty())
    }
    #[cfg(any(target_os = "macos", target_os = "windows"))]
    {
        let _ = ctx;
        true
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
    {
        let _ = ctx;
        false
    }
}

pub(crate) fn try_open_browser(ctx: &goose_ir::GlobalContext, url: &str) -> Option<Child> {
    if !has_desktop_session(ctx) {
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

fn build_ui_focus(args: &UiArgs, mount: &ResolvedMount) -> Option<goose_control::UiFocusTarget> {
    if let Some(file) = &mount.focused_file {
        let label = file
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| file.display().to_string());
        let stem = sanitized_file_stem(file);
        let escaped = file.to_string_lossy().replace('\'', "''");
        return Some(goose_control::UiFocusTarget {
            label,
            catalog: Some("local".into()),
            table: stem,
            sql: Some(format!("SELECT *\nFROM '{escaped}'\nLIMIT 100;")),
        });
    }
    if args.path.is_some() {
        let label = mount
            .root
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| mount.root.display().to_string());
        return Some(goose_control::UiFocusTarget {
            label,
            catalog: Some("local".into()),
            table: None,
            sql: None,
        });
    }
    if let Some(cat) = args.catalog.as_deref() {
        let label = Path::new(cat)
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| cat.to_owned());
        return Some(goose_control::UiFocusTarget {
            label,
            catalog: Some("main".into()),
            table: None,
            sql: None,
        });
    }
    None
}

pub(crate) async fn run(
    ctx: &Arc<goose_ir::GlobalContext>,
    args: UiArgs,
    files: &crate::cli::ConfigFiles,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<(), CliError> {
    let file = config::layers::Settings::load_in(ctx, files, false)?.file;
    let resolved = resolve_ui_config(ctx, &args, &file)?;
    let mount = resolve_ui_mount(args.path.clone(), args.catalog.clone())?;
    let workspace_arg = args
        .workspace
        .clone()
        .or_else(|| config::non_empty_env_in(ctx, "GOOSE_WORKSPACE"))
        .or_else(|| file.server.workspace.clone());
    let profile_arg = args
        .profile
        .clone()
        .or_else(|| config::non_empty_env_in(ctx, "GOOSE_PROFILE"));
    let binding = crate::workspace::ServerWorkspace::open(ctx, workspace_arg.as_deref()).await?;
    let mut workspace_spec = if workspace_arg.is_some() {
        crate::workspace::load_server_with_console(
            ctx,
            workspace_arg.as_deref(),
            profile_arg.as_deref(),
            binding.text(),
            console,
        )
        .await?
    } else {
        WorkspaceSpec::default()
    };
    mount_local_target(&mut workspace_spec, &mount, resolved.read_only)?;

    #[cfg(unix)]
    let hup = serve::reload::register_hangup()?;
    let threads = resolved.threads;
    let memory_limit_bytes = resolved.memory_limit_bytes;
    let warehouse_dir = prepare_local_warehouse(mount.warehouse_location.as_deref(), true)?;
    let temp_scratch = if resolved.scratch_dir.is_none() {
        Some(
            tempfile::Builder::new()
                .prefix("goose-ui-scratch-")
                .tempdir()
                .map_err(|e| {
                    CliError::invalid_arg(format!("Cannot create temporary scratch directory: {e}"))
                })?,
        )
    } else {
        None
    };
    let effective_scratch = resolved
        .scratch_dir
        .clone()
        .or_else(|| temp_scratch.as_ref().map(|d| d.path().to_path_buf()));
    let spill_dir = effective_scratch.as_ref().map(|d| d.join("spill"));
    if let Some(dir) = &spill_dir {
        goose_io::DiskSpillRuntime::reclaim_orphans(dir)
            .map_err(|e| CliError::invalid_arg(format!("Cannot recover scratch directory: {e}")))?;
    }
    let ui_focus = build_ui_focus(&args, &mount);

    let config = ControlPlaneConfig {
        mode: "ui".into(),
        allow_local_paths: false,
        allowed_local_roots: vec![mount.root.clone()],
        num_threads: threads,
        memory_limit_bytes,
        warehouse_dir,
        warehouse_location: mount.warehouse_location.clone(),
        spill_dir,
        ui_focus,
        ..Default::default()
    };
    let control = binding.attach(ControlPlane::new(config).with_global_context(Arc::clone(ctx)));
    serve::reload_workspace_blocking(
        control.clone(),
        mount.warehouse_location.clone(),
        workspace_spec,
    )
    .await?;

    let jobs = JobOptions {
        read_only: resolved.read_only,
        max_input_rows: goose_control::DEFAULT_MAX_INPUT_ROWS,
        max_input_bytes: goose_control::DEFAULT_MAX_INPUT_BYTES,
        scratch_dir: effective_scratch,
        ..Default::default()
    };
    let control = control
        .with_job_store(Arc::new(MemoryJobStore::new(200)), jobs)
        .map_err(CliError::from_control)?;

    let watch_enabled = args.watch;
    let watch_extra_paths = serve::reload::watch_extra_paths(ctx, files);

    let startup_cfg = resolved.clone();
    let ui_args_shared = Arc::new(args);
    let reload_args = ui_args_shared.clone();
    let reload_files = files.clone();
    let reload_profile = profile_arg.clone();
    let reload_mount = ResolvedMount {
        root: mount.root.clone(),
        warehouse_location: mount.warehouse_location.clone(),
        focused_file: mount.focused_file.clone(),
    };
    let reload_rt = tokio::runtime::Handle::current();
    let reload_ctx = Arc::clone(ctx);
    let control = serve::reload::attach_simple_reloader(
        control,
        serve::reload::SimpleReloaderConfig {
            label: "Console",
            warehouse: mount.warehouse_location.clone(),
        },
        move |remote| {
            let file = config::layers::Settings::load_in(&reload_ctx, &reload_files, false)?.file;
            let next_cfg = resolve_ui_config(&reload_ctx, &reload_args, &file)?;
            let ws_arg = reload_args
                .workspace
                .clone()
                .or_else(|| config::non_empty_env_in(&reload_ctx, "GOOSE_WORKSPACE"))
                .or_else(|| file.server.workspace.clone());
            let mut spec = if ws_arg.is_some() {
                reload_rt.block_on(crate::workspace::load_server_with_console(
                    &reload_ctx,
                    ws_arg.as_deref(),
                    reload_profile.as_deref(),
                    remote,
                    console,
                ))?
            } else {
                WorkspaceSpec::default()
            };
            mount_local_target(&mut spec, &reload_mount, startup_cfg.read_only)?;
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

    let focused_note = mount
        .focused_file
        .as_ref()
        .map(|f| format!("\n  Selected   : {}", f.display()))
        .unwrap_or_default();
    let spill_note = if resolved.scratch_dir.is_some() {
        "disk spill enabled"
    } else {
        "temp disk spill enabled"
    };
    let memory_label = memory_limit_bytes
        .map(|b| ByteSize(b as u64).to_string())
        .unwrap_or_else(|| "auto".into());

    // Install SIGTERM before printing the readiness URL so callers that signal immediately
    // after reading the URL trigger graceful drain and cleanup.
    let shutdown_signal = ShutdownSignal::install();
    if console.shows_text(log::Level::Info) {
        crate::output::stderr_line(format_args!(
            "GooseDB {} local console (loopback only):\n\
             \x20 URL        : {url}\n\
             \x20 Mounted    : {}{focused_note}\n\
             \x20 Engine     : {threads} threads, {memory_label} memory ({spill_note})\n\
             \x20 Press Ctrl+C to stop.",
            env!("CARGO_PKG_VERSION"),
            mount.root.display(),
        ))?;
    } else if console.is_json() {
        console.notice(
            ctx,
            log::Level::Info,
            format_args!(
                "GooseDB {} local console listening: url={url} mounted={} threads={threads}",
                env!("CARGO_PKG_VERSION"),
                mount.root.display(),
            ),
        );
    }

    let mut browser_child = if !ui_args_shared.no_open {
        try_open_browser(ctx, &url)
    } else {
        None
    };

    let (shutdown, guard) = async_shutdown::new();
    let watch = guard.watch();
    let h_reload = serve::spawn_reloader_task(
        ctx,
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
            console.notice(
                ctx,
                log::Level::Info,
                format_args!("Shutting down GooseDB local console..."),
            );
            crate::serve::drain_coordinator(ctx, &control, UI_DRAIN_TIMEOUT).await;
            shutdown.request_shutdown();
            server_fut.await
        }
    };
    let _ = h_reload.await;
    drop(control);
    reconcile_shutdown(ctx);
    drop(temp_scratch);
    if let Some(mut child) = browser_child.take() {
        let _ = child.try_wait();
    }

    result.map_err(CliError::from_control)?;
    Ok(())
}
