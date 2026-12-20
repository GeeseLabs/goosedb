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

//! Managed local Flocks: shared loopback pools configured with physical resources
//! (`--threads`, `--memory-limit`, optional `--profile`) and elasticity (`--min-workers`,
//! `--max-workers`, `--idle-secs`). Any CLI, Python, or Goosefile session joins via
//! `--flock <name>` / `connect(flock=...)` and leaves at any time.

use std::fs;
use std::path::Path;
use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use fastant::Instant;
use goose_control::ControlPlane;
use goose_control::HttpControlServer;
use goose_exec::distributed::transport::RpcAuthToken;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use goose_io::auth::generate_dev_token;
use goose_io::workspace::TrustPosture as WorkspacePosture;
use parking_lot::Mutex;
use reqwest::Method;
use serde::Deserialize;
use serde::Serialize;

use super::LocalProvisioner;
use super::LocalWorkers;
use super::profile::LocalFlockSpec;
use super::profile::NodeLimits;
use super::profile::format_bytes;
use super::profile::show_profiles;
use crate::cli::FlockCommand;
use crate::cli::FlockOutputFormat;
use crate::client::Remote;
use crate::config;
use crate::config::ByteSize;
use crate::config::CoordinatorTarget;
use crate::error::CliError;
use crate::output::stdout_line;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FlockRecord {
    name: String,
    endpoint: String,
    coordinator_id: String,
    pid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    profile: Option<String>,
    threads: usize,
    memory_bytes: Option<usize>,
    min_workers: usize,
    max_workers: usize,
    idle_secs: u64,
    reader_token_file: PathBuf,
    admin_token_file: PathBuf,
}

fn validate_name(name: &str) -> exn::Result<(), CliError> {
    let valid = !name.is_empty()
        && name.len() <= 63
        && name.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_');
    if !valid {
        exn::bail!(CliError::invalid_arg(format!(
            "Invalid Flock name '{name}'. Expected a lowercase identifier ([a-z][a-z0-9_-]{{0,62}})"
        )));
    }
    Ok(())
}

fn flocks_root() -> PathBuf {
    if let Some(dir) = config::non_empty_env("GOOSE_FLOCK_DIR") {
        return PathBuf::from(dir);
    }
    if let Some(cache) = config::non_empty_env("XDG_CACHE_HOME") {
        return PathBuf::from(cache).join("goose").join("flocks");
    }
    if let Some(home) = config::non_empty_env("HOME") {
        return PathBuf::from(home)
            .join(".cache")
            .join("goose")
            .join("flocks");
    }
    std::env::temp_dir().join("goose-flocks")
}

fn flock_dir(name: &str) -> PathBuf {
    flocks_root().join(name)
}

fn create_private_dir(path: &Path) -> exn::Result<(), CliError> {
    fs::create_dir_all(path).map_err(CliError::from_output)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))
            .map_err(CliError::from_output)?;
    }
    Ok(())
}

fn write_private_file(path: &Path, content: &str) -> exn::Result<(), CliError> {
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut file = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(0o600)
            .open(path)
            .map_err(CliError::from_output)?;
        file.write_all(content.as_bytes())
            .map_err(CliError::from_output)?;
    }
    #[cfg(not(unix))]
    {
        fs::write(path, content).map_err(CliError::from_output)?;
    }
    Ok(())
}

fn endpoint_reachable(endpoint: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(endpoint) else {
        return false;
    };
    let Some(host) = url.host_str() else {
        return false;
    };
    let Some(port) = url.port_or_known_default() else {
        return false;
    };
    let Ok(mut addrs) = std::net::ToSocketAddrs::to_socket_addrs(&(host, port)) else {
        return false;
    };
    let Some(addr) = addrs.next() else {
        return false;
    };
    std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(250)).is_ok()
}

fn read_live_record(name: &str) -> Option<FlockRecord> {
    if validate_name(name).is_err() {
        return None;
    }
    let dir = flock_dir(name);
    let state_path = dir.join("state.json");
    let raw = fs::read_to_string(&state_path).ok()?;
    let record: FlockRecord = serde_json::from_str(&raw).ok()?;
    if endpoint_reachable(&record.endpoint) {
        Some(record)
    } else {
        let _ = fs::remove_dir_all(&dir);
        None
    }
}

/// Returns the name of the local Flock whose recorded endpoint is `endpoint`, if any.
pub(crate) fn name_for_endpoint(endpoint: &str) -> Option<String> {
    let endpoint = endpoint.trim_end_matches('/');
    fs::read_dir(flocks_root())
        .ok()?
        .flatten()
        .filter_map(|entry| entry.file_name().to_str().map(str::to_owned))
        .find(|name| {
            validate_name(name).is_ok()
                && fs::read_to_string(flock_dir(name).join("state.json"))
                    .ok()
                    .and_then(|raw| serde_json::from_str::<FlockRecord>(&raw).ok())
                    .is_some_and(|record| record.endpoint.trim_end_matches('/') == endpoint)
        })
}

/// Look up a running local managed Flock by name for `--flock <name>` and Goosefile mounts.
pub(crate) fn lookup_live(name: &str) -> Option<(String, PathBuf)> {
    let record = read_live_record(name)?;
    Some((record.endpoint, record.reader_token_file))
}

fn wants_json(json: bool, format: Option<FlockOutputFormat>) -> bool {
    json || matches!(format, Some(FlockOutputFormat::Json))
}

pub(crate) async fn handle_command(cmd: FlockCommand) -> exn::Result<(), CliError> {
    match cmd {
        FlockCommand::Profiles {
            profile,
            threads,
            memory_limit,
            min_workers,
            max_workers,
            json,
            format,
        } => show_profiles(
            wants_json(json, format),
            profile.as_deref(),
            threads,
            memory_limit,
            min_workers,
            max_workers,
        ),
        FlockCommand::Up {
            name,
            profile,
            threads,
            memory_limit,
            min_workers,
            max_workers,
            idle_secs,
            workspace,
            scale_out_threshold,
            max_local_scan,
            json,
            format,
        } => {
            start_flock(StartFlockArgs {
                name,
                profile,
                threads,
                memory_limit,
                min_workers,
                max_workers,
                idle_secs,
                workspace,
                scale_out_threshold,
                max_local_scan,
                json: wants_json(json, format),
            })
            .await
        }
        FlockCommand::Ls { json, format } => list_flocks(wants_json(json, format)),
        FlockCommand::Status { name, json, format } => {
            status_flock(&name, wants_json(json, format)).await
        }
        FlockCommand::Down { name, json, format } => {
            stop_flock(&name, wants_json(json, format)).await
        }
        FlockCommand::ServeInternal {
            name,
            profile,
            threads,
            memory_bytes,
            min_workers,
            max_workers,
            idle_secs,
            state_dir,
            workspace,
            scale_out_threshold_bytes,
            max_local_scan_bytes,
        } => {
            serve_internal(ServeFlockArgs {
                name,
                profile,
                threads,
                memory_bytes,
                min_workers,
                max_workers,
                idle_secs,
                state_dir,
                workspace,
                scale_out_threshold_bytes,
                max_local_scan_bytes,
            })
            .await
        }
    }
}

struct StartFlockArgs {
    name: String,
    profile: Option<String>,
    threads: Option<usize>,
    memory_limit: Option<ByteSize>,
    min_workers: usize,
    max_workers: usize,
    idle_secs: u64,
    workspace: Option<String>,
    scale_out_threshold: Option<ByteSize>,
    max_local_scan: Option<ByteSize>,
    json: bool,
}

async fn start_flock(args: StartFlockArgs) -> exn::Result<(), CliError> {
    let StartFlockArgs {
        name,
        profile,
        threads,
        memory_limit,
        min_workers,
        max_workers,
        idle_secs,
        workspace,
        scale_out_threshold,
        max_local_scan,
        json,
    } = args;
    validate_name(&name)?;
    let spec = LocalFlockSpec::resolve(
        profile.as_deref(),
        threads,
        memory_limit,
        min_workers,
        max_workers,
    )?;
    if read_live_record(&name).is_some() {
        exn::bail!(CliError::invalid_arg(format!(
            "Local Flock '{name}' is already running. Use 'goose flock status {name}' or 'goose flock down {name}'."
        )));
    }
    let dir = flock_dir(&name);
    let _ = fs::remove_dir_all(&dir);
    create_private_dir(&dir)?;

    let exe = std::env::current_exe().map_err(CliError::from_output)?;
    let mut cmd = Command::new(exe);
    cmd.args([
        "flock",
        "_serve",
        "--name",
        &name,
        "--threads",
        &spec.threads.to_string(),
        "--min-workers",
        &spec.min_workers.to_string(),
        "--max-workers",
        &spec.max_workers.to_string(),
        "--idle-secs",
        &idle_secs.to_string(),
        "--state-dir",
    ])
    .arg(&dir);
    if let Some(ref p) = spec.profile {
        cmd.args(["--profile", p]);
    }
    if let Some(mem) = spec.memory_bytes {
        cmd.args(["--memory-bytes", &mem.to_string()]);
    }
    if let Some(ws) = workspace {
        cmd.args(["--workspace", &ws]);
    }
    if let Some(size) = scale_out_threshold {
        cmd.args(["--scale-out-threshold-bytes", &size.as_u64().to_string()]);
    }
    if let Some(size) = max_local_scan {
        cmd.args(["--max-local-scan-bytes", &size.as_u64().to_string()]);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // Put the managed coordinator in its own process group so it survives
        // when the invoking shell, subshell, or agent tool call exits.
        cmd.process_group(0);
    }
    let mut child = cmd.spawn().map_err(CliError::from_output)?;

    let state_path = dir.join("state.json");
    let err_path = dir.join("startup.err");
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Ok(raw) = fs::read_to_string(&state_path)
            && let Ok(record) = serde_json::from_str::<FlockRecord>(&raw)
            && endpoint_reachable(&record.endpoint)
        {
            if json {
                return stdout_line(format_args!(
                    "{}",
                    serde_json::json!({
                        "name": record.name,
                        "state": "Running",
                        "endpoint": record.endpoint,
                        "coordinator_id": record.coordinator_id,
                        "pid": record.pid,
                        "profile": record.profile,
                        "threads": record.threads,
                        "memory_bytes": record.memory_bytes,
                        "min_workers": record.min_workers,
                        "max_workers": record.max_workers,
                        "idle_secs": record.idle_secs,
                    })
                ));
            }
            let mem = record
                .memory_bytes
                .map(format_bytes)
                .unwrap_or_else(|| "unlimited".to_owned());
            let idle = if record.idle_secs == 0 {
                "resident".to_owned()
            } else {
                format!("idle {}s", record.idle_secs)
            };
            return stdout_line(format_args!(
                "Flock '{}' running at {} (coordinator {}, {} threads, {} memory/node, workers {}..{}, {}). Join with: goose --flock {}",
                record.name,
                record.endpoint,
                record.coordinator_id,
                record.threads,
                mem,
                record.min_workers,
                record.max_workers,
                idle,
                record.name
            ));
        }
        if let Ok(Some(status)) = child.try_wait() {
            let detail = fs::read_to_string(&err_path)
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| format!("supervisor exited with {status}"));
            let _ = fs::remove_dir_all(&dir);
            exn::bail!(CliError::internal(format!(
                "Failed to start local Flock '{name}': {detail}"
            )));
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            let _ = fs::remove_dir_all(&dir);
            exn::bail!(CliError::transport(format!(
                "Timed out starting local Flock '{name}'"
            )));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn list_flocks(json: bool) -> exn::Result<(), CliError> {
    let root = flocks_root();
    let mut records = Vec::new();
    if let Ok(entries) = fs::read_dir(&root) {
        for entry in entries.flatten() {
            let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if let Some(record) = read_live_record(&name) {
                records.push(record);
            }
        }
    }
    records.sort_by(|a, b| a.name.cmp(&b.name));
    if json {
        let items: Vec<_> = records
            .iter()
            .map(|r| {
                serde_json::json!({
                    "name": r.name,
                    "state": "Running",
                    "endpoint": r.endpoint,
                    "coordinator_id": r.coordinator_id,
                    "pid": r.pid,
                    "profile": r.profile,
                    "threads": r.threads,
                    "memory_bytes": r.memory_bytes,
                    "min_workers": r.min_workers,
                    "max_workers": r.max_workers,
                    "idle_secs": r.idle_secs,
                })
            })
            .collect();
        return stdout_line(format_args!("{}", serde_json::json!(items)));
    }
    if records.is_empty() {
        return stdout_line(format_args!("No running local Flocks."));
    }
    stdout_line(format_args!(
        "NAME             THREADS  MEMORY     WORKERS   IDLE      ENDPOINT"
    ))?;
    for r in records {
        let mem = r
            .memory_bytes
            .map(format_bytes)
            .unwrap_or_else(|| "unlimited".to_owned());
        let workers = format!("{}..{}", r.min_workers, r.max_workers);
        let idle = if r.idle_secs == 0 {
            "fixed".to_owned()
        } else {
            format!("{}s", r.idle_secs)
        };
        stdout_line(format_args!(
            "{:<16} {:>7}  {:<9}  {:<8}  {:<8}  {}",
            r.name, r.threads, mem, workers, idle, r.endpoint
        ))?;
    }
    Ok(())
}

async fn status_flock(name: &str, json: bool) -> exn::Result<(), CliError> {
    validate_name(name)?;
    let Some(record) = read_live_record(name) else {
        exn::bail!(CliError::invalid_arg(format!(
            "Local Flock '{name}' is not running"
        )));
    };
    let admin = config::read_token(&record.admin_token_file)?;
    let remote = Remote::from_target(&CoordinatorTarget {
        endpoint: record.endpoint.clone(),
        token: Some(admin),
    })?;
    let plan = remote
        .call_on(
            Method::GET,
            "/api/v1/cluster/autoscaler",
            None,
            Some(&record.coordinator_id),
        )
        .await?;
    let workers_arr = plan["workers"].as_array();
    let healthy_workers = workers_arr
        .map(|arr| {
            arr.iter()
                .filter(|w| w["state"].as_str() == Some("Healthy"))
                .count()
        })
        .unwrap_or(0);
    let desired_workers = plan["desired_workers"].as_u64().unwrap_or(0);
    if json {
        return stdout_line(format_args!(
            "{}",
            serde_json::json!({
                "name": record.name,
                "state": "Running",
                "endpoint": record.endpoint,
                "coordinator_id": record.coordinator_id,
                "pid": record.pid,
                "profile": record.profile,
                "threads": record.threads,
                "memory_bytes": record.memory_bytes,
                "min_workers": record.min_workers,
                "max_workers": record.max_workers,
                "workers": healthy_workers,
                "desired_workers": desired_workers,
                "idle_secs": record.idle_secs,
            })
        ));
    }
    let mem = record
        .memory_bytes
        .map(format_bytes)
        .unwrap_or_else(|| "unlimited".to_owned());
    let idle = if record.idle_secs == 0 {
        "resident".to_owned()
    } else {
        format!("idle {}s", record.idle_secs)
    };
    stdout_line(format_args!(
        "Flock '{}': Running at {} (coordinator {}, {} threads, {} memory/node, workers {}/{} [min {}, desired {}], {})",
        record.name,
        record.endpoint,
        record.coordinator_id,
        record.threads,
        mem,
        healthy_workers,
        record.max_workers,
        record.min_workers,
        desired_workers,
        idle
    ))
}

async fn stop_flock(name: &str, json: bool) -> exn::Result<(), CliError> {
    validate_name(name)?;
    let dir = flock_dir(name);
    let Some(record) = read_live_record(name) else {
        exn::bail!(CliError::invalid_arg(format!(
            "Local Flock '{name}' is not running"
        )));
    };
    write_private_file(&dir.join("stop"), "stop\n")?;
    let deadline = Instant::now() + Duration::from_secs(10);
    while endpoint_reachable(&record.endpoint) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let _ = fs::remove_dir_all(&dir);
    if json {
        return stdout_line(format_args!(
            "{}",
            serde_json::json!({
                "name": name,
                "state": "Stopped",
                "coordinator_id": record.coordinator_id,
            })
        ));
    }
    stdout_line(format_args!("Stopped local Flock '{name}'."))
}

async fn wait_for_stop_file(path: &Path) {
    loop {
        if path.exists() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

struct ServeFlockArgs {
    name: String,
    profile: Option<String>,
    threads: usize,
    memory_bytes: Option<usize>,
    min_workers: usize,
    max_workers: usize,
    idle_secs: u64,
    state_dir: PathBuf,
    workspace: Option<String>,
    scale_out_threshold_bytes: Option<u64>,
    max_local_scan_bytes: Option<u64>,
}

async fn serve_internal(args: ServeFlockArgs) -> exn::Result<(), CliError> {
    let state_dir = args.state_dir.clone();
    let result = serve_internal_inner(args).await;
    if let Err(ref err) = result {
        let _ = fs::write(state_dir.join("startup.err"), err.to_string());
    } else {
        let _ = fs::remove_dir_all(&state_dir);
    }
    result
}

async fn serve_internal_inner(args: ServeFlockArgs) -> exn::Result<(), CliError> {
    let ServeFlockArgs {
        name,
        profile,
        threads,
        memory_bytes,
        min_workers,
        max_workers,
        idle_secs,
        state_dir,
        workspace: workspace_path,
        scale_out_threshold_bytes,
        max_local_scan_bytes,
    } = args;
    let state_dir = state_dir.as_path();
    let limits = NodeLimits {
        threads,
        memory_bytes,
    };
    let workspace =
        crate::workspace::load(workspace_path.as_deref(), WorkspacePosture::TrustedHost).await?;
    let reader = generate_dev_token().map_err(CliError::from_io)?;
    let admin = generate_dev_token().map_err(CliError::from_io)?;
    let secret = generate_dev_token().map_err(CliError::from_io)?;
    let mut tokens = StaticTokens::default();
    tokens
        .add(
            &reader,
            Principal {
                subject: "reader".into(),
                scopes: ["query:read".to_owned()].into(),
                ..Principal::operator()
            },
        )
        .map_err(CliError::from_io)?;
    tokens
        .add(
            &admin,
            Principal {
                subject: "operator".into(),
                scopes: ["cluster:admin".to_owned()].into(),
                ..Principal::operator()
            },
        )
        .map_err(CliError::from_io)?;

    let scratch_dir = state_dir.join("scratch");
    let spill_dir = scratch_dir.join("spill");
    create_private_dir(&spill_dir)?;

    let pool_defaults = goose_control::PoolConfig::default();
    let scale_out_threshold_bytes =
        scale_out_threshold_bytes.unwrap_or(pool_defaults.scale_out_threshold_bytes);
    let control = ControlPlane::new(goose_control::ControlPlaneConfig {
        num_threads: limits.threads,
        memory_limit_bytes: limits.memory_bytes,
        spill_dir: Some(spill_dir.clone()),
        scale_out_threshold_bytes,
        ..Default::default()
    })
    .with_job_store(
        Arc::new(goose_control::MemoryJobStore::new(200)),
        goose_control::JobOptions {
            authenticator: Some(goose_control::jobs::Authenticator::Static(tokens)),
            cluster_auth: goose_control::BearerToken::new(secret.clone())
                .map_err(CliError::from_control)?
                .into(),
            job_store_tier: goose_control::JobStoreTier::Scratch,
            scratch_dir: Some(scratch_dir),
            ..Default::default()
        },
    )
    .map_err(CliError::from_control)?;
    crate::serve::reload_workspace_blocking(control.clone(), None, workspace).await?;

    let server = HttpControlServer::bind("127.0.0.1:0", control.clone())
        .await
        .map_err(CliError::from_control)?;
    let endpoint = format!("http://{}", server.local_addr());
    control.set_coordinator_http_url(endpoint.clone());

    let workers = LocalWorkers {
        control: control.clone(),
        auth: RpcAuthToken::new(secret),
        limits,
        spill_dir,
        workers: Mutex::default(),
    };
    let _pool = control
        .cluster
        .start_pool(
            goose_control::PoolConfig {
                min_workers,
                max_workers,
                idle_ttl_secs: if idle_secs == 0 { 60 } else { idle_secs },
                prewarm_enabled: min_workers > 0,
                scale_out_threshold_bytes,
                max_local_scan_bytes,
                ..pool_defaults
            },
            endpoint.clone(),
            Box::new(LocalProvisioner(Arc::new(workers))),
        )
        .map_err(CliError::from_control)?;

    let reader_token_file = state_dir.join("reader.token");
    let admin_token_file = state_dir.join("admin.token");
    write_private_file(&reader_token_file, &reader)?;
    write_private_file(&admin_token_file, &admin)?;

    let (shutdown, guard) = asyncband::shutdown::new();
    let watch = guard.watch();
    let server_task = tokio::spawn(server.serve(watch));

    let record = FlockRecord {
        name,
        endpoint,
        coordinator_id: control.jobs.coordinator_id().to_owned(),
        pid: std::process::id(),
        profile,
        threads: limits.threads,
        memory_bytes: limits.memory_bytes,
        min_workers,
        max_workers,
        idle_secs,
        reader_token_file,
        admin_token_file,
    };
    let tmp_state = state_dir.join("state.json.tmp");
    let state_path = state_dir.join("state.json");
    write_private_file(
        &tmp_state,
        &serde_json::to_string(&record).expect("flock record serializes"),
    )?;
    fs::rename(&tmp_state, &state_path).map_err(CliError::from_output)?;

    // Ignore SIGHUP so closing the spawning shell or PTY does not stop the background Flock.
    #[cfg(unix)]
    let _hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()).ok();

    let stop_file = state_dir.join("stop");
    let idle_exit = async {
        if idle_secs > 0 {
            crate::serve::wait_for_coordinator_idle(Some(idle_secs), control.clone()).await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    tokio::select! {
        _ = crate::platform::wait_for_shutdown_signal() => {}
        _ = idle_exit => {}
        _ = wait_for_stop_file(&stop_file) => {}
    }

    shutdown.request_shutdown();
    server_task
        .await
        .map_err(|e| CliError::internal(format!("Local Flock server failed: {e}")))?
        .map_err(CliError::from_control)?;
    Ok(())
}
