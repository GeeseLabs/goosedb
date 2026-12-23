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
//! (`--threads`, `--memory-limit`, optional `--profile`) and a static worker count (`--workers`).
//! Any CLI, Python, or Goosefile session joins via `--connect flock://<name>` /
//! `connect(flock=...)` and leaves at any time.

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
use goose_control::PgWireServer;
use goose_control::pgwire::serve_listeners;
use goose_exec::distributed::transport::RpcAuthToken;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use goose_io::auth::generate_dev_token;
use goose_io::workspace::TrustPosture as WorkspacePosture;
use parking_lot::Mutex;
use reqwest::Method;
use serde::Deserialize;
use serde::Serialize;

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

/// How long `goose flock down`, SIGTERM and idle exit wait for running queries.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(25);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct FlockRecord {
    #[serde(default)]
    generation: String,
    name: String,
    endpoint: String,
    /// Address of the PostgreSQL listener, when enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pg_addr: Option<String>,
    coordinator_id: String,
    pid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    profile: Option<String>,
    threads: usize,
    memory_bytes: Option<usize>,
    workers: usize,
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
    if let Some(state) = config::non_empty_env("XDG_STATE_HOME") {
        return PathBuf::from(state).join("goose").join("flocks");
    }
    if let Some(home) = config::non_empty_env("HOME") {
        return PathBuf::from(home)
            .join(".local")
            .join("state")
            .join("goose")
            .join("flocks");
    }
    std::env::temp_dir().join("goose-flocks")
}

fn flock_dir(name: &str) -> PathBuf {
    flocks_root().join(name)
}

/// Logs sit beside the state directory, which is removed when the Flock exits.
fn log_path(name: &str) -> PathBuf {
    flocks_root().join(format!("{name}.log"))
}

/// Start a new log, keeping the previous run's as `<name>.log.1`.
fn open_log(name: &str) -> exn::Result<fs::File, CliError> {
    let path = log_path(name);
    let _ = fs::rename(&path, path.with_extension("log.1"));
    write_private_file(&path, "")?;
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .map_err(|e| CliError::from_output(e).into())
}

pub(crate) fn not_running(name: &str) -> CliError {
    let log = Some(name)
        .filter(|name| validate_name(name).is_ok())
        .map(log_path)
        .filter(|path| path.is_file())
        .map(|path| format!(" Log of the last run: {}", path.display()))
        .unwrap_or_default();
    CliError::invalid_arg(format!(
        "Local Flock '{name}' is not running. Start it with 'goose flock up {name}'.{log}"
    ))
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

// The lock must survive removal and recreation of the state directory.
fn lock_flock(name: &str) -> exn::Result<fs::File, CliError> {
    let root = flocks_root();
    fs::create_dir_all(&root).map_err(CliError::from_output)?;
    let lock = fs::File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(root.join(format!("{name}.lock")))
        .map_err(CliError::from_output)?;
    lock.lock().map_err(CliError::from_output)?;
    Ok(lock)
}

fn read_live_record(name: &str) -> Option<FlockRecord> {
    if validate_name(name).is_err() {
        return None;
    }
    let dir = flock_dir(name);
    let state_path = dir.join("state.json");
    let raw = fs::read_to_string(&state_path).ok()?;
    let record: FlockRecord = serde_json::from_str(&raw).ok()?;
    endpoint_reachable(&record.endpoint).then_some(record)
}

/// Look up a running local managed Flock by name for `--connect flock://<name>` and Goosefile
/// mounts.
pub(crate) fn lookup_live(name: &str) -> Option<(String, PathBuf)> {
    let record = read_live_record(name)?;
    Some((record.endpoint, record.reader_token_file))
}

/// Look up a running local managed Flock's admin credential for management commands such as
/// `goose workspace reload`.
pub(crate) fn lookup_live_admin(name: &str) -> Option<(String, PathBuf)> {
    let record = read_live_record(name)?;
    Some((record.endpoint, record.admin_token_file))
}

fn wants_json(format: Option<FlockOutputFormat>) -> bool {
    matches!(format, Some(FlockOutputFormat::Json))
}

pub(crate) async fn handle_command(cmd: FlockCommand) -> exn::Result<(), CliError> {
    match cmd {
        FlockCommand::Profiles {
            node_size,
            threads,
            memory_limit,
            workers,
            format,
        } => show_profiles(
            wants_json(format),
            node_size.as_deref(),
            threads,
            memory_limit,
            workers,
        ),
        FlockCommand::Up {
            name,
            node_size,
            threads,
            memory_limit,
            workers,
            idle_exit,
            workspace,
            watch,
            pg_port,
            format,
        } => {
            start_flock(StartFlockArgs {
                name,
                profile: node_size,
                threads,
                memory_limit,
                workers,
                idle_secs: idle_exit.as_secs(),
                workspace,
                watch,
                pg_port,
                json: wants_json(format),
            })
            .await
        }
        FlockCommand::Ls { format } => list_flocks(wants_json(format)),
        FlockCommand::Status { name, format } => status_flock(&name, wants_json(format)).await,
        FlockCommand::Down { name, format } => stop_flock(&name, wants_json(format)).await,
        FlockCommand::ServeInternal {
            name,
            node_size,
            threads,
            memory_bytes,
            workers,
            idle_exit,
            state_dir,
            workspace,
            watch,
            pg_port,
        } => {
            serve_internal(ServeFlockArgs {
                name,
                profile: node_size,
                threads,
                memory_bytes,
                workers,
                idle_secs: idle_exit,
                state_dir,
                workspace,
                watch,
                pg_port,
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
    workers: usize,
    idle_secs: u64,
    workspace: Option<String>,
    watch: bool,
    pg_port: Option<u16>,
    json: bool,
}

async fn start_flock(args: StartFlockArgs) -> exn::Result<(), CliError> {
    let StartFlockArgs {
        name,
        profile,
        threads,
        memory_limit,
        workers,
        idle_secs,
        workspace,
        watch,
        pg_port,
        json,
    } = args;
    validate_name(&name)?;
    let spec = LocalFlockSpec::resolve(profile.as_deref(), threads, memory_limit, workers)?;
    let _lock = lock_flock(&name)?;
    if read_live_record(&name).is_some() {
        exn::bail!(CliError::invalid_arg(format!(
            "Local Flock '{name}' is already running. Use 'goose flock status {name}' or 'goose flock down {name}'."
        )));
    }
    let dir = flock_dir(&name);
    let _ = fs::remove_dir_all(&dir);
    create_private_dir(&dir)?;

    let exe = std::env::current_exe().map_err(CliError::from_output)?;
    let generation = goose_io::new_run_id();
    let mut cmd = Command::new(exe);
    cmd.env("GOOSE_FLOCK_GENERATION", &generation);
    cmd.args([
        "flock",
        "_serve",
        "--name",
        &name,
        "--threads",
        &spec.threads.to_string(),
        "--workers",
        &spec.workers.to_string(),
        "--idle-exit",
        &idle_secs.to_string(),
        "--state-dir",
    ])
    .arg(&dir);
    if let Some(ref p) = spec.profile {
        cmd.args(["--node-size", p]);
    }
    if let Some(mem) = spec.memory_bytes {
        cmd.args(["--memory-bytes", &mem.to_string()]);
    }
    if let Some(ws) = workspace {
        cmd.args(["--workspace", &ws]);
    }
    if watch {
        cmd.arg("--watch");
    }
    if let Some(port) = pg_port {
        cmd.args(["--pg-port", &port.to_string()]);
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(open_log(&name)?);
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
            && record.generation == generation
            && record.pid == child.id()
            && endpoint_reachable(&record.endpoint)
        {
            if json {
                return stdout_line(format_args!(
                    "{}",
                    serde_json::json!({
                        "name": record.name,
                        "state": "Running",
                        "endpoint": record.endpoint,
                        "pg_addr": record.pg_addr,
                        "coordinator_id": record.coordinator_id,
                        "pid": record.pid,
                        "profile": record.profile,
                        "threads": record.threads,
                        "memory_bytes": record.memory_bytes,
                        "workers": record.workers,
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
            let pg = match &record.pg_addr {
                Some(addr) => format!(
                    " PostgreSQL clients: {addr}, password in {}",
                    record.reader_token_file.display()
                ),
                None => String::new(),
            };
            return stdout_line(format_args!(
                "Flock '{}' running at {} (coordinator {}, {} threads, {} memory/node, {} workers, {}). Join with: goose --connect flock://{}{pg}",
                record.name,
                record.endpoint,
                record.coordinator_id,
                record.threads,
                mem,
                record.workers,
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
                    "pg_addr": r.pg_addr,
                    "coordinator_id": r.coordinator_id,
                    "pid": r.pid,
                    "profile": r.profile,
                    "threads": r.threads,
                    "memory_bytes": r.memory_bytes,
                    "workers": r.workers,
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
        let workers = r.workers.to_string();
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
        exn::bail!(not_running(name));
    };
    let admin = config::read_token(&record.admin_token_file)?;
    let remote = Remote::from_target(&CoordinatorTarget {
        endpoint: record.endpoint.clone(),
        token: Some(admin),
    })?;
    let cluster = remote
        .call_on(
            Method::GET,
            "/api/v1/cluster",
            None,
            Some(&record.coordinator_id),
        )
        .await?;
    let healthy_workers = cluster["metrics"]["healthy_workers"].as_u64().unwrap_or(0) as usize;
    if json {
        return stdout_line(format_args!(
            "{}",
            serde_json::json!({
                "name": record.name,
                "state": "Running",
                "endpoint": record.endpoint,
                "pg_addr": record.pg_addr,
                "coordinator_id": record.coordinator_id,
                "pid": record.pid,
                "profile": record.profile,
                "threads": record.threads,
                "memory_bytes": record.memory_bytes,
                "configured_workers": record.workers,
                "workers": healthy_workers,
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
        "Flock '{}': Running at {} (coordinator {}, {} threads, {} memory/node, workers {}/{}, {})",
        record.name,
        record.endpoint,
        record.coordinator_id,
        record.threads,
        mem,
        healthy_workers,
        record.workers,
        idle
    ))
}

async fn stop_flock(name: &str, json: bool) -> exn::Result<(), CliError> {
    validate_name(name)?;
    let _lock = lock_flock(name)?;
    let dir = flock_dir(name);
    let Some(record) = read_live_record(name) else {
        exn::bail!(not_running(name));
    };
    write_private_file(&dir.join("stop"), "stop\n")?;
    let started = Instant::now();
    let deadline = DRAIN_TIMEOUT + Duration::from_secs(10);
    let mut announced = false;
    while endpoint_reachable(&record.endpoint) {
        if started.elapsed() >= deadline {
            exn::bail!(CliError::transport(format!(
                "Local Flock '{name}' (pid {}) is still running after {}s. See {}",
                record.pid,
                deadline.as_secs(),
                log_path(name).display()
            )));
        }
        if !announced && started.elapsed() >= Duration::from_secs(1) {
            announced = true;
            eprintln!(
                "Waiting up to {}s for running queries to finish...",
                DRAIN_TIMEOUT.as_secs()
            );
        }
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

async fn wait_for_stop_file(path: &Path, local_workers: &LocalWorkers, worker_count: usize) {
    let mut ticks = 0u32;
    loop {
        if path.exists() {
            return;
        }
        if worker_count > 0 && ticks.is_multiple_of(50) {
            let _ = local_workers.heartbeat_all();
        }
        ticks = ticks.wrapping_add(1);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

struct ServeFlockArgs {
    name: String,
    profile: Option<String>,
    threads: usize,
    memory_bytes: Option<usize>,
    workers: usize,
    idle_secs: u64,
    state_dir: PathBuf,
    workspace: Option<String>,
    watch: bool,
    pg_port: Option<u16>,
}

async fn serve_internal(args: ServeFlockArgs) -> exn::Result<(), CliError> {
    let state_dir = args.state_dir.clone();
    let name = args.name.clone();
    validate_name(&name)?;
    let generation = config::non_empty_env("GOOSE_FLOCK_GENERATION")
        .ok_or_else(|| CliError::invalid_arg("Missing Flock generation"))?;
    let result = serve_internal_inner(args, &generation).await;
    if let Err(ref err) = result {
        let _ = fs::write(state_dir.join("startup.err"), err.to_string());
    } else if let Ok(_lock) = lock_flock(&name)
        && let Ok(raw) = fs::read(state_dir.join("state.json"))
        && let Ok(record) = serde_json::from_slice::<FlockRecord>(&raw)
        && record.generation == generation
    {
        let _ = fs::remove_dir_all(&state_dir);
    }
    result
}

async fn serve_internal_inner(args: ServeFlockArgs, generation: &str) -> exn::Result<(), CliError> {
    let ServeFlockArgs {
        name,
        profile,
        threads,
        memory_bytes,
        workers: worker_count,
        idle_secs,
        state_dir,
        workspace: workspace_path,
        watch: watch_enabled,
        pg_port,
    } = args;
    let state_dir = state_dir.as_path();
    let limits = NodeLimits {
        threads,
        memory_bytes,
    };
    let binding = crate::workspace::ServerWorkspace::open(workspace_path.as_deref(), false).await?;
    let workspace =
        crate::workspace::load_server(workspace_path.as_deref(), None, binding.text()).await?;
    let startup_cell_rows = workspace
        .limits
        .max_cell_input_rows
        .unwrap_or(goose_control::DEFAULT_MAX_INPUT_ROWS);
    let startup_cell_bytes = workspace
        .limits
        .max_cell_input_bytes
        .unwrap_or(goose_control::DEFAULT_MAX_INPUT_BYTES);
    #[cfg(unix)]
    let hup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
        .map_err(|error| CliError::internal(format!("Cannot register reload signal: {error}")))?;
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

    let control = ControlPlane::new(goose_control::ControlPlaneConfig {
        num_threads: limits.threads,
        memory_limit_bytes: limits.memory_bytes,
        spill_dir: Some(spill_dir.clone()),
        pg_port,
        ..Default::default()
    })
    .with_job_store(
        Arc::new(goose_control::MemoryJobStore::new(200)),
        goose_control::JobOptions {
            authenticator: Some(goose_control::jobs::Authenticator::Static(tokens)),
            cluster_auth: goose_control::BearerToken::new(secret.clone())
                .map_err(CliError::from_control)?
                .into(),
            max_input_rows: startup_cell_rows,
            max_input_bytes: startup_cell_bytes,
            job_store_tier: goose_control::JobStoreTier::Scratch,
            scratch_dir: Some(scratch_dir),
            // The per-run state directory is deleted on shutdown.
            history_dir: Some(state_dir.with_extension("history")),
            ..Default::default()
        },
    )
    .map_err(CliError::from_control)?;
    let mut control = binding.attach(control, None);
    crate::serve::reload_workspace_blocking(control.clone(), None, workspace).await?;

    let flock_validator_rows = startup_cell_rows;
    let flock_validator_bytes = startup_cell_bytes;
    control = control.with_workspace_validator(Arc::new(move |candidate_text, path_opt| {
        let spec = if let Some(path) = path_opt {
            let _ctx = goose_ir::GlobalContext::builder_from_host()
                .host_file(path, candidate_text)
                .build()
                .enter();
            goose_io::workspace::load_from_path(path, None, WorkspacePosture::TrustedHost)
                .map(|loaded| loaded.spec)
                .map_err(|e| {
                    goose_control::ControlError::invalid_request(goose_io::redact_uri_in_text(
                        &e.message,
                    ))
                })?
        } else {
            crate::workspace::parse_remote(candidate_text, None).map_err(|e| {
                goose_control::ControlError::invalid_request(goose_io::redact_uri_in_text(
                    &e.message,
                ))
            })?
        };
        let mut restart_required_fields = Vec::new();
        if spec
            .limits
            .max_cell_input_rows
            .unwrap_or(goose_control::DEFAULT_MAX_INPUT_ROWS)
            != flock_validator_rows
        {
            restart_required_fields.push("limits.max_cell_input_rows".into());
        }
        if spec
            .limits
            .max_cell_input_bytes
            .unwrap_or(goose_control::DEFAULT_MAX_INPUT_BYTES)
            != flock_validator_bytes
        {
            restart_required_fields.push("limits.max_cell_input".into());
        }
        let warnings = crate::serve::format_restart_warning(&restart_required_fields)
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
    let reload_ws_path = workspace_path.clone();
    let reload_rt = tokio::runtime::Handle::current();
    let control = control.with_workspace_reloader(Arc::new(move |remote| {
        let spec = reload_rt
            .block_on(crate::workspace::load_server(
                reload_ws_path.as_deref(),
                None,
                remote,
            ))
            .map_err(|error| {
                let detail = goose_io::redact_uri_in_text(&error.message);
                log::warn!(
                    "Flock configuration reload rejected ({}): {detail}",
                    error.code
                );
                goose_control::ControlError::invalid_request(format!(
                    "Cannot reload Flock configuration: {detail}"
                ))
            })?;
        let mut restart_required_fields = Vec::new();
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
        reload_target
            .reload_workspace_with_summary(None, Some(&spec))
            .map(|mut summary| {
                summary.restart_required_fields = restart_required_fields;
                if let Some(warning) =
                    crate::serve::format_restart_warning(&summary.restart_required_fields)
                {
                    summary.warnings.push(warning);
                }
                summary
            })
            .map_err(|error| {
                let detail = goose_io::redact_uri_in_text(&error.message);
                log::warn!("Flock reload rejected ({}): {detail}", error.code);
                goose_control::ControlError::invalid_request(format!(
                    "Flock reload rejected: {detail}"
                ))
                .into()
            })
    }));

    let server = HttpControlServer::bind("127.0.0.1:0", control.clone())
        .await
        .map_err(CliError::from_control)?;
    let pg_server = PgWireServer::bind_beside(&server, &control)
        .await
        .map_err(CliError::from_control)?;
    let pg_addr = pg_server.as_ref().map(|pg| pg.local_addr().to_string());
    let endpoint = format!("http://{}", server.local_addr());
    control.set_coordinator_http_url(endpoint.clone());

    let local_workers = LocalWorkers {
        control: control.clone(),
        auth: RpcAuthToken::new(secret),
        limits,
        spill_dir,
        workers: Mutex::default(),
    };
    let _pool = control
        .cluster
        .start_pool(goose_control::PoolConfig::default())
        .map_err(CliError::from_control)?;
    if worker_count > 0 {
        local_workers
            .start_fixed(worker_count)
            .map_err(CliError::from_control)?;
    }

    let reader_token_file = state_dir.join("reader.token");
    let admin_token_file = state_dir.join("admin.token");
    write_private_file(&reader_token_file, &reader)?;
    write_private_file(&admin_token_file, &admin)?;

    let (shutdown, guard) = asyncband::shutdown::new();
    let watch = guard.watch();
    let server_task = tokio::spawn(serve_listeners(server, pg_server, watch));
    let reload_task = crate::serve::spawn_reloader_task(
        control.clone(),
        #[cfg(unix)]
        hup,
        crate::serve::ReloadWatchSpec {
            enabled: watch_enabled,
            extra_paths: Vec::new(),
        },
        guard.watch(),
    );

    let record = FlockRecord {
        generation: generation.to_owned(),
        name,
        endpoint,
        pg_addr,
        coordinator_id: control.jobs.coordinator_id().to_owned(),
        pid: std::process::id(),
        profile,
        threads: limits.threads,
        memory_bytes: limits.memory_bytes,
        workers: worker_count,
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

    crate::execution_log::startup(
        "flock",
        None,
        limits.threads,
        || crate::execution_log::StartupMemory {
            limit: limits.memory_bytes,
            stage: None,
            shuffle: None,
            worker_pool: None,
        },
        Some(&state_dir.join("scratch")),
        crate::execution_log::StartupNetwork {
            listen_addr: Some(&record.endpoint),
            coordinator_url: None,
            rpc_addr: None,
        },
    );

    let stop_file = state_dir.join("stop");
    let idle_exit = async {
        if idle_secs > 0 {
            crate::serve::wait_for_coordinator_idle(
                Some(std::time::Duration::from_secs(idle_secs)),
                control.clone(),
            )
            .await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    let reason = tokio::select! {
        _ = crate::platform::wait_for_shutdown_signal() => "signal",
        _ = idle_exit => "idle",
        _ = wait_for_stop_file(&stop_file, &local_workers, worker_count) => "flock_down",
    };
    goose_io::execution_log::event("shutdown", || serde_json::json!({"reason": reason}));
    crate::serve::drain_coordinator(&control, DRAIN_TIMEOUT).await;

    shutdown.request_shutdown();
    let _ = reload_task.await;
    server_task
        .await
        .map_err(|e| CliError::internal(format!("Local Flock server failed: {e}")))?
        .map_err(CliError::from_control)?;
    Ok(())
}
