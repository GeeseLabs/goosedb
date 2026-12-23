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
use std::time::Duration;

use goose_control::http_post_json;
use goose_exec::ExecutionConfig;
use goose_exec::WorkerNode;
use serde_json::json;

use crate::cli::WorkerArgs;
use crate::cli::WorkerTransportArg;
use crate::config;
use crate::config::ServerConfigFile;
use crate::error::CliError;
use crate::platform::close_cache;
use crate::platform::derive_memory_envelope;
use crate::platform::open_cache;
use crate::platform::resolve_cache_settings;
use crate::platform::resolve_drain_timeout;
use crate::platform::resolve_idle_exit;
use crate::platform::resolve_scratch_dir;
use crate::platform::resolve_size;
use crate::platform::resolve_threads;
use crate::platform::wait_for_shutdown_signal;

pub struct ResolvedWorkerConfig {
    scratch_dir: Option<PathBuf>,
    cache: goose_io::caching::CacheSettings,
    pub threads: usize,
    pub memory_limit_bytes: Option<usize>,
    pub shuffle_inbox_limit_bytes: Option<usize>,
    pub(crate) shuffle_force_spill: bool,
    pub idle_exit: Option<Duration>,
    drain_timeout: Duration,
}

fn sanitize_worker_host(raw: &str) -> Option<String> {
    let mut out = String::with_capacity(raw.len());
    let mut prev_sep = false;
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
            if ch == '-' && prev_sep {
                continue;
            }
            out.push(ch);
            prev_sep = ch == '-';
        } else if !prev_sep && !out.is_empty() {
            out.push('-');
            prev_sep = true;
        }
    }
    let trimmed = out.trim_matches(['-', '.']);
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

pub fn resolve_worker_id(explicit_id: Option<&str>) -> String {
    resolve_worker_id_with(explicit_id, os_hostname().as_deref())
}

pub fn resolve_worker_id_with(explicit_id: Option<&str>, os_host: Option<&str>) -> String {
    if let Some(id) = explicit_id.map(str::trim).filter(|s| !s.is_empty()) {
        return id.to_owned();
    }
    let host = config::non_empty_env("HOSTNAME")
        .as_deref()
        .and_then(sanitize_worker_host)
        .or_else(|| os_host.and_then(sanitize_worker_host))
        .unwrap_or_else(|| "worker".to_owned());
    let suffix = goose_ir::GlobalContext::current()
        .entropy_u64(goose_ir::runtime::EntropyDomain::Ids) as u32;
    format!("{host}-{}-{suffix:08x}", std::process::id())
}

#[cfg(unix)]
fn os_hostname() -> Option<String> {
    let mut buf = [0u8; 256];
    // SAFETY: `buf` is a writable stack buffer of length `buf.len()`, and we explicitly
    // bound the slice at the first NUL byte or `buf.len()`.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast::<libc::c_char>(), buf.len()) };
    if rc == 0 {
        let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        if let Ok(raw) = std::str::from_utf8(&buf[..end]) {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    #[cfg(target_os = "linux")]
    if let Ok(raw) = std::fs::read_to_string("/proc/sys/kernel/hostname") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_owned());
        }
    }
    None
}

#[cfg(not(unix))]
fn os_hostname() -> Option<String> {
    config::non_empty_env("COMPUTERNAME").map(|s| s.trim().to_owned())
}

pub fn resolve_worker_config(
    args: &WorkerArgs,
    file: &ServerConfigFile,
) -> exn::Result<ResolvedWorkerConfig, CliError> {
    let scratch_dir = resolve_scratch_dir(
        args.scratch_dir.as_deref(),
        file.server.scratch_dir.as_deref(),
    );
    let cache = resolve_cache_settings(&args.cache, &file.cache, scratch_dir.as_deref())?;
    let threads = resolve_threads(args.threads, file.execution.threads)?;
    // Keep per-stage memory_limit_bytes explicit-only so worker_capacity() stays at full
    // transport concurrency by default while WorkerNode's shared root pool enforces 80% of
    // usable host/cgroup capacity via worker_memory_budget().
    let memory_limit_bytes = resolve_size(
        args.memory_limit,
        "GOOSE_MEMORY_LIMIT",
        file.execution.memory_limit,
    )?
    .map(crate::config::ByteSize::as_usize)
    .transpose()?;
    // Bound worker shuffle retention by both the host/container memory envelope (15% of
    // physical or cgroup capacity) and the per-worker `--memory-limit` so neither a single
    // node nor multiple workers sharing one larger host can oversubscribe memory.
    let host_inbox_limit = goose_ir::GlobalContext::current()
        .memory_capacity_bytes()
        .map(|b| derive_memory_envelope(b).1);
    let shuffle_inbox_limit_bytes = match (host_inbox_limit, memory_limit_bytes) {
        (Some(host), Some(limit)) => Some(host.min(limit)),
        (Some(host), None) => Some(host),
        (None, Some(limit)) => Some(limit),
        (None, None) => None,
    };
    let shuffle_force_spill = config::non_empty_env("GOOSE_SHUFFLE_FORCE_SPILL").is_some_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    });
    let idle_exit = resolve_idle_exit(args.idle_exit, file.server.idle_exit)?;
    let drain_timeout = resolve_drain_timeout(args.drain_timeout_secs, file.server.drain_timeout)?;

    Ok(ResolvedWorkerConfig {
        scratch_dir,
        cache,
        threads,
        memory_limit_bytes,
        shuffle_inbox_limit_bytes,
        shuffle_force_spill,
        idle_exit,
        drain_timeout,
    })
}

pub(crate) async fn run(args: WorkerArgs) -> exn::Result<(), CliError> {
    crate::platform::ignore_hangup();
    let server_file = config::layers::Settings::load(&args.files, true)?.file;
    let resolved = resolve_worker_config(&args, &server_file)?;

    if let Some(scratch) = &resolved.scratch_dir {
        goose_io::DiskSpillRuntime::reclaim_orphans(&scratch.join("spill"))
            .map_err(|e| CliError::invalid_arg(format!("Cannot recover scratch directory: {e}")))?;
    }

    let explicit_url = args
        .join
        .clone()
        .or_else(|| config::non_empty_env("GOOSE_COORDINATOR_URL"));

    let mut exec_cfg = ExecutionConfig::default()
        .with_num_drivers(resolved.threads)
        .with_memory_limit_bytes(resolved.memory_limit_bytes);
    if let Some(limit_bytes) = resolved.shuffle_inbox_limit_bytes {
        exec_cfg.worker_inbox_limit_bytes = limit_bytes;
    }
    exec_cfg.shuffle_force_spill = resolved.shuffle_force_spill;

    let wid = resolve_worker_id(args.id.as_deref());

    let scope = goose_io::caching::worker_cache_scope(&wid);
    open_cache(&resolved.cache, &scope).await?;

    let cluster_tokens =
        config::cluster_credentials(args.cluster_token_file.as_deref(), &server_file.auth)?;
    let coord_token = cluster_tokens.first().cloned();
    let rpc_auth = cluster_tokens.split_first().map(|(primary, additional)| {
        goose_exec::distributed::transport::RpcAuthToken::new(primary.as_str())
            .with_additional(additional.iter().map(String::as_str))
    });
    let endpoint = explicit_url
        .ok_or_else(|| CliError::invalid_arg("Missing required --join <coordinator_http_url>"))?;
    let seed_urls = goose_control::parse_coordinator_urls(&endpoint);
    let mut coord_url = seed_urls.first().cloned().unwrap_or(endpoint);

    let transport = match args.transport {
        Some(mode) => mode,
        None => match config::non_empty_env("GOOSE_WORKER_TRANSPORT")
            .map(|v| v.trim().to_ascii_lowercase())
            .as_deref()
        {
            None => server_file
                .server
                .worker_transport
                .unwrap_or(WorkerTransportArg::Direct),
            Some("direct") => WorkerTransportArg::Direct,
            Some("tunnel") => WorkerTransportArg::Tunnel,
            Some(other) => {
                exn::bail!(CliError::invalid_arg(format!(
                    "Invalid GOOSE_WORKER_TRANSPORT '{other}' (expected direct or tunnel)"
                )));
            }
        },
    };
    if transport == WorkerTransportArg::Tunnel {
        if args.direct_bind.is_some() || args.advertise.is_some() {
            exn::bail!(CliError::invalid_arg(
                "--transport tunnel does not bind a direct TCP listener; omit --direct-bind and --advertise"
            ));
        }
        return run_tunnel_worker(TunnelWorkerRun {
            wid,
            exec_cfg,
            resolved,
            seed_urls,
            coord_url,
            coord_token,
            rpc_auth,
        })
        .await;
    }
    let external = coord_token.is_some() || config::insecure_no_auth(false)?;
    let bind =
        args.direct_bind
            .as_deref()
            .unwrap_or(if external { "0.0.0.0:0" } else { "127.0.0.1:0" });
    let external = coord_token.is_some() || config::insecure_no_auth(false)?;
    let bind = tokio::net::lookup_host(bind)
        .await
        .map_err(|_| CliError::invalid_arg("Invalid worker bind address"))?
        .next()
        .ok_or_else(|| CliError::invalid_arg("Missing worker bind address"))?;
    if !external && !bind.ip().to_canonical().is_loopback() {
        return Err(CliError::auth_required("Non-loopback worker RPC requires a cluster credential or explicit GOOSE_INSECURE_NO_AUTH=true").into());
    }
    let worker_spill = resolved.scratch_dir.as_ref().map(|d| d.join("spill"));
    let observer = if goose_io::execution_log::enabled() {
        Some(crate::execution_log::observe(wid.clone()))
    } else {
        None
    };
    let mut worker = WorkerNode::start_with_optional_observer(
        &bind.to_string(),
        exec_cfg,
        goose_io::io_storage_provider_with_spill_dir(worker_spill),
        rpc_auth,
        observer,
    )
    .map_err(CliError::from_distributed)?;
    crate::execution_log::startup(
        "worker",
        Some(&wid),
        worker.cpu_cores(),
        || {
            let (pool, shuffle, stage) = worker.memory_limits();
            let finite = |n| (n != usize::MAX).then_some(n);
            crate::execution_log::StartupMemory {
                limit: resolved.memory_limit_bytes,
                stage: finite(stage),
                shuffle: finite(shuffle),
                worker_pool: finite(pool),
            }
        },
        resolved.scratch_dir.as_deref(),
    );
    refresh_coord_http_url(&seed_urls, coord_token.as_deref(), &mut coord_url).await;
    let bound = worker
        .addr()
        .parse::<std::net::SocketAddr>()
        .map_err(|e| CliError::internal(format!("Invalid bound worker address: {e}")))?;
    let rpc_addr = if let Some(addr) = args.advertise {
        addr
    } else if let Some(host) = config::non_empty_env("GOOSE_ADVERTISE_HOST") {
        goose_control::format_host_port(&host, bound.port())
    } else if bound.ip().is_unspecified() {
        let host = match config::non_empty_env("POD_IP") {
            Some(host) => host,
            None => route_host(&coord_url, bound)
                .await
                .unwrap_or_else(|| if bound.is_ipv6() { "::1" } else { "127.0.0.1" }.into()),
        };
        goose_control::format_host_port(&host, bound.port())
    } else {
        bound.to_string()
    };
    let cpu_cores = worker.cpu_cores();
    let worker_pool_budget = {
        let (pool, _, _) = worker.memory_limits();
        (pool != usize::MAX).then_some(pool as u64)
    };
    let reg_payload = json!({
        "instance_id": worker.instance_id(),
        "worker_id": wid,
        "rpc_addr": rpc_addr,
        "cpu_cores": cpu_cores,
        "memory_budget_bytes": worker_pool_budget,
        "protocol_version": goose_control::WORKER_PROTOCOL_VERSION,
        "engine_version": goose_control::ENGINE_VERSION
    });
    let reg_url = format!(
        "{}/api/v1/internal/worker/register",
        coord_url.trim_end_matches('/')
    );
    let mut generation =
        register_worker_session(&reg_url, &reg_payload, coord_token.as_deref()).await?;

    crate::output::stdout_line(format_args!(
        "Goose worker '{wid}' started (rpc={rpc_addr}, cores={}, memory={}), joined {coord_url}",
        cpu_cores,
        crate::output::memory_limit(resolved.memory_limit_bytes)
    ))?;

    let mut interval = tokio::time::interval(Duration::from_secs(3));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_active = tokio::time::Instant::now();
    tokio::select! {
        _ = wait_for_shutdown_signal() => {}
        _ = async {
            loop {
                interval.tick().await;
                let active = worker.active_tasks();
                if active > 0 {
                    last_active = tokio::time::Instant::now();
                } else if let Some(ttl) = resolved.idle_exit
                    && last_active.elapsed() >= ttl {
                        eprintln!("Worker '{wid}' idle for {}s; exiting cleanly.", ttl.as_secs());
                        break;
                    }
                let heartbeat = json!({
                    "worker_id": wid,
                    "generation": generation.to_string(),
                    "active_tasks": active,
                    "cache": goose_io::caching::process_stats(),
                    "cpu_cores": cpu_cores,
                    "memory_budget_bytes": worker_pool_budget
                });
                let hb_url = format!("{}/api/v1/internal/worker/heartbeat", coord_url.trim_end_matches('/'));
                let needs_reattach = match worker_post(&hb_url, &heartbeat, coord_token.as_deref()).await {
                    Ok(response) if response.status == 200 => false,
                    Ok(response) if matches!(response.status, 404 | 409 | 503) => {
                        goose_io::execution_log::event("heartbeat_failed", || json!({
                            "worker_id":wid,"http_status":response.status,"recovery":"register_again"
                        }));
                        true
                    },
                    Ok(response) => {
                        goose_io::execution_log::event("heartbeat_failed", || json!({
                            "worker_id":wid,"http_status":response.status,"recovery":"next_heartbeat"
                        }));
                        false
                    }
                    Err(error) => {
                        goose_io::execution_log::warning("heartbeat_failed", || json!({
                            "worker_id":wid,"reason":"transport","errno":goose_io::execution_log::os_errno(&error.message),"file_category":"socket","recovery":"rediscover_leader"
                        }));
                        true
                    }
                };
                if needs_reattach {
                    refresh_coord_http_url(&seed_urls, coord_token.as_deref(), &mut coord_url)
                        .await;
                    let new_reg_url =
                        format!("{}/api/v1/internal/worker/register", coord_url.trim_end_matches('/'));
                    match register_worker_session(&new_reg_url, &reg_payload, coord_token.as_deref()).await {
                        Ok(new_generation) => {
                            generation = new_generation;
                            goose_io::execution_log::event("worker_reattached", || json!({"worker_id":wid,"generation":generation}));
                        }
                        Err(_) => continue,
                    }
                }
            }
        } => {}
    }

    drain_worker(
        &worker,
        &wid,
        generation,
        &coord_url,
        coord_token.as_deref(),
        resolved.drain_timeout,
    )
    .await;
    tokio::task::spawn_blocking(move || worker.stop())
        .await
        .map_err(|e| CliError::internal(format!("Worker shutdown failed: {e}")))?;
    close_cache().await?;
    eprintln!("Worker '{wid}' stopped.");
    Ok(())
}

struct TunnelWorkerRun {
    wid: String,
    exec_cfg: ExecutionConfig,
    resolved: ResolvedWorkerConfig,
    seed_urls: Vec<String>,
    coord_url: String,
    coord_token: Option<String>,
    rpc_auth: Option<goose_exec::distributed::transport::RpcAuthToken>,
}

async fn run_tunnel_worker(run: TunnelWorkerRun) -> exn::Result<(), CliError> {
    let TunnelWorkerRun {
        wid,
        exec_cfg,
        resolved,
        seed_urls,
        mut coord_url,
        coord_token,
        rpc_auth,
    } = run;
    let worker_spill = resolved.scratch_dir.as_ref().map(|d| d.join("spill"));
    let observer = if goose_io::execution_log::enabled() {
        Some(crate::execution_log::observe(wid.clone()))
    } else {
        None
    };
    let mut worker = WorkerNode::start_tunnel_only(
        exec_cfg,
        goose_io::io_storage_provider_with_spill_dir(worker_spill),
        rpc_auth,
        observer,
    )
    .map_err(CliError::from_distributed)?;
    crate::execution_log::startup(
        "worker",
        Some(&wid),
        worker.cpu_cores(),
        || {
            let (pool, shuffle, stage) = worker.memory_limits();
            let finite = |n| (n != usize::MAX).then_some(n);
            crate::execution_log::StartupMemory {
                limit: resolved.memory_limit_bytes,
                stage: finite(stage),
                shuffle: finite(shuffle),
                worker_pool: finite(pool),
            }
        },
        resolved.scratch_dir.as_deref(),
    );
    // Tunnel workers connect through the configured --join URL(s) directly so an L7 proxy or
    // serverless edge endpoint is never overwritten with a coordinator's container-private IP.
    let mut channel = connect_tunnel_seeds(
        &worker,
        &wid,
        &seed_urls,
        &mut coord_url,
        coord_token.as_deref(),
    )
    .await?;
    let cpu_cores = worker.cpu_cores();
    crate::output::stdout_line(format_args!(
        "Goose worker '{wid}' started (transport=tunnel, rpc={}, cores={}, memory={}), joined {coord_url}",
        channel.rpc_addr(),
        cpu_cores,
        crate::output::memory_limit(resolved.memory_limit_bytes)
    ))?;

    let mut interval = tokio::time::interval(Duration::from_secs(3));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_active = tokio::time::Instant::now();
    tokio::select! {
        _ = wait_for_shutdown_signal() => {}
        _ = async {
            loop {
                interval.tick().await;
                let active = worker.active_tasks();
                if active > 0 {
                    last_active = tokio::time::Instant::now();
                } else if let Some(ttl) = resolved.idle_exit
                    && last_active.elapsed() >= ttl
                {
                    eprintln!("Worker '{wid}' idle for {}s; exiting cleanly.", ttl.as_secs());
                    break;
                }
                let hb_ok = !channel.is_closed()
                    && channel
                        .send_heartbeat(active, cpu_cores, goose_io::caching::process_stats())
                        .is_ok();
                if !hb_ok {
                    match connect_tunnel_seeds(
                        &worker,
                        &wid,
                        &seed_urls,
                        &mut coord_url,
                        coord_token.as_deref(),
                    )
                    .await
                    {
                        Ok(new_channel) => {
                            let new_generation = new_channel.generation();
                            let old = std::mem::replace(&mut channel, new_channel);
                            old.close().await;
                            goose_io::execution_log::event("worker_reattached", || {
                                json!({"worker_id": wid, "generation": new_generation, "transport": "tunnel"})
                            });
                        }
                        Err(_) => continue,
                    }
                }
            }
        } => {}
    }

    let _ = channel.send_drain();
    drain_worker(
        &worker,
        &wid,
        channel.generation(),
        &coord_url,
        coord_token.as_deref(),
        resolved.drain_timeout,
    )
    .await;
    channel.close().await;
    tokio::task::spawn_blocking(move || worker.stop())
        .await
        .map_err(|e| CliError::internal(format!("Worker shutdown failed: {e}")))?;
    close_cache().await?;
    eprintln!("Worker '{wid}' stopped.");
    Ok(())
}

pub async fn connect_tunnel_seeds(
    worker: &WorkerNode,
    wid: &str,
    seed_urls: &[String],
    coord_url: &mut String,
    token: Option<&str>,
) -> exn::Result<goose_control::worker_channel::WorkerChannelClient, CliError> {
    let mut last_err = None;
    let candidates: Vec<&str> = if seed_urls.is_empty() {
        vec![coord_url.as_str()]
    } else {
        seed_urls.iter().map(String::as_str).collect()
    };
    for candidate in candidates {
        let cfg = goose_control::worker_channel::WorkerChannelConfig {
            coordinator_url: candidate.to_owned(),
            worker_id: wid.to_owned(),
            direct_tcp_addr: None,
            http_addr: None,
            auth_token: token.map(str::to_owned),
        };
        match goose_control::worker_channel::WorkerChannelClient::connect(worker, &cfg).await {
            Ok(channel) => {
                *coord_url = candidate.to_owned();
                return Ok(channel);
            }
            Err(err) => {
                last_err = Some(err);
            }
        }
    }
    match last_err {
        Some(err) => Err(CliError::from_control(err)),
        None => Err(CliError::invalid_arg("No coordinator join URL configured").into()),
    }
}

// UDP connect selects a local route without sending a packet or contacting the coordinator.
async fn route_host(url: &str, bind: std::net::SocketAddr) -> Option<String> {
    let url = reqwest::Url::parse(url).ok()?;
    let host = url.host_str()?.trim_matches(['[', ']']);
    let port = url.port_or_known_default()?;
    for remote in tokio::net::lookup_host((host, port)).await.ok()? {
        if remote.is_ipv4() == bind.is_ipv4() {
            let socket = std::net::UdpSocket::bind((bind.ip(), 0)).ok()?;
            if socket.connect(remote).is_ok() {
                let ip = socket.local_addr().ok()?.ip();
                if !ip.is_unspecified() {
                    return Some(ip.to_string());
                }
            }
        }
    }
    None
}

async fn refresh_coord_http_url(seed_urls: &[String], token: Option<&str>, coord_url: &mut String) {
    if let Ok(boot) = goose_control::discover_worker_bootstrap(seed_urls, token).await
        && let Some(coordinator_url) = boot.coordinator_http_url.filter(|u| !u.is_empty())
    {
        *coord_url = coordinator_url;
    }
}

async fn drain_worker(
    worker: &WorkerNode,
    id: &str,
    generation: u64,
    coordinator: &str,
    token: Option<&str>,
    timeout: Duration,
) {
    eprintln!("Draining worker '{id}'...");
    let base = coordinator.trim_end_matches('/');
    let url = format!("{base}/api/v1/internal/worker/{id}/drain");
    // The coordinator fences new leases before we close local admission.
    // Existing leases can still send OpenJob or another stage.
    let wait = async {
        let mut consecutive_errors = 0u32;
        loop {
            let body = json!({"generation": generation.to_string(), "active_tasks": worker.active_tasks()});
            let poll = worker_post(&url, &body, token);
            match tokio::time::timeout(Duration::from_secs(3), poll).await {
                Ok(Ok(response)) if response.status == 404 => {
                    // Worker was evicted or coordinator restarted; no leases remain.
                    break;
                }
                Ok(Ok(response)) if response.status == 200 => {
                    consecutive_errors = 0;
                    if let Ok(entry) = serde_json::from_slice::<serde_json::Value>(&response.body)
                        && entry["releasable"] == true
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                _ => {
                    consecutive_errors = consecutive_errors.saturating_add(1);
                    if consecutive_errors >= 2 && worker.active_tasks() == 0 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
        worker.begin_drain();
        while worker.active_tasks() != 0 {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    if tokio::time::timeout(timeout, wait).await.is_err() {
        eprintln!(
            "Worker '{id}' drain timed out with {} active stages",
            worker.active_tasks()
        );
    }
}

async fn worker_post(
    url: &str,
    body: &serde_json::Value,
    token: Option<&str>,
) -> exn::Result<goose_control::HttpResponse, CliError> {
    if let Some(token) = token {
        let body = serde_json::to_vec(body).map_err(|e| CliError::internal(e.to_string()))?;
        return goose_control::http_request(
            "POST",
            url,
            Some(&body),
            &[
                ("Authorization", &format!("Bearer {token}")),
                ("Content-Type", "application/json"),
            ],
        )
        .await
        .map_err(CliError::from_control);
    }
    http_post_json(url, body)
        .await
        .map_err(CliError::from_control)
}

async fn register_worker_session(
    url: &str,
    payload: &serde_json::Value,
    token: Option<&str>,
) -> exn::Result<u64, CliError> {
    let response = worker_post(url, payload, token).await.inspect_err(|e| {
        goose_io::execution_log::warning("registration_failed", || json!({
            "worker_id":payload["worker_id"],"reason":e.code.as_str(),"errno":goose_io::execution_log::os_errno(&e.message),"file_category":"socket"
        }));
    })?;
    if response.status != 200 {
        goose_io::execution_log::warning("registration_failed", || {
            json!({
                "worker_id":payload["worker_id"],"http_status":response.status,
                "errno":goose_io::execution_log::os_errno(&String::from_utf8_lossy(&response.body))
            })
        });
    }
    if matches!(response.status, 401 | 403) {
        return Err(CliError::from_http_status(response.status, format!(
            "Worker registration returned HTTP {}. Check --cluster-token-file against the coordinator's cluster credential.", response.status)).into());
    }
    if response.status != 200 {
        // The coordinator probes the worker before it accepts the registration.
        let hint = if response.status == 503 {
            concat!(
                "\nCheck that the coordinator can reach this worker's RPC address and runs the same GooseDB build (this worker: ",
                env!("CARGO_PKG_VERSION"),
                ")."
            )
        } else {
            ""
        };
        return Err(CliError::from_http_status(
            response.status,
            format!(
                "Worker registration returned HTTP {}: {}{hint}",
                response.status,
                String::from_utf8_lossy(&response.body)
            ),
        )
        .into());
    }
    let registered: serde_json::Value = serde_json::from_slice(&response.body)
        .map_err(|e| CliError::transport(format!("Invalid worker registration response: {e}")))?;
    registered["generation"]
        .as_str()
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| CliError::transport("Worker registration response lacks generation").into())
}
