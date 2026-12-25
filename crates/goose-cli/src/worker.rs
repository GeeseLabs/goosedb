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

use goose_control::http_post_json;
use goose_exec::ExecutionConfig;
use goose_exec::WorkerNode;
use reqwest::Method;
use serde_json::json;

use crate::cli::ConfigFiles;
use crate::cli::ConnectionArgs;
use crate::cli::SqlOptions;
use crate::cli::WorkerArgs;
use crate::cli::WorkerCommand;
use crate::cli::WorkerDrainArgs;
use crate::cli::WorkerListArgs;
use crate::cli::WorkerOutputFormat;
use crate::cli::WorkerRemoteArgs;
use crate::cli::WorkerTransportArg;
use crate::cli::WorkerUndrainArgs;
use crate::client::Remote;
use crate::config;
use crate::config::ServerConfigFile;
use crate::config::client::ClientSettings;
use crate::error::CliError;
use crate::platform::ShutdownSignal;
use crate::platform::close_cache;
use crate::platform::derive_memory_envelope;
use crate::platform::open_cache;
use crate::platform::resolve_drain_timeout;
use crate::platform::resolve_idle_exit;
use crate::platform::resolve_node_cache_settings;
use crate::platform::resolve_scratch_dir;
use crate::platform::resolve_size;
use crate::platform::resolve_threads;

pub struct ResolvedWorkerConfig {
    scratch_dir: Option<PathBuf>,
    pub remote_spill_uri: Option<String>,
    cache: goose_io::caching::CacheSettings,
    pub threads: usize,
    pub memory_limit_bytes: Option<usize>,
    pub shuffle_inbox_limit_bytes: Option<usize>,
    pub(crate) shuffle_force_spill: bool,
    pub idle_exit: Option<Duration>,
    drain_timeout: Duration,
    pub allow_local_paths: bool,
    pub grants: Vec<goose_io::policy::LocationGrant>,
}

pub fn worker_location_policy(resolved: &ResolvedWorkerConfig) -> goose_io::LocationPolicy {
    let mut policy = if resolved.allow_local_paths {
        goose_io::LocationPolicy::default()
            .with_http(goose_io::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback)
    } else {
        goose_io::LocationPolicy::confined(Vec::new())
    };
    if let Some(scratch) = resolved.scratch_dir.as_ref() {
        policy = policy.with_denied_local_roots(vec![scratch.clone()]);
    }
    if let Some(remote_spill) = resolved.remote_spill_uri.as_deref() {
        policy = policy.with_denied_remote_prefixes(vec![remote_spill.to_owned()]);
    }
    if !resolved.grants.is_empty() {
        policy = policy.with_grants(resolved.grants.clone());
    }
    policy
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
    let cache = resolve_node_cache_settings(&args.cache, &file.cache, scratch_dir.as_deref())?;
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
    let drain_timeout = resolve_drain_timeout(args.drain_timeout, file.server.drain_timeout)?;
    let allow_local_paths = config::resolve_allow_local_paths(
        args.allow_local_paths,
        file.server.allow_local_paths.unwrap_or(false),
    )?;
    let grants = config::resolve_grants(&args.grants, &file.server.grants)?;

    Ok(ResolvedWorkerConfig {
        scratch_dir,
        remote_spill_uri,
        cache,
        threads,
        memory_limit_bytes,
        shuffle_inbox_limit_bytes,
        shuffle_force_spill,
        idle_exit,
        drain_timeout,
        allow_local_paths,
        grants,
    })
}

pub(crate) async fn run(mut args: WorkerArgs) -> exn::Result<(), CliError> {
    if let Some(command) = args.command.take() {
        return match command {
            WorkerCommand::List(list_args) => run_worker_list(&args.files, list_args).await,
            WorkerCommand::Drain(drain_args) => run_worker_drain(&args.files, drain_args).await,
            WorkerCommand::Undrain(undrain_args) => {
                run_worker_undrain(&args.files, undrain_args).await
            }
        };
    }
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
    let worker_policy = worker_location_policy(&resolved);
    let mut worker = WorkerNode::start_with_optional_observer(
        &bind.to_string(),
        exec_cfg,
        goose_io::io_storage_provider_with_policy(
            worker_spill,
            resolved.remote_spill_uri.clone(),
            worker_policy,
        ),
        rpc_auth,
        observer,
    )
    .map_err(CliError::from_distributed)?;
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
    let (pool_limit, _, _) = worker.memory_limits();
    let worker_pool_budget = (pool_limit != usize::MAX).then_some(pool_limit as u64);
    let banner_memory = resolved
        .memory_limit_bytes
        .or_else(|| (pool_limit != usize::MAX).then_some(pool_limit));
    let safe_coord_url = redact_url_for_log(&coord_url);
    crate::execution_log::startup(
        "worker",
        Some(&wid),
        cpu_cores,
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
        crate::execution_log::StartupNetwork {
            listen_addr: None,
            coordinator_url: Some(&safe_coord_url),
            rpc_addr: Some(&rpc_addr),
        },
    );
    let reg_payload = json!({
        "instance_id": worker.instance_id(),
        "worker_id": wid,
        "rpc_addr": rpc_addr,
        "cpu_cores": cpu_cores,
        "memory_budget_bytes": worker_pool_budget,
        "protocol_version": goose_control::WORKER_PROTOCOL_VERSION,
        "engine_version": goose_control::ENGINE_VERSION,
        "git_sha": goose_control::GIT_SHA
    });
    let reg_url = format!(
        "{}/api/v1/internal/worker/register",
        coord_url.trim_end_matches('/')
    );
    let mut generation =
        register_worker_session(&reg_url, &reg_payload, coord_token.as_deref()).await?;

    log::info!(
        "Goose worker started: worker_id={} transport=direct engine_version={} git_sha={} protocol_version={} coordinator_url={} rpc_addr={} threads={} memory_limit_bytes={:?} pool_memory_budget_bytes={:?}",
        wid,
        goose_control::ENGINE_VERSION,
        goose_control::GIT_SHA,
        goose_control::WORKER_PROTOCOL_VERSION,
        safe_coord_url,
        rpc_addr,
        cpu_cores,
        resolved.memory_limit_bytes,
        worker_pool_budget,
    );
    // Install SIGTERM handler before printing the readiness banner so callers that
    // signal immediately after observing stdout trigger graceful drain instead of
    // hitting the default termination action.
    let shutdown_signal = ShutdownSignal::install();
    crate::output::stdout_line(format_args!(
        "Goose worker '{wid}' started (version={}, rpc={rpc_addr}, cores={}, memory={}), joined {coord_url}",
        goose_control::BUILD_VERSION,
        cpu_cores,
        crate::output::memory_limit(banner_memory)
    ))?;

    let mut interval = tokio::time::interval(Duration::from_secs(3));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_active = tokio::time::Instant::now();
    let mut last_observed_state: Option<String> = None;
    let mut spill_reconcile_ticks: u64 = 0;
    tokio::select! {
        _ = shutdown_signal.wait() => {
            log::info!(
                "Worker '{wid}' received shutdown signal; starting graceful drain (active_tasks={}, timeout={}s)",
                worker.active_tasks(),
                resolved.drain_timeout.as_secs()
            );
            goose_io::execution_log::event("worker_shutdown_signal", || json!({
                "worker_id": wid,
                "active_tasks": worker.active_tasks(),
                "drain_timeout_secs": resolved.drain_timeout.as_secs(),
            }));
        }
        _ = async {
            let bg_reconcile_inflight = Arc::new(std::sync::atomic::AtomicBool::new(false));
            loop {
                interval.tick().await;
                spill_reconcile_ticks = spill_reconcile_ticks.wrapping_add(1);
                let spill_due = spill_reconcile_ticks.is_multiple_of(10);
                let shuffle_due =
                    goose_io::IoGlobalContext::current().pending_segment_aborts() > 0
                        || goose_exec::ExecGlobalContext::current().pending_shuffle_cleanups() > 0;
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
                    let wid_bg = wid.clone();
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
                                    "Worker '{wid_bg}' spill governor reconciled {reconciled} deferred spill file(s)"
                                );
                            }
                        }
                        let _ = goose_io::IoGlobalContext::current().reconcile_aborted_uploads_due();
                        let _ = goose_exec::ExecGlobalContext::current()
                            .reconcile_shuffle_cleanup_due();
                    });
                }
                let active = worker.active_tasks();
                if active > 0 {
                    last_active = tokio::time::Instant::now();
                } else if let Some(ttl) = resolved.idle_exit
                    && last_active.elapsed() >= ttl {
                        log::info!("Worker '{wid}' idle for {}s; draining and exiting cleanly.", ttl.as_secs());
                        eprintln!("Worker '{wid}' idle for {}s; exiting cleanly.", ttl.as_secs());
                        break;
                    }
                let reservoir = goose_exec::ExecGlobalContext::current().shuffle_reservoir_snapshot();
                let heartbeat = json!({
                    "worker_id": wid,
                    "generation": generation.to_string(),
                    "active_tasks": active,
                    "cache": goose_io::caching::process_stats(),
                    "cpu_cores": cpu_cores,
                    "memory_budget_bytes": worker_pool_budget,
                    "shuffle_reservoir": {
                        "mem_bytes": reservoir.mem_bytes,
                        "inflight_local_slots": reservoir.inflight_local_slots,
                        "inflight_s3_slots": reservoir.inflight_s3_slots,
                        "local_spill_bytes_total": reservoir.local_spill_bytes_total,
                        "s3_overflow_bytes_total": reservoir.s3_overflow_bytes_total,
                        "s3_overflow_blocks_total": reservoir.s3_overflow_blocks_total,
                        "gate_opens_total": reservoir.gate_opens_total,
                        "backpressure_waits_total": reservoir.backpressure_waits_total,
                        "pending_cleanup_jobs": reservoir.pending_cleanup_jobs,
                        "reconciled_cleanups_total": reservoir.reconciled_cleanups_total,
                        "coalesce_retries_total": reservoir.coalesce_retries_total,
                    }
                });
                let hb_url = format!("{}/api/v1/internal/worker/heartbeat", coord_url.trim_end_matches('/'));
                let needs_reattach = match worker_post(&hb_url, &heartbeat, coord_token.as_deref()).await {
                    Ok(response) if response.status == 200 => {
                        if let Ok(entry) = serde_json::from_slice::<serde_json::Value>(&response.body)
                            && let Some(state) = entry["state"].as_str()
                        {
                            observe_worker_state(&wid, state, active, &mut last_observed_state);
                        }
                        false
                    }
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
                            last_observed_state = None;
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
    let shutdown_host = goose_ir::GlobalContext::current();
    tokio::task::spawn_blocking(move || {
        let _host = shutdown_host.enter();
        worker.stop();
        let _ = goose_io::IoGlobalContext::current()
            .spill_governor()
            .reconcile_cleanup();
        let _ = goose_io::IoGlobalContext::current().reconcile_aborted_uploads();
        let _ = goose_exec::ExecGlobalContext::current().reconcile_shuffle_cleanup();
    })
    .await
    .map_err(|e| CliError::internal(format!("Worker shutdown failed: {e}")))?;
    close_cache().await?;
    log::info!("Worker '{wid}' stopped cleanly.");
    goose_io::execution_log::event("worker_stopped", || json!({"worker_id": wid}));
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
    let worker_policy = worker_location_policy(&resolved);
    let mut worker = WorkerNode::start_tunnel_only(
        exec_cfg,
        goose_io::io_storage_provider_with_policy(
            worker_spill,
            resolved.remote_spill_uri.clone(),
            worker_policy,
        ),
        rpc_auth,
        observer,
    )
    .map_err(CliError::from_distributed)?;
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
    let safe_coord_url = redact_url_for_log(&coord_url);
    let tunnel_rpc = channel.rpc_addr().to_owned();
    let (pool_limit, _, _) = worker.memory_limits();
    let worker_pool_budget = (pool_limit != usize::MAX).then_some(pool_limit as u64);
    let banner_memory = resolved
        .memory_limit_bytes
        .or_else(|| (pool_limit != usize::MAX).then_some(pool_limit));
    crate::execution_log::startup(
        "worker",
        Some(&wid),
        cpu_cores,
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
        crate::execution_log::StartupNetwork {
            listen_addr: None,
            coordinator_url: Some(&safe_coord_url),
            rpc_addr: Some(&tunnel_rpc),
        },
    );
    log::info!(
        "Goose worker started: worker_id={} transport=tunnel engine_version={} git_sha={} protocol_version={} coordinator_url={} rpc_addr={} threads={} memory_limit_bytes={:?} pool_memory_budget_bytes={:?}",
        wid,
        goose_control::ENGINE_VERSION,
        goose_control::GIT_SHA,
        goose_control::WORKER_PROTOCOL_VERSION,
        safe_coord_url,
        tunnel_rpc,
        cpu_cores,
        resolved.memory_limit_bytes,
        worker_pool_budget,
    );
    let shutdown_signal = ShutdownSignal::install();
    crate::output::stdout_line(format_args!(
        "Goose worker '{wid}' started (version={}, transport=tunnel, rpc={}, cores={}, memory={}), joined {coord_url}",
        goose_control::BUILD_VERSION,
        channel.rpc_addr(),
        cpu_cores,
        crate::output::memory_limit(banner_memory)
    ))?;

    const TUNNEL_HEARTBEAT_ACK_TIMEOUT: Duration = Duration::from_secs(9);
    let mut interval = tokio::time::interval(Duration::from_secs(3));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_active = tokio::time::Instant::now();
    let mut spill_reconcile_ticks: u64 = 0;
    tokio::select! {
        _ = shutdown_signal.wait() => {
            log::info!(
                "Worker '{wid}' received shutdown signal; starting graceful drain (active_tasks={}, timeout={}s)",
                worker.active_tasks(),
                resolved.drain_timeout.as_secs()
            );
            goose_io::execution_log::event("worker_shutdown_signal", || json!({
                "worker_id": wid,
                "active_tasks": worker.active_tasks(),
                "drain_timeout_secs": resolved.drain_timeout.as_secs(),
                "transport": "tunnel",
            }));
        }
        _ = async {
            let bg_reconcile_inflight = Arc::new(std::sync::atomic::AtomicBool::new(false));
            loop {
                interval.tick().await;
                spill_reconcile_ticks = spill_reconcile_ticks.wrapping_add(1);
                let spill_due = spill_reconcile_ticks.is_multiple_of(10);
                let shuffle_due =
                    goose_io::IoGlobalContext::current().pending_segment_aborts() > 0
                        || goose_exec::ExecGlobalContext::current().pending_shuffle_cleanups() > 0;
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
                    let wid_bg = wid.clone();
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
                                    "Tunnel worker '{wid_bg}' spill governor reconciled {reconciled} deferred spill file(s)"
                                );
                            }
                        }
                        let _ = goose_io::IoGlobalContext::current().reconcile_aborted_uploads_due();
                        let _ = goose_exec::ExecGlobalContext::current()
                            .reconcile_shuffle_cleanup_due();
                    });
                }
                let active = worker.active_tasks();
                if active > 0 {
                    last_active = tokio::time::Instant::now();
                } else if let Some(ttl) = resolved.idle_exit
                    && last_active.elapsed() >= ttl
                {
                    log::info!("Worker '{wid}' idle for {}s; draining and exiting cleanly.", ttl.as_secs());
                    eprintln!("Worker '{wid}' idle for {}s; exiting cleanly.", ttl.as_secs());
                    break;
                }
                let hb_res = if channel.is_closed() {
                    Err(exn::Exn::new(goose_control::ControlError::transport(
                        "Worker control channel is closed",
                    )))
                } else {
                    channel
                        .heartbeat(
                            active,
                            cpu_cores,
                            goose_io::caching::process_stats(),
                            TUNNEL_HEARTBEAT_ACK_TIMEOUT,
                        )
                        .await
                };
                if let Err(err) = hb_res {
                    log::warn!(
                        "Tunnel worker '{wid}' heartbeat failed ({err}); reconnecting control channel"
                    );
                    goose_io::execution_log::warning("heartbeat_failed", || json!({
                        "worker_id": wid,
                        "transport": "tunnel",
                        "reason": err.code.as_str(),
                        "recovery": "reconnect_tunnel",
                    }));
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
                        Err(reconnect_err) => {
                            log::warn!(
                                "Tunnel worker '{wid}' reconnect attempt failed: {reconnect_err}"
                            );
                            continue;
                        }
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
    let shutdown_host = goose_ir::GlobalContext::current();
    tokio::task::spawn_blocking(move || {
        let _host = shutdown_host.enter();
        worker.stop();
        let _ = goose_io::IoGlobalContext::current()
            .spill_governor()
            .reconcile_cleanup();
        let _ = goose_io::IoGlobalContext::current().reconcile_aborted_uploads();
        let _ = goose_exec::ExecGlobalContext::current().reconcile_shuffle_cleanup();
    })
    .await
    .map_err(|e| CliError::internal(format!("Worker shutdown failed: {e}")))?;
    close_cache().await?;
    log::info!("Worker '{wid}' stopped cleanly.");
    goose_io::execution_log::event(
        "worker_stopped",
        || json!({"worker_id": wid, "transport": "tunnel"}),
    );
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

async fn worker_sleep(duration: Duration) {
    tokio::time::sleep(duration).await;
}

fn redact_url_for_log(raw: &str) -> String {
    let Ok(mut url) = reqwest::Url::parse(raw) else {
        return "<invalid-url>".to_owned();
    };
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_query(None);
    url.set_fragment(None);
    url.to_string()
}

fn observe_worker_state(
    wid: &str,
    state: &str,
    active_tasks: usize,
    last_state: &mut Option<String>,
) {
    if last_state.as_deref() == Some(state) {
        return;
    }
    let previous = last_state.replace(state.to_owned());
    match (previous.as_deref(), state) {
        (_, "Draining") => {
            log::info!(
                "Worker '{wid}' transitioned to Draining state on coordinator (active_tasks={active_tasks})"
            );
            goose_io::execution_log::event(
                "worker_state_changed",
                || json!({"worker_id": wid, "state": "Draining", "active_tasks": active_tasks}),
            );
        }
        (Some("Draining"), "Healthy") => {
            log::info!(
                "Worker '{wid}' restored to Healthy state (undrained) on coordinator (active_tasks={active_tasks})"
            );
            goose_io::execution_log::event(
                "worker_state_changed",
                || json!({"worker_id": wid, "state": "Healthy", "active_tasks": active_tasks}),
            );
        }
        _ => {}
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
    let initial_active = worker.active_tasks();
    log::info!(
        "Draining worker '{id}' (active_tasks={initial_active}, timeout={}s)...",
        timeout.as_secs()
    );
    goose_io::execution_log::event(
        "worker_drain_started",
        || json!({"worker_id": id, "active_tasks": initial_active, "timeout_secs": timeout.as_secs()}),
    );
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
                Ok(Ok(response)) if matches!(response.status, 401 | 403 | 404 | 409) => {
                    // Worker was evicted, superseded, coordinator restarted, or auth changed;
                    // stop polling the coordinator and drain any locally running stages.
                    break;
                }
                Ok(Ok(response)) if response.status == 200 => {
                    consecutive_errors = 0;
                    if let Ok(entry) = serde_json::from_slice::<serde_json::Value>(&response.body)
                        && entry["releasable"] == true
                    {
                        break;
                    }
                    worker_sleep(Duration::from_millis(200)).await;
                }
                _ => {
                    consecutive_errors = consecutive_errors.saturating_add(1);
                    if consecutive_errors >= 2 {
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
        worker.begin_drain();
        let remaining = worker.active_tasks();
        log::warn!("Worker '{id}' drain timed out with {remaining} active stages");
        goose_io::execution_log::warning(
            "worker_drain_timeout",
            || json!({"worker_id": id, "active_tasks": remaining}),
        );
        eprintln!("Worker '{id}' drain timed out with {remaining} active stages");
    } else {
        log::info!("Worker '{id}' drained cleanly (active_tasks=0)");
        goose_io::execution_log::event(
            "worker_drain_completed",
            || json!({"worker_id": id, "active_tasks": 0}),
        );
    }
}

fn validate_worker_id_arg(id: &str) -> exn::Result<&str, CliError> {
    let trimmed = id.trim();
    if trimmed.is_empty()
        || matches!(trimmed, "." | "..")
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        exn::bail!(CliError::invalid_arg(
            "Worker ID must contain only letters, digits, hyphens, underscores, or dots (and cannot be '.' or '..')"
        ));
    }
    Ok(trimmed)
}

fn resolve_worker_remote(
    files: &ConfigFiles,
    remote: &WorkerRemoteArgs,
) -> exn::Result<Remote, CliError> {
    let opts = SqlOptions {
        remote: ConnectionArgs {
            files: ConfigFiles {
                config: files.config.clone(),
                no_config: files.no_config,
            },
            connect: remote.connect.clone(),
            token: remote.token.clone(),
            token_file: remote.token_file.clone(),
        },
        ..Default::default()
    };
    let client = ClientSettings::resolve(&opts, false, false)?;
    let target = client.target()?.ok_or_else(|| {
        CliError::invalid_arg(
            "Worker management commands require a coordinator. Pass --connect <URL> or configure [client].connect.",
        )
    })?;
    Remote::from_target(&target)
}

fn format_memory_budget(bytes: Option<u64>) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    let Some(bytes) = bytes else {
        return "-".to_owned();
    };
    let b = bytes as f64;
    if b >= GIB {
        format!("{:.1} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.1} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.1} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

fn format_heartbeat_age(age_ms: Option<u64>) -> String {
    let Some(ms) = age_ms else {
        return "-".to_owned();
    };
    if ms < 1_000 {
        format!("{ms}ms")
    } else if ms < 60_000 {
        format!("{:.1}s", ms as f64 / 1_000.0)
    } else {
        let total_secs = ms / 1_000;
        let mins = total_secs / 60;
        let secs = total_secs % 60;
        format!("{mins}m {secs}s")
    }
}

fn format_worker_version(engine_version: Option<&str>, git_sha: Option<&str>) -> String {
    match (engine_version, git_sha) {
        (Some(v), Some(sha)) if !v.is_empty() && !sha.is_empty() => format!("{v} ({sha})"),
        (Some(v), _) if !v.is_empty() => v.to_owned(),
        (_, Some(sha)) if !sha.is_empty() => sha.to_owned(),
        _ => "-".to_owned(),
    }
}

async fn run_worker_list(files: &ConfigFiles, args: WorkerListArgs) -> exn::Result<(), CliError> {
    let remote = resolve_worker_remote(files, &args.remote)?;
    let cluster = remote.call(Method::GET, "/api/v1/cluster", None).await?;
    let now_ms = goose_ir::GlobalContext::current().now_unix_millis().max(0) as u64;
    let raw_workers = cluster["workers"].as_array().cloned().unwrap_or_default();

    let mut rows = Vec::with_capacity(raw_workers.len());
    for w in &raw_workers {
        let last_hb = w["last_heartbeat_ms"].as_u64();
        let age_ms = last_hb
            .filter(|&ts| ts > 0)
            .map(|ts| now_ms.saturating_sub(ts));
        let mut entry = w.clone();
        if let Some(obj) = entry.as_object_mut() {
            obj.insert("heartbeat_age_ms".into(), json!(age_ms));
        }
        rows.push((entry, age_ms));
    }

    if args.format == WorkerOutputFormat::Json {
        let workers_json: Vec<_> = rows.into_iter().map(|(entry, _)| entry).collect();
        let payload = json!({
            "coordinator_id": cluster["coordinator_id"],
            "engine_version": cluster["engine_version"],
            "git_sha": cluster["git_sha"],
            "protocol_version": cluster["protocol_version"],
            "workers": workers_json,
        });
        return crate::output::stdout_line(format_args!("{payload}"));
    }

    if rows.is_empty() {
        return crate::output::stdout_line(format_args!("No workers registered."));
    }

    let mut table_rows: Vec<[String; 6]> = Vec::with_capacity(rows.len());
    for (entry, age_ms) in &rows {
        let id = entry["worker_id"].as_str().unwrap_or("-").to_owned();
        let state = entry["state"].as_str().unwrap_or("-").to_owned();
        let active = entry["active_tasks"]
            .as_u64()
            .map(|n| n.to_string())
            .unwrap_or_else(|| "0".to_owned());
        let mem = format_memory_budget(entry["memory_budget_bytes"].as_u64());
        let version =
            format_worker_version(entry["engine_version"].as_str(), entry["git_sha"].as_str());
        let hb_age = format_heartbeat_age(*age_ms);
        table_rows.push([id, state, active, mem, version, hb_age]);
    }
    let headers = [
        "WORKER_ID",
        "STATE",
        "ACTIVE",
        "MEMORY",
        "VERSION",
        "HEARTBEAT_AGE",
    ];
    let mut widths = headers.map(str::len);
    for row in &table_rows {
        for (i, cell) in row.iter().enumerate() {
            widths[i] = widths[i].max(cell.len());
        }
    }
    crate::output::stdout_line(format_args!(
        "{:<w0$}  {:<w1$}  {:>w2$}  {:>w3$}  {:<w4$}  {:>w5$}",
        headers[0],
        headers[1],
        headers[2],
        headers[3],
        headers[4],
        headers[5],
        w0 = widths[0],
        w1 = widths[1],
        w2 = widths[2],
        w3 = widths[3],
        w4 = widths[4],
        w5 = widths[5],
    ))?;
    for row in &table_rows {
        crate::output::stdout_line(format_args!(
            "{:<w0$}  {:<w1$}  {:>w2$}  {:>w3$}  {:<w4$}  {:>w5$}",
            row[0],
            row[1],
            row[2],
            row[3],
            row[4],
            row[5],
            w0 = widths[0],
            w1 = widths[1],
            w2 = widths[2],
            w3 = widths[3],
            w4 = widths[4],
            w5 = widths[5],
        ))?;
    }
    Ok(())
}

async fn run_worker_drain(files: &ConfigFiles, args: WorkerDrainArgs) -> exn::Result<(), CliError> {
    let id = validate_worker_id_arg(&args.id)?;
    let remote = resolve_worker_remote(files, &args.remote)?;
    let path = format!("/api/v1/workers/{id}");
    let draining_body = json!({"state": "draining"});
    let mut result = remote
        .call(Method::PATCH, &path, Some(&draining_body))
        .await?;

    if args.wait {
        let timeout = args
            .timeout
            .map(crate::config::DurationSecs::as_duration)
            .unwrap_or(Duration::from_secs(60));
        let start_ns = goose_ir::GlobalContext::current().monotonic_ns();
        let timeout_ns = u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX);
        let deadline_ns = start_ns.saturating_add(timeout_ns);

        loop {
            let active = result["active_tasks"].as_u64().unwrap_or(0);
            let releasable = result["releasable"].as_bool().unwrap_or(false);
            if active == 0 && releasable {
                break;
            }
            if goose_ir::GlobalContext::current().monotonic_ns() >= deadline_ns {
                exn::bail!(CliError::new(
                    goose_ir::ErrorCode::Timeout,
                    format!("Timed out waiting for worker '{id}' to drain (active_tasks={active})")
                ));
            }
            worker_sleep(Duration::from_millis(200)).await;
            let cluster = remote.call(Method::GET, "/api/v1/cluster", None).await?;
            let worker = cluster["workers"]
                .as_array()
                .and_then(|workers| workers.iter().find(|w| w["worker_id"].as_str() == Some(id)));
            let Some(worker) = worker else {
                if let Some(obj) = result.as_object_mut() {
                    obj.insert("state".into(), json!("Offline"));
                    obj.insert("active_tasks".into(), json!(0));
                    obj.insert("releasable".into(), json!(true));
                }
                break;
            };
            let state = worker["state"].as_str().unwrap_or_default();
            if state == "Offline" {
                result = worker.clone();
                if let Some(obj) = result.as_object_mut() {
                    obj.insert("releasable".into(), json!(true));
                }
                break;
            }
            if state == "Healthy" {
                exn::bail!(CliError::transport(format!(
                    "Worker '{id}' returned to Healthy state while waiting to drain"
                )));
            }
            let current_active = worker["active_tasks"].as_u64().unwrap_or(0);
            if current_active == 0 {
                result = remote
                    .call(Method::PATCH, &path, Some(&draining_body))
                    .await?;
            } else {
                result = worker.clone();
                if let Some(obj) = result.as_object_mut() {
                    obj.insert("releasable".into(), json!(false));
                }
            }
        }
    }

    if args.format == WorkerOutputFormat::Json {
        return crate::output::stdout_line(format_args!("{result}"));
    }
    let state = result["state"].as_str().unwrap_or("-");
    let active = result["active_tasks"].as_u64().unwrap_or(0);
    let releasable = result["releasable"].as_bool().unwrap_or(false);
    crate::output::stdout_line(format_args!(
        "Worker '{id}': state={state}, active_tasks={active}, releasable={releasable}"
    ))
}

async fn run_worker_undrain(
    files: &ConfigFiles,
    args: WorkerUndrainArgs,
) -> exn::Result<(), CliError> {
    let id = validate_worker_id_arg(&args.id)?;
    let remote = resolve_worker_remote(files, &args.remote)?;
    let path = format!("/api/v1/workers/{id}");
    let healthy_body = json!({"state": "healthy"});
    let result = remote
        .call(Method::PATCH, &path, Some(&healthy_body))
        .await?;

    if args.format == WorkerOutputFormat::Json {
        return crate::output::stdout_line(format_args!("{result}"));
    }
    let state = result["state"].as_str().unwrap_or("-");
    let active = result["active_tasks"].as_u64().unwrap_or(0);
    crate::output::stdout_line(format_args!(
        "Worker '{id}': state={state}, active_tasks={active}"
    ))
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
