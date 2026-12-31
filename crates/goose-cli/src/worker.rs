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

//! Elastic worker daemon runtime supporting both direct TCP and outbound tunnel transports.

pub(crate) mod config;
pub(crate) mod ops;

use std::time::Duration;

use goose_exec::ExecutionConfig;
use goose_exec::WorkerNode;
use serde_json::json;

use self::config::ResolvedWorkerConfig;
pub use self::config::resolve_worker_config;
pub use self::config::resolve_worker_id;
#[cfg(feature = "test-utils")]
pub use self::config::resolve_worker_id_with;
pub use self::config::worker_location_policy;
use self::ops::register_worker_session;
use self::ops::route_host;
use self::ops::run_worker_drain;
use self::ops::run_worker_list;
use self::ops::run_worker_undrain;
use self::ops::worker_post;
use crate::cli::WorkerArgs;
use crate::cli::WorkerCommand;
use crate::cli::WorkerTransportArg;
use crate::config as cli_config;
use crate::error::CliError;
use crate::execution_log::ConsoleLog;
use crate::platform::BackgroundReconciler;
use crate::platform::ShutdownSignal;
use crate::platform::close_cache;
use crate::platform::open_cache;
use crate::platform::reconcile_shutdown;

const TUNNEL_HEARTBEAT_ACK_TIMEOUT: Duration = Duration::from_secs(9);

enum WorkerTransport {
    Direct {
        rpc_addr: String,
        reg_payload: serde_json::Value,
        generation: u64,
        last_observed_state: Option<String>,
    },
    Tunnel {
        channel: goose_control::worker_channel::WorkerChannelClient,
    },
}

impl WorkerTransport {
    fn kind_name(&self) -> &'static str {
        match self {
            Self::Direct { .. } => "direct",
            Self::Tunnel { .. } => "tunnel",
        }
    }

    fn rpc_addr(&self) -> &str {
        match self {
            Self::Direct { rpc_addr, .. } => rpc_addr,
            Self::Tunnel { channel } => channel.rpc_addr(),
        }
    }

    fn generation(&self) -> u64 {
        match self {
            Self::Direct { generation, .. } => *generation,
            Self::Tunnel { channel } => channel.generation(),
        }
    }
}

struct WorkerRunContext {
    ctx: std::sync::Arc<goose_ir::GlobalContext>,
    wid: String,
    worker: WorkerNode,
    transport: WorkerTransport,
    resolved: ResolvedWorkerConfig,
    seed_urls: Vec<String>,
    coord_url: String,
    coord_token: Option<String>,
    console: ConsoleLog,
}

pub(crate) async fn run(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    mut args: WorkerArgs,
    console: ConsoleLog,
    udf_registry: std::sync::Arc<goose_exec::UdfRegistry>,
) -> exn::Result<(), CliError> {
    if let Some(command) = args.command.take() {
        return match command {
            WorkerCommand::List(list_args) => {
                run_worker_list(ctx, &args.files, list_args, console).await
            }
            WorkerCommand::Drain(drain_args) => {
                run_worker_drain(ctx, &args.files, drain_args, console).await
            }
            WorkerCommand::Undrain(undrain_args) => {
                run_worker_undrain(ctx, &args.files, undrain_args, console).await
            }
        };
    }
    crate::platform::ignore_hangup();
    let server_file = cli_config::layers::Settings::load_in(ctx, &args.files, true)?.file;
    let resolved = resolve_worker_config(ctx, &args, &server_file)?;

    if let Some(scratch) = &resolved.scratch_dir {
        goose_io::DiskSpillRuntime::reclaim_orphans(&scratch.join("spill"))
            .map_err(|e| CliError::invalid_arg(format!("Cannot recover scratch directory: {e}")))?;
    }

    let explicit_url = args
        .join
        .clone()
        .or_else(|| cli_config::non_empty_env_in(ctx, "GOOSE_COORDINATOR_URL"));

    let mut exec_cfg = ExecutionConfig::default()
        .with_num_drivers(resolved.threads)
        .with_memory_limit_bytes(resolved.memory_limit_bytes);
    if let Some(limit_bytes) = resolved.shuffle_inbox_limit_bytes {
        exec_cfg.worker_inbox_limit_bytes = limit_bytes;
    }
    exec_cfg.udf_registry = udf_registry;
    exec_cfg.shuffle_force_spill = resolved.shuffle_force_spill;

    let wid = resolve_worker_id(ctx, args.id.as_deref());
    exec_cfg.worker_id = Some(wid.clone());
    let scope = goose_io::caching::worker_cache_scope(&wid);
    open_cache(ctx, &resolved.cache, &scope, console).await?;

    let cluster_tokens = cli_config::cluster_credentials_with_console(
        ctx,
        args.cluster_token_file.as_deref(),
        &server_file.auth,
        console,
    )?;
    let coord_token = cluster_tokens.first().cloned();
    let rpc_auth = cluster_tokens.split_first().map(|(primary, additional)| {
        goose_exec::distributed::transport::RpcAuthToken::new(primary.as_str())
            .with_additional(additional.iter().map(String::as_str))
    });
    let endpoint = explicit_url
        .ok_or_else(|| CliError::invalid_arg("Missing required --join <coordinator_http_url>"))?;
    let seed_urls = goose_control::parse_coordinator_urls(&endpoint);
    let mut coord_url = seed_urls.first().cloned().unwrap_or(endpoint);

    let transport_mode = match args.transport {
        Some(mode) => mode,
        None => match cli_config::non_empty_env_in(ctx, "GOOSE_WORKER_TRANSPORT")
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

    let worker_spill = resolved.scratch_dir.as_ref().map(|d| d.join("spill"));
    let observer = if goose_io::execution_log::enabled() {
        Some(crate::execution_log::observe(ctx, wid.clone()))
    } else {
        None
    };
    let storage_provider = goose_io::io_storage_provider_with_policy(
        worker_spill,
        resolved.remote_spill_uri.clone(),
        worker_location_policy(&resolved),
    );

    let (worker, transport) = match transport_mode {
        WorkerTransportArg::Tunnel => {
            if args.direct_bind.is_some() || args.advertise.is_some() {
                exn::bail!(CliError::invalid_arg(
                    "--transport tunnel does not bind a direct TCP listener; omit --direct-bind and --advertise"
                ));
            }
            let worker =
                WorkerNode::start_tunnel_only(exec_cfg, storage_provider, rpc_auth, observer)
                    .map_err(CliError::from_distributed)?;
            // Tunnel workers connect through the configured --join URL(s) directly so an L7 proxy
            // or serverless edge endpoint is never overwritten with a coordinator's private IP.
            let channel = connect_tunnel_seeds(
                &worker,
                &wid,
                &seed_urls,
                &mut coord_url,
                coord_token.as_deref(),
            )
            .await?;
            (worker, WorkerTransport::Tunnel { channel })
        }
        WorkerTransportArg::Direct => {
            let external = coord_token.is_some() || cli_config::insecure_no_auth(ctx, false)?;
            let bind = args.direct_bind.as_deref().unwrap_or(if external {
                "0.0.0.0:0"
            } else {
                "127.0.0.1:0"
            });
            let bind = tokio::net::lookup_host(bind)
                .await
                .map_err(|_| CliError::invalid_arg("Invalid worker bind address"))?
                .next()
                .ok_or_else(|| CliError::invalid_arg("Missing worker bind address"))?;
            if !external && !bind.ip().to_canonical().is_loopback() {
                return Err(CliError::auth_required("Non-loopback worker RPC requires a cluster credential or explicit GOOSE_INSECURE_NO_AUTH=true").into());
            }
            let worker = WorkerNode::start_with_optional_observer(
                &bind.to_string(),
                exec_cfg,
                storage_provider,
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
            } else if let Some(host) = cli_config::non_empty_env_in(ctx, "GOOSE_ADVERTISE_HOST") {
                goose_control::format_host_port(&host, bound.port())
            } else if bound.ip().is_unspecified() {
                let host = match cli_config::non_empty_env_in(ctx, "POD_IP") {
                    Some(host) => host,
                    None => route_host(&coord_url, bound).await.unwrap_or_else(|| {
                        if bound.is_ipv6() { "::1" } else { "127.0.0.1" }.into()
                    }),
                };
                goose_control::format_host_port(&host, bound.port())
            } else {
                bound.to_string()
            };
            let worker_pool_budget = worker_pool_limit(&worker).map(|bytes| bytes as u64);
            let reg_payload = json!({
                "instance_id": worker.instance_id(),
                "worker_id": wid,
                "rpc_addr": rpc_addr,
                "cpu_cores": worker.cpu_cores(),
                "memory_budget_bytes": worker_pool_budget,
                "protocol_version": goose_control::WORKER_PROTOCOL_VERSION,
                "engine_version": goose_control::ENGINE_VERSION,
                "git_sha": goose_control::GIT_SHA
            });
            let reg_url = format!(
                "{}/api/v1/internal/worker/register",
                coord_url.trim_end_matches('/')
            );
            let generation =
                register_worker_session(&reg_url, &reg_payload, coord_token.as_deref()).await?;
            (
                worker,
                WorkerTransport::Direct {
                    rpc_addr,
                    reg_payload,
                    generation,
                    last_observed_state: None,
                },
            )
        }
    };

    run_worker_loop(WorkerRunContext {
        ctx: std::sync::Arc::clone(ctx),
        wid,
        worker,
        transport,
        resolved,
        seed_urls,
        coord_url,
        coord_token,
        console,
    })
    .await
}

async fn run_worker_loop(run_ctx: WorkerRunContext) -> exn::Result<(), CliError> {
    let WorkerRunContext {
        ctx,
        wid,
        mut worker,
        mut transport,
        resolved,
        seed_urls,
        mut coord_url,
        coord_token,
        console,
    } = run_ctx;

    let cpu_cores = worker.cpu_cores();
    let pool_limit = worker_pool_limit(&worker);
    let worker_pool_budget = pool_limit.map(|bytes| bytes as u64);
    let banner_memory = resolved.memory_limit_bytes.or(pool_limit);
    let safe_coord_url = goose_io::redact_uri(&coord_url);
    let rpc_addr = transport.rpc_addr().to_owned();
    let transport_name = transport.kind_name();

    // Install SIGTERM handler before emitting readiness logs or banners so callers that
    // signal immediately after observing startup trigger graceful drain instead of hitting
    // the default termination action.
    let shutdown_signal = ShutdownSignal::install();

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
    log::info!(
        "Goose worker started: worker_id={} transport={} engine_version={} git_sha={} protocol_version={} coordinator_url={} rpc_addr={} threads={} memory_limit_bytes={:?} pool_memory_budget_bytes={:?}",
        wid,
        transport_name,
        goose_control::ENGINE_VERSION,
        goose_control::GIT_SHA,
        goose_control::WORKER_PROTOCOL_VERSION,
        safe_coord_url,
        rpc_addr,
        cpu_cores,
        resolved.memory_limit_bytes,
        worker_pool_budget,
    );
    match &transport {
        _ if !console.shows_text(log::Level::Info) => {}
        WorkerTransport::Direct { .. } => {
            crate::output::stdout_line(format_args!(
                "Goose worker '{wid}' started (version={}, rpc={rpc_addr}, cores={}, memory={}), joined {safe_coord_url}",
                goose_control::BUILD_VERSION,
                cpu_cores,
                crate::output::memory_limit(banner_memory)
            ))?;
        }
        WorkerTransport::Tunnel { .. } => {
            crate::output::stdout_line(format_args!(
                "Goose worker '{wid}' started (version={}, transport=tunnel, rpc={rpc_addr}, cores={}, memory={}), joined {safe_coord_url}",
                goose_control::BUILD_VERSION,
                cpu_cores,
                crate::output::memory_limit(banner_memory)
            ))?;
        }
    }

    let mut interval = tokio::time::interval(Duration::from_secs(3));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_active_ns = ctx.monotonic_ns();
    let mut spill_reconcile_ticks: u64 = 0;
    let reconciler = BackgroundReconciler::new();
    let reconciler_label = match &transport {
        WorkerTransport::Direct { .. } => format!("Worker '{wid}'"),
        WorkerTransport::Tunnel { .. } => format!("Tunnel worker '{wid}'"),
    };

    tokio::select! {
        _ = shutdown_signal.wait() => {
            log::info!(
                "Worker '{wid}' received shutdown signal; starting graceful drain (active_tasks={}, timeout={}s)",
                worker.active_tasks(),
                resolved.drain_timeout.as_secs()
            );
            goose_io::execution_log::event("worker_shutdown_signal", || {
                let mut ev = json!({
                    "worker_id": wid,
                    "active_tasks": worker.active_tasks(),
                    "drain_timeout_secs": resolved.drain_timeout.as_secs(),
                });
                if matches!(transport, WorkerTransport::Tunnel { .. }) {
                    ev["transport"] = json!("tunnel");
                }
                ev
            });
        }
        _ = async {
            loop {
                interval.tick().await;
                spill_reconcile_ticks = spill_reconcile_ticks.wrapping_add(1);
                reconciler.maybe_spawn(
                    &ctx,
                    spill_reconcile_ticks.is_multiple_of(10),
                    Some(&reconciler_label),
                );
                let active = worker.active_tasks();
                let now_ns = ctx.monotonic_ns();
                if active > 0 {
                    last_active_ns = now_ns;
                } else if let Some(ttl) = resolved.idle_exit
                    && Duration::from_nanos(now_ns.saturating_sub(last_active_ns)) >= ttl
                {
                    console.notice(
                        &ctx,
                        log::Level::Info,
                        format_args!(
                            "Worker '{wid}' idle for {}s; exiting cleanly.",
                            ttl.as_secs()
                        ),
                    );
                    break;
                }
                match &mut transport {
                    WorkerTransport::Direct {
                        reg_payload,
                        generation,
                        last_observed_state,
                        ..
                    } => {
                        let reservoir = ctx
                            .service_or_init(goose_exec::ExecGlobalContext::for_host)
                            .shuffle_reservoir_snapshot();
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
                        let hb_url = format!(
                            "{}/api/v1/internal/worker/heartbeat",
                            coord_url.trim_end_matches('/')
                        );
                        let needs_reattach = match worker_post(
                            &hb_url,
                            &heartbeat,
                            coord_token.as_deref(),
                        )
                        .await
                        {
                            Ok(response) if response.status == 200 => {
                                if let Ok(entry) =
                                    serde_json::from_slice::<serde_json::Value>(&response.body)
                                    && let Some(state) = entry["state"].as_str()
                                {
                                    observe_worker_state(&wid, state, active, last_observed_state);
                                }
                                false
                            }
                            Ok(response) if matches!(response.status, 404 | 409 | 503) => {
                                goose_io::execution_log::event("heartbeat_failed", || json!({
                                    "worker_id": wid,
                                    "http_status": response.status,
                                    "recovery": "register_again"
                                }));
                                true
                            }
                            Ok(response) => {
                                goose_io::execution_log::event("heartbeat_failed", || json!({
                                    "worker_id": wid,
                                    "http_status": response.status,
                                    "recovery": "next_heartbeat"
                                }));
                                false
                            }
                            Err(error) => {
                                goose_io::execution_log::warning("heartbeat_failed", || json!({
                                    "worker_id": wid,
                                    "reason": "transport",
                                    "errno": goose_io::execution_log::os_errno(&error.message),
                                    "file_category": "socket",
                                    "recovery": "rediscover_leader"
                                }));
                                true
                            }
                        };
                        if needs_reattach {
                            refresh_coord_http_url(
                                &seed_urls,
                                coord_token.as_deref(),
                                &mut coord_url,
                            )
                            .await;
                            let new_reg_url = format!(
                                "{}/api/v1/internal/worker/register",
                                coord_url.trim_end_matches('/')
                            );
                            match register_worker_session(
                                &new_reg_url,
                                reg_payload,
                                coord_token.as_deref(),
                            )
                            .await
                            {
                                Ok(new_generation) => {
                                    *generation = new_generation;
                                    *last_observed_state = None;
                                    goose_io::execution_log::event("worker_reattached", || {
                                        json!({"worker_id": wid, "generation": *generation})
                                    });
                                }
                                Err(_) => continue,
                            }
                        }
                    }
                    WorkerTransport::Tunnel { channel } => {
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
                                    let old = std::mem::replace(channel, new_channel);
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
                }
            }
        } => {}
    }

    if let WorkerTransport::Tunnel { channel } = &transport {
        let _ = channel.send_drain();
    }
    let generation = transport.generation();
    drain_worker(
        &ctx,
        &worker,
        DrainTarget {
            id: &wid,
            generation,
            coordinator: &coord_url,
            token: coord_token.as_deref(),
        },
        resolved.drain_timeout,
        console,
    )
    .await;
    let is_tunnel = matches!(transport, WorkerTransport::Tunnel { .. });
    if let WorkerTransport::Tunnel { channel } = transport {
        channel.close().await;
    }
    let shutdown_host = std::sync::Arc::clone(&ctx);
    tokio::task::spawn_blocking(move || {
        let _host = shutdown_host.enter();
        worker.stop();
        reconcile_shutdown(&shutdown_host);
    })
    .await
    .map_err(|e| CliError::internal(format!("Worker shutdown failed: {e}")))?;
    close_cache(&ctx, console).await?;
    goose_io::execution_log::event("worker_stopped", || {
        let mut ev = json!({"worker_id": wid});
        if is_tunnel {
            ev["transport"] = json!("tunnel");
        }
        ev
    });
    console.notice(
        &ctx,
        log::Level::Info,
        format_args!("Worker '{wid}' stopped."),
    );
    Ok(())
}

fn worker_pool_limit(worker: &WorkerNode) -> Option<usize> {
    let (limit, _, _) = worker.memory_limits();
    (limit != usize::MAX).then_some(limit)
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
            memory_budget_bytes: worker_pool_limit(worker).map(|bytes| bytes as u64),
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

async fn refresh_coord_http_url(seed_urls: &[String], token: Option<&str>, coord_url: &mut String) {
    if let Ok(boot) = goose_control::discover_worker_bootstrap(seed_urls, token).await
        && let Some(coordinator_url) = boot.coordinator_http_url.filter(|u| !u.is_empty())
    {
        *coord_url = coordinator_url;
    }
}

pub(crate) async fn worker_sleep(duration: Duration) {
    tokio::time::sleep(duration).await;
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

struct DrainTarget<'a> {
    id: &'a str,
    generation: u64,
    coordinator: &'a str,
    token: Option<&'a str>,
}

async fn drain_worker(
    ctx: &goose_ir::GlobalContext,
    worker: &WorkerNode,
    target: DrainTarget<'_>,
    timeout: Duration,
    console: ConsoleLog,
) {
    let DrainTarget {
        id,
        generation,
        coordinator,
        token,
    } = target;
    let initial_active = worker.active_tasks();
    console.notice(
        ctx,
        log::Level::Info,
        format_args!(
            "Draining worker '{id}' (active_tasks={initial_active}, timeout={}s)...",
            timeout.as_secs()
        ),
    );
    goose_io::execution_log::event(
        "worker_drain_started",
        || json!({"worker_id": id, "active_tasks": initial_active, "timeout_secs": timeout.as_secs()}),
    );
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
        console.notice(
            ctx,
            log::Level::Warn,
            format_args!("Worker '{id}' drain timed out with {remaining} active stages"),
        );
        goose_io::execution_log::warning(
            "worker_drain_timeout",
            || json!({"worker_id": id, "active_tasks": remaining}),
        );
    } else {
        log::info!("Worker '{id}' drained cleanly (active_tasks=0)");
        goose_io::execution_log::event(
            "worker_drain_completed",
            || json!({"worker_id": id, "active_tasks": 0}),
        );
    }
}
