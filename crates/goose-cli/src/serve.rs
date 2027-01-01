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

//! HTTP coordinator server lifecycle, graceful drain, and idle self-exit.

pub(crate) mod auth;
pub(crate) mod config;
pub(crate) mod reload;

use std::sync::Arc;
use std::time::Duration;

use asyncband::shutdown as async_shutdown;
use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use goose_control::PgWireServer;
use goose_control::pgwire::serve_listeners;

use self::auth::ServerAuth;
use self::auth::server_auth;
use self::config::StartupServeSnapshot;
#[cfg(feature = "test-utils")]
pub use self::config::parse_shuffle_compression_env;
#[cfg(feature = "test-utils")]
pub use self::config::resolve_serve_config;
use self::config::resolve_serve_config_with_console;
pub(crate) use self::reload::ReloadWatchSpec;
use self::reload::attach_reloader;
pub(crate) use self::reload::reload_workspace_blocking;
use self::reload::serve_workspace;
use self::reload::spawn_auto_compact;
pub(crate) use self::reload::spawn_reloader_task;
use self::reload::watch_extra_paths;
use crate::cli::ServeArgs;
use crate::config as cli_config;
use crate::error::CliError;
use crate::execution_log::ConsoleLog;
use crate::platform::ShutdownSignal;
use crate::platform::close_cache;
use crate::platform::default_threads;
use crate::platform::open_cache;
use crate::platform::prepare_local_warehouse;
use crate::workspace;

const AUTO_COMPACT_INTERVAL_SECS: u64 = 60;

/// A client that waited for a job sends the request for its result within this time.
const RESULT_PICKUP: Duration = Duration::from_secs(1);

fn begin_drain(clock: &goose_ir::GlobalContext, control: &ControlPlane, timeout: Duration) -> u64 {
    control.begin_drain();
    clock
        .monotonic_ns()
        .saturating_add(u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX))
}

/// Refuse new jobs, then wait for running ones and for their clients to fetch the results.
/// Auto-compaction shares this deadline.
pub(crate) async fn drain_coordinator(
    clock: &goose_ir::GlobalContext,
    control: &ControlPlane,
    drain_timeout: Duration,
) -> u64 {
    let deadline_ns = begin_drain(clock, control, drain_timeout);
    // An async submission can finish its HTTP request long before its result is ready.
    let mut saw_work = false;
    let mut completed_at = None;
    loop {
        let now = clock.monotonic_ns();
        let remaining_ns = deadline_ns.saturating_sub(now);
        if remaining_ns == 0 {
            control.jobs.cancel_all();
            return deadline_ns;
        }
        if control.cluster.active_queries() != 0 || control.jobs.active_job_count() != 0 {
            saw_work = true;
            completed_at = None;
        } else if (!saw_work
            || Duration::from_nanos(now.saturating_sub(*completed_at.get_or_insert(now)))
                >= RESULT_PICKUP)
            && control.job_requests.quiet_for(RESULT_PICKUP)
        {
            return deadline_ns;
        }
        tokio::time::sleep(Duration::from_nanos(remaining_ns).min(Duration::from_millis(25))).await;
    }
}

pub(crate) async fn wait_for_coordinator_idle(
    clock: &goose_ir::GlobalContext,
    idle_exit: Option<Duration>,
    control: ControlPlane,
) {
    let Some(exit_after) = idle_exit else {
        return std::future::pending().await;
    };
    let mut idle_since_ns: Option<u64> = None;
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        if control.cluster.active_queries() == 0
            && control.jobs.active_job_count() == 0
            && control.job_requests.quiet_for(Duration::ZERO)
        {
            let now = clock.monotonic_ns();
            let since = *idle_since_ns.get_or_insert(now);
            let local_elapsed = Duration::from_nanos(now.saturating_sub(since));
            let elapsed = Duration::from_millis(control.cluster.idle_elapsed_ms());
            if local_elapsed >= exit_after && elapsed >= exit_after {
                return;
            }
        } else {
            idle_since_ns = None;
        }
    }
}

pub(crate) async fn run(
    ctx: &Arc<goose_ir::GlobalContext>,
    args: ServeArgs,
    files: &crate::cli::ConfigFiles,
    console: ConsoleLog,
) -> exn::Result<(), CliError> {
    let server_file = cli_config::layers::Settings::load_in(ctx, files, true)?.file;
    if server_file.auth.token.is_some() {
        console.notice(
            ctx,
            log::Level::Warn,
            format_args!(
                "Warning: plaintext [auth].token in server configuration; use token_file or a scoped token hash."
            ),
        );
    }
    let mut resolved = resolve_serve_config_with_console(ctx, &args, &server_file, console)?;

    let ServerAuth {
        authenticator,
        dev_secret,
        insecure,
    } = server_auth(
        ctx,
        &args,
        &server_file.auth,
        resolved.bearer.is_some(),
        None,
        console,
    )?;
    if authenticator.is_none() && resolved.bearer.is_none() && !insecure {
        let addr = tokio::net::lookup_host(&resolved.http_addr)
            .await
            .map_err(|_| CliError::invalid_arg("Invalid HTTP bind address"))?
            .next()
            .ok_or_else(|| CliError::invalid_arg("Missing HTTP bind address"))?;
        if !addr.ip().to_canonical().is_loopback() {
            return Err(CliError::auth_required("Non-loopback HTTP requires [auth], --token-file, --dev-token or explicit --insecure-no-auth").into());
        }
        resolved.http_addr = addr.to_string();
    }
    open_cache(ctx, &resolved.cache, "coordinator", console).await?;

    let warehouse_dir = prepare_local_warehouse(resolved.warehouse.as_deref(), true)?;
    // A positional local warehouse is configured on the coordinator. Workers need its
    // absolute location even when launched from another project directory.
    let warehouse_location = match resolved.warehouse.as_deref() {
        Some(location)
            if location != ":memory:"
                && !goose_io::is_sample_uri(location)
                && !goose_io::is_remote_uri(location) =>
        {
            let path = goose_io::local_path_from_location(location).map_err(CliError::from_io)?;
            Some(
                std::path::absolute(path)
                    .map_err(|e| {
                        CliError::invalid_arg(format!("Cannot resolve local warehouse: {e}"))
                    })?
                    .to_string_lossy()
                    .into_owned(),
            )
        }
        _ => resolved.warehouse.clone(),
    };
    let workspace_path = workspace::location_in(
        ctx,
        args.workspace.clone(),
        server_file.server.workspace,
        workspace::Fallback::Configured,
    )?;
    let binding = crate::workspace::ServerWorkspace::open(ctx, workspace_path.as_deref()).await?;
    let (spec, memory) = serve_workspace(
        ctx,
        binding.snapshot(),
        &args,
        server_file.execution.memory_limit,
        console,
    )
    .await?;
    #[cfg(unix)]
    let hup = reload::register_hangup()?;

    let threshold_bytes = resolved.pool.scale_out_threshold_bytes;
    let advertised_host = cli_config::non_empty_env_in(ctx, "GOOSE_ADVERTISE_HOST")
        .map(|host| host.trim().to_owned())
        .filter(|host| !host.is_empty());
    let threads = resolved
        .common_threads
        .unwrap_or_else(|| default_threads(ctx));
    let config = ControlPlaneConfig {
        mode: "serve".into(),
        coordinator_advertise_host: advertised_host.clone(),
        allow_local_paths: resolved.allow_local_paths,
        location_grants: resolved.grants.clone(),
        cors_allow_origins: resolved.cors_allow_origins.clone(),
        scale_out_threshold_bytes: threshold_bytes,
        num_threads: threads,
        memory_limit_bytes: resolved.memory_limit_bytes,
        result_cache: resolved.result_cache.clone(),
        warehouse_dir,
        warehouse_location: warehouse_location.clone(),
        shuffle_mode: resolved.shuffle_mode.into(),
        shuffle_wire_compression: resolved.shuffle_compression.into(),
        shuffle_uri: resolved.shuffle_uri.clone(),
        spill_dir: resolved.scratch_dir.as_ref().map(|d| d.join("spill")),
        remote_spill_uri: resolved.remote_spill_uri.clone(),
        slow_query_threshold_ms: resolved.slow_query_ms,
        pg_port: resolved.pg_port,
        ..Default::default()
    };
    if let Some(dir) = &config.spill_dir {
        goose_io::DiskSpillRuntime::reclaim_orphans(dir)
            .map_err(|e| CliError::invalid_arg(format!("Cannot recover scratch directory: {e}")))?;
    }
    let control = binding.attach(ControlPlane::new(config).with_global_context(Arc::clone(ctx)));

    let startup_snapshot = StartupServeSnapshot::from_resolved(&resolved);
    let watch_enabled = args.watch;
    let extra_paths = watch_extra_paths(ctx, files);

    let mut jobs = goose_control::JobOptions {
        authenticator,
        insecure_no_auth: insecure,
        read_only: resolved.read_only,
        default_timeout_ms: resolved.default_timeout_ms,
        default_max_scan_bytes: resolved.default_max_scan_bytes,
        max_upload_bytes: args.max_upload_bytes.map(|size| size.0),
        max_input_rows: resolved
            .max_input_rows
            .unwrap_or(goose_control::DEFAULT_MAX_INPUT_ROWS),
        max_input_bytes: resolved
            .max_input_bytes
            .unwrap_or(goose_control::DEFAULT_MAX_INPUT_BYTES),
        history_dir: args.history_dir.clone(),
        scratch_dir: resolved.scratch_dir.clone(),
        state_uri: resolved.state_uri.clone(),
        job_store_tier: resolved.job_store_tier,
        max_concurrent_jobs: resolved.max_concurrent_jobs,
        max_queued_jobs: resolved.max_queued_jobs,
        ..Default::default()
    };
    if let Some(token) = resolved.bearer.clone() {
        jobs.auth = Some(goose_control::BearerToken::new(token).map_err(CliError::from_control)?);
    }
    jobs.cluster_auth = std::mem::take(&mut resolved.cluster_tokens);
    reload_workspace_blocking(
        control.workspace_loader(memory),
        warehouse_location.clone(),
        spec,
    )
    .await?;
    control.set_access_policy(resolved.access_policy.clone());
    let store = Arc::new(jobs.memory_job_store());
    let control = control
        .with_job_store(store, jobs)
        .map_err(CliError::from_control)?;

    let open_browser = args.open;
    let control = attach_reloader(
        ctx,
        control,
        Arc::new(args),
        files.clone(),
        warehouse_location.clone(),
        dev_secret.clone(),
        startup_snapshot,
        console,
    );

    let http_server = HttpControlServer::bind(&resolved.http_addr, control.clone())
        .await
        .map_err(CliError::from_control)?;

    let pg_server = PgWireServer::bind_beside(&http_server, &control)
        .await
        .map_err(CliError::from_control)?;

    // A parent can request shutdown as soon as it observes the listening address (whether via
    // JSON startup logs or the plain readiness banner).
    let shutdown_signal = ShutdownSignal::install();

    let bound_http = http_server.local_addr();
    let listen_addr = bound_http.to_string();
    crate::execution_log::startup(
        "serve",
        None,
        threads,
        || {
            let session = control.catalog.read_session();
            let cfg = session.config();
            crate::execution_log::StartupMemory {
                limit: cfg.memory_limit_bytes,
                stage: cfg.remote_stage_memory_limit_bytes,
                shuffle: None,
                worker_pool: None,
            }
        },
        resolved.scratch_dir.as_deref(),
        crate::execution_log::StartupNetwork {
            listen_addr: Some(&listen_addr),
            coordinator_url: None,
            rpc_addr: None,
        },
    );
    log::info!(
        "Goose coordinator started: mode={} engine_version={} git_sha={} protocol_version={} listen_addr={} threads={} memory_limit_bytes={:?}",
        control.mode,
        goose_control::ENGINE_VERSION,
        goose_control::GIT_SHA,
        goose_control::WORKER_PROTOCOL_VERSION,
        listen_addr,
        threads,
        resolved.memory_limit_bytes,
    );
    if insecure {
        console.notice(
            ctx,
            log::Level::Warn,
            format_args!("WARN: --insecure-no-auth allows unauthenticated access to Goose"),
        );
    }
    let default_adv_host = advertised_host
        .unwrap_or_else(|| goose_control::detect_advertise_host(Some(bound_http.ip())));
    let local_http_url = format!(
        "http://{}",
        goose_control::format_host_port(&default_adv_host, bound_http.port())
    );
    control.set_coordinator_http_url(local_http_url.clone());

    let _pool = control
        .cluster
        .start_pool(resolved.pool)
        .map_err(CliError::from_control)?;

    if let Some(secret) = dev_secret {
        console.answer(ctx, &format!("Goose temporary client token: {secret}"));
    }
    let workspace_hint = if workspace_path.is_none()
        && warehouse_location.is_none()
        && ctx.host_file_is_regular(std::path::Path::new("Goosefile"))
    {
        "\n  Workspace Hint     : ./Goosefile detected (pass -w Goosefile to load it)"
    } else {
        ""
    };
    let access_summary = match &resolved.access_policy {
        Some(policy) => {
            let mode = if policy.default_deny {
                "deny-by-default"
            } else {
                "allow-by-default"
            };
            let count = policy.catalogs.len();
            let noun = if count == 1 { "rule" } else { "rules" };
            format!("{mode} ({count} catalog {noun})")
        }
        None => "open (no [auth.catalogs] policy)".to_owned(),
    };
    let pg_summary = match &pg_server {
        Some(server) => {
            let addr = server.local_addr();
            log::info!("PostgreSQL listener started: listen_addr={addr}");
            format!("  PostgreSQL clients : {addr}\n")
        }
        None => String::new(),
    };
    if console.shows_text(log::Level::Info) {
        crate::output::stderr_line(format_args!(
            "Goose {} ({}) listening:\n\
         \x20 Console & HTTP API : http://{bound_http}/\n{pg_summary}  Worker join        : goose worker --join {local_http_url}\n  Execution          : {threads} threads, {} memory\n  Catalog access     : {access_summary}{workspace_hint}",
            goose_control::BUILD_VERSION,
            control.mode,
            crate::output::memory_limit(resolved.memory_limit_bytes),
        ))?;
    }

    let mut browser_child = if open_browser {
        crate::ui::try_open_browser(ctx, &format!("http://{bound_http}/"))
    } else {
        None
    };

    let (shutdown, guard) = async_shutdown::new();
    let watch_http = guard.watch();
    let h_compact = resolved
        .auto_compact
        .then(|| spawn_auto_compact(control.clone(), AUTO_COMPACT_INTERVAL_SECS, guard.watch()));

    let mut h_http = tokio::spawn(serve_listeners(http_server, pg_server, watch_http));
    let reload = spawn_reloader_task(
        ctx,
        control.clone(),
        #[cfg(unix)]
        hup,
        ReloadWatchSpec {
            enabled: watch_enabled,
            extra_paths,
        },
        guard.watch(),
    );

    let jobs = control.jobs.clone();
    let drain_deadline;
    let http_result = tokio::select! {
        result = &mut h_http => {
            drain_deadline = begin_drain(ctx, &control, resolved.drain_timeout);
            jobs.cancel_all();
            shutdown.request_shutdown();
            result
        }
        _ = wait_for_coordinator_idle(ctx, resolved.idle_exit, control.clone()) => {
            let idle = resolved.idle_exit.map(goose_ir::DurationSpec::from_duration).unwrap_or_else(|| goose_ir::DurationSpec::from_secs(0));
            console.notice(
                ctx,
                log::Level::Info,
                format_args!("Goose {} idle for {idle}; draining and exiting cleanly.", control.mode),
            );
            drain_deadline = drain_coordinator(ctx, &control, resolved.drain_timeout).await;
            shutdown.request_shutdown();
            h_http.await
        }
        () = jobs.lease_lost() => {
            // A newer coordinator owns the state root. Draining would only attempt
            // writes that now fail, so stop serving and exit with an error.
            console.notice(
                ctx,
                log::Level::Error,
                format_args!("Goose {} lost its state root to a newer coordinator; exiting.", control.mode),
            );
            drain_deadline = begin_drain(ctx, &control, resolved.drain_timeout);
            jobs.cancel_all();
            shutdown.request_shutdown();
            let _ = h_http.await;
            Ok(Err(exn::Exn::new(ControlError::cas_conflict(
                "Coordinator lease was taken by a newer coordinator",
            ))))
        }
        _ = shutdown_signal.wait() => {
            console.notice(ctx, log::Level::Info, format_args!("Shutting down Goose {}...", control.mode));
            drain_deadline = drain_coordinator(ctx, &control, resolved.drain_timeout).await;
            shutdown.request_shutdown();
            h_http.await
        }
    };
    let _ = reload.await;
    if let Some(mut handle) = h_compact {
        let remaining = Duration::from_nanos(drain_deadline.saturating_sub(ctx.monotonic_ns()));
        tokio::select! {
            biased;
            _ = &mut handle => {}
            _ = self::reload::serve_sleep(remaining) => {
                handle.abort();
                log::warn!("Auto-compaction exceeded the coordinator drain timeout");
            }
        }
    }
    self::reload::reconcile_shutdown_blocking(ctx).await?;
    close_cache(ctx, console).await?;
    if let Some(mut child) = browser_child.take() {
        let _ = child.try_wait();
    }
    http_result
        .map_err(|e| CliError::internal(format!("HTTP server task failed: {e}")))?
        .map_err(CliError::from_control)?;
    Ok(())
}
