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

//! Worker management CLI commands (`list`, `drain`, `undrain`) and HTTP registration helpers.

use std::time::Duration;

use goose_control::http_post_json;
use reqwest::Method;
use serde_json::json;

use crate::cli::ConfigFiles;
use crate::cli::TableJsonFormat;
use crate::cli::WorkerDrainArgs;
use crate::cli::WorkerListArgs;
use crate::cli::WorkerRemoteArgs;
use crate::cli::WorkerUndrainArgs;
use crate::client::Remote;
use crate::config::client::resolve_admin_coordinator_target;
use crate::error::CliError;
use crate::worker::worker_sleep;

// UDP connect selects a local route without sending a packet or contacting the coordinator.
pub(crate) async fn route_host(url: &str, bind: std::net::SocketAddr) -> Option<String> {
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
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    files: &ConfigFiles,
    remote: &WorkerRemoteArgs,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<Remote, CliError> {
    let conn_args = remote.to_connection_args(files);
    let target = resolve_admin_coordinator_target(ctx, &conn_args, console)?.ok_or_else(|| {
        CliError::invalid_arg(
            "Worker management commands require a coordinator. Pass --connect (-C) <URL> or configure [client].connect.",
        )
    })?;
    Remote::from_target(ctx, &target)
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

pub(crate) async fn run_worker_list(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    files: &ConfigFiles,
    args: WorkerListArgs,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<(), CliError> {
    let remote = resolve_worker_remote(ctx, files, &args.remote, console)?;
    let cluster = remote.call(Method::GET, "/api/v1/cluster", None).await?;
    let now_ms = ctx.now_unix_millis().max(0) as u64;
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

    if args.format == TableJsonFormat::Json {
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
        let mem = entry["memory_budget_bytes"]
            .as_u64()
            .map_or_else(|| "-".to_owned(), crate::output::bytes);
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

pub(crate) async fn run_worker_drain(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    files: &ConfigFiles,
    args: WorkerDrainArgs,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<(), CliError> {
    let id = validate_worker_id_arg(&args.id)?;
    let remote = resolve_worker_remote(ctx, files, &args.remote, console)?;
    let path = format!("/api/v1/workers/{id}");
    let drain = drain_worker(&remote, &path, id, args.wait);

    // One deadline covers the initial PATCH, poll delays, and every HTTP response body.
    let result = if args.wait {
        let timeout = args
            .timeout
            .map(crate::config::DurationSecs::as_duration)
            .unwrap_or(Duration::from_secs(60));
        tokio::select! {
            biased;
            () = worker_sleep(timeout) => exn::bail!(CliError::new(
                goose_ir::ErrorCode::Timeout,
                format!("Timed out waiting for worker '{id}' to drain"),
            )),
            result = drain => result?,
        }
    } else {
        drain.await?
    };

    if args.format == TableJsonFormat::Json {
        return crate::output::stdout_line(format_args!("{result}"));
    }
    let state = result["state"].as_str().unwrap_or("-");
    let active = result["active_tasks"].as_u64().unwrap_or(0);
    let releasable = result["releasable"].as_bool().unwrap_or(false);
    crate::output::stdout_line(format_args!(
        "Worker '{id}': state={state}, active_tasks={active}, releasable={releasable}"
    ))
}

async fn drain_worker(
    remote: &Remote,
    path: &str,
    id: &str,
    wait: bool,
) -> exn::Result<serde_json::Value, CliError> {
    let mut body = json!({"state": "draining"});
    let mut result = remote.call(Method::PATCH, path, Some(&body)).await?;
    if !wait {
        return Ok(result);
    }
    let mut from_patch = true;
    loop {
        if let Some(generation) = body.get("generation") {
            if result["generation"] != *generation {
                exn::bail!(CliError::transport(format!(
                    "Worker '{id}' registration changed while waiting to drain"
                )));
            }
        } else if !result["generation"].is_null() {
            // Fence every confirmation PATCH to the original registration.
            body["generation"] = result["generation"].clone();
        }
        let active = result["active_tasks"].as_u64().ok_or_else(|| {
            CliError::transport(format!("Missing active_tasks for worker '{id}'"))
        })?;
        if result["state"] == "Offline" {
            if active != 0 {
                exn::bail!(CliError::transport(format!(
                    "Worker '{id}' went offline with {active} in-flight tasks"
                )));
            }
            result["releasable"] = json!(true);
            return Ok(result);
        }
        if result["state"] == "Healthy" {
            exn::bail!(CliError::transport(format!(
                "Worker '{id}' returned to Healthy state while waiting to drain"
            )));
        }
        if from_patch && active == 0 && result["releasable"] == true {
            return Ok(result);
        }
        if !from_patch && active == 0 {
            from_patch = true;
            result = remote.call(Method::PATCH, path, Some(&body)).await?;
            continue;
        }
        from_patch = false;
        worker_sleep(Duration::from_millis(200)).await;
        let cluster = remote.call(Method::GET, "/api/v1/cluster", None).await?;
        result = cluster["workers"]
            .as_array()
            .and_then(|workers| workers.iter().find(|w| w["worker_id"].as_str() == Some(id)))
            .cloned()
            .ok_or_else(|| {
                CliError::transport(format!("Worker '{id}' disappeared while waiting to drain"))
            })?;
    }
}

pub(crate) async fn run_worker_undrain(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    files: &ConfigFiles,
    args: WorkerUndrainArgs,
    console: crate::execution_log::ConsoleLog,
) -> exn::Result<(), CliError> {
    let id = validate_worker_id_arg(&args.id)?;
    let remote = resolve_worker_remote(ctx, files, &args.remote, console)?;
    let path = format!("/api/v1/workers/{id}");
    let healthy_body = json!({"state": "healthy"});
    let result = remote
        .call(Method::PATCH, &path, Some(&healthy_body))
        .await?;

    if args.format == TableJsonFormat::Json {
        return crate::output::stdout_line(format_args!("{result}"));
    }
    let state = result["state"].as_str().unwrap_or("-");
    let active = result["active_tasks"].as_u64().unwrap_or(0);
    crate::output::stdout_line(format_args!(
        "Worker '{id}': state={state}, active_tasks={active}"
    ))
}

pub(crate) async fn worker_post(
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

pub(crate) async fn register_worker_session(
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
