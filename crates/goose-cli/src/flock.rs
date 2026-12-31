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

//! Remote distributed Flock operations client (`status`, `workers`, `drain`, `undrain`, `reload`).

use std::time::Duration;

use reqwest::Method;
use serde_json::json;

use crate::cli::FlockArgs;
use crate::cli::FlockCommand;
use crate::cli::TableJsonFormat;
use crate::client::Remote;
use crate::config::DurationSecs;
use crate::config::client::resolve_coordinator_target_with_console;
use crate::error::CliError;
use crate::execution_log::ConsoleLog;
use crate::worker::worker_sleep;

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

fn resolve_flock_remote(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    args: &FlockArgs,
    files: &crate::cli::ConfigFiles,
    console: ConsoleLog,
) -> exn::Result<Remote, CliError> {
    let remote = args.remote.to_connection_args();
    let target = resolve_coordinator_target_with_console(ctx, &remote, files, console)?.ok_or_else(
        || {
            CliError::invalid_arg(
                "Flock commands require a coordinator target. Pass --connect (-C) <URL_OR_NAME> or configure [client].connect.",
            )
        },
    )?;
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

pub(crate) async fn run(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    args: FlockArgs,
    files: &crate::cli::ConfigFiles,
    console: ConsoleLog,
) -> exn::Result<(), CliError> {
    let remote = resolve_flock_remote(ctx, &args, files, console)?;
    match args.command {
        FlockCommand::Status { format } => run_status(&remote, format).await,
        FlockCommand::Workers { format } => run_workers(ctx, &remote, format).await,
        FlockCommand::Drain {
            id,
            wait,
            timeout,
            format,
        } => run_drain(&remote, &id, wait, timeout, format).await,
        FlockCommand::Undrain { id, format } => run_undrain(&remote, &id, format).await,
        FlockCommand::Reload { format } => run_reload(&remote, format).await,
    }
}

async fn run_status(remote: &Remote, format: TableJsonFormat) -> exn::Result<(), CliError> {
    let cluster = remote.call(Method::GET, "/api/v1/cluster", None).await?;
    if format == TableJsonFormat::Json {
        return crate::output::stdout_line(format_args!("{cluster}"));
    }

    let coordinator_id = cluster["coordinator_id"].as_str().unwrap_or("-");
    let mode = cluster["mode"].as_str().unwrap_or("-");
    let version = format_worker_version(
        cluster["engine_version"].as_str(),
        cluster["git_sha"].as_str(),
    );
    let workers = cluster["workers"].as_array().map_or(0usize, Vec::len);
    let metrics = &cluster["metrics"];
    let healthy = metrics["healthy_workers"].as_u64().unwrap_or(0);
    let draining = metrics["draining_workers"].as_u64().unwrap_or(0);
    let cores = metrics["total_cluster_cores"].as_u64().unwrap_or(0);
    let active_queries = metrics["active_queries"].as_u64().unwrap_or(0);
    let queued_jobs = metrics["queued_jobs"].as_u64().unwrap_or(0);
    let local_threads = cluster["local_engine"]["threads"].as_u64().unwrap_or(0);

    let rows = [
        ("Endpoint", remote.label().to_owned()),
        ("Coordinator", coordinator_id.to_owned()),
        ("Mode", mode.to_owned()),
        ("Version", version),
        ("Local threads", local_threads.to_string()),
        (
            "Workers",
            format!("{healthy} healthy, {draining} draining, {workers} registered ({cores} cores)"),
        ),
        (
            "Queries",
            format!("{active_queries} active, {queued_jobs} queued"),
        ),
    ];
    let width = rows.iter().map(|(k, _)| k.len()).max().unwrap_or(0);
    for (key, value) in rows {
        crate::output::stdout_line(format_args!("{key:<width$} : {value}"))?;
    }
    Ok(())
}

async fn run_workers(
    ctx: &std::sync::Arc<goose_ir::GlobalContext>,
    remote: &Remote,
    format: TableJsonFormat,
) -> exn::Result<(), CliError> {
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

    if format == TableJsonFormat::Json {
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

async fn run_drain(
    remote: &Remote,
    raw_id: &str,
    wait: bool,
    timeout: Option<DurationSecs>,
    format: TableJsonFormat,
) -> exn::Result<(), CliError> {
    let id = validate_worker_id_arg(raw_id)?;
    let path = format!("/api/v1/workers/{id}");
    let drain = drain_worker(remote, &path, id, wait);

    // One deadline covers the initial PATCH, poll delays, and every HTTP response body.
    let result = if wait {
        let timeout = timeout
            .map(DurationSecs::as_duration)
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

    if format == TableJsonFormat::Json {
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

async fn run_undrain(
    remote: &Remote,
    raw_id: &str,
    format: TableJsonFormat,
) -> exn::Result<(), CliError> {
    let id = validate_worker_id_arg(raw_id)?;
    let path = format!("/api/v1/workers/{id}");
    let healthy_body = json!({"state": "healthy"});
    let result = remote
        .call(Method::PATCH, &path, Some(&healthy_body))
        .await?;

    if format == TableJsonFormat::Json {
        return crate::output::stdout_line(format_args!("{result}"));
    }
    let state = result["state"].as_str().unwrap_or("-");
    let active = result["active_tasks"].as_u64().unwrap_or(0);
    crate::output::stdout_line(format_args!(
        "Worker '{id}': state={state}, active_tasks={active}"
    ))
}

async fn run_reload(remote: &Remote, format: TableJsonFormat) -> exn::Result<(), CliError> {
    let payload = remote
        .call(Method::POST, "/api/v1/cluster/reload", Some(&json!({})))
        .await?;

    if format == TableJsonFormat::Json {
        return crate::output::stdout_line(format_args!("{payload}"));
    }

    let mounts = payload["mounts"].as_u64().unwrap_or(0);
    let static_tokens = payload["static_tokens"].as_u64().unwrap_or(0);
    let cluster_tokens = payload["cluster_tokens"].as_u64().unwrap_or(0);
    crate::output::stdout_line(format_args!(
        "Reloaded coordinator configuration (mounts: {mounts}, static_tokens: {static_tokens}, cluster_tokens: {cluster_tokens})"
    ))?;
    let restart_fields: Vec<&str> = payload["restart_required_fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .collect();
    let warnings: Vec<&str> = payload["warnings"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .collect();
    if !restart_fields.is_empty() {
        crate::output::stdout_line(format_args!(
            "Restart required for startup-only fields: {}",
            restart_fields.join(", ")
        ))?;
    }
    for warning in warnings {
        crate::output::stdout_line(format_args!("Warning: {warning}"))?;
    }
    Ok(())
}
