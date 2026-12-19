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

use std::collections::BTreeMap;
use std::time::Duration;

use fastant::Instant;
use goose_ir::ErrorCode;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;

use super::HttpOut;
use super::ParsedHttpRequest;
use super::request_timeout_ms;
use super::spawn_checked;
use crate::ControlError;
use crate::ControlPlane;
use crate::JobLimits;
use crate::JobRecord;
use crate::JobRequest;
use crate::JobState;
use crate::jobs::PageError;
use crate::jobs::format::Format;

pub(super) const PATH: &str = "/api/v1/query";
const DEFAULT_ROWS: usize = 1_000;
const MAX_PAGE_BYTES: usize = 1024 * 1024;
const MAX_ERROR_BYTES: usize = 1023;

fn page_limit(limit: Option<usize>) -> usize {
    limit
        .unwrap_or(DEFAULT_ROWS)
        .clamp(1, crate::jobs::CHUNK_ROWS)
}

pub(super) fn prefers_json(req: &ParsedHttpRequest) -> bool {
    let Some(accept) = req.headers.get("accept") else {
        return false;
    };
    let ranges = Format::accept_ranges(accept);
    let quality = |media| Format::preference(&ranges, media).map_or(0, |(_, q, _)| q);
    quality("application/json") > quality("text/html")
}

pub(super) fn manifest(control: &ControlPlane) -> HttpOut {
    let options = &control.jobs.options;
    HttpOut::json(
        200,
        &json!({
            "service": "GooseDB", "version": env!("CARGO_PKG_VERSION"), "dialect": "goose",
            "read_only": options.read_only, "dry_run": true,
            "endpoints": {
                "query": "POST /api/v1/query", "jobs": "POST /api/v1/jobs",
                "tables": "GET /api/v1/tables", "local_files": "GET /api/v1/local-files",
                "describe": "GET /api/v1/tables/{name}",
                "sample": "GET /api/v1/tables/{name}/sample", "functions": "GET /api/v1/functions"
            },
            "limits": {
                "timeout_ms": options.default_timeout_ms, "max_scan_bytes": options.default_max_scan_bytes,
                "default_max_rows": DEFAULT_ROWS
            }
        }),
    )
}

pub(super) fn link(control: &ControlPlane, url: String) -> Value {
    json!({
        "method": "GET", "url": url,
        "headers": {"Accept": "application/json", "X-Goose-Coordinator-Id": control.jobs.coordinator_id()}
    })
}

fn poll(control: &ControlPlane, id: &str, limit: usize) -> Value {
    let mut url = format!("/api/v1/jobs/{id}");
    if limit != DEFAULT_ROWS {
        url.push_str(&format!("?limit={limit}"));
    }
    let mut next = link(control, url);
    next["wait_ms"] = json!(1000);
    next
}

pub(super) fn results_link(control: &ControlPlane, id: &str, offset: usize, limit: usize) -> Value {
    link(
        control,
        format!("/api/v1/jobs/{id}/results?offset={offset}&limit={limit}"),
    )
}

pub(super) fn status(req: &ParsedHttpRequest, control: &ControlPlane, job: JobRecord) -> HttpOut {
    #[derive(Serialize)]
    struct Status {
        #[serde(flatten)]
        job: JobRecord,
        #[serde(skip_serializing_if = "Option::is_none")]
        next: Option<Value>,
    }
    let limit = page_limit(req.query.get("limit").and_then(|n| n.parse().ok()));
    let next = match job.state {
        JobState::Queued | JobState::Provisioning | JobState::Running => {
            Some(poll(control, &job.job_id, limit))
        }
        JobState::Succeeded if job.result_uri.as_deref() != Some("stream://consumed") => {
            Some(results_link(control, &job.job_id, 0, limit))
        }
        _ => None,
    };
    HttpOut::json(200, &Status { job, next })
}

impl ParsedHttpRequest {
    pub(super) fn api_error(&self, err: &ControlError) -> HttpOut {
        self.api_error_with_status(err.code.http_status(), err)
    }

    pub(super) fn api_error_with_status(&self, status: u16, err: &ControlError) -> HttpOut {
        if self.path == PATH {
            compact_error(status, err)
        } else {
            HttpOut::error_with_status(status, err)
        }
    }
}

pub fn error(err: &ControlError) -> HttpOut {
    let status = match err.code {
        ErrorCode::Transport => 503,
        code => code.http_status(),
    };
    compact_error(status, err)
}

fn compact_error(status: u16, err: &ControlError) -> HttpOut {
    let code = err.code;
    let action = match code {
        ErrorCode::AuthRequired => "Supply a bearer token.",
        ErrorCode::AccessDenied => "Check permissions and tenant.",
        ErrorCode::MemoryLimitExceeded | ErrorCode::Timeout => "Reduce the query workload.",
        ErrorCode::Internal | ErrorCode::DataCorruption => "Contact the server operator.",
        _ if code.is_retryable() => "Retry after a delay.",
        _ => "Check the request and SQL before resubmitting.",
    };
    // Keep the diagnostic only. Cause frames contain internal source locations.
    let message = goose_io::redact_uri_in_text(&err.message);
    let line = message
        .lines()
        .next()
        .filter(|s| !s.contains(".rs:"))
        .unwrap_or(code.as_str());
    let (message, hint) = line.split_once(". Did you mean '").unwrap_or((line, ""));
    let hint = hint.split_once("'?").map(|(name, _)| name);
    let message = message.split(" in scope [").next().unwrap_or(message);
    let mut detail = json!({
        "code": code.as_str(),
        "retryable": code.is_retryable(), "next_action": action
    });
    if let Some(site) = &err.sql_location {
        detail["location"] = json!(site.primary);
    }
    if let Some(name) = hint.filter(|s| s.len() <= 256 && json!(s).to_string().len() <= 512) {
        detail["suggestions"] = json!([name]);
    }
    // Bound the wire representation, including JSON escaping and optional fields.
    let mut message = &message[..message.floor_char_boundary(MAX_ERROR_BYTES)];
    let response = loop {
        detail["message"] = json!(message);
        let response = HttpOut::json(status, &json!({"error": detail}));
        if response.body.len() <= MAX_ERROR_BYTES {
            break response;
        }
        message = &message[..message.floor_char_boundary(message.len() / 2)];
    };
    if status == 429 {
        response.with_header("Retry-After", "1")
    } else {
        response
    }
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum Include {
    Plan,
    Profile,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryRequest {
    #[serde(default, with = "crate::jobs::OriginDef")]
    write_origin: goose_ir::WriteOriginWire,
    sql: String,
    #[serde(default)]
    dry_run: bool,
    #[serde(default)]
    params: BTreeMap<String, Value>,
    workspace: Option<Box<serde_json::value::RawValue>>,
    #[serde(default)]
    limits: JobLimits,
    wait_ms: Option<u64>,
    max_rows: Option<usize>,
    #[serde(default)]
    include: Vec<Include>,
}

pub(super) async fn run(
    req: &ParsedHttpRequest,
    control: &ControlPlane,
    started: Instant,
) -> HttpOut {
    execute(req, control, started)
        .await
        .unwrap_or_else(|e| error(&e))
}

async fn execute(
    req: &ParsedHttpRequest,
    control: &ControlPlane,
    started: Instant,
) -> exn::Result<HttpOut, ControlError> {
    let options: QueryRequest = serde_json::from_slice(&req.body)
        .map_err(|e| ControlError::invalid_sql(format!("Invalid query request: {e}")))?;
    let limit = page_limit(options.max_rows);
    let mut request = JobRequest {
        sql: options.sql,
        write_origin: options.write_origin,
        params: options.params,
        limits: options.limits,
        ..Default::default()
    }
    .with_remote_workspace(options.workspace)?;
    request.limits.timeout_ms = request_timeout_ms(req, request.limits.timeout_ms);
    let ctrl = control.clone();
    if options.dry_run {
        return spawn_checked("Query planning failed", move || {
            let preview = ctrl.jobs.dry_run(&ctrl, request)?;
            let schema: Vec<_> = crate::catalog::schema_to_field_dtos(&preview.schema)
                .iter()
                .map(|field| json!({"name": field.name, "type": sql_type(&field.data_type)}))
                .collect();
            let build = |summary: &str| {
                HttpOut::json(
                    200,
                    &json!({
                        "dry_run": true, "schema": schema, "read_only": preview.read_only,
                        "estimated_scan_bytes": preview.bytes, "estimated_rows": preview.rows,
                        "plan_summary": summary
                    }),
                )
            };
            let response = build(&preview.summary);
            if response.body.len() <= MAX_PAGE_BYTES {
                return Ok(response);
            }
            let empty = build("");
            if empty.body.len() > MAX_PAGE_BYTES {
                exn::bail!(ControlError::invalid_sql(
                    "Query schema exceeds the page limit"
                ));
            }
            let mut lo = 0usize;
            let mut hi = preview.summary.len();
            let mut best = empty;
            while lo < hi {
                let mid = preview
                    .summary
                    .floor_char_boundary(lo + (hi - lo).div_ceil(2));
                if mid == lo {
                    break;
                }
                let candidate = build(preview.summary[..mid].trim_end());
                if candidate.body.len() <= MAX_PAGE_BYTES {
                    best = candidate;
                    lo = mid;
                } else {
                    hi = mid - 1;
                }
            }
            Ok(best)
        })
        .await;
    }
    let wait_ms = request
        .limits
        .timeout_ms
        .into_iter()
        .chain(control.jobs.options.default_timeout_ms)
        .chain(control.principal.quota.max_timeout_ms)
        .fold(options.wait_ms.unwrap_or(5_000).min(30_000), u64::min);
    let mut job = spawn_checked("Query submission failed", move || {
        ctrl.jobs.submit(ctrl.clone(), request)
    })
    .await?;
    let wait = Duration::from_millis(wait_ms).saturating_sub(started.elapsed());
    if !wait.is_zero() && !job.state.terminal() {
        job = control
            .jobs
            .wait(&job.job_id, wait)
            .await
            .ok_or_else(|| ControlError::expired("Job expired"))?;
    }
    if !job.state.terminal() {
        return Ok(HttpOut::json(
            202,
            &json!({
                "job_id": job.job_id, "state": job.state, "next": poll(control, &job.job_id, limit)
            }),
        ));
    }
    if job.state != JobState::Succeeded {
        return Err(super::jobs::failed_job_error(&job, "Query failed").into());
    }
    let ctrl = control.clone();
    spawn_checked("Query result failed", move || {
        let mut body = json!({
            "job_id": job.job_id, "state": job.state,
            "columns": job.columns.iter().map(|f| &f.name).collect::<Vec<_>>(),
            "types": job.columns.iter().map(|f| sql_type(&f.data_type)).collect::<Vec<_>>(),
            "stats": {
                "elapsed_ms": job.wall_ms, "rows_scanned": job.progress.rows_scanned,
                "bytes_scanned": job.bytes_scanned, "total_rows": job.total_rows
            },
            "rows": [], "truncated": false,
            "next": results_link(&ctrl, &job.job_id, job.total_rows, limit)
        });
        if options.include.contains(&Include::Plan) {
            body["plan"] = json!(job.physical_plan);
        }
        if options.include.contains(&Include::Profile) {
            body["profile"] = json!(job.profile);
        }
        // Reserve the largest possible continuation URL and always make progress on a wide row.
        let budget = MAX_PAGE_BYTES.saturating_sub(body.to_string().len());
        let rows = ctrl
            .jobs
            .data(&job)
            .and_then(|data| data.json_page(0, limit, Some(budget)))
            .map_err(|e| match e {
                PageError::Expired => ControlError::expired("Results expired"),
                PageError::Io(message) => ControlError::internal(message),
            })?;
        if rows.len() < job.total_rows {
            body["truncated"] = json!(true);
            body["next"] = results_link(&ctrl, &job.job_id, rows.len(), limit);
        } else {
            body.as_object_mut().unwrap().remove("next");
        }
        body["rows"] = Value::Array(rows.into_iter().map(Value::Array).collect());
        Ok(HttpOut::json(200, &body))
    })
    .await
}

fn sql_type(name: &str) -> &str {
    match name {
        "INT8" => "TINYINT",
        "INT16" => "SMALLINT",
        "INT32" => "INTEGER",
        "INT64" => "BIGINT",
        "FLOAT32" => "REAL",
        "FLOAT64" => "DOUBLE",
        "UTF8" => "VARCHAR",
        other => other,
    }
}
