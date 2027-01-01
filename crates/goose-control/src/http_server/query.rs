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

use std::time::Duration;

use serde::Serialize;
use serde_json::Value;
use serde_json::json;

use crate::ControlError;
use crate::ControlPlane;
use crate::JobRecord;
use crate::JobRequest;
use crate::JobState;
use crate::catalog::sql_type;
use crate::http_server::HttpOut;
use crate::http_server::ParsedHttpRequest;
use crate::http_server::request_timeout_ms;
use crate::http_server::spawn_checked;
use crate::jobs::PageError;
use crate::jobs::QueryInclude;
use crate::jobs::SubmissionOptions;
use crate::jobs::format::Format;

pub(crate) const PATH: &str = "/api/v1/query";
pub(crate) const MAX_WAIT_MS: u64 = 30_000;
const TIMEOUT_WAIT_GRACE_MS: u64 = 250;
const DEFAULT_ROWS: usize = 1_000;
const MAX_PAGE_BYTES: usize = 1024 * 1024;
const MAX_QUERY_ERROR_BYTES: usize = 1023;

fn page_limit(limit: Option<usize>) -> usize {
    limit
        .unwrap_or(DEFAULT_ROWS)
        .clamp(1, crate::jobs::CHUNK_ROWS)
}

pub(crate) fn prefers_json(req: &ParsedHttpRequest) -> bool {
    let Some(accept) = req.headers.get("accept") else {
        return false;
    };
    let ranges = Format::accept_ranges(accept);
    let quality = |media| Format::preference(&ranges, media).map_or(0, |(_, q, _)| q);
    quality("application/json") > quality("text/html")
}

pub(crate) fn manifest(control: &ControlPlane) -> HttpOut {
    let options = &control.jobs.options;
    HttpOut::json(
        200,
        &json!({
            "service": "GooseDB", "version": env!("CARGO_PKG_VERSION"), "dialect": "goose",
            "read_only": options.read_only, "dry_run": true,
            "endpoints": {
                "query": "POST /api/v1/query", "jobs": "POST /api/v1/jobs"
            },
            "limits": {
                "timeout_ms": options.default_timeout_ms, "max_scan_bytes": options.default_max_scan_bytes,
                "default_max_rows": DEFAULT_ROWS
            }
        }),
    )
}

fn link(control: &ControlPlane, url: String) -> Value {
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

pub(crate) fn results_link(control: &ControlPlane, id: &str, offset: usize, limit: usize) -> Value {
    link(
        control,
        format!("/api/v1/jobs/{id}/results?offset={offset}&limit={limit}"),
    )
}

pub(crate) fn status(req: &ParsedHttpRequest, control: &ControlPlane, job: JobRecord) -> HttpOut {
    #[derive(Serialize)]
    struct Status {
        #[serde(flatten)]
        job: JobRecord,
        #[serde(skip_serializing_if = "Option::is_none")]
        next: Option<Value>,
    }
    let limit = page_limit(req.query.get("limit").and_then(|n| n.parse().ok()));
    let next = match job.state {
        JobState::Queued | JobState::Running => Some(poll(control, &job.job_id, limit)),
        JobState::Succeeded if job.result_uri.as_deref() != Some("stream://consumed") => {
            Some(results_link(control, &job.job_id, 0, limit))
        }
        _ => None,
    };
    HttpOut::json(200, &Status { job, next })
}

impl ParsedHttpRequest {
    pub(crate) fn api_error(&self, err: &ControlError) -> HttpOut {
        self.api_error_with_status(err.code.http_status(), err)
    }

    pub(crate) fn api_error_with_status(&self, status: u16, err: &ControlError) -> HttpOut {
        if self.path == PATH {
            HttpOut::error_with_budget(status, err, MAX_QUERY_ERROR_BYTES)
        } else {
            HttpOut::error_with_status(status, err)
        }
    }
}

pub fn error(err: &ControlError) -> HttpOut {
    HttpOut::error_with_budget(err.code.http_status(), err, MAX_QUERY_ERROR_BYTES)
}

pub(crate) fn parse_submission(
    req: &ParsedHttpRequest,
    control: &ControlPlane,
    tenant: goose_ir::TenantTag,
) -> exn::Result<(JobRequest, SubmissionOptions), ControlError> {
    let wire: crate::jobs::JobEnvelope = serde_json::from_slice(&req.body)
        .map_err(|e| ControlError::invalid_request(format!("Invalid query request: {e}")))?;
    let (mut request, options) = wire.into_request()?;
    if let Some(raw_key) = req.headers.get("idempotency-key") {
        let key = raw_key.trim();
        if key.is_empty() {
            exn::bail!(ControlError::invalid_request(
                "Idempotency-Key header must not be empty"
            ));
        }
        if let Some(body_key) = &request.idempotency_key
            && body_key != key
        {
            exn::bail!(ControlError::invalid_request(
                "Conflicting Idempotency-Key header and body idempotency_key"
            ));
        }
        request.idempotency_key = Some(key.to_owned());
    }
    let wrong_coordinator = req
        .headers
        .get("x-goose-coordinator-id")
        .is_some_and(|scope| !control.jobs.in_scope(scope));
    if wrong_coordinator && !request.inputs.is_empty() {
        exn::bail!(ControlError::conflict(
            "Job inputs belong to another coordinator"
        ));
    }
    request.limits.timeout_ms = request_timeout_ms(req, request.limits.timeout_ms);
    request.tenant = tenant;
    Ok((request, options))
}

fn effective_timeout_wait_ms(request: &JobRequest, control: &ControlPlane) -> Option<u64> {
    let workspace_timeout = request
        .workspace
        .as_ref()
        .and_then(|spec| goose_session::context::workspace_limits(spec).timeout_ms);
    request
        .limits
        .timeout_ms
        .into_iter()
        .chain(workspace_timeout)
        .chain(control.jobs.options.default_timeout_ms)
        .chain(control.principal.quota.max_timeout_ms)
        .chain(request.sandbox.timeout_ms)
        .min()
        .map(|t| t.saturating_add(TIMEOUT_WAIT_GRACE_MS))
}

pub(crate) fn effective_wait_ms(
    requested: Option<u64>,
    default_ms: u64,
    request: &JobRequest,
    control: &ControlPlane,
) -> u64 {
    let base = requested.unwrap_or(default_ms).min(MAX_WAIT_MS);
    let timeout_bound = effective_timeout_wait_ms(request, control);
    timeout_bound.map_or(base, |bound| base.min(bound))
}

pub(crate) async fn run_dry_run(
    control: &ControlPlane,
    request: JobRequest,
) -> exn::Result<HttpOut, ControlError> {
    let ctrl = control.clone();
    spawn_checked(&control.global, "Query planning failed", move || {
        let default_stage_execution_mode = ctrl
            .catalog
            .read_session()
            .config()
            .stage_execution_mode
            .as_str();
        let preview = ctrl.jobs.dry_run(&ctrl, request)?;
        let schema: Vec<_> = crate::catalog::schema_to_field_dtos(&preview.schema)
            .iter()
            .map(|field| {
                json!({
                    "name": field.name,
                    "type": sql_type(&field.data_type),
                    "nullable": field.nullable,
                })
            })
            .collect();
        let build = |summary: &str| {
            HttpOut::json(
                200,
                &json!({
                    "dry_run": true, "schema": schema, "read_only": preview.read_only,
                    "estimated_scan_bytes": preview.bytes, "estimated_rows": preview.rows,
                    "plan_summary": summary,
                    "default_stage_execution_mode": default_stage_execution_mode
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
    .await
}

pub(crate) async fn run(
    req: &ParsedHttpRequest,
    control: &ControlPlane,
    tenant: goose_ir::TenantTag,
    started_ns: u64,
) -> HttpOut {
    execute(req, control, tenant, started_ns)
        .await
        .unwrap_or_else(|e| error(&e))
}

async fn execute(
    req: &ParsedHttpRequest,
    control: &ControlPlane,
    tenant: goose_ir::TenantTag,
    started_ns: u64,
) -> exn::Result<HttpOut, ControlError> {
    let (request, options) = parse_submission(req, control, tenant)?;
    if crate::jobs::is_stream_result_mode(request.result_mode.as_deref()) {
        exn::bail!(ControlError::invalid_request(
            "Streaming result_mode is only supported on POST /api/v1/jobs"
        ));
    }
    let limit = page_limit(options.max_rows);
    if options.dry_run {
        return run_dry_run(control, request).await;
    }
    // Synchronous `/api/v1/query` waits until completion (bounded by the effective query execution
    // timeout + grace) when `wait_ms` is omitted; an explicit `wait_ms` preserves short-poll `202`.
    let wait_budget = match request.wait_ms {
        Some(ms) => Some(Duration::from_millis(effective_wait_ms(
            Some(ms),
            0,
            &request,
            control,
        ))),
        None => effective_timeout_wait_ms(&request, control).map(Duration::from_millis),
    };
    let ctrl = control.clone();
    let mut job = spawn_checked(&control.global, "Query submission failed", move || {
        ctrl.jobs.submit(ctrl.clone(), request)
    })
    .await?;
    let elapsed = Duration::from_nanos(control.global.monotonic_ns().saturating_sub(started_ns));
    if !job.state.terminal() {
        let remaining = wait_budget.map(|budget| budget.saturating_sub(elapsed));
        if remaining.is_none_or(|wait| !wait.is_zero()) {
            job = control
                .jobs
                .wait_optional(&job.job_id, remaining)
                .await
                .ok_or_else(|| ControlError::expired("Job expired"))?;
        }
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
        return Err(crate::http_server::jobs::failed_job_error(&job, "Query failed").into());
    }
    let ctrl = control.clone();
    spawn_checked(&control.global, "Query result failed", move || {
        let mut body = json!({
            "job_id": job.job_id, "state": job.state,
            "columns": job.columns.iter().map(|f| &f.name).collect::<Vec<_>>(),
            "types": job.columns.iter().map(|f| sql_type(&f.data_type)).collect::<Vec<_>>(),
            "stats": {
                "elapsed_ms": job.wall_ms, "rows_scanned": job.progress.rows_scanned,
                "bytes_scanned": job.bytes_scanned, "total_rows": job.total_rows,
                "result_cache_hit": job.result_cache_hit
            },
            "rows": [], "truncated": false,
            "next": results_link(&ctrl, &job.job_id, job.total_rows, limit)
        });
        if options.include.contains(&QueryInclude::Plan) {
            body["plan"] = json!(job.physical_plan);
        }
        if options.include.contains(&QueryInclude::Profile) {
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
