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

use std::io::Write;
use std::time::Duration;

use serde_json::Value;
use serde_json::json;

use super::HttpOut;
use super::ParsedHttpRequest;
use super::query;
use super::spawn_checked;
use crate::ControlError;
use crate::ControlPlane;
use crate::JobRecord;
use crate::JobState;
use crate::http_protocol::spawn_control_checked;
use crate::jobs::PageError;
use crate::jobs::format::Encoder;
use crate::jobs::format::Format;
use crate::jobs::format::JsonWindow;
use crate::jobs::view::ResultQueryRequest;

fn error(code: u16, message: impl ToString) -> HttpOut {
    let message = goose_io::redact_uri_in_text(&message.to_string());
    if code == 404 {
        return HttpOut::not_found(message);
    }
    let error_code = match code {
        400 | 405 | 406 => goose_ir::ErrorCode::InvalidRequest,
        403 => goose_ir::ErrorCode::AccessDenied,
        409 => goose_ir::ErrorCode::Conflict,
        410 => goose_ir::ErrorCode::Expired,
        _ => goose_ir::ErrorCode::Internal,
    };
    HttpOut::error_with_status(code, &ControlError::new(error_code, message))
}
fn number(req: &ParsedHttpRequest, key: &str, default: usize) -> exn::Result<usize, ControlError> {
    req.query
        .get(key)
        .map(|s| {
            s.parse()
                .map_err(|_| exn::Exn::new(ControlError::invalid_request(format!("Invalid {key}"))))
        })
        .unwrap_or(Ok(default))
}
pub struct ChunkWriter(asyncband::mpsc::BoundedSender<crate::jobs::live::Packet>);
impl Write for ChunkWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = buf.len().min(64 * 1024);
        if n > 0 {
            crate::jobs::live::blocking_send_packet(
                &tokio::runtime::Handle::current(),
                &self.0,
                Ok(crate::jobs::live::ResultChunk::Data(buf[..n].to_vec())),
            )?;
        }
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
struct Window {
    offset: usize,
    rows: usize,
    index: usize,
    count: usize,
    total_rows: Option<usize>,
    source_total_rows: Option<usize>,
    next: Option<(usize, Value)>,
}
/// Encodes a result window on a blocking thread.
fn spawn_result_stream(
    source: crate::jobs::ResultData,
    format: Format,
    window: Window,
) -> crate::jobs::live::Body {
    spawn_chunk_producer(move |writer| stream_results(source, format, window, writer))
}

/// Runs `produce` on a blocking thread. Any failure, including a panic, reaches the response as
/// a stream error, so the client never receives a truncated body terminated as if complete.
pub fn spawn_chunk_producer<E>(
    produce: impl FnOnce(ChunkWriter) -> Result<(), E> + Send + 'static,
) -> crate::jobs::live::Body
where
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let (send, recv) = asyncband::mpsc::bounded(2);
    crate::spawn_blocking(move || {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            produce(ChunkWriter(send.clone()))
        }));
        let error = match outcome {
            Ok(Ok(())) => return,
            Ok(Err(e)) => std::io::Error::other(e),
            Err(_) => std::io::Error::other("Result encoder panicked"),
        };
        let _ = crate::jobs::live::blocking_send_packet(
            &tokio::runtime::Handle::current(),
            &send,
            Err(error),
        );
    });
    recv
}

fn stream_results(
    data: crate::jobs::ResultData,
    format: Format,
    window: Window,
    writer: ChunkWriter,
) -> Result<(), PageError> {
    let mut encoder = Encoder::new(
        writer,
        &data.schema,
        format,
        Some(JsonWindow {
            index: window.index,
            count: window.count,
            rows: window.rows,
            total_rows: window.total_rows,
            source_total_rows: window.source_total_rows,
            next: window.next,
        }),
    )?;
    data.visit(window.offset, window.rows, |batch| encoder.push(&batch))?;
    encoder.finish()
}

pub(crate) fn failed_job_error(job: &JobRecord, default_message: &str) -> ControlError {
    let code = job
        .error_code
        .as_deref()
        .and_then(goose_ir::ErrorCode::from_str_name)
        .unwrap_or(goose_ir::ErrorCode::Internal);
    let message = job.error.as_deref().unwrap_or(default_message);
    let mut err = ControlError::new(code, message);
    err.sql_location = job.sql_location.clone();
    if let Some(envelope) = &job.error_envelope {
        if !envelope.suggestions.is_empty() {
            err.suggestions = envelope.suggestions.clone();
        }
        if !job.recovered_interrupted
            && let Some(hint) = &envelope.hint
        {
            err.hint = Some(hint.clone());
        }
    }
    if job.error_detail.is_some() || job.recovered_interrupted {
        let mut report = job
            .error_detail
            .as_deref()
            .map(|detail| detail.to_report(code, message))
            .unwrap_or_else(|| goose_ir::ErrorReport::new(code, message));
        if job.recovered_interrupted {
            report.retryable = false;
        }
        err = err.with_report(report);
    }
    err
}

fn ensure_materialized(record: &JobRecord, subject: &str) -> Result<(), HttpOut> {
    if record.result_uri.as_deref() == Some("stream://consumed") {
        return Err(error(410, "Result stream already consumed"));
    }
    if record.result_uri.as_deref() == Some("stream://pending")
        || record.state != JobState::Succeeded
    {
        return Err(error(
            409,
            format!("{subject} are available after the job succeeds"),
        ));
    }
    Ok(())
}

fn parse_optional_json<T: Default + serde::de::DeserializeOwned>(
    body: &[u8],
    label: &str,
) -> Result<T, HttpOut> {
    if body.is_empty() {
        return Ok(T::default());
    }
    serde_json::from_slice(body).map_err(|e| error(400, format!("Invalid {label} request: {e}")))
}

fn encode_ascii_json_header<T: serde::Serialize>(value: &T) -> Option<String> {
    const MAX_SCHEMA_HEADER_BYTES: usize = 64 * 1024;
    let raw = serde_json::to_string(value).ok()?;
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch.is_ascii() && !ch.is_ascii_control() {
            out.push(ch);
        } else {
            let mut buf = [0u16; 2];
            for unit in ch.encode_utf16(&mut buf) {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{unit:04x}");
            }
        }
        if out.len() > MAX_SCHEMA_HEADER_BYTES {
            return None;
        }
    }
    Some(out)
}

async fn results(
    req: &ParsedHttpRequest,
    control: &ControlPlane,
    mut record: JobRecord,
) -> HttpOut {
    if !record.state.terminal()
        && let Some(output) = control.jobs.live_output(&record.job_id)
    {
        let Some(format) =
            Format::negotiate(req.headers.get("accept")).filter(|f| *f != Format::Json)
        else {
            return error(406, "Unsupported live result format");
        };
        if ["offset", "chunk", "limit"]
            .iter()
            .any(|k| req.query.contains_key(*k))
        {
            return error(400, "Live results require an unwindowed stream");
        }
        let wait = match number(req, "wait_ms", 1_000) {
            Ok(n) => n.min(5_000),
            Err(e) => return error(400, e),
        };
        output.wait(Duration::from_millis(wait as u64)).await;
        use crate::jobs::live::Attachment;
        match output.attach(format) {
            Attachment::Attached(body, guard) => {
                let mut out = HttpOut::streamed(format.media(), body, Some(guard));
                if format == Format::Ndjson
                    && let Some(fields) = output.schema()
                    && let Some(header) = encode_ascii_json_header(&fields)
                {
                    out = out.with_header("X-Goose-Schema", header);
                }
                return out;
            }
            Attachment::AlreadyAttached => return error(409, "Result stream already attached"),
            Attachment::Pending | Attachment::Closed => {}
        }
    }
    // The first record was used to authorize this request. The job may have
    // failed or released its cursor between that read and our active lookup.
    if record.result_uri.as_deref() == Some("stream://pending") && !record.state.terminal() {
        let Some(current) = control.jobs.store.get(&record.job_id) else {
            return error(410, "Job expired");
        };
        if !current.state.terminal() {
            return HttpOut::json(202, &control.jobs.live_record(current));
        }
        record = current;
    }
    if record.result_uri.as_deref() == Some("stream://pending") && record.state.terminal() {
        return HttpOut::error(&failed_job_error(&record, "Result stream failed"));
    }
    if let Err(response) = ensure_materialized(&record, "Results") {
        return response;
    }
    let Some(format) = Format::negotiate(req.headers.get("accept")) else {
        return error(406, "Unsupported result format");
    };
    let chunk = match number(req, "chunk", 0) {
        Ok(k) => k,
        Err(e) => return error(400, e),
    };
    let count = record.total_rows.div_ceil(crate::jobs::CHUNK_ROWS);
    if chunk >= count.max(1) {
        return error(404, "Unknown result chunk");
    }
    if req.query.contains_key("chunk") && req.query.contains_key("offset") {
        return error(400, "Specify either chunk or offset");
    }
    let offset = match number(req, "offset", chunk * crate::jobs::CHUNK_ROWS) {
        Ok(offset) => offset.min(record.total_rows),
        Err(e) => return error(400, e),
    };
    let max = if req.query.contains_key("chunk") {
        crate::jobs::CHUNK_ROWS
    } else {
        record.total_rows
    };
    let limit = match number(req, "limit", max) {
        Ok(n) => n.min(max),
        Err(e) => return error(400, e),
    };
    let rows = limit.min(record.total_rows - offset);
    let end = offset + rows;
    let window = Window {
        offset,
        rows,
        next: (format == Format::Json && end < record.total_rows).then(|| {
            (
                end,
                query::results_link(control, &record.job_id, end, limit.max(1)),
            )
        }),
        index: offset / crate::jobs::CHUNK_ROWS,
        count,
        total_rows: None,
        source_total_rows: None,
    };
    let manager = control.jobs.clone();
    let source = match spawn_checked("Result fetch failed", move || {
        manager.data(&record).map_err(|e| exn::Exn::new(e.into()))
    })
    .await
    {
        Ok(s) => s,
        Err(e) => return HttpOut::error(&e),
    };
    HttpOut::streamed(
        format.media(),
        spawn_result_stream(source, format, window),
        None,
    )
}

pub(super) fn validate_workspace(req: &ParsedHttpRequest, control: &ControlPlane) -> HttpOut {
    let Ok(value) = serde_json::from_slice::<&serde_json::value::RawValue>(&req.body) else {
        return error(400, "Expected workspace text or object");
    };

    match crate::jobs::parse_remote_workspace(value) {
        Ok(spec) => {
            if let Err(err) = control.authorize_workspace(&spec) {
                return HttpOut::error(&err);
            }
            let overlay = control.session_overlay();
            let session = overlay.catalog.read_session();
            let mut mode = session.config().stage_execution_mode.as_str();
            let declarations = {
                if let Err(error) = session
                    .validate_workspace(&spec, &goose_io::workspace::TrustPosture::RemoteUntrusted)
                {
                    return HttpOut::error(&ControlError::from_dataframe(error));
                }
                mode = spec
                    .defaults
                    .stage_execution_mode
                    .as_deref()
                    .unwrap_or(mode);
                spec.catalogs.len() + spec.auth.len() + spec.tables.len() + spec.views.len()
            };
            let mut body = serde_json::json!({
                "declarations": declarations,
                "default_stage_execution_mode": mode,
            });
            body["digest"] = json!(spec.canonical_digest());
            let plan = spec.redacted();
            if plan.auth.is_empty()
                && let Ok(text) = goose_io::workspace::to_string(
                    &plan,
                    goose_io::workspace::WorkspaceFormat::Toml,
                )
            {
                body["formatted"] = json!(text);
            }
            let mounts = plan
                .catalogs
                .iter()
                .map(|(name, catalog)| {
                    let value = json!(catalog);
                    let tables = value["dataset"]
                        .as_str()
                        .and_then(|dataset| goose_sample::sample_dataset_tables(dataset).ok());
                    json!({
                        "name": name,
                        "kind": value["type"],
                        "uri": value["uri"].as_str().unwrap_or_default(),
                        "auth": value["auth"].as_str().unwrap_or("none"),
                        "tables": tables,
                        "deferred_fields": []
                    })
                })
                .collect::<Vec<_>>();
            let secrets = plan
                .auth
                .iter()
                .map(|(name, auth)| {
                    let value = json!(auth);
                    json!({
                        "name": name,
                        "kind": value["type"],
                        "scope": value["scope"],
                        "sources": [],
                        "deferred_fields": []
                    })
                })
                .collect::<Vec<_>>();
            body["plan"] =
                json!({"catalog":plan.defaults.catalog,"mounts":mounts,"secrets":secrets});
            HttpOut::json(200, &body)
        }
        Err(e) => HttpOut::error(&e),
    }
}

pub(super) async fn route(
    req: &ParsedHttpRequest,
    control: &ControlPlane,
    tenant: goose_ir::TenantTag,
    explicit_tenant: Option<&str>,
) -> HttpOut {
    let path = req.path.strip_prefix("/api/v1/jobs").unwrap_or(&req.path);
    let wrong_coordinator = req
        .headers
        .get("x-goose-coordinator-id")
        .is_some_and(|scope| !control.jobs.in_scope(scope));
    if path.is_empty() {
        match req.method.as_str() {
            "POST" => {
                let (q, options) = match query::parse_submission(req, control, tenant.clone()) {
                    Ok(parsed) => parsed,
                    Err(e) => return HttpOut::error(&e),
                };
                if options.dry_run {
                    return query::run_dry_run(control, q)
                        .await
                        .unwrap_or_else(|e| HttpOut::error(&e));
                }
                let default_wait = if crate::jobs::is_stream_result_mode(q.result_mode.as_deref()) {
                    0
                } else {
                    1_000
                };
                let wait = query::effective_wait_ms(q.wait_ms, default_wait, &q, control);
                let ctrl = control.clone();
                let mut j = match spawn_checked("Job submission failed", move || {
                    ctrl.jobs.submit(ctrl.clone(), q)
                })
                .await
                {
                    Ok(j) => j,
                    Err(e) => return HttpOut::error(&e),
                };
                if wait > 0 {
                    let Some(record) = control
                        .jobs
                        .wait(&j.job_id, Duration::from_millis(wait))
                        .await
                    else {
                        return error(410, "Job expired");
                    };
                    j = record;
                }
                HttpOut::json(
                    if j.state.terminal() { 200 } else { 202 },
                    &control.jobs.live_record(j),
                )
            }
            "GET" => {
                let state = match req
                    .query
                    .get("state")
                    .map(|v| serde_json::from_value(Value::String(v.to_ascii_uppercase())))
                    .transpose()
                {
                    Ok(s) => s,
                    Err(_) => return error(400, "Invalid state"),
                };
                let limit = match number(req, "limit", 50) {
                    Ok(n) => n.min(1000),
                    Err(e) => return error(400, e),
                };
                let cursor = req.query.get("cursor").map(String::as_str);
                if cursor.is_some_and(|id| !crate::jobs::is_valid_job_id(id)) {
                    return HttpOut::error(&ControlError::invalid_request("Invalid cursor"));
                }
                let (mut jobs, total) = control.jobs.store.list_before(
                    state,
                    limit + 1,
                    explicit_tenant,
                    (!control.principal.scopes.contains("cluster:admin"))
                        .then_some(control.principal.subject.as_str()),
                    cursor,
                );
                let more = jobs.len() > limit;
                jobs.truncate(limit);
                let jobs: Vec<_> = jobs
                    .into_iter()
                    .map(|j| control.jobs.live_record(j))
                    .collect();
                let next_cursor = jobs.last().filter(|_| more).map(|j| &j.job_id);
                let listing_scope = if control.jobs.state_id().is_some() {
                    "hot_cache"
                } else {
                    "memory"
                };
                HttpOut::json(
                    200,
                    &json!({
                        "total_count": total,
                        "returned_count": jobs.len(),
                        "truncated": more,
                        "next_cursor": next_cursor,
                        "jobs": jobs,
                        "listing_scope": listing_scope,
                    }),
                )
            }
            _ => error(405, "Unsupported method"),
        }
    } else {
        let mut segments = path.trim_start_matches('/').split('/');
        let Some(id) = segments.next().filter(|s| crate::jobs::is_valid_job_id(s)) else {
            return error(404, "Unknown job");
        };
        enum Operation {
            Status,
            Cancel,
            Profile,
            Results,
            QueryResults,
            ColumnStats,
        }
        let op = match (req.method.as_str(), segments.next(), segments.next()) {
            ("GET", None, None) => Operation::Status,
            ("DELETE", None, None) => Operation::Cancel,
            ("GET", Some("profile"), None) => Operation::Profile,
            ("GET", Some("results"), None) => Operation::Results,
            ("POST", Some("results"), None) => Operation::QueryResults,
            ("POST", Some("column-stats"), None) => Operation::ColumnStats,
            _ => return error(404, "Unknown job route"),
        };
        let durable = control.jobs.options.job_store_tier == crate::JobStoreTier::ObjectStore;
        if wrong_coordinator
            && !(durable
                && matches!(
                    op,
                    Operation::Status | Operation::Profile | Operation::Results
                ))
        {
            return error(409, "Job belongs to another coordinator");
        }
        let store = control.jobs.store.clone();
        let record = if matches!(op, Operation::Cancel)
            && let Some(hot_job) = control.jobs.hot_record(id)
        {
            Some(hot_job)
        } else if durable {
            let id = id.to_owned();
            match crate::spawn_control_io_blocking(move || store.get(&id)).await {
                Ok(job) => job,
                Err(e) => return error(500, e),
            }
        } else {
            store.get(id)
        };
        let Some(j) = record.filter(|record| {
            explicit_tenant.is_none_or(|tid| tid == record.tenant_id)
                && (control.principal.scopes.contains("cluster:admin")
                    || (!control.principal.subject.is_empty()
                        && record.owner_subject == control.principal.subject))
        }) else {
            return error(404, "Unknown job");
        };
        if wrong_coordinator && !j.state.terminal()
            || matches!(op, Operation::Cancel) && j.coordinator_id != control.jobs.coordinator_id
        {
            return error(409, "Job belongs to another coordinator");
        }
        match op {
            Operation::Status => {
                let wait = match number(req, "wait_ms", 0) {
                    Ok(n) => n.min(5_000),
                    Err(e) => return error(400, e),
                };
                if wait == 0 || j.state.terminal() {
                    return query::status(req, control, control.jobs.live_record(j));
                }
                match control
                    .jobs
                    .wait(id, Duration::from_millis(wait as u64))
                    .await
                {
                    Some(record) => query::status(req, control, record),
                    None => error(410, "Job expired"),
                }
            }
            Operation::Cancel => {
                let ctrl = control.clone();
                match spawn_control_checked("Cancel task failed", move || {
                    ctrl.jobs.cancel_job(&j.job_id)
                })
                .await
                {
                    Ok(j) => HttpOut::json(200, &control.jobs.live_record(j)),
                    Err(e) => HttpOut::error(&e),
                }
            }
            Operation::Profile => {
                let redacted = req
                    .query
                    .get("redacted")
                    .is_some_and(|v| matches!(v.as_str(), "1" | "true" | "yes"));
                let max_bytes = match number(req, "max_bytes", crate::profile_v1::DEFAULT_MAX_BYTES)
                {
                    Ok(n) => n.clamp(
                        crate::profile_v1::MIN_MAX_BYTES,
                        crate::profile_v1::HARD_MAX_BYTES,
                    ),
                    Err(e) => return error(400, e),
                };
                let live = control.jobs.live_record(j);
                let doc = crate::profile_v1::from_job_record(&live, redacted);
                match doc.to_ndjson_bounded(max_bytes) {
                    Ok(body) => HttpOut::ndjson(200, body).with_header(
                        "Content-Disposition",
                        format!("attachment; filename=\"{}.gprof.jsonl\"", live.job_id),
                    ),
                    Err(e) => error(500, e),
                }
            }
            Operation::Results => results(req, control, j).await,
            Operation::QueryResults => query_results(req, control, j).await,
            Operation::ColumnStats => query_column_stats(req, control, j).await,
        }
    }
}

async fn query_results(
    req: &ParsedHttpRequest,
    control: &ControlPlane,
    record: JobRecord,
) -> HttpOut {
    if let Err(response) = ensure_materialized(&record, "Results") {
        return response;
    }
    let Some(format) = Format::negotiate(req.headers.get("accept")) else {
        return error(406, "Unsupported result format");
    };
    let query: ResultQueryRequest = match parse_optional_json(&req.body, "result query") {
        Ok(q) => q,
        Err(response) => return response,
    };
    let source_total_rows = record.total_rows;
    let manager = control.jobs.clone();
    let id = record.job_id.clone();
    let (source, filtered_total, query) =
        match spawn_checked("Result query task failed", move || {
            manager
                .query_view(&record, &query.filters, query.sort.as_ref())
                .map(|(source, total)| (source, total, query))
        })
        .await
        {
            Ok(view) => view,
            Err(e) => return HttpOut::error(&e),
        };
    let count = filtered_total.div_ceil(crate::jobs::CHUNK_ROWS);
    let offset = query.offset.unwrap_or(0).min(filtered_total);
    let limit = query
        .limit
        .unwrap_or(filtered_total)
        .min(filtered_total.saturating_sub(offset));
    let end = offset + limit;
    let window = Window {
        offset,
        rows: limit,
        index: offset / crate::jobs::CHUNK_ROWS,
        count,
        total_rows: Some(filtered_total),
        source_total_rows: Some(source_total_rows),
        next: (format == Format::Json && end < filtered_total).then(|| {
            let mut next = query::link(control, format!("/api/v1/jobs/{id}/results"));
            next["method"] = json!("POST");
            next["headers"]["Content-Type"] = json!("application/json");
            next["body"] = json!({"offset": end, "limit": limit.max(1),
                "filters": query.filters, "sort": query.sort});
            (end, next)
        }),
    };
    HttpOut::streamed(
        format.media(),
        spawn_result_stream(source, format, window),
        None,
    )
}

async fn query_column_stats(
    req: &ParsedHttpRequest,
    control: &ControlPlane,
    record: JobRecord,
) -> HttpOut {
    if let Err(response) = ensure_materialized(&record, "Column stats") {
        return response;
    }
    let body: ResultQueryRequest = match parse_optional_json(&req.body, "column-stats") {
        Ok(b) => b,
        Err(response) => return response,
    };
    let manager = control.jobs.clone();
    // Sorting and paging do not change statistics for the full filtered result.
    let filters = body.filters;
    match spawn_checked("Column stats task failed", move || {
        manager.column_stats_filtered(&record, &filters)
    })
    .await
    {
        Ok(stats) => HttpOut::json(200, &stats),
        Err(e) => HttpOut::error(&e),
    }
}
