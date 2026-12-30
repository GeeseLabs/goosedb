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
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use serde_json::json;

use crate::ControlError;
use crate::ControlPlane;
use crate::JobRecord;
use crate::JobState;
use crate::http_protocol::spawn_control_checked;
use crate::http_server::HttpOut;
use crate::http_server::ParsedHttpRequest;
use crate::http_server::query;
use crate::http_server::spawn_checked;
use crate::jobs::PageError;
use crate::jobs::format::Encoder;
use crate::jobs::format::Format;
use crate::jobs::format::JsonWindow;
use crate::jobs::format::schema_header;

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
    next: Option<(usize, Value)>,
}
/// Encodes a result window on a blocking thread.
fn spawn_result_stream(
    global: &Arc<goose_ir::GlobalContext>,
    source: crate::jobs::ResultData,
    format: Format,
    window: Window,
    schema_line: Option<Vec<crate::FieldDto>>,
) -> crate::jobs::live::Body {
    spawn_chunk_producer(global, move |writer| {
        stream_results(source, format, window, schema_line, writer)
    })
}

/// Runs `produce` on a blocking thread. Any failure, including a panic, reaches the response as
/// a stream error, so the client never receives a truncated body terminated as if complete.
pub fn spawn_chunk_producer<E>(
    global: &Arc<goose_ir::GlobalContext>,
    produce: impl FnOnce(ChunkWriter) -> Result<(), E> + Send + 'static,
) -> crate::jobs::live::Body
where
    E: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let (send, recv) = asyncband::mpsc::bounded(2);
    crate::spawn_blocking(global, move || {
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
    schema_line: Option<Vec<crate::FieldDto>>,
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
            next: window.next,
        }),
    )?;
    if let Some(fields) = schema_line {
        encoder.schema_line(&fields)?;
    }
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

/// Whether the client opted into first-line NDJSON schema framing when the schema exceeds the
/// response header limit.
fn accepts_first_line_schema(req: &ParsedHttpRequest) -> bool {
    req.headers.get("x-goose-schema-framing").is_some_and(|v| {
        v.split(',')
            .any(|part| part.trim().eq_ignore_ascii_case("first-line"))
    })
}

/// Tells the client where to find the column types of an NDJSON result.
fn with_schema(out: HttpOut, header: Option<String>, first_line_schema: bool) -> HttpOut {
    let out = out.with_vary("X-Goose-Schema-Framing");
    match header {
        Some(header) => out.with_header("X-Goose-Schema", header),
        None if first_line_schema => out.with_header("X-Goose-Schema-Framing", "first-line"),
        None => out,
    }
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
        let first_line_schema = accepts_first_line_schema(req);
        use crate::jobs::live::Attachment;
        match output.attach_with_schema_framing(format, first_line_schema) {
            Attachment::Attached(body, guard) => {
                let out = HttpOut::streamed(format.media(), body, Some(guard));
                return match output.schema() {
                    Some(fields) if format == Format::Ndjson => with_schema(
                        out,
                        schema_header(&fields, first_line_schema),
                        first_line_schema,
                    ),
                    _ => out,
                };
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
    };
    let first_line_schema = accepts_first_line_schema(req);
    let header =
        (format == Format::Ndjson).then(|| schema_header(&record.columns, first_line_schema));
    let schema_line =
        (first_line_schema && matches!(header, Some(None))).then(|| record.columns.clone());
    let manager = control.jobs.clone();
    let source = match spawn_checked(&control.global, "Result fetch failed", move || {
        manager.data(&record).map_err(|e| exn::Exn::new(e.into()))
    })
    .await
    {
        Ok(s) => s,
        Err(e) => return HttpOut::error(&e),
    };
    let body = spawn_result_stream(&control.global, source, format, window, schema_line);
    let out = HttpOut::streamed(format.media(), body, None);
    match header {
        Some(header) => with_schema(out, header, first_line_schema),
        None => out,
    }
}

pub(crate) async fn route(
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
                let mut j =
                    match spawn_checked(&control.global, "Job submission failed", move || {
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
                let include_internal = req
                    .query
                    .get("include_internal")
                    .is_some_and(|v| matches!(v.as_str(), "1" | "true" | "yes"));
                let (mut jobs, total) = control.jobs.store.list_before(
                    state,
                    limit + 1,
                    explicit_tenant,
                    (!control.principal.scopes.contains("cluster:admin"))
                        .then_some(control.principal.subject.as_str()),
                    cursor,
                    include_internal,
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
        }
        let op = match (req.method.as_str(), segments.next(), segments.next()) {
            ("GET", None, None) => Operation::Status,
            ("DELETE", None, None) => Operation::Cancel,
            ("GET", Some("profile"), None) => Operation::Profile,
            ("GET", Some("results"), None) => Operation::Results,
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
            match control
                .io_pool
                .run(tenant.clone(), move || store.get(&id))
                .await
            {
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
                let jobs = control.jobs.clone();
                match spawn_control_checked(control, tenant, "Cancel task failed", move || {
                    jobs.cancel_job(&j.job_id)
                })
                .await
                {
                    Ok(j) => HttpOut::json(200, &control.jobs.live_record(j)),
                    Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => {
                        HttpOut::not_found(&e.message)
                    }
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
        }
    }
}
