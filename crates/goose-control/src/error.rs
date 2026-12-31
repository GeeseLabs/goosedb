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

use std::fmt;

use exn::Exn;
use goose_distributed::DistributedError;
use goose_exec::ExecError;
use goose_io::IoError;
use goose_ir::ErrorCode;
use goose_ir::ErrorContext;
use goose_ir::ErrorFrame;
use goose_ir::ErrorReport;
use goose_ir::IrError;
use goose_session::SessionError;
use goose_sql::SqlError;
use goose_vector::report_from_exn_frame;

/// Structured execution origin metadata serialized in HTTP / job `error_detail`.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ErrorContextDto {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage_id: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator: Option<String>,
}

/// One redacted cause frame serialized in HTTP / job `error_detail`.
/// Internal Rust source file locations are intentionally omitted from wire DTOs.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ErrorFrameDto {
    pub code: String,
    pub message: String,
}

/// Additive structured error detail emitted on HTTP error bodies and failed `JobRecord`s.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ErrorDetailDto {
    pub category: String,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<ErrorContextDto>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub causes: Vec<ErrorFrameDto>,
    #[serde(default)]
    pub truncated: bool,
}

/// Canonical structured error envelope emitted across `/api/v1/jobs`, `/api/v1/query`,
/// and failed `JobRecord`s. Never includes internal Rust source paths.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ErrorEnvelope {
    pub code: String,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span: Option<std::ops::Range<usize>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub suggestions: Vec<String>,
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_action: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<ErrorDetailDto>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<std::ops::Range<usize>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql_location: Option<SqlLocation>,
}

impl ErrorEnvelope {
    pub fn from_control_error(status: u16, err: &ControlError) -> Self {
        let code = err.code;
        let retryable = err.is_retryable();
        let message = crate::http_protocol::sanitize_http_error_message(code, &err.message);
        let resource_not_found_hint = (status == 404 && code == ErrorCode::TableNotFound)
            .then(|| control_not_found_hint(&message))
            .flatten();
        let wire_code = if resource_not_found_hint.is_some() {
            "not_found".to_owned()
        } else {
            err.wire_code.unwrap_or(code.as_str()).to_owned()
        };
        let hint = err
            .hint
            .clone()
            .or_else(|| resource_not_found_hint.map(str::to_owned))
            .unwrap_or_else(|| crate::http_protocol::error_next_action(code, retryable).to_owned());
        let suggestions: Vec<String> = err
            .suggestions
            .iter()
            .filter(|s| !s.is_empty() && s.len() <= 256)
            .cloned()
            .collect();
        let reason = (status == 409).then(|| crate::http_protocol::conflict_reason(err).to_owned());
        let span = err.sql_location.as_ref().map(|site| site.primary.clone());
        let location = span.clone();
        let sql_location = err.sql_location.as_deref().cloned();
        let detail = Some(crate::http_protocol::sanitize_http_error_detail(
            err.error_detail(),
        ));
        Self {
            code: wire_code,
            message,
            span,
            hint: Some(hint.clone()),
            suggestions,
            retryable,
            reason,
            next_action: Some(hint),
            detail,
            location,
            sql_location,
        }
    }

    pub fn not_found(message: impl ToString) -> Self {
        let message = crate::http_protocol::sanitize_http_error_message(
            ErrorCode::TableNotFound,
            &message.to_string(),
        );
        let hint = control_not_found_hint(&message)
            .unwrap_or(DEFAULT_NOT_FOUND_HINT)
            .to_owned();
        Self {
            code: "not_found".to_owned(),
            message,
            span: None,
            hint: Some(hint.clone()),
            suggestions: Vec::new(),
            retryable: false,
            reason: None,
            next_action: Some(hint),
            detail: None,
            location: None,
            sql_location: None,
        }
    }
}

impl ErrorDetailDto {
    pub fn from_report(report: &ErrorReport) -> Self {
        let mut bounded = report.clone();
        bounded.message = goose_io::redact_uri_in_text(&bounded.message);
        for frame in &mut bounded.causes {
            frame.message = goose_io::redact_uri_in_text(&frame.message);
            frame.location = None;
        }
        bounded.enforce_bounds();
        let context = (!bounded.context.is_empty()).then(|| ErrorContextDto {
            query_id: bounded.context.query_id.clone(),
            stage_id: bounded.context.stage_id,
            attempt: bounded.context.attempt,
            worker_id: bounded.context.worker_id.clone(),
            operator: bounded.context.operator.clone(),
        });
        let causes = bounded
            .causes
            .iter()
            .map(|f| ErrorFrameDto {
                code: f.code.as_str().to_owned(),
                message: f.message.clone(),
            })
            .collect();
        Self {
            category: bounded.category.as_str().to_owned(),
            retryable: bounded.retryable,
            context,
            causes,
            truncated: bounded.truncated,
        }
    }

    pub fn to_report(&self, code: ErrorCode, message: impl Into<String>) -> ErrorReport {
        let mut report = ErrorReport::new(code, message);
        report.retryable = self.retryable;
        if let Some(ctx) = &self.context {
            report = report.with_context(ErrorContext {
                query_id: ctx.query_id.clone(),
                stage_id: ctx.stage_id,
                attempt: ctx.attempt,
                worker_id: ctx.worker_id.clone(),
                operator: ctx.operator.clone(),
            });
        }
        for frame in &self.causes {
            let frame_code = ErrorCode::from_str_name(&frame.code).unwrap_or(code);
            report.causes.push(ErrorFrame {
                code: frame_code,
                message: frame.message.clone(),
                location: None,
            });
        }
        report.truncated = self.truncated;
        report.enforce_bounds();
        report
    }
}

/// Byte ranges in the submitted SQL. Send positions so the terminal can draw
/// its own source excerpt without retaining that excerpt in job history.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SqlLocation {
    pub primary: std::ops::Range<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub related: Option<std::ops::Range<usize>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub types: Option<[String; 2]>,
}

impl SqlLocation {
    pub fn from_sql(err: &SqlError) -> Option<Self> {
        let range = |s: goose_ir::SourceSpan| s.start..s.end;
        Some(Self {
            primary: range(err.span?),
            related: err.related_span.map(range),
            types: err
                .conflicting_types
                .as_ref()
                .map(|t| [t[0].to_string(), t[1].to_string()]),
        })
    }

    pub(crate) fn remap(
        &mut self,
        mut map: impl FnMut(goose_ir::SourceSpan) -> goose_ir::SourceSpan,
    ) {
        for range in std::iter::once(&mut self.primary).chain(&mut self.related) {
            let span = map(goose_ir::SourceSpan {
                start: range.start,
                end: range.end,
            });
            *range = span.start..span.end;
        }
    }
}

/// Structured control-plane error carrying a typed `ErrorCode` across SQL, catalog,
/// execution, jobs, and HTTP.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlError {
    pub(crate) sql_location: Option<Box<SqlLocation>>,
    pub code: ErrorCode,
    /// Replaces the name of `code` on the wire, for a case that clients handle on its own.
    pub(crate) wire_code: Option<&'static str>,
    pub message: String,
    pub(crate) hint: Option<String>,
    pub(crate) suggestions: Vec<String>,
    pub report: Option<Box<ErrorReport>>,
}

const SCAN_BUDGET_CONTROL_HINT: &str = "Narrow the scan with predicates or LIMIT, raise limits.max_scan in Goosefile.toml (or --default-max-scan on 'goose serve' / SET sandbox_max_scan_bytes), or select a larger --profile.";
const DEFAULT_NOT_FOUND_HINT: &str = "Check the resource path or identifier.";
const WORKER_NOT_FOUND_HINT: &str = "Run 'goose flock workers' to inspect registered workers.";
const JOB_NOT_FOUND_HINT: &str = "Run 'goose job list' to inspect retained jobs.";
const UPLOAD_NOT_FOUND_HINT: &str =
    "Stage a new upload via POST /api/v1/uploads before referencing it.";
const RESULT_CHUNK_NOT_FOUND_HINT: &str =
    "Inspect the job record's chunk_count or total_rows before requesting result chunks.";

fn control_not_found_hint(message: &str) -> Option<&'static str> {
    if message == "Unknown worker"
        || (message.starts_with("Worker '")
            && (message.contains("is not registered")
                || message.contains("registration is stale")
                || message.contains("registration changed")
                || message.contains("not found")))
    {
        return Some(WORKER_NOT_FOUND_HINT);
    }
    if message == "Unknown job" || (message.starts_with("Job '") && message.contains("not found")) {
        return Some(JOB_NOT_FOUND_HINT);
    }
    if message == "Unknown upload"
        || (message.starts_with("Upload '") && message.contains("not found"))
    {
        return Some(UPLOAD_NOT_FOUND_HINT);
    }
    if message == "Unknown result chunk" {
        return Some(RESULT_CHUNK_NOT_FOUND_HINT);
    }
    None
}

fn default_control_hint(code: ErrorCode, message: &str) -> Option<String> {
    if code == ErrorCode::QuotaExceeded && message.contains("max_scan_bytes") {
        return Some(SCAN_BUDGET_CONTROL_HINT.to_owned());
    }
    if code == ErrorCode::TableNotFound {
        if let Some(hint) = control_not_found_hint(message) {
            return Some(hint.to_owned());
        }
        if let Some(idx) = message.find("Use iceberg_") {
            return Some(message[idx..].to_owned());
        }
    }
    None
}

impl ControlError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        let message = message.into();
        let hint = default_control_hint(code, &message);
        Self {
            sql_location: None,
            code,
            wire_code: None,
            message,
            hint,
            suggestions: Vec::new(),
            report: None,
        }
    }

    pub fn hint(&self) -> Option<&str> {
        self.hint.as_deref()
    }

    pub fn with_hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    pub fn with_suggestions(mut self, suggestions: Vec<String>) -> Self {
        self.suggestions = suggestions;
        self
    }

    pub fn with_report(mut self, mut report: ErrorReport) -> Self {
        report.enforce_bounds();
        self.report = Some(Box::new(report));
        self
    }

    pub fn error_report(&self) -> ErrorReport {
        self.report
            .as_deref()
            .cloned()
            .unwrap_or_else(|| ErrorReport::new(self.code, self.message.clone()))
    }

    pub fn error_detail(&self) -> ErrorDetailDto {
        ErrorDetailDto::from_report(&self.error_report())
    }

    pub fn is_retryable(&self) -> bool {
        self.report
            .as_deref()
            .map_or_else(|| self.code.is_retryable(), |r| r.retryable)
    }

    pub fn invalid_sql(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidSql, message)
    }

    pub fn invalid_request(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidRequest, message)
    }

    /// A streaming `result_mode` that this request cannot use. The request itself may be
    /// valid, so clients can fall back to a stored result.
    pub(crate) fn stream_unsupported(message: impl Into<String>) -> Self {
        Self {
            wire_code: Some("stream_unsupported"),
            ..Self::new(ErrorCode::InvalidSql, message)
        }
    }

    pub fn table_not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::TableNotFound, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        let mut err = Self::new(ErrorCode::TableNotFound, message);
        if err.hint.is_none() {
            err.hint = Some(DEFAULT_NOT_FOUND_HINT.to_owned());
        }
        err
    }

    pub fn access_denied(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::AccessDenied, message)
    }

    pub fn auth_required(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::AuthRequired, message)
    }

    pub fn cas_conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::CasConflict, message)
    }

    pub fn conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Conflict, message)
    }

    pub fn cancelled(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Cancelled, message)
    }

    pub fn timeout(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Timeout, message)
    }

    pub fn memory_limit_exceeded(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::MemoryLimitExceeded, message)
    }

    pub fn transport(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Transport, message)
    }

    pub fn expired(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Expired, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    fn raise_with_report<E: std::error::Error + Send + Sync + 'static>(
        err: Exn<E>,
        code: ErrorCode,
        message: String,
        report: Option<ErrorReport>,
    ) -> Exn<Self> {
        let report =
            report.unwrap_or_else(|| report_from_exn_frame(code, message.clone(), err.frame()));
        err.raise(Self::new(code, message).with_report(report))
    }

    pub fn from_sql(err: Exn<SqlError>) -> Exn<Self> {
        let code = err.code;
        let message = err.to_string();
        let suggestions = extract_sql_suggestions(&message);
        let report = report_from_exn_frame(code, message.clone(), err.frame());
        let error = Self::new(code, message)
            .with_suggestions(suggestions)
            .with_report(report);
        err.raise(error)
    }

    pub(crate) fn from_statement(err: Exn<SqlError>) -> Exn<Self> {
        let code = err.code;
        let message = err.to_string();
        let suggestions = extract_sql_suggestions(&message);
        let report = report_from_exn_frame(code, message.clone(), err.frame());
        let mut error = Self::new(code, message)
            .with_suggestions(suggestions)
            .with_report(report);
        error.sql_location = SqlLocation::from_sql(&err).map(Box::new);
        err.raise(error)
    }

    pub(crate) fn in_script(
        err: Exn<Self>,
        bound: &goose_sql::BoundSql<'_>,
        offset: usize,
    ) -> Exn<Self> {
        if err.sql_location.is_none() {
            return err;
        }
        let mut mapped = (*err).clone();
        if let Some(location) = &mut mapped.sql_location {
            location.remap(|s| bound.original_span(s.offset(offset)));
        }
        err.raise(mapped)
    }

    pub fn from_io(err: Exn<IoError>) -> Exn<Self> {
        let (code, message) = (err.code, err.message.clone());
        Self::raise_with_report(err, code, message, None)
    }

    pub fn from_exec(err: Exn<ExecError>) -> Exn<Self> {
        let (code, message, report) = (
            err.code,
            err.message.clone(),
            err.report.as_deref().cloned(),
        );
        Self::raise_with_report(err, code, message, report)
    }

    pub fn from_distributed(err: Exn<DistributedError>) -> Exn<Self> {
        let (code, message, report) = (
            err.code,
            err.message.clone(),
            err.report.as_deref().cloned(),
        );
        Self::raise_with_report(err, code, message, report)
    }

    pub fn from_dataframe(err: Exn<SessionError>) -> Exn<Self> {
        let (code, message, report) = (
            err.code,
            err.message.clone(),
            err.report.as_deref().cloned(),
        );
        Self::raise_with_report(err, code, message, report)
    }
}

impl From<IrError> for ControlError {
    fn from(err: IrError) -> Self {
        Self::new(err.code(), err.to_string())
    }
}

impl fmt::Display for ControlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ControlError {}

/// Extracts binder `"Did you mean '<candidate>'?"` suggestions produced by `goose-sql`
/// into structured `suggestions` at the SQL-to-control boundary without altering `message`.
fn extract_sql_suggestions(raw: &str) -> Vec<String> {
    for marker in [". Did you mean '", "; did you mean '", ". did you mean '"] {
        if let Some((_, rest)) = raw.split_once(marker)
            && let Some((candidate, _)) = rest.split_once("'?")
            && !candidate.is_empty()
            && candidate.len() <= 256
        {
            return vec![candidate.to_owned()];
        }
    }
    Vec::new()
}
