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
use goose_control::ControlError;
use goose_control::error::ErrorDetailDto;
use goose_distributed::DistributedError;
use goose_io::IoError;
use goose_ir::ErrorCode;
use goose_ir::ErrorReport;
use goose_vector::report_from_exn_frame;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliError {
    pub code: ErrorCode,
    pub message: String,
    sql: Option<Box<crate::diagnostic::SqlDiagnostic>>,
    source_location: Option<Box<crate::diagnostic::SourceLocation>>,
    remote_hint: Option<String>,
    pub detail: Option<Box<ErrorDetailDto>>,
    pub reported: bool,
    interrupted: bool,
    output_kind: Option<std::io::ErrorKind>,
}

impl CliError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            sql: None,
            source_location: None,
            remote_hint: None,
            detail: None,
            reported: false,
            interrupted: false,
            output_kind: None,
        }
    }

    pub(crate) fn remote_hint(&self) -> Option<&str> {
        self.remote_hint.as_deref()
    }

    pub(crate) fn with_remote_hint(mut self, hint: impl Into<String>) -> Self {
        self.remote_hint = Some(hint.into());
        self
    }

    pub(crate) fn agent_location(&self) -> (Option<usize>, Option<usize>, &str) {
        if let Some(loc) = self.source_location.as_deref() {
            return (Some(loc.line), Some(loc.column), &loc.raw_message);
        }
        (None, None, crate::diagnostic::remote_title(&self.message))
    }

    pub fn hint(&self) -> Option<std::borrow::Cow<'static, str>> {
        let (line, _, raw_message) = self.agent_location();
        let first_line = raw_message.lines().next().unwrap_or(raw_message).trim();
        crate::diagnostic::classify_agent_error(self.code, first_line, line.is_some()).1
    }

    pub fn with_detail(mut self, detail: ErrorDetailDto) -> Self {
        self.detail = Some(Box::new(detail));
        self
    }

    pub fn format_trace(&self) -> String {
        let report = self
            .detail
            .as_deref()
            .map(|d| d.to_report(self.code, self.message.clone()))
            .unwrap_or_else(|| ErrorReport::new(self.code, self.message.clone()));
        report.format_trace()
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    pub fn invalid_arg(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidRequest, message)
    }

    pub fn auth_required(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::AuthRequired, message)
    }

    pub fn transport(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Transport, message)
    }

    pub fn interrupted() -> Self {
        Self {
            interrupted: true,
            ..Self::new(ErrorCode::Cancelled, "Interrupted")
        }
    }

    pub fn is_interrupted(&self) -> bool {
        self.interrupted
    }

    pub fn from_output(error: std::io::Error) -> Self {
        Self {
            output_kind: Some(error.kind()),
            ..Self::transport(format!("Could not write output: {error}"))
        }
    }

    pub fn is_broken_pipe(&self) -> bool {
        self.output_kind == Some(std::io::ErrorKind::BrokenPipe)
    }

    pub fn is_output_error(&self) -> bool {
        self.output_kind.is_some()
    }

    pub fn from_dataframe(err: Exn<goose_dataframe::DataFrameError>) -> Exn<Self> {
        let report =
            err.report.as_deref().cloned().unwrap_or_else(|| {
                report_from_exn_frame(err.code, err.message.clone(), err.frame())
            });
        let mut result = Self::new(err.code, err.message.clone())
            .with_detail(ErrorDetailDto::from_report(&report));
        if let Some(reason) = &err.sql_error
            && let Some(location) = goose_control::error::SqlLocation::from_sql(reason)
        {
            let message = reason.diagnostic.map_or_else(
                || reason.message.clone(),
                |d| format!("[{}] {}", d.id(), reason.message),
            );
            result.sql = Some(Box::new(crate::diagnostic::SqlDiagnostic {
                message,
                location,
            }));
        }
        err.raise(result)
    }

    pub fn with_remote_location(mut self, body: &serde_json::Value) -> Self {
        let site = body
            .get("error")
            .and_then(|err| err.get("sql_location"))
            .or_else(|| body.get("sql_location"));
        if let Some(site) = site
            && let Ok(location) = serde::Deserialize::deserialize(site)
        {
            self.sql = Some(Box::new(crate::diagnostic::SqlDiagnostic {
                message: crate::diagnostic::remote_title(&self.message).to_owned(),
                location,
            }));
        }
        self
    }

    pub fn with_remote_detail(mut self, body: &serde_json::Value) -> Self {
        let raw = body
            .get("error")
            .and_then(|err| err.get("detail"))
            .or_else(|| body.get("error_detail"));
        if let Some(raw) = raw
            && let Ok(detail) = serde::Deserialize::deserialize(raw)
        {
            self.detail = Some(Box::new(detail));
        }
        self
    }

    pub fn at_source(
        err: Exn<Self>,
        source: &str,
        statement: std::ops::Range<usize>,
        name: &str,
    ) -> Exn<Self> {
        let Some(diag) = err.sql.as_ref() else {
            return err;
        };
        let location = diag.source_location(source, statement.clone());
        let Some(message) = diag.render(source, statement, name) else {
            return err;
        };
        let mut result = (*err).clone();
        result.message = message;
        result.source_location = location.map(Box::new);
        result.sql = None;
        err.raise(result)
    }

    /// Replaces a generic `Table '_' not found` / `Table 'stdin' not found` error with a clear
    /// empty-stdin diagnostic whenever non-TTY stdin was inspected and found to have zero data.
    pub(crate) fn enrich_empty_stdin(
        err: Exn<Self>,
        empty_stdin_bytes: Option<usize>,
    ) -> Exn<Self> {
        let Some(byte_len) = empty_stdin_bytes else {
            return err;
        };
        if err.code != ErrorCode::TableNotFound {
            return err;
        }
        let Some(alias) = missing_stdin_table_alias(&err.message) else {
            return err;
        };
        let msg = crate::stdin_sniff::empty_stdin_message(alias, byte_len);
        let mut result = (*err).clone();
        result.code = ErrorCode::InvalidSql;
        result.message.clone_from(&msg);
        if let Some(diag) = result.sql.as_deref_mut() {
            diag.message = msg;
        }
        err.raise(result)
    }

    pub fn from_control(err: Exn<ControlError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        let detail = err.error_detail();
        err.raise(Self::new(code, message).with_detail(detail))
    }

    pub fn from_io(err: Exn<IoError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        let report = report_from_exn_frame(code, message.clone(), err.frame());
        err.raise(Self::new(code, message).with_detail(ErrorDetailDto::from_report(&report)))
    }

    pub fn from_distributed(err: Exn<DistributedError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        let report = err
            .report
            .as_deref()
            .cloned()
            .unwrap_or_else(|| report_from_exn_frame(code, message.clone(), err.frame()));
        err.raise(Self::new(code, message).with_detail(ErrorDetailDto::from_report(&report)))
    }

    pub fn from_code_or_status(
        error_code: Option<&str>,
        status: u16,
        message: impl Into<String>,
    ) -> Self {
        match error_code.and_then(ErrorCode::from_str_name) {
            Some(code) => Self::new(code, message),
            None => Self::from_http_status(status, message),
        }
    }

    pub fn from_http_status(status: u16, message: impl Into<String>) -> Self {
        let code = match status {
            400 => ErrorCode::InvalidSql,
            401 => ErrorCode::AuthRequired,
            403 => ErrorCode::AccessDenied,
            404 => ErrorCode::TableNotFound,
            409 => ErrorCode::Conflict,
            410 => ErrorCode::Expired,
            500 => ErrorCode::Internal,
            507 => ErrorCode::MemoryLimitExceeded,
            _ => ErrorCode::Transport,
        };
        Self::new(code, message)
    }
}

fn missing_stdin_table_alias(message: &str) -> Option<&'static str> {
    let trimmed = message.trim_start();
    let rest = trimmed
        .strip_prefix('[')
        .and_then(|s| s.split_once("] "))
        .map_or(trimmed, |(_, tail)| tail);
    let rest = rest.strip_prefix("Table '")?;
    let (raw_name, _) = rest.split_once("' not found")?;
    let unquoted = raw_name
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(raw_name);
    if unquoted == "_" {
        Some("_")
    } else if unquoted.eq_ignore_ascii_case("stdin") {
        Some("stdin")
    } else {
        None
    }
}

impl fmt::Display for CliError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for CliError {}
