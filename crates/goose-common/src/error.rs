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
use std::fmt::Write as _;

/// High-level semantic category for machine classification, retry routing, and observability.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum ErrorCategory {
    User,
    Resource,
    Transient,
    Storage,
    Internal,
}

impl ErrorCategory {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Resource => "resource",
            Self::Transient => "transient",
            Self::Storage => "storage",
            Self::Internal => "internal",
        }
    }

    pub fn from_str_name(name: &str) -> Option<Self> {
        match name {
            "user" => Some(Self::User),
            "resource" => Some(Self::Resource),
            "transient" => Some(Self::Transient),
            "storage" => Some(Self::Storage),
            "internal" => Some(Self::Internal),
            _ => None,
        }
    }
}

impl fmt::Display for ErrorCategory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Hard caps for diagnostic error reports serialized across RPC / HTTP / FFI boundaries
/// (keeps every error payload safely inside the 16 KiB wire split-frame fast path).
pub const MAX_ERROR_CAUSE_FRAMES: usize = 16;
pub const MAX_ERROR_FRAME_MESSAGE_BYTES: usize = 512;
pub const MAX_ERROR_CONTEXT_FIELD_BYTES: usize = 256;
pub const MAX_ERROR_REPORT_BYTES: usize = 8 * 1024;

/// One frame in a structured error cause chain, carrying repo-relative source location.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ErrorFrame {
    pub code: ErrorCode,
    pub message: String,
    pub location: Option<String>,
}

/// Execution origin metadata attached deterministically at stage/worker/job boundaries.
#[derive(
    Debug, Clone, Default, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct ErrorContext {
    pub query_id: Option<String>,
    pub stage_id: Option<u64>,
    pub attempt: Option<u64>,
    pub worker_id: Option<String>,
    pub operator: Option<String>,
}

impl ErrorContext {
    pub fn is_empty(&self) -> bool {
        self.query_id.is_none()
            && self.stage_id.is_none()
            && self.attempt.is_none()
            && self.worker_id.is_none()
            && self.operator.is_none()
    }

    /// Fill only unset fields from `other` so inner (more specific) origin metadata wins.
    pub fn merge_missing(&mut self, other: &Self) {
        if self.query_id.is_none() {
            self.query_id = other.query_id.clone();
        }
        if self.stage_id.is_none() {
            self.stage_id = other.stage_id;
        }
        if self.attempt.is_none() {
            self.attempt = other.attempt;
        }
        if self.worker_id.is_none() {
            self.worker_id = other.worker_id.clone();
        }
        if self.operator.is_none() {
            self.operator = other.operator.clone();
        }
    }
}

/// Unified structured diagnostic report propagated losslessly across crate, RPC, HTTP, and FFI
/// boundaries.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ErrorReport {
    pub code: ErrorCode,
    pub category: ErrorCategory,
    pub retryable: bool,
    pub message: String,
    pub context: ErrorContext,
    pub causes: Vec<ErrorFrame>,
    pub truncated: bool,
}

impl ErrorReport {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            category: code.category(),
            retryable: code.is_retryable(),
            message: truncate_utf8(&message.into(), MAX_ERROR_FRAME_MESSAGE_BYTES * 4),
            context: ErrorContext::default(),
            causes: Vec::new(),
            truncated: false,
        }
    }

    pub fn with_context(mut self, context: ErrorContext) -> Self {
        self.context.merge_missing(&context);
        self
    }

    pub fn push_cause(
        &mut self,
        code: ErrorCode,
        message: impl Into<String>,
        location: Option<String>,
    ) {
        if self.causes.len() >= MAX_ERROR_CAUSE_FRAMES {
            self.truncated = true;
            return;
        }
        let raw_msg = message.into();
        let trimmed = truncate_utf8(&raw_msg, MAX_ERROR_FRAME_MESSAGE_BYTES);
        if trimmed.len() < raw_msg.len() {
            self.truncated = true;
        }
        let loc = location.map(|l| sanitize_source_location(&l));
        self.causes.push(ErrorFrame {
            code,
            message: trimmed,
            location: loc,
        });
    }

    /// Enforce hard byte and frame caps before wire/HTTP emission.
    pub fn enforce_bounds(&mut self) {
        let cap_opt = |field: &mut Option<String>, truncated: &mut bool| {
            if let Some(value) = field
                && value.len() > MAX_ERROR_CONTEXT_FIELD_BYTES
            {
                *value = truncate_utf8(value, MAX_ERROR_CONTEXT_FIELD_BYTES);
                *truncated = true;
            }
        };
        cap_opt(&mut self.context.query_id, &mut self.truncated);
        cap_opt(&mut self.context.worker_id, &mut self.truncated);
        cap_opt(&mut self.context.operator, &mut self.truncated);

        if self.causes.len() > MAX_ERROR_CAUSE_FRAMES {
            self.causes.truncate(MAX_ERROR_CAUSE_FRAMES);
            self.truncated = true;
        }
        for frame in &mut self.causes {
            if frame.message.len() > MAX_ERROR_FRAME_MESSAGE_BYTES {
                frame.message = truncate_utf8(&frame.message, MAX_ERROR_FRAME_MESSAGE_BYTES);
                self.truncated = true;
            }
            if let Some(loc) = &mut frame.location {
                let sanitized = sanitize_source_location(loc);
                if sanitized.len() > MAX_ERROR_CONTEXT_FIELD_BYTES {
                    *loc = truncate_utf8(&sanitized, MAX_ERROR_CONTEXT_FIELD_BYTES);
                    self.truncated = true;
                } else {
                    *loc = sanitized;
                }
            }
        }
        while self.estimated_bytes() > MAX_ERROR_REPORT_BYTES && !self.causes.is_empty() {
            self.causes.pop();
            self.truncated = true;
        }
        if self.estimated_bytes() > MAX_ERROR_REPORT_BYTES {
            self.message = truncate_utf8(&self.message, MAX_ERROR_FRAME_MESSAGE_BYTES * 2);
            self.truncated = true;
        }
    }

    pub fn estimated_bytes(&self) -> usize {
        let ctx_bytes = self.context.query_id.as_ref().map_or(0, String::len)
            + self.context.worker_id.as_ref().map_or(0, String::len)
            + self.context.operator.as_ref().map_or(0, String::len)
            + 32;
        let causes_bytes: usize = self
            .causes
            .iter()
            .map(|c| c.message.len() + c.location.as_ref().map_or(0, String::len) + 16)
            .sum();
        self.message.len() + ctx_bytes + causes_bytes + 32
    }

    /// Compact single-line origin tag for CLI/log headers, e.g. `stage=2, attempt=1, worker=w0`.
    fn origin_summary(&self) -> Option<String> {
        let mut parts = Vec::new();
        if let Some(q) = &self.context.query_id {
            parts.push(format!("query={q}"));
        }
        if let Some(s) = self.context.stage_id {
            parts.push(format!("stage={s}"));
        }
        if let Some(a) = self.context.attempt {
            parts.push(format!("attempt={a}"));
        }
        if let Some(w) = &self.context.worker_id {
            parts.push(format!("worker={w}"));
        }
        if let Some(op) = &self.context.operator {
            parts.push(format!("op={op}"));
        }
        if parts.is_empty() {
            None
        } else {
            Some(parts.join(", "))
        }
    }

    /// Multi-line diagnostic trace for `--verbose` / `GOOSE_ERROR_TRACE=1`.
    pub fn format_trace(&self) -> String {
        let mut out = format!(
            "error[{}] (category={}, retryable={}): {}",
            self.code, self.category, self.retryable, self.message
        );
        if let Some(origin) = self.origin_summary() {
            let _ = write!(out, "\n  origin: {origin}");
        }
        for (idx, frame) in self.causes.iter().enumerate() {
            match &frame.location {
                Some(loc) => {
                    let _ = write!(out, "\n  #{idx} [{}] {} ({loc})", frame.code, frame.message);
                }
                None => {
                    let _ = write!(out, "\n  #{idx} [{}] {}", frame.code, frame.message);
                }
            }
        }
        if self.truncated {
            out.push_str("\n  ... (error trace truncated)");
        }
        out
    }

    /// Serialize this report to a canonical RFC 8259 JSON object without requiring `serde_json`
    /// in core crates, applying `redact` to every user-visible message string.
    pub fn to_json_with_redactor(&self, redact: impl Fn(&str) -> String) -> String {
        let mut bounded = self.clone();
        bounded.message = redact(&bounded.message);
        for frame in &mut bounded.causes {
            frame.message = redact(&frame.message);
        }
        bounded.enforce_bounds();

        let mut out = String::with_capacity(256);
        out.push_str("{\"error\":");
        push_json_str(&mut out, &bounded.message);
        out.push_str(",\"error_code\":");
        push_json_str(&mut out, bounded.code.as_str());
        out.push_str(",\"category\":");
        push_json_str(&mut out, bounded.category.as_str());
        out.push_str(",\"retryable\":");
        out.push_str(if bounded.retryable { "true" } else { "false" });
        if !bounded.context.is_empty() {
            out.push_str(",\"context\":{");
            let mut first = true;
            let mut sep = |buf: &mut String| {
                if !first {
                    buf.push(',');
                }
                first = false;
            };
            if let Some(q) = &bounded.context.query_id {
                sep(&mut out);
                out.push_str("\"query_id\":");
                push_json_str(&mut out, q);
            }
            if let Some(s) = bounded.context.stage_id {
                sep(&mut out);
                let _ = write!(out, "\"stage_id\":{s}");
            }
            if let Some(a) = bounded.context.attempt {
                sep(&mut out);
                let _ = write!(out, "\"attempt\":{a}");
            }
            if let Some(w) = &bounded.context.worker_id {
                sep(&mut out);
                out.push_str("\"worker_id\":");
                push_json_str(&mut out, w);
            }
            if let Some(op) = &bounded.context.operator {
                sep(&mut out);
                out.push_str("\"operator\":");
                push_json_str(&mut out, op);
            }
            out.push('}');
        }
        out.push_str(",\"causes\":[");
        for (idx, frame) in bounded.causes.iter().enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push_str("{\"code\":");
            push_json_str(&mut out, frame.code.as_str());
            out.push_str(",\"message\":");
            push_json_str(&mut out, &frame.message);
            if let Some(loc) = &frame.location {
                out.push_str(",\"location\":");
                push_json_str(&mut out, loc);
            }
            out.push('}');
        }
        out.push_str("],\"truncated\":");
        out.push_str(if bounded.truncated { "true" } else { "false" });
        out.push('}');
        out
    }
}

fn push_json_str(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Strip absolute host prefixes so error locations only retain repo-relative `crates/...:line`.
pub fn sanitize_source_location(raw: &str) -> String {
    let normalized = raw.replace('\\', "/");
    for marker in ["crates/", "tests/", "xtask/"] {
        if let Some(idx) = normalized.find(marker) {
            return normalized[idx..].to_owned();
        }
    }
    normalized
        .rsplit('/')
        .next()
        .unwrap_or(&normalized)
        .to_owned()
}

pub fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_owned()
}

macro_rules! define_error_codes {
    ($( $variant:ident = $num:literal => ($name:literal, $category:ident, $http:literal), )+ ) => {
        /// Compact 1-byte machine-readable error classification shared across wire RPCs,
        /// HTTP status mapping and cluster retry/eviction policies.
        #[non_exhaustive]
        #[repr(u8)]
        #[derive(
            Debug,
            Clone,
            Copy,
            PartialEq,
            Eq,
            Hash,
            rkyv::Archive,
            rkyv::Serialize,
            rkyv::Deserialize,
        )]
        pub enum ErrorCode {
            $( $variant = $num, )+
        }

        impl ErrorCode {
            /// Complete ordered list of all defined error codes.
            pub const ALL: &'static [Self] = &[ $( Self::$variant, )+ ];

            #[inline]
            pub const fn as_u8(self) -> u8 {
                self as u8
            }

            #[inline]
            pub const fn from_u8(value: u8) -> Option<Self> {
                match value {
                    $( $num => Some(Self::$variant), )+
                    _ => None,
                }
            }

            /// High-level semantic error category shared across RPC, HTTP, and SDK clients.
            pub const fn category(self) -> ErrorCategory {
                match self {
                    $( Self::$variant => ErrorCategory::$category, )+
                }
            }

            /// Whether retrying the same operation on a fresh connection/attempt is generally safe.
            ///
            /// `CommitUnknown` is explicitly non-retryable because the prior write may already
            /// have taken effect on storage; retrying blindly risks duplicate writes.
            pub const fn is_retryable(self) -> bool {
                matches!(
                    self,
                    Self::Transport | Self::CasConflict | Self::QuotaExceeded
                )
            }

            /// Whether a value-level evaluation failure can become NULL inside TRY.
            pub const fn is_try_recoverable(self) -> bool {
                matches!(
                    self,
                    Self::DivisionByZero | Self::Overflow | Self::TypeMismatch | Self::InvalidSql
                )
            }

            pub const fn http_status(self) -> u16 {
                match self {
                    $( Self::$variant => $http, )+
                }
            }

            pub const fn as_str(self) -> &'static str {
                match self {
                    $( Self::$variant => $name, )+
                }
            }

            pub fn from_str_name(name: &str) -> Option<Self> {
                Self::ALL.iter().copied().find(|code| code.as_str() == name)
            }
        }
    };
}

define_error_codes! {
    InvalidSql          = 1  => ("invalid_sql",           User,      400),
    TableNotFound       = 2  => ("table_not_found",       User,      404),
    AmbiguousColumn     = 3  => ("ambiguous_column",      User,      400),
    TypeMismatch        = 4  => ("type_mismatch",         User,      400),
    Overflow            = 5  => ("overflow",              User,      400),
    DivisionByZero      = 6  => ("division_by_zero",      User,      400),
    AuthRequired        = 7  => ("auth_required",         User,      401),
    CasConflict         = 8  => ("cas_conflict",          Transient, 409),
    Cancelled           = 9  => ("cancelled",             Transient, 409),
    MemoryLimitExceeded = 10 => ("memory_limit_exceeded", Resource,  507),
    Transport           = 11 => ("transport",             Transient, 503),
    DataCorruption      = 12 => ("data_corruption",       Storage,   500),
    Expired             = 13 => ("expired",               User,      410),
    Internal            = 14 => ("internal",              Internal,  500),
    AccessDenied        = 15 => ("access_denied",         User,      403),
    QuotaExceeded       = 16 => ("quota_exceeded",        Resource,  429),
    Timeout             = 17 => ("timeout",               Resource,  504),
    InvalidRequest      = 18 => ("invalid_request",       User,      400),
    Conflict            = 19 => ("conflict",              User,      409),
    CommitUnknown       = 20 => ("commit_unknown",        Storage,   500),
    NotSupported        = 21 => ("not_supported",         User,      400),
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Zero-dependency structured IR error type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IrError {
    TypeMismatch(String),
    Overflow(String),
    DivisionByZero(String),
    ColumnNotFound(String),
    AmbiguousColumn(String),
    InvalidDecimal(String),
    InvalidPlan(String),
    InvalidSql(String),
}

impl IrError {
    pub fn type_mismatch(msg: impl Into<String>) -> Self {
        Self::TypeMismatch(msg.into())
    }

    pub fn overflow(msg: impl Into<String>) -> Self {
        Self::Overflow(msg.into())
    }

    pub fn division_by_zero(msg: impl Into<String>) -> Self {
        Self::DivisionByZero(msg.into())
    }

    pub fn column_not_found(msg: impl Into<String>) -> Self {
        Self::ColumnNotFound(msg.into())
    }

    pub fn ambiguous_column(msg: impl Into<String>) -> Self {
        Self::AmbiguousColumn(msg.into())
    }

    pub fn invalid_decimal(msg: impl Into<String>) -> Self {
        Self::InvalidDecimal(msg.into())
    }

    pub fn invalid_plan(msg: impl Into<String>) -> Self {
        Self::InvalidPlan(msg.into())
    }

    pub fn invalid_sql(msg: impl Into<String>) -> Self {
        Self::InvalidSql(msg.into())
    }

    pub const fn code(&self) -> ErrorCode {
        match self {
            Self::TypeMismatch(_) => ErrorCode::TypeMismatch,
            Self::Overflow(_) => ErrorCode::Overflow,
            Self::DivisionByZero(_) => ErrorCode::DivisionByZero,
            Self::ColumnNotFound(_) | Self::InvalidDecimal(_) | Self::InvalidSql(_) => {
                ErrorCode::InvalidSql
            }
            Self::AmbiguousColumn(_) => ErrorCode::AmbiguousColumn,
            Self::InvalidPlan(_) => ErrorCode::Internal,
        }
    }
}

impl fmt::Display for IrError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TypeMismatch(m)
            | Self::Overflow(m)
            | Self::DivisionByZero(m)
            | Self::ColumnNotFound(m)
            | Self::AmbiguousColumn(m)
            | Self::InvalidDecimal(m)
            | Self::InvalidPlan(m)
            | Self::InvalidSql(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for IrError {}
