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

use std::borrow::Cow;
use std::fmt;

use exn::Exn;
use goose_ir::ErrorCode;
use goose_ir::IrError;

use crate::error::VectorError;

/// The values of one column proven from metadata.
#[derive(Debug, Clone, PartialEq)]
pub enum ColumnEndpoints {
    /// The column holds no non-NULL value, including when the source has no rows.
    NoValue,
    /// The smallest and the largest non-NULL value. Both occur in the column; neither is
    /// merely a bound.
    Range {
        min: goose_ir::ScalarValue,
        max: goose_ir::ScalarValue,
    },
}

/// Structured storage, scan, sink, and cache error carrying a typed [`ErrorCode`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IoError {
    pub code: ErrorCode,
    pub message: String,
}

#[derive(Debug)]
struct PublishedSinkOutput;

impl std::fmt::Display for PublishedSinkOutput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("New sink files have been published")
    }
}
impl std::error::Error for PublishedSinkOutput {}

impl IoError {
    /// Keep published output when removal of superseded files failed.
    pub fn after_sink_publication(error: exn::Exn<Self>) -> exn::Exn<Self> {
        let report = Self::new(
            error.code,
            format!(
                "New sink files published; old file cleanup incomplete: {}",
                error.message
            ),
        );
        error.raise(PublishedSinkOutput).raise(report)
    }

    pub fn sink_output_published(error: &exn::Exn<Self>) -> bool {
        fn published(frame: &exn::Frame) -> bool {
            frame.error().is::<PublishedSinkOutput>() || frame.children().iter().any(published)
        }
        published(error.frame())
    }

    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    pub fn data_corruption(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::DataCorruption, message)
    }

    pub fn table_not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::TableNotFound, message)
    }

    pub fn cas_conflict(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::CasConflict, message)
    }

    pub fn access_denied(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::AccessDenied, message)
    }

    pub fn auth_required(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::AuthRequired, message)
    }

    pub fn transport(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Transport, message)
    }

    pub fn commit_unknown(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::CommitUnknown, message)
    }

    pub fn invalid_sql(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidSql, message)
    }

    pub fn type_mismatch(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::TypeMismatch, message)
    }

    pub fn overflow(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Overflow, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    pub fn from_vector(err: Exn<VectorError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        err.raise(Self::new(code, message))
    }
}

impl From<IrError> for IoError {
    fn from(err: IrError) -> Self {
        Self::new(err.code(), err.to_string())
    }
}

impl fmt::Display for IoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for IoError {}

/// Wire tag for `EncodedStageScan` carrying a native [`crate::source::MemoryTableSource`] payload.
pub const STAGE_SOURCE_KIND_MEMORY: u8 = 1;
/// Wire tag for `EncodedStageScan` carrying a [`crate::source::WorkerStorageProvider`]-decoded I/O
/// payload.
pub const STAGE_SOURCE_KIND_IO: u8 = 2;

/// Strips credentials (userinfo), query strings, and fragments from a wire URI or grant prefix
/// so `Debug` output can safely display location prefixes without leaking embedded secrets.
pub fn redact_wire_uri(uri: &str) -> Cow<'_, str> {
    let trimmed = uri.split(['?', '#']).next().unwrap_or(uri);
    if let Some(scheme_end) = trimmed.find("://") {
        let after_scheme = &trimmed[scheme_end + 3..];
        let authority_end = after_scheme.find('/').unwrap_or(after_scheme.len());
        let authority = &after_scheme[..authority_end];
        if let Some(at_pos) = authority.rfind('@') {
            let mut out = String::with_capacity(trimmed.len());
            out.push_str(&trimmed[..scheme_end + 3]);
            out.push_str(&authority[at_pos + 1..]);
            out.push_str(&after_scheme[authority_end..]);
            return Cow::Owned(out);
        }
    }
    Cow::Borrowed(trimmed)
}

/// Serde-free wire representation of a single scoped storage credential grant:
/// `(location_prefix, sorted_key_value_pairs, optional_expiry_epoch_ms)`.
///
/// Its [`fmt::Debug`] implementation logs only the redacted location prefix, property count,
/// and optional expiry so cloud credentials and tokens never leak into logs or error strings.
#[derive(Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct WireGrantEntry(pub String, pub Vec<(String, String)>, pub Option<i64>);

impl WireGrantEntry {
    pub fn new(
        prefix: impl Into<String>,
        properties: Vec<(String, String)>,
        expires_at_ms: Option<i64>,
    ) -> Self {
        Self(prefix.into(), properties, expires_at_ms)
    }

    pub fn prefix(&self) -> &str {
        &self.0
    }

    pub fn redacted_prefix(&self) -> Cow<'_, str> {
        redact_wire_uri(&self.0)
    }

    pub fn properties(&self) -> &[(String, String)] {
        &self.1
    }

    pub fn expires_at_ms(&self) -> Option<i64> {
        self.2
    }

    pub fn into_parts(self) -> (String, Vec<(String, String)>, Option<i64>) {
        (self.0, self.1, self.2)
    }
}

impl From<(String, Vec<(String, String)>, Option<i64>)> for WireGrantEntry {
    fn from(
        (prefix, properties, expires_at_ms): (String, Vec<(String, String)>, Option<i64>),
    ) -> Self {
        Self(prefix, properties, expires_at_ms)
    }
}

impl fmt::Debug for WireGrantEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WireGrantEntry")
            .field("prefix", &self.redacted_prefix())
            .field("property_count", &self.1.len())
            .field("expires_at_ms", &self.2)
            .finish()
    }
}
