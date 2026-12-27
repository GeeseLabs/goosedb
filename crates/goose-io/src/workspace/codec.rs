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

use std::path::Path;

use goose_iceberg_workspace as shared;
use serde::Deserialize;
use serde::Deserializer;
use serde::de::Error as _;
use serde_json::Value;
use serde_json::json;

use super::TableFormatSpec;
use super::TrustPosture;
use super::WorkspaceSpec;
use crate::IoError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkspaceFormat {
    Toml,
    Json,
}

impl From<WorkspaceFormat> for shared::WorkspaceFormat {
    fn from(format: WorkspaceFormat) -> Self {
        match format {
            WorkspaceFormat::Toml => Self::Toml,
            WorkspaceFormat::Json => Self::Json,
        }
    }
}

impl From<shared::WorkspaceFormat> for WorkspaceFormat {
    fn from(format: shared::WorkspaceFormat) -> Self {
        match format {
            shared::WorkspaceFormat::Toml => Self::Toml,
            shared::WorkspaceFormat::Json => Self::Json,
        }
    }
}

pub(super) fn map_workspace_error(
    err: shared::WorkspaceError,
    posture: Option<&TrustPosture>,
) -> exn::Exn<IoError> {
    let msg = err.message().replace(
        "goose.toml ([auth.catalogs.*])",
        "server.toml ([access] / policies_dir)",
    );
    match err.kind() {
        shared::ErrorKind::InvalidConfig => IoError::invalid_sql(msg).into(),
        shared::ErrorKind::AccessDenied => {
            if matches!(posture, Some(TrustPosture::UntrustedProject { .. }))
                && !msg.contains("Review the Goosefile")
            {
                super::validate::trust_required(&msg).into()
            } else {
                IoError::access_denied(msg).into()
            }
        }
        shared::ErrorKind::AuthRequired => IoError::auth_required(msg).into(),
        shared::ErrorKind::Io => IoError::transport(msg).into(),
    }
}

impl WorkspaceFormat {
    /// Human Goosefiles on disk are strictly TOML (`Goosefile.toml`, `*.toml`, or extensionless
    /// `Goosefile`).
    pub fn from_path(path: impl AsRef<Path>) -> exn::Result<Self, IoError> {
        shared::WorkspaceFormat::from_path(path)
            .map(Self::from)
            .map_err(|err| map_workspace_error(err, None))
    }

    /// Distinguishes in-memory JSON wire/FFI objects `{...}` from TOML Goosefile text.
    pub fn sniff(src: &str) -> Self {
        shared::WorkspaceFormat::sniff(src).into()
    }
}

/// Decode one document. References may point into other files until composition.
pub fn parse_str(src: &str, format: WorkspaceFormat) -> exn::Result<WorkspaceSpec, IoError> {
    shared::parse_str(src, format.into())
        .map(WorkspaceSpec::from)
        .map_err(|err| map_workspace_error(err, None))
}

/// Renders credentials as supplied. Call redacted() first for diagnostic output.
pub fn to_string(spec: &WorkspaceSpec, format: WorkspaceFormat) -> exn::Result<String, IoError> {
    let shared_spec = shared::WorkspaceSpec::from(spec);
    shared::to_string(&shared_spec, format.into()).map_err(|err| map_workspace_error(err, None))
}

pub(super) fn default_version() -> u32 {
    1
}

pub(super) fn version<'de, D: Deserializer<'de>>(de: D) -> Result<u32, D::Error> {
    match u32::deserialize(de)? {
        1 => Ok(1),
        _ => Err(D::Error::custom("Expected Goosefile version 1")),
    }
}

pub(super) fn table_format<'de, D: Deserializer<'de>>(de: D) -> Result<TableFormatSpec, D::Error> {
    let mut value = Value::deserialize(de)?;
    if value.is_string() {
        value = json!({"type": value});
    }
    if matches!(value["type"].as_str(), Some("auto" | "avro" | "goose"))
        && value.as_object().is_some_and(|v| v.len() != 1)
    {
        return Err(D::Error::custom("Unexpected table format options"));
    }
    serde_json::from_value(value).map_err(D::Error::custom)
}

fn parse_bsize_value(value: Value) -> Option<u64> {
    match value {
        Value::Number(n) => n.as_u64(),
        Value::String(text) => shared::parse_byte_size(&text).ok(),
        _ => None,
    }
}

pub(super) fn byte_size<'de, D: Deserializer<'de>>(de: D) -> Result<Option<u64>, D::Error> {
    let Some(value) = Option::<Value>::deserialize(de)? else {
        return Ok(None);
    };
    parse_bsize_value(value).map(Some).ok_or_else(|| {
        D::Error::custom("Invalid max_scan, expected bytes or a size such as 50 GiB")
    })
}

pub(super) fn serialize_duration_ms<S: serde::Serializer>(
    ms: &Option<u64>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match ms {
        Some(value) => serializer.collect_str(&format_args!("{value}ms")),
        None => serializer.serialize_none(),
    }
}

pub(super) fn duration_ms<'de, D: Deserializer<'de>>(de: D) -> Result<Option<u64>, D::Error> {
    let Some(value) = Option::<Value>::deserialize(de)? else {
        return Ok(None);
    };
    let millis = match value {
        Value::String(text) => shared::DurationSpec::parse_str(&text)
            .ok()
            .and_then(shared::DurationSpec::checked_millis),
        _ => None,
    };
    millis.map(Some).ok_or_else(|| {
        D::Error::custom(
            "Invalid timeout, expected a duration with a unit suffix such as 500ms, 30s, or 5m",
        )
    })
}
