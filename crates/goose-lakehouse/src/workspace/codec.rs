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

use crate::IoError;
use crate::workspace::TableFormatSpec;
use crate::workspace::TrustPosture;
use crate::workspace::WorkspaceSpec;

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

pub(crate) fn map_workspace_error(
    err: shared::WorkspaceError,
    posture: Option<&TrustPosture>,
) -> exn::Exn<IoError> {
    let msg = err.message().to_owned();
    match err.kind() {
        shared::ErrorKind::InvalidConfig => {
            IoError::new(goose_ir::ErrorCode::InvalidRequest, msg).into()
        }
        shared::ErrorKind::AccessDenied => {
            if matches!(posture, Some(TrustPosture::UntrustedProject { .. }))
                && !msg.contains("Review the Goosefile")
            {
                crate::workspace::validate::trust_required(&msg).into()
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
    let mut spec = shared::parse_str(src, format.into())
        .map(WorkspaceSpec::from)
        .map_err(|err| map_workspace_error(err, None))?;
    spec.cas_catalogs = extract_cas_catalogs_from_text(src, format);
    spec.cas_catalogs.retain(|name| {
        matches!(
            spec.catalogs.get(name),
            Some(crate::workspace::CatalogSpec::Iceberg { .. })
        )
    });
    Ok(spec)
}

/// Renders credentials as supplied. Call redacted() first for diagnostic output.
pub fn to_string(spec: &WorkspaceSpec, format: WorkspaceFormat) -> exn::Result<String, IoError> {
    let shared_spec = shared::WorkspaceSpec::from(spec);
    let mut rendered = shared::to_string(&shared_spec, format.into())
        .map_err(|err| map_workspace_error(err, None))?;
    if !spec.cas_catalogs.is_empty() {
        match format {
            WorkspaceFormat::Json => {
                if let Ok(mut value) = serde_json::from_str::<Value>(&rendered) {
                    if let Some(catalogs) = value.get_mut("catalogs").and_then(Value::as_object_mut)
                    {
                        for name in &spec.cas_catalogs {
                            if spec.is_cas_catalog(name)
                                && let Some(entry) =
                                    catalogs.get_mut(name).and_then(Value::as_object_mut)
                            {
                                entry.insert("type".into(), json!("cas"));
                            }
                        }
                    }
                    if let Ok(updated) = serde_json::to_string_pretty(&value) {
                        rendered = updated;
                    }
                }
            }
            WorkspaceFormat::Toml => {
                rendered = rewrite_toml_cas_catalog_types(&rendered, spec);
            }
        }
    }
    Ok(rendered)
}

fn rewrite_toml_cas_catalog_types(rendered: &str, spec: &WorkspaceSpec) -> String {
    let headers: std::collections::BTreeSet<String> = spec
        .cas_catalogs
        .iter()
        .filter(|name| spec.is_cas_catalog(name))
        .flat_map(|name| {
            let quoted = toml::Value::String(name.clone()).to_string();
            [format!("[catalogs.{name}]"), format!("[catalogs.{quoted}]")]
        })
        .collect();
    if headers.is_empty() {
        return rendered.to_owned();
    }
    let mut in_cas_catalog = false;
    let mut out = String::with_capacity(rendered.len());
    for chunk in rendered.split_inclusive('\n') {
        let trimmed = chunk.trim();
        if trimmed.starts_with('[') && trimmed.ends_with(']') {
            in_cas_catalog = headers.contains(trimmed);
            out.push_str(chunk);
        } else if in_cas_catalog && trimmed == "type = \"iceberg\"" {
            let newline = if chunk.ends_with("\r\n") {
                "\r\n"
            } else if chunk.ends_with('\n') {
                "\n"
            } else {
                ""
            };
            out.push_str("type = \"cas\"");
            out.push_str(newline);
        } else {
            out.push_str(chunk);
        }
    }
    out
}

pub(crate) fn parse_raw_document(src: &str, format: WorkspaceFormat) -> Option<Value> {
    let src = src.trim_start_matches('\u{feff}');
    match format {
        WorkspaceFormat::Toml => toml::from_str(src).ok(),
        WorkspaceFormat::Json => serde_json::from_str(src).ok(),
    }
}

pub(crate) fn declared_cas_catalogs_in_doc(doc: &Value) -> std::collections::BTreeSet<String> {
    doc.get("catalogs")
        .and_then(Value::as_object)
        .into_iter()
        .flatten()
        .filter(|(_, entry)| entry.get("type").and_then(Value::as_str) == Some("cas"))
        .map(|(name, _)| name.clone())
        .collect()
}

pub(crate) fn extract_cas_catalogs_from_text(
    src: &str,
    format: WorkspaceFormat,
) -> std::collections::BTreeSet<String> {
    parse_raw_document(src, format)
        .map(|doc| declared_cas_catalogs_in_doc(&doc))
        .unwrap_or_default()
}

pub(crate) fn default_version() -> u32 {
    1
}

pub(crate) fn version<'de, D: Deserializer<'de>>(de: D) -> Result<u32, D::Error> {
    match u32::deserialize(de)? {
        1 => Ok(1),
        _ => Err(D::Error::custom("Expected Goosefile version 1")),
    }
}

pub(crate) fn table_format<'de, D: Deserializer<'de>>(de: D) -> Result<TableFormatSpec, D::Error> {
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

pub(crate) fn byte_size<'de, D: Deserializer<'de>>(de: D) -> Result<Option<u64>, D::Error> {
    let Some(value) = Option::<Value>::deserialize(de)? else {
        return Ok(None);
    };
    parse_bsize_value(value).map(Some).ok_or_else(|| {
        D::Error::custom("Invalid max_scan, expected bytes or a size such as 50 GiB")
    })
}

pub(crate) fn serialize_duration_ms<S: serde::Serializer>(
    ms: &Option<u64>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match ms {
        Some(value) => serializer.collect_str(&format_args!("{value}ms")),
        None => serializer.serialize_none(),
    }
}

pub(crate) fn duration_ms<'de, D: Deserializer<'de>>(de: D) -> Result<Option<u64>, D::Error> {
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
