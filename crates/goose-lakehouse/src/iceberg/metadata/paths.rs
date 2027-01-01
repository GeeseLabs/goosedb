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

//! Local path and URI resolution for Apache Iceberg tables and data files.

use std::path::Component;
use std::path::Path;
use std::path::PathBuf;

use crate::IoError;
use crate::opendal_store::percent_encode_uri_path;

/// Converts a local filesystem path into a canonical `file:///...` URI suitable for
/// cross-engine Apache Iceberg metadata, manifest lists, manifests, and Puffin files.
pub fn path_to_file_uri(path: &Path) -> exn::Result<String, IoError> {
    path_to_file_uri_for_host(&crate::object_store::default_host(), path)
}

/// Converts a local filesystem path into a canonical `file:///...` URI resolved against `host`.
pub fn path_to_file_uri_for_host(
    host: &goose_ir::GlobalContext,
    path: &Path,
) -> exn::Result<String, IoError> {
    let abs = canonicalize_best_effort(host, path)?;
    let path_str = abs
        .to_str()
        .ok_or_else(|| IoError::data_corruption("Iceberg table path is not valid UTF-8"))?;
    #[cfg(windows)]
    let normalized: std::borrow::Cow<'_, str> =
        if let Some(unc) = path_str.strip_prefix(r"\\?\UNC\") {
            std::borrow::Cow::Owned(format!("//{}", unc.replace('\\', "/")))
        } else if let Some(local) = path_str.strip_prefix(r"\\?\") {
            std::borrow::Cow::Owned(local.replace('\\', "/"))
        } else {
            std::borrow::Cow::Owned(path_str.replace('\\', "/"))
        };
    #[cfg(not(windows))]
    let normalized = std::borrow::Cow::Borrowed(path_str);
    let encoded = percent_encode_uri_path(&normalized);
    if encoded.starts_with("//") {
        Ok(format!("file:{encoded}"))
    } else if encoded.starts_with('/') {
        Ok(format!("file://{encoded}"))
    } else {
        Ok(format!("file:///{encoded}"))
    }
}

fn canonicalize_best_effort(
    host: &goose_ir::GlobalContext,
    path: &Path,
) -> exn::Result<PathBuf, IoError> {
    let abs = host
        .absolute_path(path)
        .map_err(|e| crate::local_access_error(path, e))?;
    if let Ok(canon) = abs.canonicalize() {
        return Ok(canon);
    }
    let mut existing = abs.clone();
    let mut tail = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name() else {
            break;
        };
        tail.push(name.to_os_string());
        if !existing.pop() {
            break;
        }
    }
    let mut out = existing.canonicalize().unwrap_or(existing);
    for part in tail.into_iter().rev() {
        out.push(part);
    }
    Ok(normalize_lexical_path(&out))
}

fn normalize_lexical_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Strips `file://localhost`, `file://`, or single-slash `file:` (Java `URI.toString()`)
/// while preserving the leading `/` on Unix paths.
pub(crate) fn strip_file_uri_scheme(raw: &str) -> &str {
    if raw.starts_with("file://localhost/") {
        return &raw["file://localhost".len()..];
    }
    if let Some(rest) = raw.strip_prefix("file://") {
        return rest;
    }
    if raw.starts_with("file:/") {
        return &raw["file:".len()..];
    }
    raw
}

pub(crate) fn local_iceberg_path(value: &str) -> PathBuf {
    if value.starts_with("file:") {
        let decoded = crate::percent::decode_lossy(strip_file_uri_scheme(value));
        let bytes = decoded.as_bytes();
        if cfg!(windows)
            && bytes.len() >= 3
            && bytes[0] == b'/'
            && bytes[1].is_ascii_alphabetic()
            && bytes[2] == b':'
        {
            PathBuf::from(&decoded[1..])
        } else {
            PathBuf::from(decoded)
        }
    } else {
        PathBuf::from(value)
    }
}

pub fn resolve_iceberg_path(table_dir: &Path, raw: &str) -> PathBuf {
    resolve_iceberg_path_with_location(table_dir, None, raw)
}

pub fn resolve_iceberg_path_with_location(
    table_dir: &Path,
    table_location: Option<&str>,
    raw: &str,
) -> PathBuf {
    // A file URI is encoded exactly once. A plain filesystem path may contain literal percent
    // signs.
    let raw_path = local_iceberg_path(raw);
    if !raw_path.is_absolute() {
        return table_dir.join(raw_path);
    }
    if raw_path.exists() {
        return raw_path;
    }
    if let Some(loc) = table_location
        && let Ok(suffix) = raw_path.strip_prefix(local_iceberg_path(loc))
    {
        let relocated = table_dir.join(suffix);
        if relocated.exists() {
            return relocated;
        }
    }
    // Legacy metadata may have been copied with a table location that was already rewritten.
    for ancestor in raw_path.ancestors() {
        if matches!(
            ancestor.file_name().and_then(|n| n.to_str()),
            Some("data" | "metadata")
        ) && let Some(parent) = ancestor.parent()
            && let Ok(suffix) = raw_path.strip_prefix(parent)
        {
            let relocated = table_dir.join(suffix);
            if relocated.exists() {
                return relocated;
            }
        }
    }
    raw_path
}

/// Resolves an Iceberg metadata, manifest, delete, or data file location into a forward-slash
/// object key / URI. Preserves remote URIs (`s3://`, `gs://`, `az://`, `http(s)://`) intact
/// without touching OS filesystem APIs.
pub fn resolve_iceberg_location(
    table_dir: &Path,
    table_location: Option<&str>,
    raw: &str,
) -> String {
    if crate::is_remote_uri(raw) {
        return raw.to_owned();
    }
    if let Some(loc) = table_location
        && crate::is_remote_uri(loc)
        && !raw.starts_with('/')
        && !raw.starts_with("file:")
    {
        return format!(
            "{}/{}",
            loc.trim_end_matches('/'),
            raw.trim_start_matches('/')
        );
    }
    resolve_iceberg_path_with_location(table_dir, table_location, raw)
        .to_string_lossy()
        .into_owned()
}

/// Resolves an Iceberg metadata, manifest, data, or delete file location and enforces
/// `policy` plus scheme containment: a remote table (`s3://`, `gs://`, `az://`, `http(s)://`)
/// may never dereference a local filesystem path or `file://` URI, and every resolved path
/// must satisfy `policy.check_read_path`.
pub(crate) fn resolve_checked_iceberg_location(
    table_dir: &Path,
    table_location: Option<&str>,
    raw: &str,
    policy: &crate::LocationPolicy,
) -> exn::Result<String, IoError> {
    let table_is_remote = table_location.is_some_and(crate::is_remote_uri);
    let resolved = resolve_iceberg_location(table_dir, table_location, raw);
    if table_is_remote && !crate::is_remote_uri(&resolved) {
        exn::bail!(IoError::access_denied(format!(
            "Remote Iceberg table cannot reference local path '{}'",
            crate::redact_uri(raw)
        )));
    }
    policy.check_concrete_read_path(&resolved)?;
    Ok(resolved)
}
