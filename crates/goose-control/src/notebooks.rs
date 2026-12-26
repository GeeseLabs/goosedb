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

#[cfg(any(not(unix), feature = "test-utils"))]
mod portable;
#[cfg(unix)]
mod unix;
mod versions;

use std::io::Read;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::AtomicU64;

use serde::Deserialize;
use serde::Serialize;
use serde_json::json;
pub use versions::SourceVersionDriftDto;
pub use versions::SourceVersionDto;
pub(crate) use versions::abandons_on_disconnect;
pub(crate) use versions::collect_source_versions;
pub(crate) use versions::local_mtime_ms;

#[cfg(not(unix))]
use self::portable as safe_fs;
#[cfg(unix)]
use self::unix as safe_fs;
use crate::ControlError;
use crate::ControlPlane;
use crate::http_protocol::Authority;
use crate::http_protocol::HttpOut;
use crate::http_protocol::ParsedHttpRequest;
use crate::http_protocol::spawn_checked;

const MAX_NOTEBOOK_BYTES: usize = 4 * 1024 * 1024;
const NOTEBOOK_SUFFIX: &str = ".goose.sql";
static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, Serialize)]
pub struct NotebookMetaDto {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub updated_at_ms: u64,
    pub size_bytes: u64,
}

#[derive(Deserialize)]
struct PutNotebookBody {
    content: String,
}

fn is_windows_reserved_stem(name: &str) -> bool {
    let stem = name.split('.').next().unwrap_or("");
    matches!(
        stem.to_ascii_uppercase().as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    )
}

pub(crate) fn validate_notebook_name(name: &str) -> exn::Result<(), ControlError> {
    if name.is_empty()
        || name.len() > 120
        || !name.ends_with(NOTEBOOK_SUFFIX)
        || name == NOTEBOOK_SUFFIX
        || name.starts_with('.')
        || name.contains("..")
        || name.contains('/')
        || name.contains('\\')
        || name.contains('\0')
        || is_windows_reserved_stem(name)
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        exn::bail!(ControlError::invalid_sql(
            "Invalid notebook name: must be a flat non-reserved filename matching [A-Za-z0-9._-]+.goose.sql"
        ));
    }
    Ok(())
}

/// Reads the leading bytes that may hold a notebook title. A multi-byte character cut at the
/// probe boundary is dropped instead of discarding the whole prefix.
fn probe_notebook_title(file: impl Read) -> Option<String> {
    const TITLE_PROBE_BYTES: usize = 2048;
    let mut head = Vec::with_capacity(TITLE_PROBE_BYTES);
    file.take(TITLE_PROBE_BYTES as u64)
        .read_to_end(&mut head)
        .ok()?;
    let text = match std::str::from_utf8(&head) {
        Ok(text) => text,
        Err(e) if e.error_len().is_none() => std::str::from_utf8(&head[..e.valid_up_to()]).ok()?,
        Err(_) => return None,
    };
    extract_notebook_title(text)
}

/// Reads a whole notebook, bounded by `MAX_NOTEBOOK_BYTES` even when the file grows after its
/// size was checked.
fn read_notebook_text(file: impl Read, name: &str) -> exn::Result<String, ControlError> {
    let mut bytes = Vec::new();
    file.take(MAX_NOTEBOOK_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| ControlError::internal(format!("Cannot read notebook '{name}': {e}")))?;
    if bytes.len() > MAX_NOTEBOOK_BYTES {
        exn::bail!(ControlError::invalid_sql(
            "Notebook file exceeds maximum supported size (4 MiB)"
        ));
    }
    String::from_utf8(bytes)
        .map_err(|e| ControlError::internal(format!("Cannot read notebook '{name}': {e}")).into())
}

fn extract_notebook_title(content: &str) -> Option<String> {
    for line in content.lines().take(20) {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("-- title:") {
            let title = rest.trim();
            if !title.is_empty() {
                return Some(title.to_owned());
            }
        }
    }
    None
}

/// Enforces strict same-origin and Host allowlist checks on unauthenticated local notebook writes
/// (PUT/DELETE) to block both cross-site requests and DNS rebinding attacks.
pub(crate) fn verify_same_origin_write(
    req: &ParsedHttpRequest,
    local: SocketAddr,
) -> exn::Result<(), ControlError> {
    if let Some(fetch_site) = req.headers.get("sec-fetch-site")
        && !fetch_site.trim().eq_ignore_ascii_case("same-origin")
    {
        exn::bail!(ControlError::access_denied(
            "Cross-site notebook write rejected (Sec-Fetch-Site must be same-origin)"
        ));
    }
    let Some(host) = req
        .headers
        .get("host")
        .map(|h| h.trim())
        .filter(|h| !h.is_empty())
    else {
        exn::bail!(ControlError::access_denied(
            "Notebook write rejected (missing Host header)"
        ));
    };
    let Some(authority) = Authority::parse(host) else {
        exn::bail!(ControlError::access_denied(
            "Notebook write rejected (invalid Host header)"
        ));
    };
    if !authority.matches_socket(local) {
        exn::bail!(ControlError::access_denied(
            "Notebook write rejected (Host is not an allowed loopback/bound address)"
        ));
    }
    let Some(origin) = req
        .headers
        .get("origin")
        .map(|o| o.trim())
        .filter(|o| !o.is_empty())
    else {
        exn::bail!(ControlError::access_denied(
            "Notebook write rejected (missing Origin header in local unauthenticated mode)"
        ));
    };
    if origin.eq_ignore_ascii_case("null") || !authority.matches_origin(origin) {
        exn::bail!(ControlError::access_denied(
            "Cross-origin notebook write rejected (Origin does not match Host)"
        ));
    }
    Ok(())
}

fn notebook_etag(content: &str) -> String {
    let hex = blake3::hash(content.as_bytes()).to_hex();
    format!("\"blake3:{}\"", &hex[..32])
}

fn check_if_match(
    dir: &Path,
    name: &str,
    condition: Option<&str>,
) -> exn::Result<(), ControlError> {
    let Some(tags) = condition.map(str::trim).filter(|v| *v != "*") else {
        return Ok(());
    };
    match safe_fs::read_notebook(dir, name) {
        Ok((content, ..)) => {
            let etag = notebook_etag(&content);
            if tags.split(',').any(|tag| {
                let tag = tag.trim();
                tag.strip_prefix("W/").unwrap_or(tag).trim() == etag
            }) {
                return Ok(());
            }
        }
        Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => {}
        Err(e) => return Err(e),
    }
    exn::bail!(ControlError::cas_conflict(
        "Notebook was modified concurrently (If-Match precondition failed)"
    ))
}

pub(crate) async fn route(
    req: &ParsedHttpRequest,
    local: SocketAddr,
    control: &ControlPlane,
) -> HttpOut {
    let sub = req.path.strip_prefix("/api/v1/notebooks").unwrap_or("");

    if sub == "/check-versions" && req.method == "POST" {
        return versions::route_check_versions(req, control).await;
    }

    let notebooks_dir = control.jobs.options.notebooks_dir.clone();
    if (sub.is_empty() || sub == "/") && req.method == "GET" {
        let Some(dir) = notebooks_dir else {
            return HttpOut::json(200, &json!({ "enabled": false, "notebooks": [] }));
        };
        return match spawn_checked("Notebook list failed", move || {
            safe_fs::list_notebooks(&dir)
        })
        .await
        {
            Ok(notebooks) => {
                HttpOut::json(200, &json!({ "enabled": true, "notebooks": notebooks }))
            }
            Err(e) => HttpOut::error(&e),
        };
    }

    let Some(raw_name) = sub.strip_prefix('/').filter(|s| !s.is_empty()) else {
        return HttpOut::not_found("Not found");
    };
    let name = raw_name.to_owned();

    let Some(dir) = notebooks_dir else {
        return HttpOut::not_found(
            "Workspace notebooks directory is not enabled on this server (start with -w Goosefile or --notebooks-dir)",
        );
    };

    if req.method == "GET" {
        return match spawn_checked("Notebook read failed", move || {
            safe_fs::read_notebook(&dir, &name)
        })
        .await
        {
            Ok((content, updated_at_ms, size_bytes)) => {
                let etag = notebook_etag(&content);
                HttpOut::json(
                    200,
                    &json!({
                        "name": raw_name,
                        "content": content,
                        "etag": etag,
                        "updated_at_ms": updated_at_ms,
                        "size_bytes": size_bytes,
                    }),
                )
                .with_header("ETag", etag)
            }
            Err(e) => HttpOut::error(&e),
        };
    }
    if !matches!(req.method.as_str(), "PUT" | "DELETE") {
        return HttpOut::error_with_status(
            405,
            &ControlError::invalid_request("Method not allowed"),
        );
    }
    if !control.auth_state().requires_auth()
        && let Err(e) = verify_same_origin_write(req, local)
    {
        return HttpOut::error(&e);
    }
    let content = if req.method == "PUT" {
        if !req.is_json_content_type() {
            return HttpOut::error_with_status(
                415,
                &ControlError::invalid_request("Expected Content-Type application/json"),
            );
        }
        let body: PutNotebookBody = match serde_json::from_slice(&req.body) {
            Ok(v) => v,
            Err(e) => {
                return HttpOut::error(&ControlError::invalid_request(format!(
                    "Invalid notebook save payload: {e}"
                )));
            }
        };
        Some(body.content)
    } else {
        None
    };
    let condition = req.headers.get("if-match").cloned();
    match spawn_checked("Notebook mutation failed", move || {
        // Serialize the comparison and mutation, including unconditional writes.
        static MUTATIONS: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
        let _guard = MUTATIONS.lock();
        check_if_match(&dir, &name, condition.as_deref())?;
        if let Some(content) = content {
            let (updated_at_ms, size_bytes) =
                safe_fs::write_notebook_atomic(&dir, &name, &content)?;
            Ok(Some((updated_at_ms, size_bytes, notebook_etag(&content))))
        } else {
            safe_fs::delete_notebook(&dir, &name)?;
            Ok(None)
        }
    })
    .await
    {
        Ok(Some((updated_at_ms, size_bytes, etag))) => HttpOut::json(
            200,
            &json!({
                "name": raw_name,
                "etag": etag,
                "updated_at_ms": updated_at_ms,
                "size_bytes": size_bytes,
            }),
        )
        .with_header("ETag", etag),
        Ok(None) => HttpOut::json(200, &json!({ "deleted": true, "name": raw_name })),
        Err(e) if e.code == goose_ir::ErrorCode::CasConflict => HttpOut::error_with_status(412, &e),
        Err(e) => HttpOut::error(&e),
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod test_support {
    use std::collections::BTreeSet;
    use std::sync::atomic::AtomicBool;

    use super::*;

    pub const MAX_NOTEBOOK_BYTES: usize = super::MAX_NOTEBOOK_BYTES;
    pub const MAX_CHECK_VERSIONS: usize = super::versions::MAX_CHECK_VERSIONS;
    pub const MAX_CONCURRENT_VERSION_CHECKS: usize = super::versions::MAX_CONCURRENT_VERSION_CHECKS;

    pub fn acquire_version_check_slot() -> Option<impl Drop> {
        super::versions::VersionCheckSlot::acquire()
    }

    pub fn abandons_on_disconnect(req: &ParsedHttpRequest) -> bool {
        super::abandons_on_disconnect(req)
    }

    pub fn collect_source_versions(
        control: &ControlPlane,
        referenced_tables: &[String],
        exclude_aliases: &BTreeSet<String>,
    ) -> Vec<SourceVersionDto> {
        super::collect_source_versions(control, referenced_tables, exclude_aliases)
    }

    pub fn check_source_versions(
        control: &ControlPlane,
        workspace: Option<&goose_io::workspace::WorkspaceSpec>,
        previous: &[SourceVersionDto],
        cancel: &AtomicBool,
    ) -> exn::Result<Vec<SourceVersionDriftDto>, ControlError> {
        super::versions::check_source_versions(control, workspace, previous, cancel)
    }

    pub fn probe_notebook_title(file: impl Read) -> Option<String> {
        super::probe_notebook_title(file)
    }

    pub fn read_notebook_text(file: impl Read, name: &str) -> exn::Result<String, ControlError> {
        super::read_notebook_text(file, name)
    }

    pub fn list_notebooks(dir: &Path) -> exn::Result<Vec<NotebookMetaDto>, ControlError> {
        super::safe_fs::list_notebooks(dir)
    }

    pub fn read_notebook(dir: &Path, name: &str) -> exn::Result<(String, u64, u64), ControlError> {
        super::safe_fs::read_notebook(dir, name)
    }

    pub fn portable_list_notebooks(dir: &Path) -> exn::Result<Vec<NotebookMetaDto>, ControlError> {
        super::portable::list_notebooks(dir)
    }

    pub fn portable_read_notebook(
        dir: &Path,
        name: &str,
    ) -> exn::Result<(String, u64, u64), ControlError> {
        super::portable::read_notebook(dir, name)
    }

    pub fn portable_write_notebook_atomic(
        dir: &Path,
        name: &str,
        content: &str,
    ) -> exn::Result<(u64, u64), ControlError> {
        super::portable::write_notebook_atomic(dir, name, content)
    }

    pub fn portable_delete_notebook(dir: &Path, name: &str) -> exn::Result<(), ControlError> {
        super::portable::delete_notebook(dir, name)
    }
}
