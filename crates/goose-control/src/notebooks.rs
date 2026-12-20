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

#[cfg(not(unix))]
mod portable;
#[cfg(unix)]
mod unix;

use std::collections::BTreeSet;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::UNIX_EPOCH;

use goose_io::IcebergTableSource;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;

#[cfg(not(unix))]
use self::portable as safe_fs;
#[cfg(unix)]
use self::unix as safe_fs;
use crate::ControlCatalog;
use crate::ControlError;
use crate::ControlPlane;
use crate::catalog_refresh;
use crate::http_protocol::Authority;
use crate::http_protocol::HttpOut;
use crate::http_protocol::ParsedHttpRequest;
use crate::http_protocol::spawn_checked;

const MAX_NOTEBOOK_BYTES: usize = 4 * 1024 * 1024;
const FULL_HASH_MAX_BYTES: u64 = 16 * 1024 * 1024;
const PARTIAL_HASH_EDGE_BYTES: usize = 64 * 1024;
const NOTEBOOK_SUFFIX: &str = ".goose.sql";
static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);
/// A notebook records one source version per referenced table.
const MAX_CHECK_VERSIONS: usize = 256;
/// Drift checks may stat remote objects and hash local files on the blocking pool, so the
/// server runs only a few at once and refuses the rest.
const MAX_CONCURRENT_VERSION_CHECKS: usize = 4;
static ACTIVE_VERSION_CHECKS: AtomicUsize = AtomicUsize::new(0);

/// One of the `MAX_CONCURRENT_VERSION_CHECKS` slots, held until the blocking check returns.
struct VersionCheckSlot(());

impl VersionCheckSlot {
    fn acquire() -> Option<Self> {
        if ACTIVE_VERSION_CHECKS.fetch_add(1, Ordering::AcqRel) >= MAX_CONCURRENT_VERSION_CHECKS {
            ACTIVE_VERSION_CHECKS.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        Some(Self(()))
    }
}

impl Drop for VersionCheckSlot {
    fn drop(&mut self) {
        ACTIVE_VERSION_CHECKS.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Cancels the blocking check when its request future is dropped.
struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Drift checks only read state, so the connection abandons one when its client disconnects.
pub(crate) fn abandons_on_disconnect(req: &ParsedHttpRequest) -> bool {
    req.method == "POST" && req.path == "/api/v1/notebooks/check-versions"
}

fn validate_check_versions(versions: &[SourceVersionDto]) -> exn::Result<(), ControlError> {
    if versions.len() > MAX_CHECK_VERSIONS {
        exn::bail!(ControlError::invalid_sql(format!(
            "Too many source versions ({}); maximum is {MAX_CHECK_VERSIONS}",
            versions.len()
        )));
    }
    let mut tables = std::collections::HashSet::with_capacity(versions.len());
    for version in versions {
        if !tables.insert(version.table.to_ascii_lowercase()) {
            exn::bail!(ControlError::invalid_sql(format!(
                "Duplicate source version for table '{}'",
                goose_io::redact_uri(&version.table)
            )));
        }
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceVersionDto {
    pub table: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mtime_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    pub fingerprint: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceVersionDriftDto {
    pub table: String,
    pub kind: String,
    /// `"changed"` when backing data changed; `"unknown"` when the source cannot be resolved.
    #[serde(default = "default_changed_status")]
    pub status: String,
    pub previous_fingerprint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_snapshot_id: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_snapshot_id: Option<i64>,
    pub reason: String,
}

fn default_changed_status() -> String {
    "changed".into()
}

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

#[derive(Deserialize)]
struct CheckVersionsBody {
    #[serde(default)]
    workspace: Option<Box<serde_json::value::RawValue>>,
    #[serde(default)]
    versions: Vec<SourceVersionDto>,
}

pub(super) fn local_mtime_ms(meta: &std::fs::Metadata) -> Option<u64> {
    let modified = meta.modified().ok()?;
    let dur = modified.duration_since(UNIX_EPOCH).ok()?;
    u64::try_from(dur.as_millis()).ok()
}

/// Mixes local file identity (size, inode, ctime, mtime) and content blake3 digest into `h`
/// so same-size, same-millisecond overwrites never evade drift detection.
fn hash_local_file(path: &Path, h: &mut blake3::Hasher) -> Option<(u64, Option<u64>)> {
    let meta = std::fs::metadata(path).ok()?;
    let len = meta.len();
    let mtime = local_mtime_ms(&meta);
    h.update(&len.to_le_bytes());
    if let Ok(modified) = meta.modified()
        && let Ok(dur) = modified.duration_since(UNIX_EPOCH)
    {
        h.update(&dur.as_nanos().to_le_bytes());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        h.update(&meta.ino().to_le_bytes());
        h.update(&meta.ctime().to_le_bytes());
        h.update(&meta.ctime_nsec().to_le_bytes());
    }
    if let Ok(mut file) = std::fs::File::open(path) {
        if len <= FULL_HASH_MAX_BYTES {
            let mut buf = [0u8; 64 * 1024];
            while let Ok(n) = file.read(&mut buf) {
                if n == 0 {
                    break;
                }
                h.update(&buf[..n]);
            }
        } else {
            let mut buf = vec![0u8; PARTIAL_HASH_EDGE_BYTES];
            if let Ok(n) = file.read(&mut buf) {
                h.update(&buf[..n]);
            }
            if file
                .seek(SeekFrom::End(-(PARTIAL_HASH_EDGE_BYTES as i64)))
                .is_ok()
                && let Ok(n) = file.read(&mut buf)
            {
                h.update(&buf[..n]);
            }
        }
    }
    Some((len, mtime))
}

fn stamp_locations(
    locations: &[String],
    credentials: &goose_io::credentials::StorageCredentials,
) -> (Option<String>, Option<u64>, Option<u64>, String) {
    let mut h = blake3::Hasher::new();
    let mut max_mtime_ms: Option<u64> = None;
    let mut total_size: u64 = 0;
    let mut any_size = false;
    let mut remote_etags: Vec<String> = Vec::new();

    if let Ok(Some(stamps)) = catalog_refresh::parquet_location_stamps(locations, credentials) {
        for (loc, len, ver) in &stamps {
            h.update(loc.as_bytes());
            h.update(&len.to_le_bytes());
            h.update(&ver.to_le_bytes());
            total_size = total_size.saturating_add(*len);
            any_size = true;
            if goose_io::is_remote_uri(loc) {
                remote_etags.push(format!("{ver:016x}"));
            } else if let Ok(path) = goose_io::local_path_from_location(loc)
                && let Some((_, Some(ms))) = hash_local_file(&path, &mut h)
            {
                max_mtime_ms = Some(max_mtime_ms.map_or(ms, |cur| cur.max(ms)));
            }
        }
    } else {
        let mut sorted: Vec<&String> = locations.iter().collect();
        sorted.sort();
        for loc in sorted {
            h.update(loc.as_bytes());
            if !goose_io::is_remote_uri(loc)
                && let Ok(path) = goose_io::local_path_from_location(loc)
                && let Some((len, mtime)) = hash_local_file(&path, &mut h)
            {
                total_size = total_size.saturating_add(len);
                any_size = true;
                if let Some(ms) = mtime {
                    max_mtime_ms = Some(max_mtime_ms.map_or(ms, |cur| cur.max(ms)));
                }
            }
        }
    }

    let etag = if !remote_etags.is_empty() {
        Some(if remote_etags.len() == 1 {
            remote_etags.remove(0)
        } else {
            let mut eh = blake3::Hasher::new();
            for e in &remote_etags {
                eh.update(e.as_bytes());
            }
            eh.finalize().to_hex()[..16].to_owned()
        })
    } else {
        None
    };

    (
        etag,
        max_mtime_ms,
        any_size.then_some(total_size),
        h.finalize().to_hex()[..24].to_owned(),
    )
}

fn version_for_source(
    table: &str,
    source: &dyn TableSource,
    location: Option<&str>,
    credentials: &goose_io::credentials::StorageCredentials,
) -> SourceVersionDto {
    let redacted_table = goose_io::redact_uri(table);
    let any = source.as_any();
    if let Some(iceberg) = any.downcast_ref::<IcebergTableSource>() {
        let snapshot_id = iceberg.current_snapshot_id();
        let loc = location.filter(|l| !l.is_empty()).map(str::to_owned);
        let mut h = blake3::Hasher::new();
        h.update(b"iceberg:");
        if let Some(sid) = snapshot_id {
            h.update(&sid.to_le_bytes());
        }
        let mut mtime_ms = None;
        let mut etag = None;
        let mut size_bytes = source.estimated_size_bytes();
        if let Some(loc_str) = loc.as_deref() {
            h.update(loc_str.as_bytes());
            if let Ok(Some((meta_key, len, ver))) =
                catalog_refresh::metadata_stamp_location(loc_str, None, credentials)
            {
                h.update(meta_key.as_bytes());
                h.update(&len.to_le_bytes());
                h.update(&ver.to_le_bytes());
                if goose_io::is_remote_uri(&meta_key) {
                    etag = Some(format!("{ver:016x}"));
                } else if let Ok(path) = goose_io::local_path_from_location(&meta_key)
                    && let Some((_, ms)) = hash_local_file(&path, &mut h)
                {
                    mtime_ms = ms;
                }
                if size_bytes.is_none() {
                    size_bytes = Some(len);
                }
            }
        }
        return SourceVersionDto {
            table: redacted_table,
            kind: "iceberg".into(),
            location: loc.map(|l| goose_io::redact_uri(&l)),
            snapshot_id,
            etag,
            mtime_ms,
            size_bytes,
            fingerprint: format!("iceberg:{}", &h.finalize().to_hex()[..24]),
        };
    }

    let stamped_version = |kind: &str, keys: &[String]| {
        let locs: Vec<String> = if !keys.is_empty() {
            keys.to_vec()
        } else if let Some(loc) = location.filter(|l| !l.is_empty()) {
            vec![loc.to_owned()]
        } else {
            Vec::new()
        };
        let (etag, mtime_ms, size_bytes, digest) = stamp_locations(&locs, credentials);
        SourceVersionDto {
            table: redacted_table.clone(),
            kind: kind.into(),
            location: location.filter(|l| !l.is_empty()).map(goose_io::redact_uri),
            snapshot_id: None,
            etag,
            mtime_ms,
            size_bytes: size_bytes.or_else(|| source.estimated_size_bytes()),
            fingerprint: format!("{kind}:{digest}"),
        }
    };

    if let Some(pq) = any.downcast_ref::<ParquetTableSource>() {
        return stamped_version("parquet", pq.keys());
    }

    if let Some(text) = any.downcast_ref::<goose_io::TextTableSource>() {
        let kind = match text.format() {
            goose_io::TextFormat::Csv => "csv",
            goose_io::TextFormat::Tsv => "tsv",
            goose_io::TextFormat::Jsonl => "jsonl",
        };
        return stamped_version(kind, text.keys());
    }

    if any.is::<goose_io::GooseTableSource>() {
        return stamped_version("goose", &[]);
    }

    if any.is::<goose_sample::SampleTableSource>() || any.is::<goose_sample::SampleMetadataSource>()
    {
        let rows = source
            .estimated_row_count()
            .map(goose_ir::stats::Estimate::costing_value);
        let fingerprint = format!("sample:{redacted_table}:{rows:?}");
        return SourceVersionDto {
            table: redacted_table,
            kind: "sample".into(),
            location: None,
            snapshot_id: None,
            etag: None,
            mtime_ms: None,
            size_bytes: source.estimated_size_bytes(),
            fingerprint,
        };
    }

    let rows = source
        .estimated_row_count()
        .map(goose_ir::stats::Estimate::costing_value);
    let size = source.estimated_size_bytes();
    let fingerprint = format!("memory:{redacted_table}:{rows:?}:{size:?}");
    SourceVersionDto {
        table: redacted_table,
        kind: "memory".into(),
        location: location
            .filter(|l| !l.is_empty() && !l.starts_with("memory://"))
            .map(goose_io::redact_uri),
        snapshot_id: None,
        etag: None,
        mtime_ms: None,
        size_bytes: size,
        fingerprint,
    }
}

/// Fingerprint non-input tables from all bound statements before optimization.
pub(crate) fn collect_source_versions(
    control: &ControlPlane,
    referenced_tables: &[String],
    exclude_aliases: &BTreeSet<String>,
) -> Vec<SourceVersionDto> {
    let excluded: BTreeSet<String> = exclude_aliases
        .iter()
        .map(|s| s.to_ascii_lowercase())
        .collect();
    let table_names: BTreeSet<_> = referenced_tables
        .iter()
        .filter(|name| !excluded.contains(&name.to_ascii_lowercase()))
        .cloned()
        .collect();

    // Snapshot the sources, then stat and hash them without holding the catalog lock.
    let resolved: Vec<_> = {
        let state = control.catalog.read_state();
        let effective = state.session.effective_catalog();
        table_names
            .into_iter()
            .filter(|name| {
                control
                    .check_table_location(&state, name, crate::TableAccess::Show)
                    .is_ok()
            })
            .map(|name| {
                let source = effective
                    .get(&name)
                    .or_else(|| {
                        effective
                            .iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case(&name))
                            .map(|(_, v)| v)
                    })
                    .cloned();
                let record = state.table_record(&name);
                (name, source, record)
            })
            .collect()
    };

    let mut out = Vec::with_capacity(resolved.len());
    for (name, source, record) in resolved {
        let Some(src) = source else {
            out.push(SourceVersionDto {
                table: goose_io::redact_uri(&name),
                kind: "unknown".into(),
                location: None,
                snapshot_id: None,
                etag: None,
                mtime_ms: None,
                size_bytes: None,
                fingerprint: "unknown".into(),
            });
            continue;
        };
        let creds = record
            .as_ref()
            .map(|r| r.storage_credentials())
            .unwrap_or_default();
        let loc = record.as_ref().map(|r| r.location.as_str());
        out.push(version_for_source(&name, src.as_ref(), loc, &creds));
    }
    out
}

/// Checks recorded source versions against live server-known catalog/workspace sources.
/// Never trusts client-supplied `location` paths.
/// Stops between tables once `cancel` is set or the current inspection deadline expires.
pub(crate) fn check_source_versions(
    control: &ControlPlane,
    workspace: Option<&goose_io::workspace::WorkspaceSpec>,
    previous: &[SourceVersionDto],
    cancel: &AtomicBool,
) -> exn::Result<Vec<SourceVersionDriftDto>, ControlError> {
    let probe = control.session_overlay();
    if let Some(spec) = workspace {
        probe.authorize_workspace(spec)?;
        probe.apply_remote_workspace(spec)?;
    }

    let mut drifts = Vec::new();
    for prev in previous {
        if cancel.load(Ordering::Acquire) {
            exn::bail!(ControlError::cancelled("Source version check abandoned"));
        }
        if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
            exn::bail!(ControlError::timeout("Source version check timed out"));
        }
        probe.check_table_location(
            &probe.catalog.read_state(),
            &prev.table,
            crate::TableAccess::Show,
        )?;
        let lookup_ver = |catalog: &ControlCatalog, record: &crate::TableRecord| {
            let state = catalog.read_state();
            let eff = state.session.effective_catalog();
            eff.get(&record.name).map(|src| {
                version_for_source(
                    &prev.table,
                    src.as_ref(),
                    Some(&record.location),
                    &record.storage_credentials(),
                )
            })
        };
        let mut current_ver = None;
        if let Some(record) = probe.catalog.get_table(&prev.table) {
            let staged =
                ControlCatalog::from_session(probe.catalog.read_session().registration_context());
            if let Ok(Some(refreshed)) = staged.refresh_source(&record) {
                current_ver = lookup_ver(&staged, &refreshed);
            }
            if current_ver.is_none() {
                current_ver = lookup_ver(&probe.catalog, &record);
            }
        } else if let Ok(resolved) = probe.resolve_catalog_table(&prev.table)
            && let Some(source) = resolved.source
        {
            // Version checks are metadata operations. Use only the server-resolved
            // source, never a location supplied in the notebook.
            current_ver = Some(version_for_source(
                &prev.table,
                source.as_ref(),
                None,
                &resolved.record.storage_credentials(),
            ));
        }

        match current_ver {
            None => {
                let safe_table = goose_io::redact_uri(&prev.table);
                drifts.push(SourceVersionDriftDto {
                    table: safe_table.clone(),
                    kind: prev.kind.clone(),
                    status: "unknown".into(),
                    previous_fingerprint: prev.fingerprint.clone(),
                    current_fingerprint: None,
                    previous_snapshot_id: prev.snapshot_id,
                    current_snapshot_id: None,
                    reason: format!(
                        "Source version unknown (table '{safe_table}' not found in current catalog/workspace)"
                    ),
                });
            }
            Some(cur) if cur.fingerprint == "unknown" || prev.fingerprint == "unknown" => {
                drifts.push(SourceVersionDriftDto {
                    table: goose_io::redact_uri(&prev.table),
                    kind: cur.kind,
                    status: "unknown".into(),
                    previous_fingerprint: prev.fingerprint.clone(),
                    current_fingerprint: Some(cur.fingerprint),
                    previous_snapshot_id: prev.snapshot_id,
                    current_snapshot_id: cur.snapshot_id,
                    reason: "Source version unknown".into(),
                });
            }
            Some(cur)
                if cur.fingerprint != prev.fingerprint
                    || cur.snapshot_id != prev.snapshot_id
                    || cur.etag != prev.etag
                    || cur.mtime_ms != prev.mtime_ms
                    || cur.size_bytes != prev.size_bytes =>
            {
                let reason = if prev.snapshot_id != cur.snapshot_id {
                    format!(
                        "Iceberg snapshot changed ({:?} -> {:?})",
                        prev.snapshot_id, cur.snapshot_id
                    )
                } else if prev.etag != cur.etag {
                    "Object ETag/version changed".into()
                } else if prev.mtime_ms != cur.mtime_ms
                    || prev.size_bytes != cur.size_bytes
                    || cur.fingerprint != prev.fingerprint
                {
                    "Backing file modified".into()
                } else {
                    "Source data version changed".into()
                };
                drifts.push(SourceVersionDriftDto {
                    table: goose_io::redact_uri(&prev.table),
                    kind: cur.kind,
                    status: "changed".into(),
                    previous_fingerprint: prev.fingerprint.clone(),
                    current_fingerprint: Some(cur.fingerprint),
                    previous_snapshot_id: prev.snapshot_id,
                    current_snapshot_id: cur.snapshot_id,
                    reason,
                });
            }
            Some(_) => {}
        }
    }

    Ok(drifts)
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
        let body: CheckVersionsBody = match serde_json::from_slice(&req.body) {
            Ok(v) => v,
            Err(e) => {
                return HttpOut::error(&ControlError::invalid_request(format!(
                    "Invalid check-versions payload: {e}"
                )));
            }
        };
        if let Err(e) = validate_check_versions(&body.versions) {
            return HttpOut::error(&e);
        }
        let spec = match body.workspace {
            Some(val) => match crate::jobs::parse_remote_workspace(&val) {
                Ok(s) => Some(s),
                Err(e) => return HttpOut::error(&e),
            },
            None => None,
        };
        let Some(slot) = VersionCheckSlot::acquire() else {
            return HttpOut::error(&ControlError::new(
                goose_ir::ErrorCode::QuotaExceeded,
                "Too many concurrent source version checks; retry later",
            ));
        };
        let timeout = req
            .headers
            .get("x-goose-timeout-ms")
            .and_then(|v| v.parse::<u64>().ok());
        let cancel = Arc::new(AtomicBool::new(false));
        let _abandon = CancelOnDrop(cancel.clone());
        let control = control.clone();
        let versions = body.versions;
        return match spawn_checked("Source version check failed", move || {
            let _slot = slot;
            let _context = control.global.enter();
            let _tenant = control.enter_tenant();
            let _limits = control.enter_inspection_limits(timeout);
            check_source_versions(&control, spec.as_ref(), &versions, &cancel)
        })
        .await
        {
            Ok(changed) => HttpOut::json(200, &json!({ "changed": changed })),
            Err(e) => HttpOut::error(&e),
        };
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
        return HttpOut::json(404, &json!({ "error": "Not found" }));
    };
    let name = raw_name.to_owned();

    let Some(dir) = notebooks_dir else {
        return HttpOut::error_with_status(
            404,
            &ControlError::invalid_sql(
                "Workspace notebooks directory is not enabled on this server (start with -w Goosefile or --notebooks-dir)",
            ),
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
        if !req.headers.get("content-type").is_some_and(|v| {
            v.split(';')
                .next()
                .unwrap_or("")
                .trim()
                .eq_ignore_ascii_case("application/json")
        }) {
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
    use super::*;

    pub const MAX_NOTEBOOK_BYTES: usize = super::MAX_NOTEBOOK_BYTES;
    pub const MAX_CHECK_VERSIONS: usize = super::MAX_CHECK_VERSIONS;
    pub const MAX_CONCURRENT_VERSION_CHECKS: usize = super::MAX_CONCURRENT_VERSION_CHECKS;

    pub fn acquire_version_check_slot() -> Option<impl Drop> {
        super::VersionCheckSlot::acquire()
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
        super::check_source_versions(control, workspace, previous, cancel)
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
}
