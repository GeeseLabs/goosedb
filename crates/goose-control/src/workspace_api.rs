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

//! Server workspace source abstraction (`WorkspaceSource`) and safe HTTP GET/PUT handlers.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_io::OpenDalObjectStore;
use goose_io::credentials::StorageCredentials;
use goose_io::workspace::ChangeKind;
use goose_io::workspace::TrustPosture;
use goose_io::workspace::WorkspaceFormat;
use goose_io::workspace::WorkspaceSpec;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::ControlError;
use crate::ControlPlane;
use crate::ReloadSummary;

/// Sentinel value placed in redacted inline credential fields returned by `GET /api/v1/workspace`.
pub const REDACTED_SECRET_PLACEHOLDER: &str = "<redacted>";
const MAX_WORKSPACE_BYTES: usize = 8 << 20;
static WORKSPACE_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Computes the lowercase 64-character SHA-256 hex digest of UTF-8 workspace content.
pub fn workspace_sha256_hex(content: &str) -> String {
    let digest = goose_io::auth::token_digest(content);
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Snapshot loaded from a [`WorkspaceSource`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceSourceDocument {
    pub content: String,
    pub etag: String,
}

/// Result of conditional loading from a [`WorkspaceSource`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkspaceLoad {
    Unchanged,
    Loaded(WorkspaceSourceDocument),
}

/// Thin storage abstraction over local and remote `Goosefile` backends.
///
/// Local files use content SHA-256 hex as `etag`; remote object-store backends can map
/// directly to conditional `If-None-Match` (`Unchanged`) and `If-Match` (`Conflict`).
pub trait WorkspaceSource: Send + Sync {
    /// Display filename without directory components (for example `"Goosefile.toml"`).
    fn basename(&self) -> String;

    /// Local filesystem path when backed by a local file.
    fn local_path(&self) -> Option<&Path> {
        None
    }

    /// Whether this source supports conditional write-back via [`Self::save_if_match`].
    fn is_writable(&self) -> bool {
        false
    }

    /// Loads the document if its current `etag` differs from `last_etag`.
    /// Passing `None` always reads the current document.
    fn load_if_changed(&self, last_etag: Option<&str>) -> exn::Result<WorkspaceLoad, ControlError>;

    fn load(&self) -> exn::Result<WorkspaceSourceDocument, ControlError> {
        match self.load_if_changed(None)? {
            WorkspaceLoad::Loaded(doc) => Ok(doc),
            WorkspaceLoad::Unchanged => exn::bail!(ControlError::internal(
                "Unconditional workspace load returned Unchanged"
            )),
        }
    }

    /// Atomically writes `content` only when the current `etag` matches `expected_etag`.
    /// Returns the new `etag`, or [`ControlError::conflict`] (HTTP 409) on mismatch.
    fn save_if_match(
        &self,
        content: &str,
        expected_etag: &str,
    ) -> exn::Result<String, ControlError>;
}

/// Local filesystem implementation of [`WorkspaceSource`].
#[derive(Debug, Clone)]
pub struct LocalWorkspaceSource {
    path: PathBuf,
}

impl LocalWorkspaceSource {
    pub fn new(path: PathBuf) -> Self {
        Self { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn read_local_utf8(path: &Path) -> exn::Result<String, ControlError> {
    let bytes = goose_ir::GlobalContext::current()
        .read_host_file_limited(path, MAX_WORKSPACE_BYTES + 1)
        .map_err(|err| {
            ControlError::invalid_request(format!(
                "Cannot read workspace file '{}': {err}",
                path.file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_else(|| "Goosefile.toml".into())
            ))
        })?;
    if bytes.len() > MAX_WORKSPACE_BYTES {
        exn::bail!(ControlError::invalid_request("Workspace exceeds 8 MiB"));
    }
    String::from_utf8(bytes)
        .map_err(|_| ControlError::invalid_request("Workspace file must be valid UTF-8").into())
}

fn write_local_atomic_preserving_permissions(
    path: &Path,
    content: &[u8],
) -> exn::Result<(), ControlError> {
    let orig_perms = match fs::symlink_metadata(path) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                exn::bail!(ControlError::access_denied(
                    "Refusing to overwrite symlink workspace file"
                ));
            }
            if !meta.file_type().is_file() {
                exn::bail!(ControlError::access_denied(
                    "Workspace target must be a regular file"
                ));
            }
            Some(meta.permissions())
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => {
            exn::bail!(ControlError::internal(format!(
                "Cannot inspect workspace file: {err}"
            )));
        }
    };

    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("Goosefile.toml");
    let seq = WORKSPACE_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));

    let mut open_opts = fs::OpenOptions::new();
    open_opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        open_opts.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }

    let mut tmp_file = open_opts.open(&tmp_path).map_err(|err| {
        ControlError::internal(format!("Cannot create workspace temp file: {err}"))
    })?;

    let write_res = (|| -> std::io::Result<()> {
        tmp_file.write_all(content)?;
        if let Some(perms) = &orig_perms {
            tmp_file.set_permissions(perms.clone())?;
        }
        tmp_file.sync_all()?;
        Ok(())
    })();
    drop(tmp_file);

    if let Err(err) = write_res {
        let _ = fs::remove_file(&tmp_path);
        exn::bail!(ControlError::internal(format!(
            "Cannot write workspace temp file: {err}"
        )));
    }

    if let Err(err) = fs::rename(&tmp_path, path) {
        let _ = fs::remove_file(&tmp_path);
        exn::bail!(ControlError::internal(format!(
            "Cannot atomically replace workspace file: {err}"
        )));
    }

    #[cfg(unix)]
    if let Ok(dir) = fs::File::open(parent) {
        let _ = dir.sync_all();
    }

    Ok(())
}

impl WorkspaceSource for LocalWorkspaceSource {
    fn basename(&self) -> String {
        self.path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "Goosefile.toml".into())
    }

    fn local_path(&self) -> Option<&Path> {
        Some(&self.path)
    }

    fn is_writable(&self) -> bool {
        match fs::symlink_metadata(&self.path) {
            Ok(meta) => !meta.file_type().is_symlink() && meta.file_type().is_file(),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => true,
            Err(_) => false,
        }
    }

    fn load_if_changed(&self, last_etag: Option<&str>) -> exn::Result<WorkspaceLoad, ControlError> {
        let content = read_local_utf8(&self.path)?;
        let etag = workspace_sha256_hex(&content);
        if last_etag.is_some_and(|prev| prev == etag) {
            return Ok(WorkspaceLoad::Unchanged);
        }
        Ok(WorkspaceLoad::Loaded(WorkspaceSourceDocument {
            content,
            etag,
        }))
    }

    fn save_if_match(
        &self,
        content: &str,
        expected_etag: &str,
    ) -> exn::Result<String, ControlError> {
        if content.len() > MAX_WORKSPACE_BYTES {
            exn::bail!(ControlError::invalid_request("Workspace exceeds 8 MiB"));
        }
        let current = read_local_utf8(&self.path)?;
        let current_etag = workspace_sha256_hex(&current);
        let expected = expected_etag.trim();
        if expected.is_empty() || current_etag != expected {
            exn::bail!(ControlError::conflict(
                "Workspace file changed on disk; reload the latest version before saving"
            ));
        }
        write_local_atomic_preserving_permissions(&self.path, content.as_bytes())?;
        Ok(workspace_sha256_hex(content))
    }
}

/// Object-backed workspace. Call synchronous operations on a blocking worker.
#[derive(Clone)]
pub struct RemoteWorkspaceSource {
    store: OpenDalObjectStore,
    uri: String,
    writable: bool,
}

impl RemoteWorkspaceSource {
    pub fn new(
        uri: &str,
        credentials: StorageCredentials,
        read_only: bool,
    ) -> exn::Result<Self, ControlError> {
        let authority = uri
            .split_once("://")
            .and_then(|(_, rest)| rest.split('/').next())
            .unwrap_or_default();
        if !goose_io::is_remote_uri(uri)
            || uri.contains(['?', '#'])
            || (authority.contains(':') && authority.contains('@'))
        {
            exn::bail!(ControlError::invalid_request(
                "Expected a remote workspace URI without credentials, query or fragment"
            ));
        }
        let store =
            OpenDalObjectStore::from_uri(uri, credentials).map_err(ControlError::from_io)?;
        let writable = !read_only
            && store
                .supports_if_match(uri)
                .map_err(ControlError::from_io)?;
        Ok(Self {
            store,
            uri: uri.into(),
            writable,
        })
    }

    pub async fn load_if_changed_async(
        &self,
        last_etag: Option<&str>,
    ) -> exn::Result<WorkspaceLoad, ControlError> {
        let previous = last_etag
            .map(strong_etag)
            .transpose()?
            .map(|tag| format!(r#""{tag}""#));
        let result = self
            .store
            .read_if_changed(&self.uri, previous.as_deref(), MAX_WORKSPACE_BYTES)
            .await
            .map_err(ControlError::from_io)?;
        let Some((tag, bytes)) = result else {
            return Ok(WorkspaceLoad::Unchanged);
        };
        Ok(WorkspaceLoad::Loaded(WorkspaceSourceDocument {
            etag: strong_etag(&tag)?.to_owned(),
            content: String::from_utf8(bytes)
                .map_err(|_| ControlError::invalid_request("Workspace must be valid UTF-8"))?,
        }))
    }
}

// Expose one opaque value to the editor. Only send a single strong, quoted
// validator on the wire, never a wildcard or a list of alternative versions.
fn strong_etag(raw: &str) -> exn::Result<&str, ControlError> {
    let raw = raw.trim();
    let tag = raw
        .strip_prefix('"')
        .and_then(|v| v.strip_suffix('"'))
        .unwrap_or(raw);
    if tag.is_empty() || tag == "*" || !tag.bytes().all(|b| b.is_ascii_graphic() && b != b'"') {
        exn::bail!(ControlError::invalid_request(
            "Expected a strong workspace ETag"
        ));
    }
    Ok(tag)
}

impl WorkspaceSource for RemoteWorkspaceSource {
    fn basename(&self) -> String {
        self.uri.rsplit('/').next().unwrap_or_default().to_owned()
    }

    fn is_writable(&self) -> bool {
        self.writable
    }

    fn load_if_changed(&self, last_etag: Option<&str>) -> exn::Result<WorkspaceLoad, ControlError> {
        let source = self.clone();
        let previous = last_etag.map(str::to_owned);
        goose_io::run_io(async move { source.load_if_changed_async(previous.as_deref()).await })
    }

    fn save_if_match(
        &self,
        content: &str,
        expected_etag: &str,
    ) -> exn::Result<String, ControlError> {
        if !self.writable {
            exn::bail!(ControlError::access_denied("Remote workspace is read-only"));
        }
        if content.len() > MAX_WORKSPACE_BYTES {
            exn::bail!(ControlError::invalid_request("Workspace exceeds 8 MiB"));
        }
        let source = self.clone();
        let expected = format!(r#""{}""#, strong_etag(expected_etag)?);
        let bytes = content.as_bytes().to_vec();
        let tag = goose_io::run_io(async move {
            source
                .store
                .write_if_match_returning_etag(&source.uri, &expected, bytes)
                .await
        })
        .map_err(ControlError::from_io)?
        .ok_or_else(|| ControlError::conflict("Remote workspace changed, reload before saving"))?;
        Ok(strong_etag(&tag)?.to_owned())
    }
}

/// Optional validation hook installed by host entrypoints (`serve`, `ui`, `flock`) to
/// check server-level auth/access downgrade guards and startup-only field changes.
#[derive(Debug, Default, Clone)]
pub struct WorkspaceCandidateCheck {
    pub spec: Option<WorkspaceSpec>,
    pub memory_limit: Option<usize>,
    pub restart_required_fields: Vec<String>,
    pub warnings: Vec<String>,
}

pub type WorkspaceValidator =
    dyn Fn(&str, Option<&Path>) -> exn::Result<WorkspaceCandidateCheck, ControlError> + Send + Sync;

/// Response payload for `GET /api/v1/workspace`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceDocumentResponse {
    pub editable: bool,
    pub path_basename: Option<String>,
    pub content: String,
    pub etag: String,
    pub has_auth_section: bool,
    pub read_only: bool,
    pub has_redacted_secrets: bool,
}

/// Request payload for `PUT /api/v1/workspace`.
#[derive(Debug, Clone, Deserialize)]
pub struct PutWorkspaceRequest {
    pub content: String,
    #[serde(default, alias = "expected_digest")]
    pub expected_etag: String,
}

/// One structured diff entry returned by `PUT /api/v1/workspace`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkspaceChangeDto {
    pub kind: String,
    pub section: String,
    pub name: String,
}

/// Response payload for `PUT /api/v1/workspace` (both `?dry_run=true` and formal save).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PutWorkspaceResponse {
    pub valid: bool,
    pub saved: bool,
    pub dry_run: bool,
    pub etag: String,
    pub changes: Vec<WorkspaceChangeDto>,
    pub diff: String,
    #[serde(flatten)]
    pub reload: ReloadSummary,
}

fn detect_format(path: Option<&Path>, raw: &str) -> WorkspaceFormat {
    if let Some(p) = path
        && let Some(ext) = p.extension().and_then(|s| s.to_str())
    {
        match ext.to_ascii_lowercase().as_str() {
            "json" => return WorkspaceFormat::Json,
            "toml" => return WorkspaceFormat::Toml,
            "yaml" | "yml" => return WorkspaceFormat::Yaml,
            _ => {}
        }
    }
    WorkspaceFormat::sniff(raw)
}

fn collect_literal_auth_entries(spec: &WorkspaceSpec) -> BTreeMap<String, Value> {
    let mut out = BTreeMap::new();
    let value = serde_json::json!(spec);
    if let Some(auth_map) = value.get("auth").and_then(Value::as_object) {
        for (name, entry) in auth_map {
            if auth_entry_has_literal(entry) {
                out.insert(format!("auth.{name}"), entry.clone());
            }
        }
    }
    if let Some(profiles) = value.get("profiles").and_then(Value::as_object) {
        for (profile_name, profile) in profiles {
            if let Some(auth_map) = profile.get("auth").and_then(Value::as_object) {
                for (name, entry) in auth_map {
                    if auth_entry_has_literal(entry) {
                        out.insert(
                            format!("profiles.{profile_name}.auth.{name}"),
                            entry.clone(),
                        );
                    }
                }
            }
        }
    }
    out
}

fn auth_entry_has_literal(entry: &Value) -> bool {
    entry.as_object().is_some_and(|fields| {
        fields
            .values()
            .any(|v| v.as_object().is_some_and(|obj| obj.contains_key("literal")))
    })
}

fn auth_entry_lookup(spec: &WorkspaceSpec, key: &str) -> Option<Value> {
    let value = serde_json::json!(spec);
    if let Some(name) = key.strip_prefix("auth.") {
        return value.get("auth")?.get(name).cloned();
    }
    if let Some(rest) = key.strip_prefix("profiles.")
        && let Some((profile_name, auth_name)) = rest.split_once(".auth.")
    {
        return value
            .get("profiles")?
            .get(profile_name)?
            .get("auth")?
            .get(auth_name)
            .cloned();
    }
    None
}

fn replace_literals_with_placeholder(section: &mut Value) {
    if let Some(entries) = section.get_mut("auth").and_then(Value::as_object_mut) {
        for fields in entries.values_mut().filter_map(Value::as_object_mut) {
            for literal in fields.values_mut().filter_map(|v| v.get_mut("literal")) {
                *literal = Value::String(REDACTED_SECRET_PLACEHOLDER.into());
            }
        }
    }
}

fn spec_with_placeholder_redaction(spec: &WorkspaceSpec) -> WorkspaceSpec {
    let mut value = serde_json::json!(spec);
    replace_literals_with_placeholder(&mut value);
    if let Some(profiles) = value.get_mut("profiles").and_then(Value::as_object_mut) {
        for profile in profiles.values_mut() {
            replace_literals_with_placeholder(profile);
        }
    }
    serde_json::from_value(value).expect("redaction preserves the workspace shape")
}

fn strip_toml_limits_memory(raw: &str) -> Option<String> {
    let mut out = String::with_capacity(raw.len());
    let mut in_limits_section = false;
    let mut in_root = true;
    let mut removed = false;

    for chunk in raw.split_inclusive('\n') {
        let (line, ending) = match chunk.strip_suffix('\n') {
            Some(stripped) => (stripped, "\n"),
            None => (chunk, ""),
        };
        let trimmed = line.trim();
        if trimmed.starts_with('[') && !trimmed.starts_with("[[") {
            let header = trimmed
                .split('#')
                .next()
                .unwrap_or("")
                .trim()
                .trim_start_matches('[')
                .trim_end_matches(']')
                .trim();
            in_root = false;
            in_limits_section =
                header == "limits" || header == "\"limits\"" || header == "'limits'";
            out.push_str(chunk);
            continue;
        }
        if trimmed.starts_with("[[") {
            in_root = false;
            in_limits_section = false;
            out.push_str(chunk);
            continue;
        }
        if !trimmed.starts_with('#')
            && let Some((lhs, rhs)) = line.split_once('=')
        {
            let key = lhs.trim();
            let unquoted = key.trim_matches(|c| c == '"' || c == '\'');
            if in_limits_section && unquoted == "memory" {
                removed = true;
                continue;
            }
            if in_root
                && matches!(
                    key,
                    "limits.memory"
                        | "limits.\"memory\""
                        | "limits.'memory'"
                        | "\"limits\".memory"
                        | "\"limits\".\"memory\""
                )
            {
                removed = true;
                continue;
            }
            if in_root && unquoted == "limits" {
                let rhs_no_comment = rhs.split('#').next().unwrap_or("").trim();
                if let Some(inner) = rhs_no_comment
                    .strip_prefix('{')
                    .and_then(|s| s.strip_suffix('}'))
                {
                    let mut kept = Vec::new();
                    let mut stripped_here = false;
                    for entry in inner.split(',') {
                        let e_trim = entry.trim();
                        if e_trim.is_empty() {
                            continue;
                        }
                        let is_mem = e_trim.split_once('=').is_some_and(|(k, _)| {
                            k.trim().trim_matches(|c| c == '"' || c == '\'') == "memory"
                        });
                        if is_mem {
                            stripped_here = true;
                        } else {
                            kept.push(e_trim);
                        }
                    }
                    if stripped_here {
                        removed = true;
                        if !kept.is_empty() {
                            out.push_str(&format!("{lhs}= {{ {} }}{ending}", kept.join(", ")));
                        }
                        continue;
                    }
                }
            }
        }
        out.push_str(chunk);
    }

    removed.then_some(out)
}

fn strip_json_limits_memory(raw: &str) -> Option<String> {
    let mut val: Value = serde_json::from_str(raw).ok()?;
    let removed = val
        .get_mut("limits")
        .and_then(Value::as_object_mut)
        .and_then(|limits| limits.remove("memory"))
        .is_some();
    if !removed {
        return None;
    }
    serde_json::to_string(&val).ok()
}

/// Parses a workspace document purely in memory WITHOUT resolving profiles or reading any
/// `include` files, while tolerating the coordinator-level `limits.memory` field.
fn parse_pre_profile_spec(
    raw: &str,
    format: WorkspaceFormat,
) -> exn::Result<WorkspaceSpec, ControlError> {
    match goose_io::workspace::parse_str(raw, format) {
        Ok(spec) => Ok(spec),
        Err(first_err) => {
            let stripped = match format {
                WorkspaceFormat::Toml => strip_toml_limits_memory(raw),
                WorkspaceFormat::Json => strip_json_limits_memory(raw),
                WorkspaceFormat::Yaml => None,
            };
            if let Some(cleaned) = stripped
                && let Ok(spec) = goose_io::workspace::parse_str(&cleaned, format)
            {
                return Ok(spec);
            }
            Err(
                ControlError::invalid_request(goose_io::redact_uri_in_text(&first_err.message))
                    .into(),
            )
        }
    }
}

fn normalized_key(raw: &str) -> String {
    raw.trim()
        .trim_start_matches('-')
        .trim()
        .trim_matches(|c| c == '"' || c == '\'')
        .to_ascii_lowercase()
}

fn is_safe_auth_metadata_key(key: &str) -> bool {
    matches!(
        key,
        "type"
            | "region"
            | "endpoint"
            | "url_style"
            | "scope"
            | "internal"
            | "profile"
            | "role_arn"
            | "sts_endpoint"
            | "role_session_name"
            | "session_policy"
            | "credential_file"
            | "account_name"
            | "token_url"
            | "audience"
            | "token_exchange_uri"
            | "oidc_jwks_uri"
            | "oidc_issuer"
            | "oidc_audience"
            | "hmac_issuer"
            | "hmac_audience"
            | "tenant_claim"
            | "env"
            | "file"
    )
}

fn is_sensitive_key(raw_key: &str) -> bool {
    let key = normalized_key(raw_key);
    let leaf = key.rsplit('.').next().unwrap_or(&key);
    if is_safe_auth_metadata_key(leaf) {
        return false;
    }
    [
        "literal",
        "secret",
        "token",
        "password",
        "access_key",
        "key_id",
        "credential",
        "sas_token",
        "private_key",
    ]
    .iter()
    .any(|kw| leaf.contains(kw))
}

/// Splits a line into `(lhs, separator, rhs)` for TOML (`=`) or YAML/JSON (`:`), without
/// confusing scheme colons (`https://...`) for key separators.
fn split_kv_line(line: &str) -> Option<(&str, char, &str)> {
    let eq_pos = line.find('=');
    let colon_pos = line
        .find(':')
        .filter(|&idx| !line[idx..].starts_with("://") && !line[..idx].contains("://"));
    match (eq_pos, colon_pos) {
        (Some(e), Some(c)) if e < c => Some((&line[..e], '=', &line[e + 1..])),
        (Some(e), None) => Some((&line[..e], '=', &line[e + 1..])),
        (_, Some(c)) => {
            let lhs = &line[..c];
            let key = lhs.trim();
            if key.is_empty() || key.starts_with('[') || key.starts_with('{') {
                None
            } else {
                Some((lhs, ':', &line[c + 1..]))
            }
        }
        (None, None) => None,
    }
}

fn redact_raw_lines(raw: &str) -> (String, bool, bool) {
    let mut out = String::with_capacity(raw.len());
    let mut has_auth = false;
    let mut in_auth_section = false;
    let mut auth_yaml_indent: Option<usize> = None;
    let mut redacted_any = false;
    let mut in_multiline_delim: Option<&'static str> = None;
    let mut redact_until_brace_zero: usize = 0;

    for chunk in raw.split_inclusive('\n') {
        let (line, ending) = match chunk.strip_suffix('\n') {
            Some(stripped) => (stripped, "\n"),
            None => (chunk, ""),
        };
        if let Some(delim) = in_multiline_delim {
            if line.contains(delim) {
                in_multiline_delim = None;
            }
            continue;
        }
        let trimmed = line.trim();
        let lower = trimmed.to_ascii_lowercase();
        let indent = line.len() - line.trim_start().len();

        if redact_until_brace_zero > 0 {
            let opens = line.bytes().filter(|&b| b == b'{').count();
            let closes = line.bytes().filter(|&b| b == b'}').count();
            redact_until_brace_zero = redact_until_brace_zero
                .saturating_add(opens)
                .saturating_sub(closes);
            if let Some((lhs, sep, rhs)) = split_kv_line(line) {
                let leaf = normalized_key(lhs);
                let leaf_name = leaf.rsplit('.').next().unwrap_or(&leaf);
                if matches!(leaf_name, "env" | "file") {
                    out.push_str(chunk);
                    continue;
                }
                let suffix = if rhs.trim_end().ends_with(',') {
                    ","
                } else {
                    ""
                };
                out.push_str(&format!(
                    "{lhs}{sep} \"{REDACTED_SECRET_PLACEHOLDER}\"{suffix}{ending}"
                ));
                redacted_any = true;
            } else if trimmed == "}" || trimmed == "}," {
                out.push_str(chunk);
            } else if !trimmed.is_empty() && !trimmed.starts_with('#') {
                out.push_str(&format!("\"{REDACTED_SECRET_PLACEHOLDER}\"{ending}"));
                redacted_any = true;
            } else {
                out.push_str(chunk);
            }
            continue;
        }

        if trimmed.starts_with('[') && !trimmed.starts_with("[[") {
            in_auth_section = lower.starts_with("[auth")
                || lower.starts_with("[\"auth\"")
                || lower.contains(".auth.")
                || lower.contains(".auth]");
            auth_yaml_indent = None;
            if in_auth_section {
                has_auth = true;
            }
        } else if let Some(base_indent) = auth_yaml_indent
            && !trimmed.is_empty()
            && !trimmed.starts_with('#')
            && indent <= base_indent
            && !trimmed.starts_with('}')
        {
            in_auth_section = false;
            auth_yaml_indent = None;
        }
        if lower.starts_with("auth.")
            || lower.contains(".auth.")
            || lower.starts_with("auth:")
            || lower.starts_with("\"auth\"")
        {
            has_auth = true;
            if lower.starts_with("auth:") || lower.starts_with("\"auth\"") {
                in_auth_section = true;
                auth_yaml_indent = Some(indent);
            }
        }

        let mut processed = goose_io::redact_uri_in_text(line);
        if processed != line {
            redacted_any = true;
        }

        if !trimmed.starts_with('#')
            && let Some((lhs, sep, rhs)) = split_kv_line(&processed)
        {
            let rhs_trim = rhs.trim();
            let rhs_no_comma = rhs_trim.trim_end_matches(',').trim();
            let trailing_comma = if rhs_trim.ends_with(',') { "," } else { "" };
            let key_norm = normalized_key(lhs);
            let leaf = key_norm.rsplit('.').next().unwrap_or(&key_norm);
            let inline_contains_literal = rhs_no_comma.to_ascii_lowercase().contains("literal");
            let opens = rhs_no_comma.bytes().filter(|&b| b == b'{').count();
            let closes = rhs_no_comma.bytes().filter(|&b| b == b'}').count();
            let unclosed_brace = opens > closes;

            if inline_contains_literal && rhs_no_comma.starts_with('{') {
                if unclosed_brace {
                    redact_until_brace_zero = opens - closes;
                }
                processed = if sep == '=' {
                    format!("{lhs}= {{ literal = \"{REDACTED_SECRET_PLACEHOLDER}\" }}")
                } else {
                    format!(
                        "{lhs}: {{ \"literal\": \"{REDACTED_SECRET_PLACEHOLDER}\" }}{trailing_comma}"
                    )
                };
                redacted_any = true;
            } else if is_sensitive_key(lhs) {
                if unclosed_brace {
                    redact_until_brace_zero = opens - closes;
                    // Keep the opening brace line so structure stays readable while inner
                    // lines are redacted fail-closed.
                    if inline_contains_literal {
                        processed =
                            format!("{lhs}{sep} \"{REDACTED_SECRET_PLACEHOLDER}\"{trailing_comma}");
                        redacted_any = true;
                    }
                } else if !rhs_no_comma.starts_with('{') && !rhs_no_comma.is_empty() {
                    if rhs_no_comma.starts_with("\"\"\"") && !rhs_no_comma[3..].contains("\"\"\"") {
                        in_multiline_delim = Some("\"\"\"");
                    } else if rhs_no_comma.starts_with("'''") && !rhs_no_comma[3..].contains("'''")
                    {
                        in_multiline_delim = Some("'''");
                    }
                    processed =
                        format!("{lhs}{sep} \"{REDACTED_SECRET_PLACEHOLDER}\"{trailing_comma}");
                    redacted_any = true;
                }
            } else if in_auth_section
                && !is_safe_auth_metadata_key(leaf)
                && !rhs_no_comma.is_empty()
                && !rhs_no_comma.starts_with('{')
            {
                if rhs_no_comma.starts_with("\"\"\"") && !rhs_no_comma[3..].contains("\"\"\"") {
                    in_multiline_delim = Some("\"\"\"");
                } else if rhs_no_comma.starts_with("'''") && !rhs_no_comma[3..].contains("'''") {
                    in_multiline_delim = Some("'''");
                }
                processed = format!("{lhs}{sep} \"{REDACTED_SECRET_PLACEHOLDER}\"{trailing_comma}");
                redacted_any = true;
            }
        } else if in_auth_section
            && !trimmed.is_empty()
            && !trimmed.starts_with('#')
            && !trimmed.starts_with('[')
            && !matches!(trimmed, "{" | "}" | "},")
        {
            // Fail-closed: unknown bare/continuation value inside a malformed auth section.
            processed = format!("\"{REDACTED_SECRET_PLACEHOLDER}\"");
            redacted_any = true;
        }
        out.push_str(&processed);
        out.push_str(ending);
    }
    (out, has_auth, redacted_any)
}

/// Redacts inline credentials/secrets/tokens and URI passwords before returning workspace
/// text over HTTP. Never leaks plaintext secrets even if the document has syntax errors.
pub(crate) fn redact_workspace_content(
    raw: &str,
    path: Option<&Path>,
) -> (
    String,
    bool, /* has_auth_section */
    bool, /* has_redacted_secrets */
) {
    let format = detect_format(path, raw);
    match parse_pre_profile_spec(raw, format) {
        Ok(spec) => {
            let has_auth_section =
                !spec.auth.is_empty() || spec.profiles.values().any(|p| !p.auth.is_empty());
            let literal_entries = collect_literal_auth_entries(&spec);
            let uri_scrubbed = goose_io::redact_uri_in_text(raw);
            let has_uri_creds = uri_scrubbed != raw;
            if literal_entries.is_empty() && !has_uri_creds {
                return (raw.to_owned(), has_auth_section, false);
            }
            let redacted_spec = spec_with_placeholder_redaction(&spec);
            let rendered = goose_io::workspace::to_string(&redacted_spec, format)
                .map(|text| goose_io::redact_uri_in_text(&text))
                .unwrap_or_else(|_| redact_raw_lines(raw).0);
            (rendered, has_auth_section, true)
        }
        Err(_) => redact_raw_lines(raw),
    }
}

fn contains_redacted_placeholder(raw: &str, spec: &WorkspaceSpec) -> bool {
    if raw.contains(REDACTED_SECRET_PLACEHOLDER) {
        return true;
    }
    let value = serde_json::json!(spec);
    let check_auth = |section: &Value| -> bool {
        section
            .get("auth")
            .and_then(Value::as_object)
            .is_some_and(|entries| {
                entries.values().any(|entry| {
                    entry.as_object().is_some_and(|fields| {
                        fields.values().any(|v| {
                            v.get("literal").and_then(Value::as_str).is_some_and(|s| {
                                matches!(
                                    s.trim(),
                                    REDACTED_SECRET_PLACEHOLDER | "***" | "[redacted]"
                                ) || s.contains(REDACTED_SECRET_PLACEHOLDER)
                            })
                        })
                    })
                })
            })
    };
    if check_auth(&value) {
        return true;
    }
    value
        .get("profiles")
        .and_then(Value::as_object)
        .is_some_and(|profiles| profiles.values().any(check_auth))
}

fn parse_workspace_for_validation(
    raw: &str,
    path: Option<&Path>,
    profile: Option<&str>,
) -> exn::Result<WorkspaceSpec, ControlError> {
    if let Some(file_path) = path {
        let _ctx = goose_ir::GlobalContext::builder_from_host()
            .host_file(file_path, raw)
            .build()
            .enter();
        return goose_io::workspace::load_from_path(file_path, profile, TrustPosture::TrustedHost)
            .map(|loaded| loaded.spec)
            .map_err(|err| {
                ControlError::invalid_request(goose_io::redact_uri_in_text(&err.message)).into()
            });
    }
    let format = detect_format(None, raw);
    let spec = goose_io::workspace::parse_str(raw, format)
        .map_err(|err| ControlError::invalid_request(goose_io::redact_uri_in_text(&err.message)))?
        .resolve_profile(profile)
        .map_err(|err| ControlError::invalid_request(goose_io::redact_uri_in_text(&err.message)))?;
    spec.validate_resources(TrustPosture::RemoteUntrusted)
        .map_err(|err| ControlError::invalid_request(goose_io::redact_uri_in_text(&err.message)))?;
    Ok(spec)
}

fn diff_to_dtos(diff: &goose_io::workspace::WorkspaceDiff) -> Vec<WorkspaceChangeDto> {
    diff.changes
        .iter()
        .map(|change| WorkspaceChangeDto {
            kind: match change.kind {
                ChangeKind::Added => "added".into(),
                ChangeKind::Modified => "modified".into(),
                ChangeKind::Removed => "removed".into(),
            },
            section: change.section.to_owned(),
            name: change.name.clone(),
        })
        .collect()
}

pub(crate) fn get_workspace(
    control: &ControlPlane,
) -> exn::Result<WorkspaceDocumentResponse, ControlError> {
    let read_only = control.jobs.options.read_only;
    let Some(source) = control.workspace_source() else {
        return Ok(WorkspaceDocumentResponse {
            editable: false,
            path_basename: None,
            content: String::new(),
            etag: String::new(),
            has_auth_section: false,
            read_only,
            has_redacted_secrets: false,
        });
    };
    let loaded = source.load()?;
    let (content, has_auth_section, has_redacted_secrets) =
        redact_workspace_content(&loaded.content, source.local_path());
    Ok(WorkspaceDocumentResponse {
        editable: !read_only && source.is_writable(),
        path_basename: Some(source.basename()),
        content,
        etag: loaded.etag,
        has_auth_section,
        read_only,
        has_redacted_secrets,
    })
}

pub(crate) fn put_workspace(
    control: &ControlPlane,
    req: PutWorkspaceRequest,
    dry_run: bool,
) -> exn::Result<PutWorkspaceResponse, ControlError> {
    if control.jobs.options.read_only {
        exn::bail!(ControlError::access_denied(
            "Server is running in read-only mode; online workspace edits are disabled"
        ));
    }
    let Some(source) = control.workspace_source() else {
        exn::bail!(ControlError::access_denied(
            "Server workspace is not configured for online editing"
        ));
    };
    if !source.is_writable() {
        exn::bail!(ControlError::access_denied(
            "Server workspace source is not editable"
        ));
    }
    if req.content.len() > MAX_WORKSPACE_BYTES {
        exn::bail!(ControlError::invalid_request("Workspace exceeds 8 MiB"));
    }

    let mut active_etag = control.reload_lock.lock();

    // 1. Read current document and verify optimistic concurrency token (`expected_etag`).
    let current_doc = source.load()?;
    let expected = if source.local_path().is_none() {
        strong_etag(&req.expected_etag).unwrap_or_default()
    } else {
        req.expected_etag.trim()
    };
    if expected.is_empty() || current_doc.etag != expected {
        exn::bail!(ControlError::conflict(
            "Workspace changed, reload the latest version before saving"
        ));
    }

    // 2. Reject redaction placeholders before doing any deeper work.
    if req.content.contains(REDACTED_SECRET_PLACEHOLDER) {
        exn::bail!(ControlError::invalid_request(
            "Submitted workspace contains redacted secret placeholders; edit inline credentials directly on disk or switch to env/file references"
        ));
    }

    let local_path = source.local_path();
    let profile = control.workspace_profile();
    let format = detect_format(local_path, &req.content);
    let current_format = detect_format(local_path, &current_doc.content);

    // 3. Parse candidate purely in memory (pre-profile, zero `include` expansion) and enforce
    //    immutability of `include`, redacted secrets, `[auth]`, `[profiles.*.auth]`, and URI
    //    credentials BEFORE invoking `validator` or `load_from_path`. Fail closed if parsing fails.
    let cand_raw_spec = parse_pre_profile_spec(&req.content, format)?;
    if contains_redacted_placeholder(&req.content, &cand_raw_spec) {
        exn::bail!(ControlError::invalid_request(
            "Submitted workspace contains redacted secret placeholders; edit inline credentials directly on disk or switch to env/file references"
        ));
    }

    if local_path.is_none() && goose_io::redact_uri_in_text(&req.content) != req.content {
        exn::bail!(ControlError::invalid_request(
            "Cannot save embedded URI credentials"
        ));
    }
    if goose_io::redact_uri_in_text(&current_doc.content) != current_doc.content {
        exn::bail!(ControlError::invalid_request(
            "Current workspace file contains redacted URI credentials; edit the file directly on disk or switch to env/file references"
        ));
    }

    let current_raw_spec = parse_pre_profile_spec(&current_doc.content, current_format).ok();
    if let Some(ref disk_spec) = current_raw_spec {
        if disk_spec.include != cand_raw_spec.include {
            exn::bail!(ControlError::access_denied(
                "Online workspace editing cannot add, modify, or remove include entries; update include directives on disk and trigger reload"
            ));
        }
        let disk_redacted = collect_literal_auth_entries(disk_spec);
        for (section_key, disk_entry) in &disk_redacted {
            let cand_entry = auth_entry_lookup(&cand_raw_spec, section_key);
            if cand_entry.as_ref() != Some(disk_entry) {
                exn::bail!(ControlError::invalid_request(format!(
                    "Cannot overwrite or modify redacted secret section '{section_key}' over HTTP; edit the file directly on disk or switch to env/file references"
                )));
            }
        }
        if disk_spec.auth != cand_raw_spec.auth {
            exn::bail!(ControlError::access_denied(
                "Online workspace editing cannot add, modify, or remove [auth] sections; update [auth] on disk and trigger reload"
            ));
        }
        let disk_profile_auths: BTreeMap<&str, _> = disk_spec
            .profiles
            .iter()
            .filter(|(_, p)| !p.auth.is_empty())
            .map(|(k, p)| (k.as_str(), &p.auth))
            .collect();
        let cand_profile_auths: BTreeMap<&str, _> = cand_raw_spec
            .profiles
            .iter()
            .filter(|(_, p)| !p.auth.is_empty())
            .map(|(k, p)| (k.as_str(), &p.auth))
            .collect();
        if disk_profile_auths != cand_profile_auths {
            exn::bail!(ControlError::access_denied(
                "Online workspace editing cannot add, modify, or remove [profiles.*.auth] sections; update [auth] on disk and trigger reload"
            ));
        }
    } else {
        let (_, disk_has_auth, disk_had_redacted) =
            redact_workspace_content(&current_doc.content, local_path);
        if disk_had_redacted {
            exn::bail!(ControlError::invalid_request(
                "Current workspace file contains redacted inline credentials; edit the file directly on disk or switch to env/file references"
            ));
        }
        if !cand_raw_spec.include.is_empty() {
            exn::bail!(ControlError::access_denied(
                "Online workspace editing cannot add, modify, or remove include entries; update include directives on disk and trigger reload"
            ));
        }
        let cand_has_auth = !cand_raw_spec.auth.is_empty()
            || cand_raw_spec.profiles.values().any(|p| !p.auth.is_empty());
        if disk_has_auth || cand_has_auth {
            exn::bail!(ControlError::access_denied(
                "Online workspace editing cannot add, modify, or remove [auth] sections; update [auth] on disk and trigger reload"
            ));
        }
    }

    // 4. Now that `include` and `[auth]` immutability are verified, run host validation hook
    //    (auth/access downgrade + startup-only fields) and compose the resolved candidate spec.
    let hook_check = if let Some(validator) = control.workspace_validator() {
        validator(&req.content, local_path)?
    } else {
        WorkspaceCandidateCheck::default()
    };

    let candidate_spec = match hook_check.spec {
        Some(spec) => spec,
        None => parse_workspace_for_validation(&req.content, local_path, profile)?,
    };
    if contains_redacted_placeholder(&req.content, &candidate_spec) {
        exn::bail!(ControlError::invalid_request(
            "Submitted workspace contains redacted secret placeholders; edit inline credentials directly on disk or switch to env/file references"
        ));
    }

    let current_resolved = if let Some(validator) = control.workspace_validator() {
        validator(&current_doc.content, local_path)
            .ok()
            .and_then(|check| check.spec)
            .or_else(|| {
                parse_workspace_for_validation(&current_doc.content, local_path, profile).ok()
            })
            .unwrap_or_default()
    } else {
        parse_workspace_for_validation(&current_doc.content, local_path, profile)
            .unwrap_or_default()
    };
    if current_resolved.auth != candidate_spec.auth {
        exn::bail!(ControlError::access_denied(
            "Online workspace editing cannot add, modify, or remove [auth] sections; update [auth] on disk and trigger reload"
        ));
    }

    // 5. Full in-memory baseline preparation (validates mounts, tables, views, auth refs).
    let loader = control.workspace_loader(hook_check.memory_limit);
    let staged_baseline =
        loader.prepare_baseline(control.warehouse_location.as_deref(), Some(&candidate_spec))?;
    let mounts = staged_baseline.runtime.mounts().iter().count();

    // 6. Compute structured diff and collect warnings (startup-only fields + shadowed relations).
    let workspace_diff = goose_io::workspace::diff(&current_resolved, &candidate_spec);
    let changes = diff_to_dtos(&workspace_diff);
    let diff = workspace_diff.to_string();

    let mut warnings = hook_check.warnings;
    let mut shadowed_seen: BTreeSet<String> = warnings.iter().cloned().collect();
    for warning in control.shadowed_workspace_warnings(&candidate_spec) {
        if shadowed_seen.insert(warning.clone()) {
            warnings.push(warning);
        }
    }
    let restart_required_fields = hook_check.restart_required_fields;

    let auth = control.auth_state();
    let static_tokens = auth.static_count();
    let cluster_tokens = auth.cluster_auth.count();

    if dry_run {
        return Ok(PutWorkspaceResponse {
            valid: true,
            saved: false,
            dry_run: true,
            etag: current_doc.etag,
            changes,
            diff,
            reload: ReloadSummary {
                reloaded: false,
                mounts,
                static_tokens,
                cluster_tokens,
                restart_required_fields,
                warnings,
            },
        });
    }

    // 7. Atomically save via WorkspaceSource::save_if_match, then trigger live reload.
    let new_etag = source.save_if_match(&req.content, &current_doc.etag)?;
    let reload_result = if control.has_reloader() {
        control.reload_unlocked(local_path.is_none().then_some(req.content.as_str()))
    } else {
        loader
            .reload_workspace_with_summary(
                control.warehouse_location.as_deref(),
                Some(&candidate_spec),
            )
            .map(|mut summary| {
                summary.restart_required_fields = restart_required_fields.clone();
                for w in &warnings {
                    if !summary.warnings.contains(w) {
                        summary.warnings.push(w.clone());
                    }
                }
                summary
            })
    };

    let mut summary = match reload_result {
        Ok(summary) => summary,
        Err(err) => {
            // Best-effort transactional rollback to the prior file contents if reload failed.
            let _ = source.save_if_match(&current_doc.content, &new_etag);
            return Err(err);
        }
    };
    *active_etag = Some(new_etag.clone());
    for field in restart_required_fields {
        if !summary.restart_required_fields.contains(&field) {
            summary.restart_required_fields.push(field);
        }
    }
    for warning in warnings {
        if !summary.warnings.contains(&warning) {
            summary.warnings.push(warning);
        }
    }

    Ok(PutWorkspaceResponse {
        valid: true,
        saved: true,
        dry_run: false,
        etag: new_etag,
        changes,
        diff,
        reload: summary,
    })
}
