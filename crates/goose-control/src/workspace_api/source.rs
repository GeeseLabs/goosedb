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

//! Local and remote storage backends implementing [`WorkspaceSource`].

use std::fs;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_io::OpenDalObjectStore;
use goose_io::credentials::StorageCredentials;

use crate::ControlError;

pub(super) const MAX_WORKSPACE_BYTES: usize = 8 << 20;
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

    /// Bind editor validators to the source even when two files have identical contents.
    fn editor_etag(&self, tag: &str) -> String {
        match self.local_path() {
            Some(path) => workspace_sha256_hex(&format!("{}\0{tag}", path.display())),
            None => tag.to_owned(),
        }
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
pub(super) fn strong_etag(raw: &str) -> exn::Result<&str, ControlError> {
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

    fn editor_etag(&self, tag: &str) -> String {
        workspace_sha256_hex(&format!("{}\0{tag}", self.uri))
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
