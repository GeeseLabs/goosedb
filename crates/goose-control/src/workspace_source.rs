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

//! Read-only local and remote `Goosefile` storage backends for declarative reload and polling.

use std::io::Read as _;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_io::OpenDalObjectStore;
use goose_io::credentials::StorageCredentials;

use crate::ControlError;

const MAX_WORKSPACE_BYTES: usize = 8 << 20;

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

/// Read-only storage abstraction over local and remote `Goosefile` backends.
///
/// Local files use content SHA-256 hex as `etag`; remote object-store backends map directly to
/// conditional `If-None-Match` (`Unchanged`).
pub trait WorkspaceSource: Send + Sync {
    /// Display filename without directory components (for example `"Goosefile.toml"`).
    fn basename(&self) -> String;

    /// Local filesystem path when backed by a local file.
    fn local_path(&self) -> Option<&Path> {
        None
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
}

/// Local filesystem implementation of [`WorkspaceSource`].
#[derive(Clone)]
pub struct LocalWorkspaceSource {
    path: PathBuf,
    global: Option<Arc<goose_ir::GlobalContext>>,
}

impl std::fmt::Debug for LocalWorkspaceSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalWorkspaceSource")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl LocalWorkspaceSource {
    pub fn new(path: PathBuf) -> Self {
        Self { path, global: None }
    }

    pub fn with_global_context(path: PathBuf, global: Arc<goose_ir::GlobalContext>) -> Self {
        Self {
            path,
            global: Some(global),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

fn read_local_utf8(
    path: &Path,
    global: Option<&goose_ir::GlobalContext>,
) -> exn::Result<String, ControlError> {
    let raw = match global {
        Some(host) => host.read_host_file_limited(path, MAX_WORKSPACE_BYTES + 1),
        None => std::fs::File::open(path).and_then(|file| {
            let mut buf = Vec::new();
            file.take((MAX_WORKSPACE_BYTES + 1) as u64)
                .read_to_end(&mut buf)?;
            Ok(buf)
        }),
    };
    let bytes = raw.map_err(|err| {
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

    fn load_if_changed(&self, last_etag: Option<&str>) -> exn::Result<WorkspaceLoad, ControlError> {
        let content = read_local_utf8(&self.path, self.global.as_deref())?;
        let etag = workspace_sha256_hex(&content);
        if last_etag.is_some_and(|prev| prev == etag) {
            return Ok(WorkspaceLoad::Unchanged);
        }
        Ok(WorkspaceLoad::Loaded(WorkspaceSourceDocument {
            content,
            etag,
        }))
    }
}

/// Object-backed read-only workspace. Call synchronous operations on a blocking worker.
#[derive(Clone)]
pub struct RemoteWorkspaceSource {
    store: OpenDalObjectStore,
    uri: String,
}

impl RemoteWorkspaceSource {
    pub fn new(uri: &str, credentials: StorageCredentials) -> exn::Result<Self, ControlError> {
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
        Ok(Self {
            store,
            uri: uri.into(),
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

    fn load_if_changed(&self, last_etag: Option<&str>) -> exn::Result<WorkspaceLoad, ControlError> {
        let source = self.clone();
        let previous = last_etag.map(str::to_owned);
        goose_io::run_io_on(&self.store.host, async move {
            source.load_if_changed_async(previous.as_deref()).await
        })
    }
}
