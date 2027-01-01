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

//! High-level object listing, conditional writes, deletion, and S3 multipart cleanup
//! for [`crate::opendal_store::OpenDalObjectStore`].

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use futures_core::Stream as _;
use goose_ir::ErrorCode;
use opendal::Operator;
use reqsign_core::SignRequest;

use crate::IoError;
use crate::credentials::ScopedGrant;
use crate::global::S3CasProbeKey;
use crate::global::S3CasProbeOutcome;
use crate::object_store::ObjectStore;
use crate::object_store::before_deadline;
use crate::object_store::io_deadline;
use crate::opendal_store::DEFAULT_OP_TIMEOUT;
use crate::opendal_store::InvalidateCacheLease;
use crate::opendal_store::ListedEntry;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::ResolvedTarget;
use crate::opendal_store::diagnostics::StorageErrorContext;
use crate::opendal_store::grant_prop;
use crate::opendal_store::is_oss_endpoint;
use crate::opendal_store::normalize_etag;
use crate::opendal_store::uri;
use crate::opendal_store::uri::ParsedLocation;
use crate::opendal_store::uri::ParsedScheme;
use crate::opendal_store::uri::is_local_location;
use crate::opendal_store::uri::local_path_from_location;
use crate::opendal_store::uri::map_opendal_error;
use crate::opendal_store::uri::map_opendal_error_with_context;
use crate::opendal_store::uri::parse_location_for_host;
use crate::opendal_store::uri::redact_uri;
use crate::opendal_store::uri::remote_uri_from_key;

/// Bounded runtime cache size for S3 conditional-write probe outcomes.
const MAX_S3_CAS_PROBE_CACHE_ENTRIES: usize = 1024;
const PROBE_INVALID_ETAG: &str = "\"goose-invalid-etag-probe\"";
const PROBE_INVALID_ETAG_ALT: &str = "\"goose-invalid-etag-probe-alt\"";

fn cache_s3_cas_probe_outcome(
    io: &crate::global::IoGlobalServices,
    key: S3CasProbeKey,
    outcome: S3CasProbeOutcome,
) {
    let mut cache = io.s3_probes.lock();
    if cache.len() >= MAX_S3_CAS_PROBE_CACHE_ENTRIES && !cache.contains_key(&key) {
        cache.clear();
    }
    cache.insert(key, outcome);
}

#[derive(Default, serde::Deserialize)]
#[serde(default)]
struct ListMultipartUploadsResult {
    #[serde(rename = "IsTruncated")]
    is_truncated: bool,
    #[serde(rename = "NextKeyMarker")]
    next_key_marker: Option<String>,
    #[serde(rename = "NextUploadIdMarker")]
    next_upload_id_marker: Option<String>,
    #[serde(rename = "Upload")]
    uploads: Vec<MultipartUploadEntry>,
}

#[derive(serde::Deserialize)]
struct MultipartUploadEntry {
    #[serde(rename = "Key")]
    key: String,
    #[serde(rename = "UploadId")]
    upload_id: String,
}

impl OpenDalObjectStore {
    /// Lists object and directory entries under `prefix_uri`.
    ///
    /// Enforces scoped/unexpired credentials via `resolve_target` and rejects query-bearing
    /// `HttpDirect` URLs with [`IoError::invalid_sql`].
    pub async fn list_entries(
        &self,
        prefix_uri: &str,
        recursive: bool,
    ) -> exn::Result<Vec<ListedEntry>, IoError> {
        before_deadline(io_deadline(), async {
            let _transfer = self.admit_file(prefix_uri, 0).await?;
            let (op, parsed, anonymous_s3) = self
                .open_dal_target_async(prefix_uri, false, || {
                    format!(
                        "Cannot list directory prefix on query-bearing HTTP URL '{}'",
                        redact_uri(prefix_uri)
                    )
                })
                .await?;
            let mut prefix = parsed.rel_key;
            if !prefix.is_empty() && !prefix.ends_with('/') {
                prefix.push('/');
            }
            let entries = op
                .list_with(&prefix)
                .recursive(recursive)
                .await
                .map_err(|e| map_opendal_error_with_context(e, "list", prefix_uri, anonymous_s3))?;
            let trimmed_prefix = prefix.trim_end_matches('/');
            let mut out = Vec::with_capacity(entries.len());
            for entry in entries {
                let p = entry.path();
                if p.trim_end_matches('/') == trimmed_prefix {
                    continue;
                }
                let meta = entry.metadata();
                let is_dir = meta.is_dir() || p.ends_with('/');
                let clean_p = p.trim_matches('/');
                let uri = if let ParsedScheme::Fs { ref root } = parsed.scheme {
                    format!("{root}{clean_p}")
                } else {
                    remote_uri_from_key(&parsed.base_uri, clean_p)
                };
                out.push(ListedEntry {
                    uri,
                    is_dir,
                    content_length: meta.content_length(),
                    last_modified_ms: meta
                        .last_modified()
                        .map(|ts| ts.into_inner().as_millisecond()),
                });
            }
            out.sort_by(|a, b| a.uri.cmp(&b.uri));
            Ok(out)
        })
        .await
    }

    /// Publish a staged object without materializing it on the coordinator.
    pub async fn publish_staged(
        &self,
        source: &str,
        target: &str,
        len: u64,
        exclusive: bool,
    ) -> exn::Result<(), IoError> {
        self.credentials.location_policy().check_read_path(source)?;
        self.credentials
            .lookup_location_for_host_async(&self.host, source)
            .await?;
        let src = parse_location_for_host(&self.host, source)?;
        let dst = parse_location_for_host(&self.host, target)?;
        if src.base_uri != dst.base_uri {
            exn::bail!(IoError::invalid_sql(
                "Staged object belongs to a different store"
            ))
        }
        if matches!(dst.scheme, ParsedScheme::S3 { .. }) {
            return self
                .run_write_op(
                    target,
                    0,
                    || "Invalid copy target".into(),
                    |op, parsed, anonymous_s3| async move {
                        op.copy_with(&src.rel_key, &parsed.rel_key)
                            .source_content_length_hint(len)
                            .if_not_exists(exclusive)
                            .concurrent(1)
                            .await
                            .map_err(|e| {
                                map_opendal_error_with_context(
                                    e,
                                    "publish staged object",
                                    target,
                                    anonymous_s3,
                                )
                            })?;
                        Ok(())
                    },
                )
                .await;
        }
        // Providers without conditional server-side copies stream through one
        // bounded range at a time, retaining the destination precondition.
        let _invalidate = InvalidateCacheLease::Object(&self.io, target);
        let chunk = crate::opendal_store::upload::PART_BYTES;
        let mut writer = self.sink_writer(target, chunk, 1, exclusive).await?;
        let result = async {
            let mut pos = 0;
            while pos < len {
                let n = (len - pos).min(chunk as u64) as usize;
                let bytes = self.get_range(source, pos, n).await?;
                if bytes.len() != n {
                    exn::bail!(IoError::data_corruption("Incomplete staging object"))
                }
                writer
                    .write(bytes)
                    .await
                    .map_err(|e| map_opendal_error(e, "publish part", target))?;
                pos += n as u64;
            }
            writer
                .close()
                .await
                .map_err(|e| map_opendal_error(e, "publish staged object", target))?;
            Ok(())
        }
        .await;
        if result.is_err() {
            crate::opendal_store::upload::abort_upload(writer).await;
        }
        result
    }

    pub(crate) async fn segment_writer(
        &self,
        key: &str,
        part_bytes: usize,
        concurrent: usize,
    ) -> exn::Result<opendal::Writer, IoError> {
        self.sink_writer(key, part_bytes, concurrent, false).await
    }

    pub(crate) async fn staged_writer(
        &self,
        key: &str,
        part_bytes: usize,
        concurrent: usize,
        exclusive: bool,
        cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
    ) -> exn::Result<opendal::Writer, IoError> {
        let mut request = (*crate::object_store::IoRequestContext::for_poll().await).clone();
        request.upload = Some(crate::object_store::Upload::Staged(cancelled));
        request
            .run(self.sink_writer(key, part_bytes, concurrent, exclusive))
            .await
    }

    async fn sink_writer(
        &self,
        key: &str,
        part_bytes: usize,
        concurrent: usize,
        exclusive: bool,
    ) -> exn::Result<opendal::Writer, IoError> {
        self.check_mutation_path(key)?;
        let (op, parsed, anonymous_s3) = self
            .open_dal_target_async(key, true, || "Cannot stream to a query-bearing URL".into())
            .await?;
        before_deadline(io_deadline(), async {
            op.writer_with(&parsed.rel_key)
                .if_not_exists(exclusive)
                .chunk(part_bytes)
                .concurrent(concurrent.max(1))
                .await
                .map_err(|e| {
                    map_opendal_error_with_context(e, "open shuffle writer", key, anonymous_s3)
                })
        })
        .await
    }

    /// Reads up to `max_len` bytes starting at offset `0`, clamping cleanly at EOF in a single
    /// request for OpenDAL-backed stores.
    pub(crate) async fn get_prefix(
        &self,
        key: &str,
        max_len: usize,
    ) -> exn::Result<Bytes, IoError> {
        before_deadline(io_deadline(), async move {
            if max_len == 0 {
                return Ok(Bytes::new());
            }
            let end = u64::try_from(max_len)
                .map_err(|_| IoError::data_corruption("Prefix read length overflow"))?;
            match self.resolve_target_async(key, false).await? {
                ResolvedTarget::HttpDirect(_) => {
                    let file_len = self.file_len(key).await?;
                    let want = usize::try_from(file_len).unwrap_or(usize::MAX).min(max_len);
                    self.get_range(key, 0, want).await
                }
                ResolvedTarget::OpenDal(op, parsed, _, anonymous_s3) => {
                    let _transfer = self.admit_file(key, end).await?;
                    let t0 = fastant::Instant::now();
                    self.metrics
                        .bytes_requested
                        .fetch_add(end, Ordering::Relaxed);
                    let _inflight = is_local_location(key).then(|| self.metrics.enter_inflight());
                    let reader = op.reader(&parsed.rel_key).await.map_err(|e| {
                        map_opendal_error_with_context(e, "open_prefix", key, anonymous_s3)
                    })?;
                    // Use an unbounded `0..` stream rather than `0..end`: OpenDAL's S3 backend
                    // rejects `Content-Range` when an object is shorter than a bounded upper
                    // range, whereas `0..` succeeds in one RTT for small indexes without `HEAD`.
                    let mut stream = reader.into_stream(0..).await.map_err(|e| {
                        map_opendal_error_with_context(e, "read_prefix", key, anonymous_s3)
                    })?;
                    let mut out = Vec::new();
                    while out.len() < max_len {
                        let next = std::future::poll_fn(|cx| {
                            std::pin::Pin::new(&mut stream).poll_next(cx)
                        })
                        .await;
                        match next {
                            None => break,
                            Some(Ok(buf)) => {
                                let remaining = max_len - out.len();
                                let chunk = buf.to_bytes();
                                let take = chunk.len().min(remaining);
                                out.extend_from_slice(&chunk[..take]);
                                if take < chunk.len() {
                                    break;
                                }
                            }
                            Some(Err(e)) if e.kind() == opendal::ErrorKind::RangeNotSatisfied => {
                                break;
                            }
                            Some(Err(e)) => {
                                return Err(map_opendal_error_with_context(
                                    e,
                                    "read_prefix",
                                    key,
                                    anonymous_s3,
                                ));
                            }
                        }
                    }
                    self.metrics.record_read(out.len(), t0).await;
                    Ok(Bytes::from(out))
                }
            }
        })
        .await
    }

    pub(crate) async fn admit_segment_part(
        &self,
        key: &str,
        len: usize,
    ) -> exn::Result<Option<crate::io_scheduler::ObjectIoPermit>, IoError> {
        let _grant = self
            .credentials
            .lookup_location_for_host_async(&self.host, key)
            .await?;
        before_deadline(io_deadline(), self.admit_file(key, len as u64)).await
    }

    /// Writes `bytes` to `key`, overwriting any existing object.
    ///
    /// Enforces scoped/unexpired credentials via `resolve_target` and rejects query-bearing
    /// `HttpDirect` URLs with [`IoError::invalid_sql`].
    pub async fn write_all(&self, key: &str, bytes: impl Into<Bytes>) -> exn::Result<(), IoError> {
        self.write_buffer(key, bytes.into().into()).await
    }

    pub(crate) async fn publish_shuffle_manifest(
        &self,
        key: &str,
        bytes: opendal::Buffer,
    ) -> exn::Result<(), IoError> {
        if !is_local_location(key) {
            return self.write_buffer(key, bytes).await;
        }
        // Local OpenDAL fs writers make the target visible before close+fsync.
        // Atomic rename keeps a partially written completion out of reply-loss recovery.
        let staging = format!("{key}.pending");
        self.write_buffer(&staging, bytes).await?;
        self.credentials.location_policy().check_write_path(key)?;
        let _grant = self
            .credentials
            .lookup_location_for_host_async(&self.host, key)
            .await?;
        let _slot = self.admit_file(key, 0).await?;
        let target = local_path_from_location(key)?;
        tokio::fs::rename(local_path_from_location(&staging)?, &target)
            .await
            .map_err(|e| crate::local_access_error(&target, e))?;
        Ok(())
    }

    async fn run_write_op<T, F, Fut>(
        &self,
        key: &str,
        bytes: u64,
        http_direct_err: impl FnOnce() -> String,
        action: F,
    ) -> exn::Result<T, IoError>
    where
        F: FnOnce(Operator, ParsedLocation, StorageErrorContext) -> Fut,
        Fut: std::future::Future<Output = exn::Result<T, IoError>>,
    {
        self.check_mutation_path(key)?;
        let _invalidate = InvalidateCacheLease::Object(&self.io, key);
        before_deadline(io_deadline(), async {
            let _transfer = self.admit_file(key, bytes).await?;
            let (op, parsed, anonymous_s3) = self
                .open_dal_target_async(key, true, http_direct_err)
                .await?;
            action(op, parsed, anonymous_s3).await
        })
        .await
    }

    pub(crate) async fn write_buffer(
        &self,
        key: &str,
        bytes: opendal::Buffer,
    ) -> exn::Result<(), IoError> {
        let len = bytes.len() as u64;
        self.run_write_op(
            key,
            len,
            || {
                format!(
                    "Cannot write to query-bearing HTTP URL '{}'",
                    redact_uri(key)
                )
            },
            |op, parsed, anonymous_s3| async move {
                op.write(&parsed.rel_key, bytes)
                    .await
                    .map_err(|e| map_opendal_error_with_context(e, "write", key, anonymous_s3))?;
                Ok(())
            },
        )
        .await
    }

    /// Conditionally writes `bytes` to `key` only if no object exists at `key`.
    ///
    /// Maps `opendal::ErrorKind::ConditionNotMatch` and `ErrorKind::AlreadyExists` to
    /// [`IoError::cas_conflict`]. Enforces scoped/unexpired credentials via `resolve_target`
    /// and rejects query-bearing `HttpDirect` URLs with [`IoError::invalid_sql`].
    pub async fn write_if_not_exists(
        &self,
        key: &str,
        bytes: impl Into<Bytes>,
    ) -> exn::Result<(), IoError> {
        let bytes = bytes.into();
        let len = bytes.len() as u64;
        self.run_write_op(
            key,
            len,
            || {
                format!(
                    "Cannot conditionally write to query-bearing HTTP URL '{}'",
                    redact_uri(key)
                )
            },
            |op, parsed, anonymous_s3| async move {
                if let ParsedScheme::Fs { ref root } = parsed.scheme {
                    let path = PathBuf::from(root).join(&parsed.rel_key);
                    if let Some(parent) = path.parent() {
                        std::fs::create_dir_all(parent)
                            .map_err(|e| crate::local_access_error(parent, e))?;
                    }
                    let mut f = std::fs::OpenOptions::new()
                        .write(true)
                        .create_new(true)
                        .open(&path)
                        .map_err(|e| {
                            if e.kind() == std::io::ErrorKind::AlreadyExists {
                                exn::Exn::new(IoError::cas_conflict(format!(
                                    "Object already exists at '{}'",
                                    redact_uri(key)
                                )))
                            } else {
                                exn::Exn::new(crate::local_access_error(&path, e))
                            }
                        })?;
                    if let Err(error) = f.write_all(&bytes).and_then(|()| f.sync_all()) {
                        drop(f);
                        let _ = std::fs::remove_file(&path);
                        return Err(crate::local_access_error(&path, error).into());
                    }
                    return Ok(());
                }
                op.write_with(&parsed.rel_key, bytes)
                    .if_not_exists(true)
                    .await
                    .map_err(|e| {
                        map_opendal_error_with_context(e, "write_if_not_exists", key, anonymous_s3)
                    })?;
                Ok(())
            },
        )
        .await
    }

    /// Whether the configured operator can replace an object atomically by ETag.
    pub fn supports_if_match(&self, key: &str) -> exn::Result<bool, IoError> {
        Ok(
            matches!(self.resolve_target(key)?, ResolvedTarget::OpenDal(op, _, _, _)
            if op.info().capability().write_with_if_match),
        )
    }

    /// Read a bounded document and its ETag from the same GET. A matching
    /// validator returns None, including on stores that ignore If-None-Match.
    pub async fn read_if_changed(
        &self,
        key: &str,
        previous: Option<&str>,
        limit: usize,
    ) -> exn::Result<Option<(String, Vec<u8>)>, IoError> {
        let (op, parsed, anonymous) = self
            .open_dal_target_async(key, false, || {
                "Conditional reads require an object store URL without embedded credentials".into()
            })
            .await?;
        before_deadline(io_deadline(), async {
            let mut permit = self.admit_file(key, 0).await?;
            let map = |e| map_opendal_error_with_context(e, "read_if_changed", key, anonymous);
            let mut request = op.reader_with(&parsed.rel_key);
            if let Some(tag) = previous {
                request = request.if_none_match(tag);
            }
            let reader = request.await.map_err(map)?;
            let mut stream = reader.into_stream(..).await.map_err(map)?;
            let meta = match stream.metadata().await {
                Err(e)
                    if previous.is_some() && e.kind() == opendal::ErrorKind::ConditionNotMatch =>
                {
                    return Ok(None);
                }
                result => result.map_err(map)?,
            };
            let tag = meta
                .etag()
                .ok_or_else(|| IoError::invalid_sql("Missing object ETag"))?;
            if previous.is_some_and(|prev| normalize_etag(prev) == normalize_etag(tag)) {
                return Ok(None);
            }
            let too_large = || IoError::invalid_sql(format!("Object exceeds {limit} bytes"));
            if meta.content_length() > limit as u64 {
                exn::bail!(too_large());
            }
            let mut data = Vec::new();
            while let Some(chunk) =
                std::future::poll_fn(|cx| std::pin::Pin::new(&mut stream).poll_next(cx)).await
            {
                let chunk = chunk.map_err(map)?;
                if chunk.len() > limit - data.len() {
                    exn::bail!(too_large());
                }
                data.extend_from_slice(&chunk.to_bytes());
            }
            if let Some(p) = &mut permit {
                p.transferred(data.len() as u64);
            }
            Ok(Some((tag.to_owned(), data)))
        })
        .await
    }

    /// Returns whether `key` exists using a metadata `HEAD` / `stat` request without reading body
    /// bytes.
    pub async fn object_exists(&self, key: &str) -> exn::Result<bool, IoError> {
        let (op, parsed, anonymous_s3) = self
            .open_dal_target_async(key, false, || {
                "Goose object existence checks require an object store URL".to_owned()
            })
            .await?;
        before_deadline(io_deadline(), async {
            let _transfer = self.admit_file(key, 0).await?;
            match op.stat(&parsed.rel_key).await {
                Ok(_) => Ok(true),
                Err(error) if error.kind() == opendal::ErrorKind::NotFound => Ok(false),
                Err(error) => Err(map_opendal_error_with_context(
                    error,
                    "stat",
                    key,
                    anonymous_s3,
                )),
            }
        })
        .await
    }

    /// Returns the ETag required to publish a new generation without losing another write,
    /// or `Ok(None)` when the object is absent.
    pub async fn write_etag(&self, key: &str) -> exn::Result<Option<String>, IoError> {
        let (op, parsed, anonymous_s3) = self
            .open_dal_target_async(key, false, || {
                "Goose object writes require a writable object store URL".to_owned()
            })
            .await?;
        before_deadline(io_deadline(), async {
            let _transfer = self.admit_file(key, 0).await?;
            match op.stat(&parsed.rel_key).await {
                Ok(meta) => meta.etag().map(str::to_owned).map(Some).ok_or_else(|| {
                    exn::Exn::new(IoError::invalid_sql("Goose object updates require an ETag"))
                }),
                Err(error) if error.kind() == opendal::ErrorKind::NotFound => Ok(None),
                Err(error) => Err(map_opendal_error_with_context(
                    error,
                    "stat",
                    key,
                    anonymous_s3,
                )),
            }
        })
        .await
    }

    pub(crate) async fn read_if_match(&self, key: &str, etag: &str) -> exn::Result<Bytes, IoError> {
        let (op, parsed, anonymous_s3) = self
            .open_dal_target_async(key, false, || {
                "Goose object writes require a writable object store URL".to_owned()
            })
            .await?;
        let result = before_deadline(io_deadline(), async {
            let mut transfer = self.admit_file(key, 0).await?;
            let data = op
                .read_with(&parsed.rel_key)
                .if_match(etag)
                .await
                .map_err(|error| {
                    map_opendal_error_with_context(error, "read_if_match", key, anonymous_s3)
                })?;
            if let Some(p) = &mut transfer {
                p.transferred(data.len() as u64);
            }
            Ok(data.to_bytes())
        })
        .await;
        if result.as_ref().err().is_some_and(|error| {
            matches!(
                error.code,
                ErrorCode::CasConflict | ErrorCode::TableNotFound
            )
        }) {
            crate::caching::invalidate_process_cache_version_in(&self.io, key);
        }
        result
    }

    #[cfg(feature = "test-utils")]
    pub(crate) async fn write_if_match(
        &self,
        key: &str,
        etag: &str,
        data: Vec<u8>,
    ) -> exn::Result<(), IoError> {
        let len = data.len() as u64;
        self.run_write_op(
            key,
            len,
            || "Goose object writes require a writable object store URL".to_owned(),
            |op, parsed, anonymous_s3| async move {
                op.write_with(&parsed.rel_key, data)
                    .if_match(etag)
                    .await
                    .map_err(|error| {
                        map_opendal_error_with_context(error, "write_if_match", key, anonymous_s3)
                    })?;
                Ok(())
            },
        )
        .await
    }

    /// Reads an object paired with its consistent ETag, returning `Ok(None)` when absent.
    pub async fn read_with_etag(&self, key: &str) -> exn::Result<Option<(String, Bytes)>, IoError> {
        for _ in 0..4 {
            let Some(etag) = self.write_etag(key).await? else {
                return Ok(None);
            };
            match self.read_if_match(key, &etag).await {
                Ok(bytes) => return Ok(Some((etag, bytes))),
                Err(error) if error.code == ErrorCode::TableNotFound => return Ok(None),
                Err(error) if error.code == ErrorCode::CasConflict => continue,
                Err(error) => return Err(error),
            }
        }
        exn::bail!(IoError::cas_conflict(format!(
            "Concurrent updates prevented reading a consistent ETag snapshot of '{}'",
            redact_uri(key)
        )))
    }

    async fn conditional_write_returning_etag(
        &self,
        key: &str,
        expected_etag: Option<&str>,
        data: Vec<u8>,
    ) -> exn::Result<Option<String>, IoError> {
        let len = data.len() as u64;
        self.run_write_op(
            key,
            len,
            || "Conditional object writes require a writable object store URL".to_owned(),
            |op, parsed, anonymous_s3| async move {
                let cap = op.info().capability();
                let supported = match expected_etag {
                    None => cap.write_with_if_not_exists,
                    Some(_) => cap.write_with_if_match,
                };
                if matches!(parsed.scheme, ParsedScheme::Fs { .. }) || !supported {
                    let msg = match expected_etag {
                        None => {
                            "Conditional ETag object writes require an S3-compatible object store"
                        }
                        Some(_) => {
                            "Conditional If-Match object writes require an S3-compatible object store"
                        }
                    };
                    exn::bail!(IoError::invalid_sql(msg));
                }
                let result = match expected_etag {
                    None => {
                        op.write_with(&parsed.rel_key, data)
                            .if_not_exists(true)
                            .await
                    }
                    Some(etag) => op.write_with(&parsed.rel_key, data).if_match(etag).await,
                };
                match result {
                    Ok(meta) => {
                        let etag = meta
                            .etag()
                            .filter(|tag| !tag.is_empty())
                            .map(str::to_owned)
                            .ok_or_else(|| {
                                IoError::internal(format!(
                                    "Conditional object write to '{}' returned no ETag",
                                    redact_uri(key)
                                ))
                            })?;
                        Ok(Some(etag))
                    }
                    Err(error)
                        if matches!(
                            error.kind(),
                            opendal::ErrorKind::ConditionNotMatch | opendal::ErrorKind::Conflict
                        ) || (expected_etag.is_none()
                            && error.kind() == opendal::ErrorKind::AlreadyExists)
                            || (expected_etag.is_some()
                                && error.kind() == opendal::ErrorKind::NotFound) =>
                    {
                        Ok(None)
                    }
                    Err(error) => Err(map_opendal_error_with_context(
                        error,
                        if expected_etag.is_none() {
                            "write_if_not_exists"
                        } else {
                            "write_if_match"
                        },
                        key,
                        anonymous_s3,
                    )),
                }
            },
        )
        .await
    }

    /// Conditionally creates an object (`If-None-Match: *`) and returns its new ETag,
    /// or `Ok(None)` when the precondition fails.
    pub async fn write_if_not_exists_returning_etag(
        &self,
        key: &str,
        data: Vec<u8>,
    ) -> exn::Result<Option<String>, IoError> {
        self.conditional_write_returning_etag(key, None, data).await
    }

    /// Conditionally replaces an object (`If-Match: <etag>`) and returns its new ETag,
    /// or `Ok(None)` when the precondition fails or the object is missing.
    pub async fn write_if_match_returning_etag(
        &self,
        key: &str,
        expected_etag: &str,
        data: Vec<u8>,
    ) -> exn::Result<Option<String>, IoError> {
        self.conditional_write_returning_etag(key, Some(expected_etag), data)
            .await
    }

    /// Actively verifies that the S3-compatible store backing `catalog_root` enforces conditional
    /// `If-Match` (and `If-None-Match: *`) write preconditions rather than silently ignoring them
    /// and returning `200 OK`.
    ///
    /// Results are cached in-process per `(endpoint, bucket, catalog_root)` so only the first
    /// writable S3 CAS catalog mutation incurs the probe round trips. Transient network or auth
    /// errors are never cached.
    pub async fn verify_s3_conditional_write_support(
        &self,
        catalog_root: &str,
    ) -> exn::Result<(), IoError> {
        let parsed = parse_location_for_host(&self.host, catalog_root.trim_end_matches('/'))?;
        let ParsedScheme::S3 { bucket } = parsed.scheme else {
            exn::bail!(IoError::invalid_sql(format!(
                "S3 conditional write verification requires an s3:// catalog root, got '{}'",
                redact_uri(catalog_root)
            )));
        };
        let normalized_root = if parsed.rel_key.is_empty() {
            parsed.base_uri.clone()
        } else {
            format!(
                "{}/{}",
                parsed.base_uri,
                parsed.rel_key.trim_end_matches('/')
            )
        };
        let resolved_cred = self
            .credentials
            .lookup_enclosing_async_for_host(&self.host, &normalized_root)
            .await?;
        let grant = resolved_cred.as_deref().map(|(g, _)| g);
        let endpoint = grant_prop(grant, &["s3.endpoint"])
            .unwrap_or("")
            .trim_end_matches('/')
            .to_owned();
        let cache_key = S3CasProbeKey {
            endpoint,
            bucket,
            catalog_root: normalized_root.clone(),
        };
        let io = &self.io.services;
        if let Some(cached) = io.s3_probes.lock().get(&cache_key).cloned() {
            return match cached {
                S3CasProbeOutcome::Supported => Ok(()),
                S3CasProbeOutcome::Unsupported(msg) => Err(IoError::invalid_sql(msg).into()),
            };
        }

        let probe_key = format!(
            "{normalized_root}/_catalog/.goose_cas_probe_{}",
            crate::new_table_uuid()
        );
        self.check_mutation_path(&probe_key)?;
        let (op, _, _) = self
            .open_dal_target_async(&probe_key, true, || {
                "Conditional S3 CAS writes require a writable S3 object store URL".to_owned()
            })
            .await?;
        let cap = op.info().capability();
        if !cap.write_with_if_not_exists || !cap.write_with_if_match {
            let msg = format!(
                "Object store at '{}' does not advertise conditional If-Match/If-None-Match writes; \
                 refusing writable zero-catalog S3 CAS",
                redact_uri(&normalized_root)
            );
            cache_s3_cas_probe_outcome(io, cache_key, S3CasProbeOutcome::Unsupported(msg.clone()));
            exn::bail!(IoError::invalid_sql(msg));
        }

        let created_etag = match self
            .write_if_not_exists_returning_etag(&probe_key, b"goose-cas-probe".to_vec())
            .await
        {
            Ok(Some(etag)) => etag,
            Ok(None) => {
                exn::bail!(IoError::invalid_sql(format!(
                    "Object store at '{}' rejected fresh conditional probe object creation; \
                     refusing writable zero-catalog S3 CAS",
                    redact_uri(&normalized_root)
                )));
            }
            Err(err) => {
                if matches!(err.code, ErrorCode::Transport | ErrorCode::Cancelled) {
                    self.cleanup_s3_cas_probe_key(&probe_key).await;
                }
                return Err(err);
            }
        };

        let bogus_etag = if normalize_etag(&created_etag) == normalize_etag(PROBE_INVALID_ETAG) {
            PROBE_INVALID_ETAG_ALT
        } else {
            PROBE_INVALID_ETAG
        };
        let if_match_probe = self
            .write_if_match_returning_etag(
                &probe_key,
                bogus_etag,
                b"goose-cas-probe-if-match".to_vec(),
            )
            .await;
        let if_none_match_probe = if matches!(if_match_probe, Ok(None)) {
            Some(
                self.write_if_not_exists_returning_etag(
                    &probe_key,
                    b"goose-cas-probe-if-none-match".to_vec(),
                )
                .await,
            )
        } else {
            None
        };

        // Always remove the temporary probe object before returning, regardless of probe outcome.
        self.cleanup_s3_cas_probe_key(&probe_key).await;

        match if_match_probe {
            Ok(None) => {}
            Ok(Some(_)) => {
                let msg = format!(
                    "Object store at '{}' ignored conditional If-Match write precondition \
                     (returned 200 OK for mismatched ETag); refusing writable zero-catalog \
                     S3 CAS to prevent silent lost updates",
                    redact_uri(&normalized_root)
                );
                cache_s3_cas_probe_outcome(
                    io,
                    cache_key,
                    S3CasProbeOutcome::Unsupported(msg.clone()),
                );
                exn::bail!(IoError::invalid_sql(msg));
            }
            Err(err) => return Err(err),
        }

        if let Some(probe) = if_none_match_probe {
            match probe {
                Ok(None) => {}
                Ok(Some(_)) => {
                    let msg = format!(
                        "Object store at '{}' ignored conditional If-None-Match write precondition \
                         (returned 200 OK for existing object); refusing writable zero-catalog \
                         S3 CAS to prevent silent overwrites",
                        redact_uri(&normalized_root)
                    );
                    cache_s3_cas_probe_outcome(
                        io,
                        cache_key,
                        S3CasProbeOutcome::Unsupported(msg.clone()),
                    );
                    exn::bail!(IoError::invalid_sql(msg));
                }
                Err(err) => return Err(err),
            }
        }

        cache_s3_cas_probe_outcome(io, cache_key, S3CasProbeOutcome::Supported);
        Ok(())
    }

    async fn cleanup_s3_cas_probe_key(&self, probe_key: &str) {
        let res = crate::object_store::scope_io_for_host(
            Arc::clone(&self.host),
            Arc::clone(&self.io),
            goose_vector::QueryDeadline::after_ms_for_host(&self.host, Some(5_000)),
            self.delete_object(probe_key),
        )
        .await;
        if let Err(err) = res
            && err.code != ErrorCode::TableNotFound
        {
            log::warn!(
                "Failed to remove temporary S3 CAS probe object '{}': {}",
                redact_uri(probe_key),
                err
            );
        }
    }

    /// Deletes a single object at `key`.
    ///
    /// Enforces scoped/unexpired credentials via `resolve_target` and rejects query-bearing
    /// `HttpDirect` URLs with [`IoError::invalid_sql`].
    pub async fn delete_object(&self, key: &str) -> exn::Result<(), IoError> {
        self.run_write_op(
            key,
            0,
            || format!("Cannot delete query-bearing HTTP URL '{}'", redact_uri(key)),
            |op, parsed, anonymous_s3| async move {
                op.delete(&parsed.rel_key)
                    .await
                    .map_err(|e| map_opendal_error_with_context(e, "delete", key, anonymous_s3))?;
                Ok(())
            },
        )
        .await
    }

    /// Atomically deletes `key` only if its current ETag matches `expected_etag`
    /// (`If-Match: <expected_etag>`).
    ///
    /// Returns `Ok(true)` when deleted and `Ok(false)` when the precondition fails or the object
    /// is already absent.
    pub async fn delete_if_match(
        &self,
        key: &str,
        expected_etag: &str,
    ) -> exn::Result<bool, IoError> {
        if expected_etag.is_empty() {
            exn::bail!(IoError::invalid_sql("Expected ETag cannot be empty"));
        }
        let etag = expected_etag.to_owned();
        self.run_write_op(
            key,
            0,
            || {
                format!(
                    "Cannot conditionally delete query-bearing HTTP URL '{}'",
                    redact_uri(key)
                )
            },
            |op, parsed, anonymous_s3| async move {
                if !op.info().capability().delete_with_if_match {
                    exn::bail!(IoError::invalid_sql(
                        "Object store backend does not support atomic conditional delete (If-Match)"
                    ));
                }
                match op.delete_with(&parsed.rel_key).if_match(&etag).await {
                    Ok(()) => Ok(true),
                    Err(e)
                        if matches!(
                            e.kind(),
                            opendal::ErrorKind::ConditionNotMatch
                                | opendal::ErrorKind::Conflict
                                | opendal::ErrorKind::NotFound
                        ) =>
                    {
                        Ok(false)
                    }
                    Err(e) => Err(map_opendal_error_with_context(
                        e,
                        "delete_if_match",
                        key,
                        anonymous_s3,
                    )),
                }
            },
        )
        .await
    }

    pub(crate) async fn delete_shuffle_objects(
        &self,
        prefix: &str,
        keys: &[String],
    ) -> exn::Result<(), IoError> {
        if keys.is_empty() {
            return Ok(());
        }
        let (op, parent, anonymous_s3) = self
            .open_dal_target_async(prefix, true, || "Invalid shuffle prefix".into())
            .await?;
        let fingerprint = self
            .credentials
            .lookup_location_for_host_async(&self.host, prefix)
            .await?
            .map(|(_, hash)| hash);
        let directory = format!("{}/", parent.rel_key.trim_end_matches('/'));
        for batch in keys.chunks(512) {
            let mut names = Vec::with_capacity(batch.len());
            for key in batch {
                self.credentials.location_policy().check_write_path(key)?;
                let child = parse_location_for_host(&self.host, key)?;
                if child.scheme != parent.scheme || !child.rel_key.starts_with(&directory) {
                    exn::bail!(IoError::access_denied("Shuffle cleanup key outside job"));
                }
                if self
                    .credentials
                    .lookup_location_for_host_async(&self.host, key)
                    .await?
                    .map(|(_, hash)| hash)
                    == fingerprint
                {
                    names.push(child.rel_key);
                } else {
                    self.delete_object(key).await?;
                }
            }
            if !names.is_empty() {
                before_deadline(io_deadline(), async {
                    op.delete_iter(names).await.map_err(|e| {
                        map_opendal_error_with_context(
                            e,
                            "delete shuffle objects",
                            prefix,
                            anonymous_s3,
                        )
                    })
                })
                .await?;
            }
        }
        Ok(())
    }

    pub(crate) async fn cleanup_local_shuffle_dir(&self, prefix: &str) -> exn::Result<(), IoError> {
        let path = local_path_from_location(prefix)?;
        self.credentials
            .location_policy()
            .check_write_path(prefix)?;
        let _grant = self
            .credentials
            .lookup_location_for_host_async(&self.host, prefix)
            .await?;
        let _slot = self.admit_file(prefix, 0).await?;
        match tokio::fs::remove_dir_all(path).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(IoError::transport(format!("Remove shuffle directory: {e}")).into()),
        }
    }

    /// Deletes a batch of objects with bounded host-configured concurrency, treating already-absent
    /// objects (`TableNotFound`) as deleted. Stops after the first failing wave and returns the
    /// first error.
    pub async fn delete_objects_batch(&self, keys: &[String]) -> exn::Result<(), IoError> {
        if keys.is_empty() {
            return Ok(());
        }
        if keys.len() == 1 {
            return match self.delete_object(&keys[0]).await {
                Ok(()) => Ok(()),
                Err(e) if e.code == ErrorCode::TableNotFound => Ok(()),
                Err(e) => Err(e),
            };
        }
        let width = crate::ObjectStoreScanOptions::default_for_host(&self.host)
            .io_concurrency
            .max(1);
        for wave in keys.chunks(width) {
            let deletes = wave
                .iter()
                .map(|key| -> crate::BoxFuture<'_, exn::Result<(), IoError>> {
                    Box::pin(async move {
                        match self.delete_object(key).await {
                            Ok(()) => Ok(()),
                            Err(e) if e.code == ErrorCode::TableNotFound => Ok(()),
                            Err(e) => Err(e),
                        }
                    })
                })
                .collect();
            crate::object_store::JoinAllResults::new(deletes).await?;
        }
        Ok(())
    }

    /// Best-effort batched deletion with bounded concurrency: attempts every key (even when
    /// earlier keys fail) and returns a per-key boolean indicating whether each object was
    /// deleted or already absent.
    pub async fn delete_objects_best_effort(&self, keys: &[String]) -> Vec<bool> {
        if keys.is_empty() {
            return Vec::new();
        }
        let width = crate::ObjectStoreScanOptions::default_for_host(&self.host)
            .io_concurrency
            .max(1);
        let mut outcomes = Vec::with_capacity(keys.len());
        for wave in keys.chunks(width) {
            let deletes = wave
                .iter()
                .map(|key| -> crate::BoxFuture<'_, exn::Result<bool, IoError>> {
                    Box::pin(async move {
                        Ok(match self.delete_object(key).await {
                            Ok(()) => true,
                            Err(e) if e.code == ErrorCode::TableNotFound => true,
                            Err(_) => false,
                        })
                    })
                })
                .collect();
            match crate::object_store::JoinAllResults::new(deletes).await {
                Ok(results) => outcomes.extend(results),
                Err(_) => outcomes.extend(std::iter::repeat_n(false, wave.len())),
            }
        }
        outcomes
    }

    /// Recursively deletes all objects under `prefix_uri`.
    pub async fn delete_prefix(&self, prefix_uri: &str) -> exn::Result<usize, IoError> {
        let _invalidate = InvalidateCacheLease::Prefix(&self.io, prefix_uri);
        let entries = match self.list_entries(prefix_uri, true).await {
            Ok(e) => e,
            Err(e) if e.code == ErrorCode::TableNotFound => return Ok(0),
            Err(e) => return Err(e),
        };
        let uris: Vec<String> = entries
            .into_iter()
            .filter(|entry| !entry.is_dir)
            .map(|entry| entry.uri)
            .collect();
        let deleted = uris.len();
        self.delete_objects_batch(&uris).await?;
        Ok(deleted)
    }

    /// Lists and aborts any in-progress S3 multipart uploads under `prefix_uri` (for example left
    /// behind after worker `SIGKILL`, cancel races during `InitiateMultipartUpload`, or failed
    /// `AbortMultipartUpload` 503 bursts). Returns the number of multipart uploads aborted.
    pub(crate) async fn abort_s3_multipart_uploads(
        &self,
        prefix_uri: &str,
    ) -> exn::Result<usize, IoError> {
        let parsed = parse_location_for_host(&self.host, prefix_uri)?;
        let ParsedScheme::S3 { ref bucket } = parsed.scheme else {
            return Ok(0);
        };
        self.check_mutation_path(prefix_uri)?;
        let resolved = self
            .credentials
            .lookup_enclosing_async_for_host(&self.host, prefix_uri)
            .await?;
        let grant = resolved.as_deref().map(|(g, _)| g);
        let endpoint_policy = grant
            .map(ScopedGrant::endpoint_policy)
            .unwrap_or(self.credentials.location_policy().http);
        let prop = |keys: &[&str]| grant_prop(grant, keys);
        let region = prop(&["s3.region", "client.region"]).unwrap_or("us-east-1");
        let endpoint_opt = prop(&["s3.endpoint"]);
        if let Some(ep) = endpoint_opt {
            endpoint_policy.validate_http_url(ep)?;
        }
        let virtual_host = prop(&["s3.path-style-access"]).map_or_else(
            || endpoint_opt.is_some_and(is_oss_endpoint),
            |v| v.eq_ignore_ascii_case("false"),
        );
        let base_url = match endpoint_opt {
            Some(ep) => {
                let trimmed = ep.trim_end_matches('/');
                if virtual_host {
                    if let Some((scheme_part, rest)) = trimmed.split_once("://") {
                        format!("{scheme_part}://{bucket}.{rest}")
                    } else {
                        format!("{trimmed}/{bucket}")
                    }
                } else {
                    format!("{trimmed}/{bucket}")
                }
            }
            None => format!("https://{bucket}.s3.{region}.amazonaws.com"),
        };

        let static_cred = match (prop(&["s3.access-key-id"]), prop(&["s3.secret-access-key"])) {
            (Some(id), Some(secret)) => Some(reqsign_aws_v4::Credential {
                access_key_id: id.to_owned(),
                secret_access_key: secret.to_owned(),
                session_token: prop(&["s3.session-token"]).map(str::to_owned),
                expires_in: None,
            }),
            _ => None,
        };
        let cred = if let Some(c) = static_cred {
            Some(c)
        } else if let Some(resolver) = self.credentials.aws_workload() {
            resolver.get().await.ok().map(|lease| lease.value)
        } else {
            None
        };
        let signer = reqsign_aws_v4::RequestSigner::new("s3", region);
        let sign_ctx = reqsign_core::Context::new();
        let client = self.http_scan_client();
        let dir_prefix = format!("{}/", parsed.rel_key.trim_end_matches('/'));
        let encoded_prefix = uri::percent_encode_uri_path(&dir_prefix);

        let mut aborted = 0usize;
        let mut key_marker: Option<String> = None;
        let mut upload_id_marker: Option<String> = None;
        for _ in 0..16 {
            let mut list_url = format!("{base_url}/?uploads&prefix={encoded_prefix}");
            if let Some(ref km) = key_marker {
                list_url.push_str("&key-marker=");
                list_url.push_str(&uri::percent_encode_uri_path(km));
            }
            if let Some(ref um) = upload_id_marker {
                list_url.push_str("&upload-id-marker=");
                list_url.push_str(&uri::percent_encode_uri_path(um));
            }
            let req = http::Request::builder()
                .method(http::Method::GET)
                .uri(&list_url)
                .body(reqwest::Body::default())
                .map_err(|e| IoError::internal(format!("Build ListMultipartUploads: {e}")))?;
            let (mut parts, body) = req.into_parts();
            if let Some(ref c) = cred {
                signer
                    .sign_request(&sign_ctx, &mut parts, Some(c), None)
                    .await
                    .map_err(|e| {
                        IoError::auth_required(format!("Sign ListMultipartUploads: {e}"))
                    })?;
                parts.headers.remove(http::header::HOST);
            }
            let mut req = reqwest::Request::try_from(http::Request::from_parts(parts, body))
                .map_err(|e| IoError::internal(format!("Convert ListMultipartUploads: {e}")))?;
            *req.timeout_mut() = Some(DEFAULT_OP_TIMEOUT);
            let resp = client
                .execute(req)
                .await
                .map_err(|e| IoError::transport(format!("ListMultipartUploads failed: {e}")))?;
            let status = resp.status().as_u16();
            if matches!(status, 404 | 405 | 501) {
                return Ok(aborted);
            }
            if !resp.status().is_success() {
                exn::bail!(IoError::transport(format!(
                    "ListMultipartUploads returned HTTP {status}"
                )));
            }
            let xml = resp.text().await.map_err(|e| {
                IoError::transport(format!("ListMultipartUploads body failed: {e}"))
            })?;
            let listing: ListMultipartUploadsResult =
                quick_xml::de::from_str(&xml).unwrap_or_default();
            for upload in &listing.uploads {
                if !upload.key.starts_with(&dir_prefix) {
                    continue;
                }
                let enc_key = uri::percent_encode_uri_path(upload.key.trim_start_matches('/'));
                let enc_uid = uri::percent_encode_uri_path(&upload.upload_id);
                let abort_url = format!("{base_url}/{enc_key}?uploadId={enc_uid}");
                let req = http::Request::builder()
                    .method(http::Method::DELETE)
                    .uri(&abort_url)
                    .body(reqwest::Body::default())
                    .map_err(|e| IoError::internal(format!("Build AbortMultipartUpload: {e}")))?;
                let (mut parts, body) = req.into_parts();
                if let Some(ref c) = cred {
                    signer
                        .sign_request(&sign_ctx, &mut parts, Some(c), None)
                        .await
                        .map_err(|e| {
                            IoError::auth_required(format!("Sign AbortMultipartUpload: {e}"))
                        })?;
                    parts.headers.remove(http::header::HOST);
                }
                let mut req = reqwest::Request::try_from(http::Request::from_parts(parts, body))
                    .map_err(|e| IoError::internal(format!("Convert AbortMultipartUpload: {e}")))?;
                *req.timeout_mut() = Some(DEFAULT_OP_TIMEOUT);
                let resp = client
                    .execute(req)
                    .await
                    .map_err(|e| IoError::transport(format!("AbortMultipartUpload failed: {e}")))?;
                let status = resp.status().as_u16();
                if matches!(status, 200 | 204 | 404) {
                    aborted += 1;
                } else {
                    exn::bail!(IoError::transport(format!(
                        "AbortMultipartUpload returned HTTP {status}"
                    )));
                }
            }
            if !listing.is_truncated {
                break;
            }
            key_marker = listing.next_key_marker.filter(|s| !s.is_empty());
            upload_id_marker = listing.next_upload_id_marker.filter(|s| !s.is_empty());
            if key_marker.is_none() && upload_id_marker.is_none() {
                break;
            }
        }
        Ok(aborted)
    }

    /// Reads the entire object at `key` in a single request.
    pub async fn read_all(&self, key: &str) -> exn::Result<Bytes, IoError> {
        self.read_whole(key, true).await
    }

    pub(crate) async fn read_whole(
        &self,
        key: &str,
        admit_local: bool,
    ) -> exn::Result<Bytes, IoError> {
        before_deadline(io_deadline(), async {
            let mut transfer = if admit_local {
                self.admit_file(key, 0).await?
            } else {
                None
            };
            let bytes = match self.resolve_target_async(key, false).await? {
                ResolvedTarget::HttpDirect(url) => self.http_direct_get(&url, None).await?,
                ResolvedTarget::OpenDal(op, parsed, _, anonymous_s3) => {
                    let t0 = fastant::Instant::now();
                    let _inflight = is_local_location(key).then(|| self.metrics.enter_inflight());
                    let bytes = op
                        .read(&parsed.rel_key)
                        .await
                        .map_err(|e| map_opendal_error_with_context(e, "read", key, anonymous_s3))?
                        .to_bytes();
                    self.metrics
                        .bytes_requested
                        .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                    self.metrics.record_read(bytes.len(), t0).await;
                    bytes
                }
            };
            if let Some(p) = &mut transfer {
                p.transferred(bytes.len() as u64);
            }
            Ok(bytes)
        })
        .await
    }
}
