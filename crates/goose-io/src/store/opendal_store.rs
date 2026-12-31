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

//! Apache OpenDAL backed [`ObjectStore`] supporting S3, GCS, Azure Blob, HTTP(S), and local
//! filesystem URIs, with shared `reqwest` HTTP transport, timeouts, retries, and vended
//! [`StorageCredentials`].

mod diagnostics;
mod http_range;
mod operators;
mod s3_ops;
pub(crate) mod transport;
pub(crate) mod upload;
pub(crate) mod uri;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use goose_ir::ErrorCode;
use opendal::Operator;
use opendal::raw::oio::ReadStream;
use operators::InvalidateCacheLease;
use operators::OperatorCacheKey;
pub(crate) use operators::RemoteCommitArtifacts;
use operators::ResolvedTarget;
pub use operators::expand_parquet_locations;
#[cfg(feature = "test-utils")]
pub(crate) use operators::finish_version_hash;
#[cfg(feature = "test-utils")]
pub(crate) use operators::gcs_config;
use operators::grant_prop;
pub(crate) use operators::is_oss_endpoint;
use operators::normalize_etag;
pub(crate) use operators::open_reader_store;
pub(crate) use operators::open_reader_store_for_host;
pub(crate) use operators::open_reader_store_in;
pub use operators::open_store_for_location;
pub use operators::open_store_for_location_for_host;
use operators::parse_content_length;
use operators::read_limit_scope;
pub use operators::redact_storage_error;
pub(crate) use operators::service_detail;
use operators::version_hash_from_http_headers;
use operators::version_hash_from_meta;
use parking_lot::Mutex;
use reqwest::Client;
use reqwest::StatusCode;
use uri::ParsedScheme;
pub use uri::canonicalize_remote_uri;
pub use uri::canonicalize_remote_uri_for_host;
pub use uri::child_uri;
pub(crate) use uri::http_request_error;
pub use uri::is_local_location;
pub use uri::is_remote_uri;
pub use uri::local_path_from_location;
use uri::map_http_status_error;
pub use uri::map_opendal_error;
use uri::map_opendal_error_with_context;
use uri::parse_location_for_host;
pub(crate) use uri::percent_encode_uri_path;
pub use uri::redact_uri;
pub use uri::redact_uri_in_text;
use uri::transient_direct_status;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::object_store::BoxFuture;
use crate::object_store::ByteRange;
use crate::object_store::IoRequestContext;
use crate::object_store::ObjectReadMetadata;
use crate::object_store::ObjectStore;
use crate::object_store::ObjectStoreMetrics;
use crate::object_store::before_deadline;
use crate::object_store::io_deadline;
use crate::object_store::validate_range_len;

pub(crate) const DEFAULT_OP_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(15);
pub(crate) const MAX_CACHED_OPERATORS: usize = 256;

// Never display a partial body. A cut through URI userinfo can lose the '@'
// that identifies the preceding text as credentials.
pub(crate) async fn write_error_detail(mut body: opendal::HttpBody) -> String {
    const MAX_BODY: usize = 64 * 1024;
    tokio::time::timeout(Duration::from_millis(250), async {
        let mut detail = Vec::new();
        while let Ok(chunk) = body.read().await {
            if chunk.is_empty() {
                return service_detail(&String::from_utf8_lossy(&detail));
            }
            if chunk.len() > MAX_BODY - detail.len() {
                break;
            }
            detail.extend_from_slice(&chunk.to_bytes());
        }
        String::new()
    })
    .await
    .unwrap_or_default()
}

pub(crate) fn ambient_host() -> Arc<goose_ir::GlobalContext> {
    crate::caching::ambient_host()
}

pub(crate) async fn send_admitted<
    G,
    F: std::future::Future<Output = exn::Result<G, IoError>> + Send,
>(
    request: reqwest::RequestBuilder,
    context: &str,
    retry: bool,
    transient_status: impl Fn(StatusCode) -> bool,
    admit: impl Fn() -> F,
) -> exn::Result<(reqwest::Response, G), IoError> {
    let host = ambient_host();
    send_admitted_for_host(&host, request, context, retry, transient_status, admit).await
}

pub(crate) async fn send_admitted_for_host<
    G,
    F: std::future::Future<Output = exn::Result<G, IoError>> + Send,
>(
    host: &goose_ir::GlobalContext,
    request: reqwest::RequestBuilder,
    context: &str,
    retry: bool,
    transient_status: impl Fn(StatusCode) -> bool,
    admit: impl Fn() -> F,
) -> exn::Result<(reqwest::Response, G), IoError> {
    let deadline = IoRequestContext::for_poll().await.deadline;
    before_deadline(deadline, async {
        let mut request = Some(request);
        let retries = if retry { 2 } else { 0 };
        for attempt in 0..=retries {
            let next = if attempt < retries {
                request.as_ref().and_then(|r| r.try_clone())
            } else {
                None
            };
            let next =
                next.unwrap_or_else(|| request.take().expect("last attempt consumes request"));
            let permit = admit().await?;
            let delay = match next.send().await {
                Ok(response) if request.is_some() && transient_status(response.status()) => {
                    let hint = transport::retry_after_for_host(host, response.headers());
                    if hint
                        .zip(deadline.remaining_ms())
                        .is_some_and(|(d, ms)| d >= Duration::from_millis(ms))
                    {
                        exn::bail!(IoError::new(
                            ErrorCode::Cancelled,
                            "Retry-After exceeds the storage deadline"
                        ));
                    }
                    if hint.is_some_and(|d| {
                        deadline.remaining_ms().is_none() && d > DEFAULT_OP_TIMEOUT
                            || tokio::time::Instant::now().checked_add(d).is_none()
                    }) {
                        return Ok((response, permit));
                    }
                    hint.unwrap_or_default()
                }
                Ok(response) => return Ok((response, permit)),
                Err(error) => {
                    let transient = error.is_timeout() || error.is_connect();
                    let error = http_request_error(error, context);
                    if request.is_none() || !transient || error.code != ErrorCode::Transport {
                        return Err(error.into());
                    }
                    Duration::ZERO
                }
            };
            drop(permit);
            retry_backoff_for_host(host, delay, attempt).await;
        }
        unreachable!("final attempt returns its response or error")
    })
    .await
}

/// Waits after failed attempt `attempt`, at least for `floor`. The jitter spreads clients that
/// failed together.
pub(crate) async fn retry_backoff(floor: Duration, attempt: usize) {
    let host = ambient_host();
    retry_backoff_for_host(&host, floor, attempt).await;
}

pub(crate) async fn retry_backoff_for_host(
    host: &goose_ir::GlobalContext,
    floor: Duration,
    attempt: usize,
) {
    let jitter = u64::from(
        host.now_system_time()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos(),
    ) % 101;
    tokio::time::sleep(floor.max(Duration::from_millis((100 + jitter) << attempt))).await;
}

// Fields drop in declaration order on retry, cancellation and normal completion.
struct DirectReadPermit<'a> {
    _inflight: crate::object_store::InflightGuard<&'a ObjectStoreMetrics>,
    permit: crate::io_scheduler::ObjectIoPermit,
}

async fn read_direct_body(
    mut response: reqwest::Response,
    permit: &mut crate::io_scheduler::ObjectIoPermit,
    range: Option<(u64, u64)>,
    context: &str,
) -> exn::Result<Bytes, IoError> {
    const MAX_IGNORED_RANGE: u64 = 32 * 1024 * 1024;
    let (skip, limit, exact) = match range {
        None if response.status() == StatusCode::OK => (0, usize::MAX, false),
        None => exn::bail!(IoError::transport(format!(
            "{context}: expected a complete object"
        ))),
        Some((start, end)) if response.status() == StatusCode::PARTIAL_CONTENT => {
            http_range::RangeReply::parse(response.headers())?.require_span(start, end)?;
            (0, (end - start) as usize, true)
        }
        Some((start, end))
            if response.status() == StatusCode::OK
                && end <= MAX_IGNORED_RANGE
                && !response
                    .content_length()
                    .is_some_and(|len| len < end || len > MAX_IGNORED_RANGE) =>
        {
            (start as usize, end as usize, false)
        }
        Some(_) => exn::bail!(IoError::transport(format!(
            "{context}: unexpected status or size for byte-range response"
        ))),
    };
    let mut body = Vec::new();
    let mut consumed = 0usize;
    while exact || consumed < limit {
        let chunk = before_deadline(io_deadline(), async {
            tokio::time::timeout(DEFAULT_IO_TIMEOUT, response.chunk())
                .await
                .map_err(|_| IoError::transport(format!("{context}: HTTP body timed out")))?
                .map_err(|error| http_request_error(error, context).into())
        })
        .await?;
        let Some(chunk) = chunk else { break };
        permit.transferred((consumed as u64).saturating_add(chunk.len() as u64));
        if exact && chunk.len() > limit - consumed {
            exn::bail!(IoError::transport(format!(
                "{context}: oversized byte-range response"
            )));
        }
        let take = chunk.len().min(limit - consumed);
        let discard = skip.saturating_sub(consumed).min(take);
        body.extend_from_slice(&chunk[discard..take]);
        consumed += take;
    }
    if let Some((start, end)) = range {
        validate_range_len(ByteRange::new(start, (end - start) as usize), body.len())?;
    }
    Ok(Bytes::from(body))
}

/// Metadata for one entry returned by [`OpenDalObjectStore::list_entries`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedEntry {
    pub uri: String,
    pub is_dir: bool,
    pub content_length: u64,
    pub last_modified_ms: Option<i64>,
}

/// Real cloud and filesystem object store backed by Apache OpenDAL.
#[derive(Clone)]
pub struct OpenDalObjectStore {
    pub(crate) host: Arc<goose_ir::GlobalContext>,
    pub(crate) io: Arc<crate::IoGlobalContext>,
    pub(crate) queue: Arc<crate::io_scheduler::WeightedIoLimiter>,
    pub(crate) slots: Arc<asyncband::semaphore::Semaphore>,
    pub(crate) root_uri: Option<String>,
    pub(crate) credentials: StorageCredentials,
    pub(crate) client: Client,
    pub(crate) operators: Arc<Mutex<HashMap<OperatorCacheKey, (Operator, Operator)>>>,
    pub(crate) metrics: Arc<ObjectStoreMetrics>,
    pub(crate) wire_reads: Arc<crate::object_store::WireReads>,
    pub(crate) maintain_only: bool,
}

impl std::fmt::Debug for OpenDalObjectStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let safe_root = self.root_uri.as_deref().map(redact_uri);
        f.debug_struct("OpenDalObjectStore")
            .field("root_uri", &safe_root)
            .field("credentials", &self.credentials)
            .finish()
    }
}

impl Default for OpenDalObjectStore {
    fn default() -> Self {
        Self::new()
    }
}

impl OpenDalObjectStore {
    /// Creates an anonymous URI-routing OpenDAL object store.
    pub fn new() -> Self {
        Self::with_credentials(StorageCredentials::default())
    }

    /// Creates an anonymous URI-routing OpenDAL object store bound to `host`.
    pub fn new_for_host(host: Arc<goose_ir::GlobalContext>) -> Self {
        Self::with_credentials_for_host(host, StorageCredentials::default())
    }

    /// Creates a URI-routing OpenDAL object store parameterized with scoped [`StorageCredentials`].
    pub fn with_credentials(credentials: StorageCredentials) -> Self {
        Self::with_credentials_for_host(ambient_host(), credentials)
    }

    /// Creates a URI-routing OpenDAL object store bound to `host` and parameterized with
    /// `credentials`.
    pub fn with_credentials_for_host(
        host: Arc<goose_ir::GlobalContext>,
        credentials: StorageCredentials,
    ) -> Self {
        let io = crate::IoGlobalContext::of(&host);
        Self::with_host_and_io(host, io, credentials)
    }

    pub(crate) fn with_host_and_io(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        credentials: StorageCredentials,
    ) -> Self {
        let client = io.http_client(crate::HttpUrlPolicy::default(), true);
        let queue = io.weighted_io.clone();
        let slots = io.io_semaphore.clone();
        let wire_reads = io.wire_reads.clone();
        Self {
            host,
            io,
            queue,
            slots,
            root_uri: None,
            credentials,
            client,
            operators: Arc::new(Mutex::new(HashMap::new())),
            metrics: Arc::new(ObjectStoreMetrics::new()),
            wire_reads,
            maintain_only: false,
        }
    }

    /// Creates a URI-routing OpenDAL object store whose write/delete operations authorize against
    /// [`crate::LocationPolicy::check_maintain_path`] instead of full `check_write_path`.
    /// Reserved strictly for Iceberg table maintenance (`OPTIMIZE` / `EXPIRE SNAPSHOTS` /
    /// `REWRITE MANIFESTS` / `REMOVE ORPHANS`).
    pub(crate) fn with_credentials_for_maintain(credentials: StorageCredentials) -> Self {
        Self::with_credentials_for_maintain_for_host(ambient_host(), credentials)
    }

    pub(crate) fn with_credentials_for_maintain_for_host(
        host: Arc<goose_ir::GlobalContext>,
        credentials: StorageCredentials,
    ) -> Self {
        let mut store = Self::with_credentials_for_host(host, credentials);
        store.maintain_only = true;
        store
    }

    /// Creates an OpenDAL object store validated for `root_uri` and authorized for maintenance
    /// writes via [`crate::LocationPolicy::check_maintain_path`].
    pub(crate) fn from_uri_for_maintain(
        root_uri: impl Into<String>,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::from_uri_for_maintain_for_host(ambient_host(), root_uri, credentials)
    }

    pub(crate) fn from_uri_for_maintain_for_host(
        host: Arc<goose_ir::GlobalContext>,
        root_uri: impl Into<String>,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let mut store = Self::from_uri_for_host(host, root_uri, credentials)?;
        store.maintain_only = true;
        Ok(store)
    }

    pub(crate) fn check_mutation_path(&self, key: &str) -> exn::Result<(), IoError> {
        if self.maintain_only {
            self.credentials.location_policy().check_maintain_path(key)
        } else {
            self.credentials.location_policy().check_write_path(key)
        }
    }

    /// Creates an OpenDAL object store validated for `root_uri` and configured with `credentials`.
    pub fn from_uri(
        root_uri: impl Into<String>,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::from_uri_for_host(ambient_host(), root_uri, credentials)
    }

    /// Creates an OpenDAL object store bound to `host`, validated for `root_uri`, and configured
    /// with `credentials`.
    pub fn from_uri_for_host(
        host: Arc<goose_ir::GlobalContext>,
        root_uri: impl Into<String>,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let io = crate::IoGlobalContext::of(&host);
        Self::from_uri_with_host_and_io(host, io, root_uri, credentials)
    }

    pub(crate) fn from_uri_with_host_and_io(
        host: Arc<goose_ir::GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        root_uri: impl Into<String>,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let root_uri = root_uri.into();
        let mut store = Self::with_host_and_io(host, io, credentials);
        store.root_uri = Some(root_uri.clone());
        // Eagerly validate URI and initial operator configuration so misconfiguration fails fast.
        let _ = store.resolve_target(&root_uri)?;
        Ok(store)
    }

    pub(crate) fn with_metrics(mut self, metrics: Arc<ObjectStoreMetrics>) -> Self {
        self.metrics = metrics;
        self
    }

    pub fn root_uri(&self) -> Option<&str> {
        self.root_uri.as_deref()
    }

    pub fn storage_credentials(&self) -> &StorageCredentials {
        &self.credentials
    }

    async fn admit(&self, bytes: u64) -> exn::Result<crate::io_scheduler::ObjectIoPermit, IoError> {
        let request = IoRequestContext::for_poll().await;
        crate::io_scheduler::acquire_transfer(
            &self.queue,
            &self.slots,
            request.tenant(),
            bytes,
            &request,
        )
        .await
    }

    pub(crate) async fn admit_file(
        &self,
        key: &str,
        bytes: u64,
    ) -> exn::Result<Option<crate::io_scheduler::ObjectIoPermit>, IoError> {
        if is_local_location(key) {
            Ok(Some(self.admit(bytes).await?))
        } else {
            Ok(None)
        }
    }

    async fn direct_permit(
        &self,
        url: &str,
        bytes: u64,
    ) -> exn::Result<crate::io_scheduler::ObjectIoPermit, IoError> {
        let request = IoRequestContext::for_poll().await;
        let budget = &request.budget;
        let limits = if budget.read_limits().is_some() {
            budget.read_limiters(&read_limit_scope(&self.host, url)?)
        } else {
            Default::default()
        };
        let mut permit = crate::io_scheduler::acquire_wire(
            &self.queue,
            &self.slots,
            request.tenant(),
            bytes,
            request.inherited_read(&self.queue).as_deref(),
            &limits,
        )
        .await;
        self.credentials
            .lookup_location_for_host_async(&self.host, url)
            .await?;
        permit.transferred(0);
        Ok(permit)
    }

    async fn direct_read_permit(
        &self,
        url: &str,
        bytes: u64,
    ) -> exn::Result<DirectReadPermit<'_>, IoError> {
        let permit = self.direct_permit(url, bytes).await?;
        Ok(DirectReadPermit {
            _inflight: crate::object_store::InflightGuard::wire(
                self.metrics.as_ref(),
                &self.wire_reads,
                (bytes != 0).then_some(bytes),
            ),
            permit,
        })
    }

    pub(crate) async fn http_direct_head(
        &self,
        url: &str,
    ) -> exn::Result<(u64, Option<u64>), IoError> {
        let request = self
            .http_scan_client()
            .head(url)
            .timeout(DEFAULT_OP_TIMEOUT);
        let context = format!("HTTP HEAD failed for '{}'", redact_uri(url));
        let (resp, permit) = send_admitted_for_host(
            &self.host,
            request,
            &context,
            true,
            transient_direct_status,
            || self.direct_permit(url, 0),
        )
        .await?;
        if matches!(resp.status().as_u16(), 403 | 405 | 501) {
            drop(resp);
            drop(permit);
            return self.http_size_probe(url).await;
        }
        if !resp.status().is_success() {
            return Err(map_http_status_error(resp.status(), "HEAD", url));
        }
        let len = parse_content_length(resp.headers()).ok_or_else(|| {
            IoError::transport(format!(
                "HTTP HEAD response for '{}' missing Content-Length",
                redact_uri(url)
            ))
        })?;
        let ver = version_hash_from_http_headers(len, resp.headers());
        Ok((len, ver))
    }

    async fn http_size_probe(&self, url: &str) -> exn::Result<(u64, Option<u64>), IoError> {
        let req = self
            .http_scan_client()
            .get(url)
            .timeout(DEFAULT_OP_TIMEOUT)
            .header(reqwest::header::RANGE, "bytes=0-0");
        let context = format!("HTTP size probe failed for '{}'", redact_uri(url));
        let (response, _permit) = send_admitted_for_host(
            &self.host,
            req,
            &context,
            true,
            transient_direct_status,
            || self.direct_read_permit(url, 1),
        )
        .await?;
        let range = response
            .headers()
            .get(reqwest::header::CONTENT_RANGE)
            .and_then(|header| header.to_str().ok())
            .and_then(|header| header.split_once(' '))
            .and_then(|(unit, range)| unit.eq_ignore_ascii_case("bytes").then_some(range));
        let length = match response.status().as_u16() {
            206 => range
                .and_then(|r| r.strip_prefix("0-0/"))
                .and_then(|s| s.parse::<u64>().ok())
                .filter(|n| *n > 0),
            416 if range == Some("*/0") => Some(0),
            200 => parse_content_length(response.headers()),
            _ => return Err(map_http_status_error(response.status(), "GET", url)),
        }
        .ok_or_else(|| {
            IoError::transport(format!("{context}: missing or invalid object length"))
        })?;
        Ok((
            length,
            version_hash_from_http_headers(length, response.headers()),
        ))
    }

    async fn http_suffix(
        &self,
        key: &str,
        limit: usize,
    ) -> exn::Result<Option<(ObjectReadMetadata, Bytes)>, IoError> {
        if limit == 0 {
            return Ok(None);
        }
        self.authorize_read_async(key).await?;
        // Plain HTTP keys are normalized and escaped by OpenDAL. Use its normal
        // path whenever the original URL could identify a different resource.
        let parsed = parse_location_for_host(&self.host, key)?;
        if matches!(parsed.scheme, ParsedScheme::Http { .. })
            && (key != format!("{}/{}", parsed.base_uri, parsed.rel_key)
                || !parsed
                    .rel_key
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"/-_.~".contains(&b))
                || parsed.rel_key.contains("//"))
        {
            return Ok(None);
        }
        let req = self
            .http_scan_client()
            .get(key)
            .timeout(DEFAULT_OP_TIMEOUT)
            .header(reqwest::header::RANGE, format!("bytes=-{limit}"));
        let context = format!("HTTP suffix GET failed for '{}'", redact_uri(key));
        let t0 = fastant::Instant::now();
        let (response, mut read) = send_admitted_for_host(
            &self.host,
            req,
            &context,
            true,
            transient_direct_status,
            || self.direct_read_permit(key, limit as u64),
        )
        .await?;
        let (length, span) = match response.status().as_u16() {
            206 => {
                let reply = http_range::RangeReply::parse(response.headers())?;
                let Some(total) = reply.total else {
                    return Ok(None);
                };
                let start = total.saturating_sub(limit as u64);
                reply.require_span(start, total)?;
                (total, Some((start, total)))
            }
            200 => {
                let Some(len) = response.content_length().filter(|n| *n <= limit as u64) else {
                    return Ok(None);
                };
                (len, None)
            }
            400 | 403 | 405 | 416 | 501 => return Ok(None),
            _ => return Err(map_http_status_error(response.status(), "GET", key)),
        };
        let version = version_hash_from_http_headers(length, response.headers());
        let bytes = read_direct_body(response, &mut read.permit, span, &context).await?;
        validate_range_len(
            ByteRange::new(0, length.min(limit as u64) as usize),
            bytes.len(),
        )?;
        self.metrics
            .bytes_requested
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        self.metrics.record_read(bytes.len(), t0).await;
        Ok(Some((ObjectReadMetadata { length, version }, bytes)))
    }

    pub(crate) async fn http_direct_get(
        &self,
        url: &str,
        range: Option<(u64, u64)>,
    ) -> exn::Result<Bytes, IoError> {
        let t0 = fastant::Instant::now();
        let mut req = self.http_scan_client().get(url).timeout(DEFAULT_OP_TIMEOUT);
        if let Some((start, end)) = range {
            req = req.header(reqwest::header::RANGE, format!("bytes={start}-{}", end - 1));
            self.metrics
                .bytes_requested
                .fetch_add(end - start, Ordering::Relaxed);
        }
        let context = format!("HTTP GET failed for '{}'", redact_uri(url));
        let (response, mut read) = send_admitted_for_host(
            &self.host,
            req,
            &context,
            true,
            transient_direct_status,
            || self.direct_read_permit(url, range.map_or(0, |(start, end)| end - start)),
        )
        .await?;
        if !response.status().is_success() {
            return Err(map_http_status_error(response.status(), "GET", url));
        }
        let bytes = read_direct_body(response, &mut read.permit, range, &context).await?;
        if range.is_none() {
            self.metrics
                .bytes_requested
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        }
        self.metrics.record_read(bytes.len(), t0).await;
        Ok(bytes)
    }
}

impl ObjectStore for OpenDalObjectStore {
    fn schedules_reads(&self) -> bool {
        true
    }

    fn authorize_read(&self, key: &str) -> exn::Result<(), IoError> {
        self.credentials.location_policy().check_read_path(key)?;
        self.credentials.lookup_location_for_host(&self.host, key)?;
        Ok(())
    }

    fn authorize_read_async<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<(), IoError>> {
        Box::pin(async move {
            self.credentials.location_policy().check_read_path(key)?;
            self.credentials
                .lookup_location_for_host_async(&self.host, key)
                .await?;
            Ok(())
        })
    }

    fn authorized_cache_namespace(&self, key: &str) -> exn::Result<Option<String>, IoError> {
        self.credentials.location_policy().check_read_path(key)?;
        let parsed = parse_location_for_host(&self.host, key)?;
        let credential = self.credentials.lookup_location_for_host(&self.host, key)?;
        Ok(self.namespace_for_cred(parsed.scheme, credential))
    }

    fn authorized_cache_namespace_async<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<String>, IoError>> {
        Box::pin(async move {
            self.credentials.location_policy().check_read_path(key)?;
            let parsed = parse_location_for_host(&self.host, key)?;
            let credential = self
                .credentials
                .lookup_location_for_host_async(&self.host, key)
                .await?;
            Ok(self.namespace_for_cred(parsed.scheme, credential))
        })
    }

    fn version_lease_ttl(&self, key: &str) -> Option<std::time::Duration> {
        let parsed = parse_location_for_host(&self.host, key).ok()?;
        if crate::goose_db::has_native_extension(parsed.rel_key.trim_end_matches('/')) {
            return None;
        }
        // A query-bearing HTTP URL can have a server-enforced signature expiry.
        // Keep probing it so a lease cannot outlive its authorization.
        (!matches!(
            parsed.scheme,
            ParsedScheme::HttpDirect { .. } | ParsedScheme::Fs { .. }
        ))
        .then_some(std::time::Duration::from_secs(2))
    }

    fn version<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
        Box::pin(async move {
            self.file_metadata(key)
                .await
                .map(|meta| meta.version.map(|version| (meta.length, version)))
        })
    }

    fn cache_namespace(&self, key: &str) -> Option<String> {
        self.authorized_cache_namespace(key).ok().flatten()
    }

    fn try_read_suffix_with_metadata<'a>(
        &'a self,
        key: &'a str,
        max_bytes: usize,
    ) -> BoxFuture<'a, exn::Result<Option<(ObjectReadMetadata, Bytes)>, IoError>> {
        if !uri::is_http_uri(key) {
            return Box::pin(async { Ok(None) });
        }
        Box::pin(before_deadline(
            io_deadline(),
            self.http_suffix(key, max_bytes),
        ))
    }

    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move { self.file_metadata(key).await.map(|meta| meta.length) })
    }

    fn file_metadata<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<ObjectReadMetadata, IoError>> {
        Box::pin(before_deadline(io_deadline(), async move {
            let _transfer = self.admit_file(key, 0).await?;
            match self.resolve_target_async(key, false).await? {
                ResolvedTarget::HttpDirect(url) => {
                    let (length, version) = self.http_direct_head(&url).await?;
                    Ok(ObjectReadMetadata { length, version })
                }
                ResolvedTarget::OpenDal(op, parsed, probe_allowed, anonymous_s3) => {
                    let meta = match op.stat(&parsed.rel_key).await {
                        Ok(meta) => meta,
                        Err(_) if probe_allowed.is_some_and(|p| p.load(Ordering::Relaxed)) => {
                            let (length, version) = self.http_size_probe(key).await?;
                            return Ok(ObjectReadMetadata { length, version });
                        }
                        Err(e) => {
                            return Err(map_opendal_error_with_context(
                                e,
                                "stat",
                                key,
                                anonymous_s3,
                            ));
                        }
                    };
                    Ok(ObjectReadMetadata {
                        length: meta.content_length(),
                        version: version_hash_from_meta(&meta),
                    })
                }
            }
        }))
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(before_deadline(io_deadline(), async move {
            if len == 0 {
                return Ok(Bytes::new());
            }
            let end = ByteRange::new(start, len).checked_end()?;
            let _transfer = self.admit_file(key, len as u64).await?;
            match self.resolve_target_async(key, false).await? {
                ResolvedTarget::HttpDirect(url) => {
                    self.http_direct_get(&url, Some((start, end))).await
                }
                ResolvedTarget::OpenDal(op, parsed, _, anonymous_s3) => {
                    let t0 = fastant::Instant::now();
                    self.metrics
                        .bytes_requested
                        .fetch_add(len as u64, Ordering::Relaxed);
                    let _inflight = is_local_location(key).then(|| self.metrics.enter_inflight());
                    let res = op.read_with(&parsed.rel_key).range(start..end).await;
                    let buf = res.map_err(|e| {
                        map_opendal_error_with_context(e, "read_range", key, anonymous_s3)
                    })?;
                    let bytes = buf.to_bytes();
                    validate_range_len(ByteRange::new(start, len), bytes.len())?;
                    self.metrics.record_read(bytes.len(), t0).await;
                    Ok(bytes)
                }
            }
        }))
    }

    /// Reads a whole object with one request. The default would ask for the length
    /// first and then read exactly that many bytes, which costs a round trip on a
    /// small document that is about to be read in full anyway.
    fn read_all_with_hint<'a>(
        &'a self,
        key: &'a str,
        _hint: crate::CacheHint,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(self.read_whole(key, false))
    }

    fn metrics(&self) -> Option<&ObjectStoreMetrics> {
        Some(&self.metrics)
    }
}
