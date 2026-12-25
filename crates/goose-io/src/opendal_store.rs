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

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use goose_ir::ErrorCode;
use opendal::Execute;
use opendal::Executor;
use opendal::HttpTransporter;
use opendal::Metadata;
use opendal::OperationContext;
use opendal::Operator;
use opendal::layers::RetryLayer;
use opendal::layers::TailCutLayer;
use opendal::layers::TimeoutLayer;
use opendal::raw::oio::ReadStream;
use opendal_http_transport_reqwest::ReqwestTransport;
use parking_lot::Mutex;
use reqwest::Client;
use reqwest::StatusCode;
use reqwest::header::HeaderMap;

use crate::caching::LocalFileStore;
use crate::caching::wrap_with_process_cache;
use crate::credentials::ScopedGrant;
use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::object_store::BoxFuture;
use crate::object_store::ByteRange;
use crate::object_store::ObjectReadMetadata;
use crate::object_store::ObjectStore;
use crate::object_store::ObjectStoreMetrics;
use crate::object_store::before_deadline;
use crate::object_store::io_deadline;
use crate::object_store::validate_range_len;

/// Service diagnostics can echo request headers, signing fields and credentials.
/// Keep the diagnostic prefix only, since a value can span multiple lines.
pub fn redact_storage_error(text: &str) -> String {
    let safe = redact_uri_in_text(text);
    let lower = safe.to_ascii_lowercase().replace(['\t', '\r', '\n'], " ");
    let sensitive = [
        "authorization",
        "x-amz-security-token",
        "x-amz-credential",
        "x-amz-signature",
        "accesskeyid",
        "secretaccesskey",
        "sessiontoken",
        "aws4-hmac-sha256",
        "bearer ",
        "basic ",
        "sig=",
        "token=",
    ];
    match sensitive.iter().filter_map(|key| lower.find(key)).min() {
        Some(i) => format!("{}[redacted]", &safe[..i]),
        None => safe,
    }
}

pub(crate) fn service_detail(text: &str) -> String {
    #[derive(Default, serde::Deserialize)]
    #[serde(default, rename_all = "PascalCase")]
    struct XmlError {
        code: String,
        message: String,
    }

    let text = text.trim();
    let detail = if text.starts_with('<') {
        let error = quick_xml::de::from_str::<XmlError>(text).unwrap_or_default();
        format!("{} {}", error.code, error.message)
    } else if text.starts_with('{') {
        let value = serde_json::from_str::<serde_json::Value>(text).unwrap_or_default();
        let fields = if value["error"].is_object() {
            &value["error"]
        } else {
            &value
        };
        ["code", "message", "error"]
            .iter()
            .filter_map(|key| match &fields[*key] {
                serde_json::Value::String(s) => Some(s.clone()),
                serde_json::Value::Number(n) => Some(n.to_string()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(" ")
    } else {
        text.to_owned()
    };
    goose_ir::error::truncate_utf8(&redact_storage_error(detail.trim()), 1024)
}

// Never display a partial body. A cut through URI userinfo can lose the '@'
// that identifies the preceding text as credentials.
async fn write_error_detail(mut body: opendal::HttpBody) -> String {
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

fn build_default_tail_cut_layer() -> TailCutLayer {
    build_tail_cut_layer(128, Duration::from_millis(1500))
}

fn build_tail_cut_layer(min_samples: usize, min_deadline: Duration) -> TailCutLayer {
    // Size buckets in opendal-layer-tail-cut 0.59.5 span 16x (e.g. 1..16 MiB, 16..256 MiB, and
    // unbounded for un-ranged reads). Using P99 * 2.0 with a 1.5s floor prevents bandwidth-bound
    // 14..32 MiB range reads from ever hitting false-positive cancellations while still cutting
    // multi-second stalled sockets 10x faster than the 15s DEFAULT_IO_TIMEOUT.
    TailCutLayer::builder()
        .percentile(99)
        .safety_factor(2.0)
        .min_samples(min_samples)
        .min_deadline(min_deadline)
        .max_deadline(DEFAULT_IO_TIMEOUT)
        .window(Duration::from_secs(60))
        .build()
}

pub(crate) fn is_oss_endpoint(endpoint: &str) -> bool {
    let Ok(url) = reqwest::Url::parse(endpoint) else {
        return false;
    };
    if !url.username().is_empty()
        || url.password().is_some()
        || url.port().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return false;
    }
    url.host_str()
        .and_then(|host| host.strip_suffix(".aliyuncs.com"))
        .and_then(|host| host.strip_prefix("s3.oss-"))
        .is_some_and(|region| {
            !region.is_empty()
                && region
                    .bytes()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
        })
}

fn grant_prop<'a>(grant: Option<&'a ScopedGrant>, keys: &[&str]) -> Option<&'a str> {
    let cfg = &grant?.config;
    keys.iter()
        .find_map(|key| cfg.get(*key).map(String::as_str).filter(|s| !s.is_empty()))
}

fn parse_content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(reqwest::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.parse::<u64>().ok())
}

pub(crate) fn gcs_config(
    bucket: &str,
    grant: Option<&ScopedGrant>,
    policy: crate::HttpUrlPolicy,
) -> exn::Result<opendal::services::GcsConfig, IoError> {
    let mut config = opendal::services::GcsConfig::default();
    config.bucket = bucket.into();
    config.disable_config_load = true;
    config.disable_vm_metadata = true;
    config.endpoint = grant_prop(grant, &["gcs.service.host"]).map(str::to_owned);
    if let Some(endpoint) = &config.endpoint {
        policy.validate_http_url(endpoint)?;
    }
    config.token = grant_prop(grant, &["gcs.oauth2.token"]).map(str::to_owned);
    if config.token.is_none() {
        config.credential = grant_prop(grant, &["gcs.credential"]).map(str::to_owned);
    }
    config.skip_signature = config.token.is_none() && config.credential.is_none();
    Ok(config)
}

mod http_range;
pub(crate) mod transport;
pub(crate) mod uri;

use uri::ParsedLocation;
use uri::ParsedScheme;
pub use uri::canonicalize_remote_uri;
pub use uri::child_uri;
pub(crate) use uri::http_request_error;
pub use uri::is_local_location;
pub use uri::is_remote_uri;
pub use uri::local_path_from_location;
use uri::map_http_status_error;
pub use uri::map_opendal_error;
use uri::map_opendal_error_with_context;
use uri::parse_location;
pub(crate) use uri::percent_encode_uri_path;
pub use uri::redact_uri;
pub use uri::redact_uri_in_text;
use uri::remote_uri_from_key;
use uri::transient_direct_status;

const DEFAULT_OP_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_CACHED_OPERATORS: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct OperatorCacheKey {
    scheme: ParsedScheme,
    cred_fingerprint: u64,
}

enum InvalidateCacheLease<'a> {
    Object(&'a str),
    Prefix(&'a str),
}

impl Drop for InvalidateCacheLease<'_> {
    fn drop(&mut self) {
        match self {
            Self::Object(key) => crate::caching::invalidate_process_cache_version(key),
            Self::Prefix(key) => crate::caching::invalidate_process_cache_version_prefix(key),
        }
    }
}

pub(crate) fn read_limit_scope(uri: &str) -> exn::Result<String, IoError> {
    let scope = parse_location(uri)?.base_uri;
    if scope.is_empty() {
        exn::bail!(IoError::invalid_sql(
            "A per-store read limit requires a remote storage location"
        ));
    }
    Ok(scope)
}

enum ResolvedTarget {
    OpenDal(
        Operator,
        ParsedLocation,
        Option<Arc<std::sync::atomic::AtomicBool>>,
        bool,
    ),
    HttpDirect(String),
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
    before_deadline(io_deadline(), async {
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
                    let hint = transport::retry_after(response.headers());
                    if hint
                        .zip(io_deadline().remaining_ms())
                        .is_some_and(|(d, ms)| d >= Duration::from_millis(ms))
                    {
                        exn::bail!(IoError::new(
                            ErrorCode::Cancelled,
                            "Retry-After exceeds the storage deadline"
                        ));
                    }
                    if hint.is_some_and(|d| {
                        io_deadline().remaining_ms().is_none() && d > DEFAULT_OP_TIMEOUT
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
            retry_backoff(delay, attempt).await;
        }
        unreachable!("final attempt returns its response or error")
    })
    .await
}

/// Waits after failed attempt `attempt`, at least for `floor`. The jitter spreads clients that
/// failed together.
pub(crate) async fn retry_backoff(floor: Duration, attempt: usize) {
    let jitter = u64::from(
        goose_ir::GlobalContext::current()
            .now_system_time()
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

fn normalize_etag(etag: &str) -> Option<&str> {
    let trimmed = etag.trim();
    let strong = trimmed.strip_prefix("W/").unwrap_or(trimmed);
    let unquoted = strong
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(strong);
    (!unquoted.is_empty()).then_some(unquoted)
}

pub(crate) fn finish_version_hash(
    content_len: u64,
    etag: Option<&str>,
    version: Option<&str>,
    mtime: Option<&str>,
) -> Option<u64> {
    let etag = etag.and_then(normalize_etag);
    if etag.is_none() && version.is_none() && mtime.is_none() {
        return None;
    }
    let mut hasher = goose_ir::hash::Xxh3_64::new();
    hasher.update(&content_len.to_le_bytes());
    for (tag, val) in [
        (b"etag:" as &[u8], etag),
        (b"ver:", version),
        (b"mtime:", mtime),
    ] {
        if let Some(val) = val {
            hasher.update(tag);
            hasher.update(val.as_bytes());
        }
    }
    Some(hasher.digest())
}

fn version_hash_from_meta(meta: &Metadata) -> Option<u64> {
    let mtime = meta.last_modified().map(|ts| ts.to_string());
    finish_version_hash(
        meta.content_length(),
        meta.etag(),
        meta.version(),
        mtime.as_deref(),
    )
}

fn version_hash_from_http_headers(content_len: u64, headers: &HeaderMap) -> Option<u64> {
    // OpenDAL normalizes Last-Modified on HEAD. Hash suffix and size-probe
    // responses in the same representation, using the full object length.
    let etag = opendal::raw::parse_etag(headers).ok().flatten();
    let mtime = opendal::raw::parse_last_modified(headers)
        .ok()
        .flatten()
        .map(|ts| ts.to_string());
    finish_version_hash(content_len, etag, None, mtime.as_deref())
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
    queue: Arc<crate::io_scheduler::WeightedIoLimiter>,
    pub(crate) slots: Arc<asyncband::semaphore::Semaphore>,
    root_uri: Option<String>,
    pub(crate) credentials: StorageCredentials,
    client: Client,
    operators: Arc<Mutex<HashMap<OperatorCacheKey, (Operator, Operator)>>>,
    pub(crate) metrics: Arc<ObjectStoreMetrics>,
    wire_reads: Arc<crate::object_store::WireReads>,
    maintain_only: bool,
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

/// OpenDAL background task executor backed by GooseDB's async I/O Tokio runtime, propagating
/// `GlobalContext`, `TenantTag`, `QueryDeadline`, scan budget, and shuffle task-locals into
/// concurrent OpenDAL tasks (e.g. `writer_with().concurrent(N)`).
struct GooseOpendalExecutor;

impl Execute for GooseOpendalExecutor {
    fn execute(&self, f: opendal::raw::BoxedStaticFuture<()>) {
        let observer = crate::shuffle_store::SHUFFLE_OBSERVER
            .try_with(Clone::clone)
            .ok();
        let upload_cancel = crate::shuffle_store::UPLOAD_CANCEL
            .try_with(Clone::clone)
            .ok();
        let abort_deadline = crate::shuffle_store::ABORT_DEADLINE.try_with(|d| *d).ok();
        let wrapped = crate::object_store::scope_io(io_deadline(), async move {
            let f = async move {
                if let Some(deadline) = abort_deadline {
                    crate::shuffle_store::ABORT_DEADLINE
                        .scope(deadline, f)
                        .await;
                } else {
                    f.await;
                }
            };
            let f = async move {
                if let Some(cancel) = upload_cancel {
                    crate::shuffle_store::UPLOAD_CANCEL.scope(cancel, f).await;
                } else {
                    f.await;
                }
            };
            if let Some(observer) = observer {
                crate::shuffle_store::SHUFFLE_OBSERVER
                    .scope(observer, f)
                    .await;
            } else {
                f.await;
            }
        });
        drop(crate::io_runtime().spawn(wrapped));
    }
}

impl OpenDalObjectStore {
    /// Creates an anonymous URI-routing OpenDAL object store.
    pub fn new() -> Self {
        Self::with_credentials(StorageCredentials::default())
    }

    /// Creates a URI-routing OpenDAL object store parameterized with scoped [`StorageCredentials`].
    pub fn with_credentials(credentials: StorageCredentials) -> Self {
        let io = crate::IoGlobalContext::current();
        Self {
            queue: io.weighted_io.clone(),
            slots: io.io_semaphore.clone(),
            root_uri: None,
            credentials,
            client: io.http_client(crate::HttpUrlPolicy::default(), true),
            operators: Arc::new(Mutex::new(HashMap::new())),
            metrics: Arc::new(ObjectStoreMetrics::new()),
            wire_reads: io.wire_reads.clone(),
            maintain_only: false,
        }
    }

    /// Creates a URI-routing OpenDAL object store whose write/delete operations authorize against
    /// [`crate::LocationPolicy::check_maintain_path`] instead of full `check_write_path`.
    /// Reserved strictly for Iceberg table maintenance (`OPTIMIZE` / `EXPIRE SNAPSHOTS` /
    /// `REWRITE MANIFESTS` / `REMOVE ORPHANS`).
    pub(crate) fn with_credentials_for_maintain(credentials: StorageCredentials) -> Self {
        let mut store = Self::with_credentials(credentials);
        store.maintain_only = true;
        store
    }

    /// Creates an OpenDAL object store validated for `root_uri` and authorized for maintenance
    /// writes via [`crate::LocationPolicy::check_maintain_path`].
    pub(crate) fn from_uri_for_maintain(
        root_uri: impl Into<String>,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let mut store = Self::from_uri(root_uri, credentials)?;
        store.maintain_only = true;
        Ok(store)
    }

    fn check_mutation_path(&self, key: &str) -> exn::Result<(), IoError> {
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
        let root_uri = root_uri.into();
        let mut store = Self::with_credentials(credentials);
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
        crate::io_scheduler::acquire_transfer(
            &self.queue,
            &self.slots,
            &goose_ir::TenantTag::current(),
            bytes,
            io_deadline(),
        )
        .await
    }
    fn retry_layer() -> RetryLayer {
        RetryLayer::new()
            .with_jitter()
            .with_min_delay(Duration::from_millis(100))
            .with_max_delay(Duration::from_secs(5))
            .with_max_times(3)
    }

    fn wrap_operators(op: Operator, client: &Client, local: bool) -> (Operator, Operator) {
        Self::wrap_operators_with_tail_cut(op, client, local, build_default_tail_cut_layer())
    }

    fn wrap_operators_with_tail_cut(
        op: Operator,
        client: &Client,
        local: bool,
        tail_cut: TailCutLayer,
    ) -> (Operator, Operator) {
        let context = OperationContext::default()
            .with_http_transport(HttpTransporter::new(ReqwestTransport::new(client.clone())))
            .with_executor(Executor::with(GooseOpendalExecutor));
        let base = op.with_context(context);
        if local {
            let local_op = base
                .layer(
                    TimeoutLayer::new()
                        .with_timeout(DEFAULT_OP_TIMEOUT)
                        .with_io_timeout(DEFAULT_IO_TIMEOUT),
                )
                .layer(Self::retry_layer());
            return (local_op.clone(), local_op);
        }
        // Keep one TailCutLayer per cached (scheme, credential) operator so distinct endpoints or
        // tenants never cross-contaminate latency histograms, and keep writes on the retry-only
        // operator so fast buffered multipart write() calls cannot cut a slower close() commit.
        let read_op = base.clone().layer(tail_cut).layer(Self::retry_layer());
        let write_op = base.layer(
            Self::retry_layer()
                .with_max_times(6)
                .with_max_delay(Duration::from_secs(15)),
        );
        (read_op, write_op)
    }

    fn build_operators(
        &self,
        scheme: &ParsedScheme,
        grant: Option<&ScopedGrant>,
        raw_key: &str,
    ) -> exn::Result<(Operator, Operator), IoError> {
        let endpoint_policy = grant
            .map(ScopedGrant::endpoint_policy)
            .unwrap_or(self.credentials.location_policy().http);
        let prop = |keys: &[&str]| grant_prop(grant, keys);
        let op = match scheme {
            ParsedScheme::S3 { bucket } => {
                let mut builder = opendal::services::S3::default()
                    .bucket(bucket)
                    .disable_config_load()
                    .disable_ec2_metadata();
                // A scoped secret always wins and is never merged with the environment.
                let scoped = match (prop(&["s3.access-key-id"]), prop(&["s3.secret-access-key"])) {
                    (Some(id), Some(secret)) => Some((id, secret, prop(&["s3.session-token"]))),
                    (None, None) if prop(&["s3.session-token"]).is_none() => None,
                    _ => exn::bail!(IoError::auth_required("Incomplete scoped S3 credentials")),
                };
                builder =
                    builder.region(prop(&["s3.region", "client.region"]).unwrap_or("us-east-1"));
                let endpoint = prop(&["s3.endpoint"]);
                if let Some(endpoint) = endpoint {
                    endpoint_policy.validate_http_url(endpoint)?;
                    builder = builder.endpoint(endpoint);
                }
                if prop(&["s3.path-style-access"]).map_or_else(
                    || endpoint.is_some_and(is_oss_endpoint),
                    |v| v.eq_ignore_ascii_case("false"),
                ) {
                    builder = builder.enable_virtual_host_style();
                }
                match scoped {
                    Some((id, secret, token)) => {
                        builder = builder.access_key_id(id).secret_access_key(secret);
                        if let Some(token) = token {
                            builder = builder.session_token(token);
                        }
                    }
                    None => builder = builder.skip_signature(),
                }
                if self.credentials.aws_workload().is_some() {
                    builder = builder.skip_signature();
                }
                Operator::new(builder).map_err(|e| map_opendal_error(e, "init(s3)", raw_key))?
            }
            ParsedScheme::Gcs { bucket } => {
                use opendal::Configurator;
                let builder = gcs_config(bucket, grant, endpoint_policy)?.into_builder();
                Operator::new(builder).map_err(|e| map_opendal_error(e, "init(gcs)", raw_key))?
            }
            ParsedScheme::Azblob { container, account } => {
                let mut builder = opendal::services::Azblob::default().container(container);
                if let Some(grant) = grant {
                    // Scoped/vended grant: strictly isolate from host AZURE_STORAGE_* env vars.
                    let grant_acct = prop(&["adls.account-name", "azure.account-name"]);
                    if let (Some(uri_acct), Some(ga)) = (account.as_deref(), grant_acct)
                        && !uri_acct.eq_ignore_ascii_case(ga)
                    {
                        exn::bail!(IoError::access_denied(format!(
                            "Azure URI account for '{}' conflicts with scoped grant account-name",
                            redact_uri(raw_key)
                        )));
                    }
                    let acct = grant_acct.or(account.as_deref());
                    if let Some(acct_name) = acct {
                        builder = builder.account_name(acct_name);
                    }
                    let endpoint = prop(&["adls.endpoint", "azure.endpoint"])
                        .map(str::to_owned)
                        .or_else(|| acct.map(|a| format!("https://{a}.blob.core.windows.net")));
                    if let Some(ep) = endpoint {
                        endpoint_policy.validate_http_url(&ep)?;
                        builder = builder.endpoint(&ep);
                    }
                    let mut has_explicit_auth = false;
                    if let Some(key) = prop(&["adls.account-key", "azure.account-key"]) {
                        if acct.is_none() {
                            exn::bail!(IoError::auth_required(format!(
                                "Azure scoped grant for '{}' requires an account name alongside account-key",
                                redact_uri(raw_key)
                            )));
                        }
                        builder = builder.account_key(key);
                        has_explicit_auth = true;
                    }
                    let sas = grant
                        .config
                        .iter()
                        .find(|(k, _)| {
                            k.starts_with("adls.sas-token.") || k.as_str() == "azure.sas-token"
                        })
                        .map(|(_, v)| v.as_str())
                        .filter(|value| !value.is_empty());
                    if let Some(token) = sas {
                        builder = builder.sas_token(token);
                        has_explicit_auth = true;
                    }
                    if !has_explicit_auth {
                        exn::bail!(IoError::auth_required(format!(
                            "Azure scoped grant for '{}' missing explicit account-key or sas-token",
                            redact_uri(raw_key)
                        )));
                    }
                } else {
                    if let Some(account) = account {
                        builder = builder
                            .account_name(account)
                            .endpoint(&format!("https://{account}.blob.core.windows.net"));
                    }
                    builder = builder.skip_signature();
                }
                Operator::new(builder).map_err(|e| map_opendal_error(e, "init(azblob)", raw_key))?
            }
            ParsedScheme::Http { endpoint } => {
                let builder = opendal::services::Http::default().endpoint(endpoint);
                Operator::new(builder).map_err(|e| map_opendal_error(e, "init(http)", raw_key))?
            }
            ParsedScheme::HttpDirect { .. } => {
                unreachable!("HttpDirect requests bypass OpenDAL operator construction")
            }
            ParsedScheme::Fs { root } => {
                let builder = opendal::services::Fs::default().root(root);
                Operator::new(builder).map_err(|e| map_opendal_error(e, "init(fs)", raw_key))?
            }
        };
        let client = if matches!(scheme, ParsedScheme::Http { .. }) {
            self.http_scan_client()
        } else {
            crate::IoGlobalContext::current().http_client(endpoint_policy, false)
        };
        Ok(Self::wrap_operators(
            op,
            &client,
            matches!(scheme, ParsedScheme::Fs { .. }),
        ))
    }

    fn resolve_target(&self, key: &str) -> exn::Result<ResolvedTarget, IoError> {
        self.credentials
            .location_policy()
            .check_concrete_read_path(key)?;
        let parsed = parse_location(key)?;
        if self.root_uri.as_deref().is_some_and(crate::is_remote_uri)
            && matches!(parsed.scheme, ParsedScheme::Fs { .. })
        {
            exn::bail!(IoError::access_denied(
                "Remote object store cannot access local filesystem paths"
            ));
        }
        // Single timestamp check BEFORE any scheme early-return (including HttpDirect): rejects
        // expired or out-of-prefix locations whenever scoped credentials are configured,
        // eliminating both confused-deputy fallback and clock TOCTOU.
        let resolved_cred = self.credentials.lookup_enclosing(key)?;
        self.resolve_target_with_cred(key, parsed, resolved_cred.as_deref(), false)
    }

    async fn resolve_target_async(
        &self,
        key: &str,
        for_write: bool,
    ) -> exn::Result<ResolvedTarget, IoError> {
        self.credentials
            .location_policy()
            .check_concrete_read_path(key)?;
        let parsed = parse_location(key)?;
        if self.root_uri.as_deref().is_some_and(crate::is_remote_uri)
            && matches!(parsed.scheme, ParsedScheme::Fs { .. })
        {
            exn::bail!(IoError::access_denied(
                "Remote object store cannot access local filesystem paths"
            ));
        }
        // Single timestamp check BEFORE any scheme early-return (including HttpDirect): rejects
        // expired or out-of-prefix locations whenever scoped credentials are configured,
        // eliminating both confused-deputy fallback and clock TOCTOU.
        let resolved_cred = self.credentials.lookup_enclosing_async(key).await?;
        self.resolve_target_with_cred(key, parsed, resolved_cred.as_deref(), for_write)
    }

    fn resolve_target_with_cred(
        &self,
        key: &str,
        parsed: ParsedLocation,
        resolved_cred: Option<&(ScopedGrant, Option<i64>)>,
        for_write: bool,
    ) -> exn::Result<ResolvedTarget, IoError> {
        if let ParsedScheme::HttpDirect { url } = parsed.scheme {
            return Ok(ResolvedTarget::HttpDirect(url));
        }
        let (grant, cred_fingerprint, expiry) = match resolved_cred {
            Some((grant, expiry)) => (
                Some(grant),
                crate::credentials::grant_fingerprint(grant),
                *expiry,
            ),
            None => (None, 0, None),
        };
        let anonymous_s3 = matches!(parsed.scheme, ParsedScheme::S3 { .. })
            && self.credentials.aws_workload().is_none()
            && grant_prop(grant, &["s3.access-key-id"]).is_none();
        let cache_key = OperatorCacheKey {
            scheme: parsed.scheme.clone(),
            cred_fingerprint,
        };
        let cached = {
            let guard = self.operators.lock();
            guard.get(&cache_key).cloned()
        };
        if let Some((read_op, write_op)) = cached {
            let op = if for_write { write_op } else { read_op };
            return Ok(self.scoped_target(op, parsed, expiry, anonymous_s3));
        }
        let pair = self.build_operators(&parsed.scheme, grant, key)?;
        let mut guard = self.operators.lock();
        if guard.len() >= MAX_CACHED_OPERATORS && !guard.contains_key(&cache_key) {
            guard.clear();
        }
        let (read_op, write_op) = guard.entry(cache_key).or_insert(pair).clone();
        drop(guard);
        let op = if for_write { write_op } else { read_op };
        Ok(self.scoped_target(op, parsed, expiry, anonymous_s3))
    }

    fn scoped_target(
        &self,
        op: Operator,
        parsed: ParsedLocation,
        expiry: Option<i64>,
        anonymous_s3: bool,
    ) -> ResolvedTarget {
        if matches!(parsed.scheme, ParsedScheme::Fs { .. }) {
            return ResolvedTarget::OpenDal(op, parsed, None, false);
        }
        let probe_allowed = matches!(parsed.scheme, ParsedScheme::Http { .. })
            .then(|| Arc::new(std::sync::atomic::AtomicBool::new(false)));
        let workload = self
            .credentials
            .aws_workload()
            .filter(|_| matches!(parsed.scheme, ParsedScheme::S3 { .. }));
        let op = self.scheduled_operator(
            op,
            &parsed.base_uri,
            probe_allowed.clone(),
            expiry,
            workload,
        );
        ResolvedTarget::OpenDal(op, parsed, probe_allowed, anonymous_s3)
    }

    pub(crate) fn scheduled_operator(
        &self,
        op: Operator,
        scope: &str,
        probe_allowed: Option<Arc<std::sync::atomic::AtomicBool>>,
        expiry: Option<i64>,
        workload: Option<&Arc<crate::aws_credentials::chain::Resolver>>,
    ) -> Operator {
        let wire = op.context().http_transport().clone();
        let wire = match workload {
            Some(resolver) => {
                HttpTransporter::new(crate::aws_credentials::transport::SigningTransport {
                    inner: wire,
                    resolver: resolver.clone(),
                })
            }
            None => wire,
        };
        let transport = transport::ScheduledTransport::new(
            wire,
            self,
            scope,
            probe_allowed,
            if workload.is_some() { None } else { expiry },
        );
        let transport = HttpTransporter::new(transport);
        let transport = match workload {
            Some(resolver) => {
                HttpTransporter::new(crate::aws_credentials::transport::WorkloadTransport {
                    inner: transport,
                    resolver: resolver.clone(),
                })
            }
            None => transport,
        };
        let context = op.context().with_http_transport(transport);
        op.with_context(context)
    }

    async fn admit_file(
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
        let budget = crate::object_store::query_scan();
        let limits = if budget.read_limits().is_some() {
            budget.read_limiters(&read_limit_scope(url)?)
        } else {
            Default::default()
        };
        let mut permit = crate::io_scheduler::acquire_wire(
            &self.queue,
            &self.slots,
            &goose_ir::TenantTag::current(),
            bytes,
            crate::io_scheduler::inherited_read(&self.queue).as_deref(),
            &limits,
        )
        .await;
        self.credentials.lookup_location_now_async(url).await?;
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

    async fn open_dal_target_async(
        &self,
        key: &str,
        for_write: bool,
        http_direct_err: impl FnOnce() -> String,
    ) -> exn::Result<(Operator, ParsedLocation, bool), IoError> {
        match self.resolve_target_async(key, for_write).await? {
            ResolvedTarget::OpenDal(op, parsed, _, anonymous_s3) => Ok((op, parsed, anonymous_s3)),
            ResolvedTarget::HttpDirect(_) => exn::bail!(IoError::invalid_sql(http_direct_err())),
        }
    }

    fn http_scan_client(&self) -> Client {
        let policy = self.credentials.location_policy().http;
        match policy {
            crate::HttpUrlPolicy::BlockMetadataAndLinkLocal => self.client.clone(),
            crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback => {
                crate::IoGlobalContext::current().http_client(policy, true)
            }
        }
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
        let (resp, permit) =
            send_admitted(request, &context, true, transient_direct_status, || {
                self.direct_permit(url, 0)
            })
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
        let (response, _permit) =
            send_admitted(req, &context, true, transient_direct_status, || {
                self.direct_read_permit(url, 1)
            })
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
        let parsed = parse_location(key)?;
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
        let (response, mut read) =
            send_admitted(req, &context, true, transient_direct_status, || {
                self.direct_read_permit(key, limit as u64)
            })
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
        self.metrics.record_timed_get(bytes.len(), t0);
        Ok(Some((ObjectReadMetadata { length, version }, bytes)))
    }

    async fn http_direct_get(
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
        let (response, mut read) =
            send_admitted(req, &context, true, transient_direct_status, || {
                self.direct_read_permit(url, range.map_or(0, |(start, end)| end - start))
            })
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
        self.metrics.record_timed_get(bytes.len(), t0);
        Ok(bytes)
    }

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
    pub(crate) async fn publish_staged(
        &self,
        source: &str,
        target: &str,
        len: u64,
        exclusive: bool,
    ) -> exn::Result<(), IoError> {
        self.credentials.location_policy().check_read_path(source)?;
        self.credentials.lookup_location_now_async(source).await?;
        let src = parse_location(source)?;
        let dst = parse_location(target)?;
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
        let _invalidate = InvalidateCacheLease::Object(target);
        let chunk = crate::parquet_writer::PART_BYTES;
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
            crate::parquet_writer::abort_upload(writer).await;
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
        transport::STAGED_UPLOAD
            .scope(
                cancelled,
                self.sink_writer(key, part_bytes, concurrent, exclusive),
            )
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
                    use futures_core::Stream as _;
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
                    self.metrics.record_timed_get(out.len(), t0);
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
        let _grant = self.credentials.lookup_location_now_async(key).await?;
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
        let _grant = self.credentials.lookup_location_now_async(key).await?;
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
        F: FnOnce(Operator, ParsedLocation, bool) -> Fut,
        Fut: std::future::Future<Output = exn::Result<T, IoError>>,
    {
        self.check_mutation_path(key)?;
        let _invalidate = InvalidateCacheLease::Object(key);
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
                    use std::io::Write;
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
        use futures_core::Stream as _;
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
            crate::caching::invalidate_process_cache_version(key);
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

    /// Conditionally creates an object (`If-None-Match: *`) and returns its new ETag,
    /// or `Ok(None)` when the precondition fails.
    pub async fn write_if_not_exists_returning_etag(
        &self,
        key: &str,
        data: Vec<u8>,
    ) -> exn::Result<Option<String>, IoError> {
        let len = data.len() as u64;
        self.run_write_op(
            key,
            len,
            || "Conditional object writes require a writable object store URL".to_owned(),
            |op, parsed, anonymous_s3| async move {
                if matches!(parsed.scheme, ParsedScheme::Fs { .. })
                    || !op.info().capability().write_with_if_not_exists
                {
                    exn::bail!(IoError::invalid_sql(
                        "Conditional ETag object writes require an S3-compatible object store"
                    ));
                }
                match op
                    .write_with(&parsed.rel_key, data)
                    .if_not_exists(true)
                    .await
                {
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
                            opendal::ErrorKind::ConditionNotMatch
                                | opendal::ErrorKind::AlreadyExists
                                | opendal::ErrorKind::Conflict
                        ) =>
                    {
                        Ok(None)
                    }
                    Err(error) => Err(map_opendal_error_with_context(
                        error,
                        "write_if_not_exists",
                        key,
                        anonymous_s3,
                    )),
                }
            },
        )
        .await
    }

    /// Conditionally replaces an object (`If-Match: <etag>`) and returns its new ETag,
    /// or `Ok(None)` when the precondition fails or the object is missing.
    pub async fn write_if_match_returning_etag(
        &self,
        key: &str,
        expected_etag: &str,
        data: Vec<u8>,
    ) -> exn::Result<Option<String>, IoError> {
        let len = data.len() as u64;
        self.run_write_op(
            key,
            len,
            || "Conditional object writes require a writable object store URL".to_owned(),
            |op, parsed, anonymous_s3| async move {
                if matches!(parsed.scheme, ParsedScheme::Fs { .. })
                    || !op.info().capability().write_with_if_match
                {
                    exn::bail!(IoError::invalid_sql(
                        "Conditional If-Match object writes require an S3-compatible object store"
                    ));
                }
                match op
                    .write_with(&parsed.rel_key, data)
                    .if_match(expected_etag)
                    .await
                {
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
                            opendal::ErrorKind::ConditionNotMatch
                                | opendal::ErrorKind::Conflict
                                | opendal::ErrorKind::NotFound
                        ) =>
                    {
                        Ok(None)
                    }
                    Err(error) => Err(map_opendal_error_with_context(
                        error,
                        "write_if_match",
                        key,
                        anonymous_s3,
                    )),
                }
            },
        )
        .await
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
            .lookup_location_now_async(prefix)
            .await?
            .map(|(_, hash)| hash);
        let directory = format!("{}/", parent.rel_key.trim_end_matches('/'));
        for batch in keys.chunks(512) {
            let mut names = Vec::with_capacity(batch.len());
            for key in batch {
                self.credentials.location_policy().check_write_path(key)?;
                let child = parse_location(key)?;
                if child.scheme != parent.scheme || !child.rel_key.starts_with(&directory) {
                    exn::bail!(IoError::access_denied("Shuffle cleanup key outside job"));
                }
                if self
                    .credentials
                    .lookup_location_now_async(key)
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
        let _grant = self.credentials.lookup_location_now_async(prefix).await?;
        let _slot = self.admit_file(prefix, 0).await?;
        match tokio::fs::remove_dir_all(path).await {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(IoError::transport(format!("Remove shuffle directory: {e}")).into()),
        }
    }

    /// Recursively deletes all objects under `prefix_uri`.
    pub async fn delete_prefix(&self, prefix_uri: &str) -> exn::Result<usize, IoError> {
        let _invalidate = InvalidateCacheLease::Prefix(prefix_uri);
        let entries = match self.list_entries(prefix_uri, true).await {
            Ok(e) => e,
            Err(e) if e.code == ErrorCode::TableNotFound => return Ok(0),
            Err(e) => return Err(e),
        };
        let mut deleted = 0usize;
        for entry in entries {
            if entry.is_dir {
                continue;
            }
            self.delete_object(&entry.uri).await?;
            deleted += 1;
        }
        Ok(deleted)
    }

    /// Lists and aborts any in-progress S3 multipart uploads under `prefix_uri` (for example left
    /// behind after worker `SIGKILL`, cancel races during `InitiateMultipartUpload`, or failed
    /// `AbortMultipartUpload` 503 bursts). Returns the number of multipart uploads aborted.
    pub(crate) async fn abort_s3_multipart_uploads(
        &self,
        prefix_uri: &str,
    ) -> exn::Result<usize, IoError> {
        use reqsign_core::SignRequest;

        let parsed = parse_location(prefix_uri)?;
        let ParsedScheme::S3 { ref bucket } = parsed.scheme else {
            return Ok(0);
        };
        self.check_mutation_path(prefix_uri)?;
        let resolved = self.credentials.lookup_enclosing_async(prefix_uri).await?;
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
            let uploads = parse_s3_multipart_uploads(&xml);
            for (key, upload_id) in &uploads {
                if !key.starts_with(&dir_prefix) {
                    continue;
                }
                let enc_key = uri::percent_encode_uri_path(key.trim_start_matches('/'));
                let enc_uid = uri::percent_encode_uri_path(upload_id);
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
            if !xml.contains("<IsTruncated>true</IsTruncated>") {
                break;
            }
            key_marker = extract_xml_tag(&xml, "NextKeyMarker");
            upload_id_marker = extract_xml_tag(&xml, "NextUploadIdMarker");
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

    async fn read_whole(&self, key: &str, admit_local: bool) -> exn::Result<Bytes, IoError> {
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
                    self.metrics.record_timed_get(bytes.len(), t0);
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

    fn namespace_for(
        &self,
        scheme: ParsedScheme,
        credential: Option<(&ScopedGrant, u64)>,
    ) -> Option<String> {
        let grant = credential.map(|(grant, _)| grant);
        let namespace = match scheme {
            ParsedScheme::S3 { .. } => {
                grant_prop(grant, &["s3.endpoint"]).map(|e| format!("s3:{}", redact_uri(e)))
            }
            ParsedScheme::Gcs { .. } => {
                grant_prop(grant, &["gcs.service.host"]).map(|e| format!("gcs:{}", redact_uri(e)))
            }
            ParsedScheme::Azblob { account, .. } => if grant.is_some() {
                grant_prop(
                    grant,
                    &[
                        "adls.endpoint",
                        "azure.endpoint",
                        "adls.account-name",
                        "azure.account-name",
                    ],
                )
            } else {
                account.as_deref()
            }
            .map(|e| format!("az:{}", redact_uri(e))),
            ParsedScheme::Http { .. } | ParsedScheme::HttpDirect { .. }
                if self.credentials.location_policy().http
                    == crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback =>
            {
                Some("http-confined".to_owned())
            }
            ParsedScheme::Http { .. }
            | ParsedScheme::HttpDirect { .. }
            | ParsedScheme::Fs { .. } => None,
        };
        if let Some((_, fingerprint)) = credential {
            Some(format!(
                "{}:grant:{fingerprint:016x}",
                namespace.as_deref().unwrap_or("")
            ))
        } else {
            namespace
        }
    }
    fn namespace_for_cred(
        &self,
        scheme: ParsedScheme,
        credential: Option<(std::borrow::Cow<'_, ScopedGrant>, u64)>,
    ) -> Option<String> {
        self.namespace_for(scheme, credential.as_ref().map(|(g, fp)| (g.as_ref(), *fp)))
    }
}

impl ObjectStore for OpenDalObjectStore {
    fn schedules_reads(&self) -> bool {
        true
    }
    fn authorize_read(&self, key: &str) -> exn::Result<(), IoError> {
        self.credentials.location_policy().check_read_path(key)?;
        self.credentials.lookup_location_now(key)?;
        Ok(())
    }

    fn authorize_read_async<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<(), IoError>> {
        Box::pin(async move {
            self.credentials.location_policy().check_read_path(key)?;
            self.credentials.lookup_location_now_async(key).await?;
            Ok(())
        })
    }

    fn authorized_cache_namespace(&self, key: &str) -> exn::Result<Option<String>, IoError> {
        self.credentials.location_policy().check_read_path(key)?;
        let parsed = parse_location(key)?;
        let credential = self.credentials.lookup_location_now(key)?;
        Ok(self.namespace_for_cred(parsed.scheme, credential))
    }

    fn authorized_cache_namespace_async<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<String>, IoError>> {
        Box::pin(async move {
            self.credentials.location_policy().check_read_path(key)?;
            let parsed = parse_location(key)?;
            let credential = self.credentials.lookup_location_now_async(key).await?;
            Ok(self.namespace_for_cred(parsed.scheme, credential))
        })
    }

    fn version_lease_ttl(&self, key: &str) -> Option<std::time::Duration> {
        let parsed = parse_location(key).ok()?;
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
                    self.metrics.record_timed_get(bytes.len(), t0);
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

/// Resolves local and remote Parquet inputs using the same listing rules as a scan.
pub fn expand_parquet_locations(
    locations: &[String],
    credentials: &StorageCredentials,
) -> exn::Result<Vec<String>, IoError> {
    let files = crate::expand_locations_with_roots(
        locations,
        credentials,
        Some(crate::parquet_reader::is_parquet_ext),
    )?;
    Ok(files.into_iter().map(|file| file.uri).collect())
}

/// Opens the appropriate [`ObjectStore`] for `location`, composing [`OpenDalObjectStore`] under the
/// process-wide `cache2` [`crate::CachingObjectStore`] when active.
pub fn open_store_for_location(
    location: &str,
    credentials: StorageCredentials,
) -> exn::Result<Arc<dyn ObjectStore>, IoError> {
    Ok(wrap_with_process_cache(store_backend(
        location,
        credentials,
    )?))
}

fn store_backend(
    location: &str,
    credentials: StorageCredentials,
) -> exn::Result<Arc<dyn ObjectStore>, IoError> {
    if is_remote_uri(location) {
        Ok(Arc::new(OpenDalObjectStore::from_uri(
            location,
            credentials,
        )?))
    } else {
        Ok(Arc::new(LocalFileStore::with_policy(
            credentials.location_policy().local.clone(),
        )))
    }
}

/// Standalone readers retain direct local reads and share the process cache for remote objects.
pub(crate) fn open_reader_store(
    location: &str,
    credentials: StorageCredentials,
) -> exn::Result<Arc<dyn ObjectStore>, IoError> {
    if !is_remote_uri(location) {
        credentials
            .location_policy()
            .local
            .check_path(&crate::local_path_from_location(location)?)?;
        return store_backend(location, credentials);
    }
    open_store_for_location(location, credentials)
}

/// Best-effort remote object cleanup guard that deletes uncommitted uploaded objects on error.
pub(crate) struct RemoteCommitArtifacts {
    store: Arc<OpenDalObjectStore>,
    pub(crate) keys: Vec<String>,
}

impl RemoteCommitArtifacts {
    pub(crate) fn new(store: Arc<OpenDalObjectStore>) -> Self {
        Self {
            store,
            keys: Vec::new(),
        }
    }

    pub(crate) fn push(&mut self, key: String) {
        self.keys.push(key);
    }

    pub(crate) fn disarm(&mut self) {
        self.keys.clear();
    }
}

impl Drop for RemoteCommitArtifacts {
    fn drop(&mut self) {
        for key in self.keys.iter().rev() {
            let store = Arc::clone(&self.store);
            let key = key.clone();
            let _ =
                crate::object_store::run_cleanup_io(async move { store.delete_object(&key).await });
        }
    }
}

fn unescape_xml_text(raw: &str) -> String {
    raw.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(unescape_xml_text(&xml[start..end]))
}

fn parse_s3_multipart_uploads(xml: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<Upload>") {
        let after_open = &rest[start + "<Upload>".len()..];
        let Some(end) = after_open.find("</Upload>") else {
            break;
        };
        let block = &after_open[..end];
        if let (Some(key), Some(upload_id)) = (
            extract_xml_tag(block, "Key"),
            extract_xml_tag(block, "UploadId"),
        ) {
            out.push((key, upload_id));
        }
        rest = &after_open[end + "</Upload>".len()..];
    }
    out
}
