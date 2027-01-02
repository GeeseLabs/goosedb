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

//! OpenDAL operator construction, credential/target resolution, error redaction, and store
//! factories for [`OpenDalObjectStore`].

use std::sync::Arc;
use std::time::Duration;

use opendal::Configurator;
use opendal::Execute;
use opendal::Executor;
use opendal::HttpTransporter;
use opendal::Metadata;
use opendal::OperationContext;
use opendal::Operator;
use opendal::layers::RetryLayer;
use opendal::layers::TailCutLayer;
use opendal::layers::TimeoutLayer;
use opendal_http_transport_reqwest::ReqwestTransport;
use reqwest::Client;
use reqwest::header::HeaderMap;

use crate::IoError;
use crate::credentials::ScopedGrant;
use crate::credentials::StorageCredentials;
use crate::object_store::IoRequestContext;
use crate::object_store::ObjectStore;
use crate::object_store::local::LocalFileStore;
use crate::opendal_store::DEFAULT_IO_TIMEOUT;
use crate::opendal_store::DEFAULT_OP_TIMEOUT;
use crate::opendal_store::MAX_CACHED_OPERATORS;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::diagnostics::StorageErrorContext;
use crate::opendal_store::transport;
use crate::opendal_store::uri::ParsedLocation;
use crate::opendal_store::uri::ParsedScheme;
use crate::opendal_store::uri::is_remote_uri;
use crate::opendal_store::uri::map_opendal_error;
use crate::opendal_store::uri::parse_location_for_host;
use crate::opendal_store::uri::redact_uri;
use crate::opendal_store::uri::redact_uri_in_text;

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

pub fn is_oss_endpoint(endpoint: &str) -> bool {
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

pub(crate) fn grant_prop<'a>(grant: Option<&'a ScopedGrant>, keys: &[&str]) -> Option<&'a str> {
    let cfg = &grant?.config;
    keys.iter()
        .find_map(|key| cfg.get(*key).map(String::as_str).filter(|s| !s.is_empty()))
}

pub(crate) fn parse_content_length(headers: &HeaderMap) -> Option<u64> {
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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct OperatorCacheKey {
    pub(crate) scheme: ParsedScheme,
    pub(crate) cred_fingerprint: u64,
}

pub(crate) enum InvalidateCacheLease<'a> {
    Object(&'a crate::IoGlobalContext, &'a str),
    Prefix(&'a crate::IoGlobalContext, &'a str),
}

impl Drop for InvalidateCacheLease<'_> {
    fn drop(&mut self) {
        match self {
            Self::Object(io, key) => crate::caching::invalidate_process_cache_version_in(io, key),
            Self::Prefix(io, key) => {
                crate::caching::invalidate_process_cache_version_prefix_in(io, key);
            }
        }
    }
}

pub(crate) fn read_limit_scope(
    host: &goose_ir::GlobalContext,
    uri: &str,
) -> exn::Result<String, IoError> {
    let scope = parse_location_for_host(host, uri)?.base_uri;
    if scope.is_empty() {
        exn::bail!(IoError::invalid_sql(
            "A per-store read limit requires a remote storage location"
        ));
    }
    Ok(scope)
}

pub(crate) enum ResolvedTarget {
    OpenDal(
        Operator,
        ParsedLocation,
        Option<Arc<std::sync::atomic::AtomicBool>>,
        StorageErrorContext,
    ),
    HttpDirect(String),
}

pub(crate) fn normalize_etag(etag: &str) -> Option<&str> {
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

pub(crate) fn version_hash_from_meta(meta: &Metadata) -> Option<u64> {
    let mtime = meta.last_modified().map(|ts| ts.to_string());
    finish_version_hash(
        meta.content_length(),
        meta.etag(),
        meta.version(),
        mtime.as_deref(),
    )
}

pub(crate) fn version_hash_from_http_headers(content_len: u64, headers: &HeaderMap) -> Option<u64> {
    // OpenDAL normalizes Last-Modified on HEAD. Hash suffix and size-probe
    // responses in the same representation, using the full object length.
    let etag = opendal::raw::parse_etag(headers).ok().flatten();
    let mtime = opendal::raw::parse_last_modified(headers)
        .ok()
        .flatten()
        .map(|ts| ts.to_string());
    finish_version_hash(content_len, etag, None, mtime.as_deref())
}

/// Bind the executor to the operation, keeping the cached operator request-independent.
struct GooseOpendalExecutor(Arc<IoRequestContext>);

impl Execute for GooseOpendalExecutor {
    fn execute(&self, f: opendal::raw::BoxedStaticFuture<()>) {
        drop(self.0.clone().spawn_io(f));
    }
}

impl OpenDalObjectStore {
    fn retry_layer() -> RetryLayer {
        RetryLayer::new()
            .with_jitter()
            .with_min_delay(Duration::from_millis(100))
            .with_max_delay(Duration::from_secs(5))
            .with_max_times(3)
    }

    fn wrap_operators(&self, op: Operator, client: &Client, local: bool) -> (Operator, Operator) {
        self.wrap_operators_with_tail_cut(op, client, local, build_default_tail_cut_layer())
    }

    fn wrap_operators_with_tail_cut(
        &self,
        op: Operator,
        client: &Client,
        local: bool,
        tail_cut: TailCutLayer,
    ) -> (Operator, Operator) {
        let executor = GooseOpendalExecutor(Arc::new(IoRequestContext::for_host(
            Arc::clone(&self.host),
            Arc::clone(&self.io),
        )));
        let context = OperationContext::default()
            .with_http_transport(HttpTransporter::new(ReqwestTransport::new(client.clone())))
            .with_executor(Executor::with(executor));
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
            self.io.http_client(endpoint_policy, false)
        };
        Ok(self.wrap_operators(op, &client, matches!(scheme, ParsedScheme::Fs { .. })))
    }

    pub(crate) fn resolve_target(&self, key: &str) -> exn::Result<ResolvedTarget, IoError> {
        self.credentials
            .location_policy()
            .check_concrete_read_path(key)?;
        let parsed = parse_location_for_host(&self.host, key)?;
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
        let resolved_cred = self
            .credentials
            .lookup_enclosing_for_host(&self.host, key)?;
        self.resolve_target_with_cred(
            key,
            parsed,
            resolved_cred.as_deref(),
            false,
            Arc::new(IoRequestContext::capture()),
        )
    }

    pub(crate) async fn resolve_target_async(
        &self,
        key: &str,
        for_write: bool,
    ) -> exn::Result<ResolvedTarget, IoError> {
        self.credentials
            .location_policy()
            .check_concrete_read_path(key)?;
        let parsed = parse_location_for_host(&self.host, key)?;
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
        let resolved_cred = self
            .credentials
            .lookup_enclosing_async_for_host(&self.host, key)
            .await?;
        self.resolve_target_with_cred(
            key,
            parsed,
            resolved_cred.as_deref(),
            for_write,
            IoRequestContext::for_poll().await,
        )
    }

    fn resolve_target_with_cred(
        &self,
        key: &str,
        parsed: ParsedLocation,
        resolved_cred: Option<&(ScopedGrant, Option<i64>)>,
        for_write: bool,
        request: Arc<IoRequestContext>,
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
        let err_ctx = match &parsed.scheme {
            ParsedScheme::S3 { .. } => {
                let endpoint = grant_prop(grant, &["s3.endpoint"]);
                let s3_virtual_host_style = grant_prop(grant, &["s3.path-style-access"])
                    .map_or_else(
                        || endpoint.is_some_and(is_oss_endpoint),
                        |v| v.eq_ignore_ascii_case("false"),
                    );
                StorageErrorContext {
                    anonymous: self.credentials.aws_workload().is_none()
                        && grant_prop(grant, &["s3.access-key-id"]).is_none(),
                    custom_s3_endpoint: endpoint.is_some(),
                    s3_virtual_host_style,
                }
            }
            ParsedScheme::Gcs { .. } => StorageErrorContext {
                anonymous: grant_prop(grant, &["gcs.oauth2.token"]).is_none()
                    && grant_prop(grant, &["gcs.credential"]).is_none(),
                custom_s3_endpoint: false,
                s3_virtual_host_style: false,
            },
            _ => StorageErrorContext::default(),
        };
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
            return Ok(self.scoped_target(op, parsed, expiry, err_ctx, request));
        }
        let pair = self.build_operators(&parsed.scheme, grant, key)?;
        let mut guard = self.operators.lock();
        if guard.len() >= MAX_CACHED_OPERATORS && !guard.contains_key(&cache_key) {
            guard.clear();
        }
        let (read_op, write_op) = guard.entry(cache_key).or_insert(pair).clone();
        drop(guard);
        let op = if for_write { write_op } else { read_op };
        Ok(self.scoped_target(op, parsed, expiry, err_ctx, request))
    }

    fn scoped_target(
        &self,
        op: Operator,
        parsed: ParsedLocation,
        expiry: Option<i64>,
        err_ctx: StorageErrorContext,
        request: Arc<IoRequestContext>,
    ) -> ResolvedTarget {
        if matches!(parsed.scheme, ParsedScheme::Fs { .. }) {
            return ResolvedTarget::OpenDal(op, parsed, None, StorageErrorContext::default());
        }
        let probe_allowed = matches!(parsed.scheme, ParsedScheme::Http { .. })
            .then(|| Arc::new(std::sync::atomic::AtomicBool::new(false)));
        let workload = self
            .credentials
            .aws_workload()
            .filter(|_| matches!(parsed.scheme, ParsedScheme::S3 { .. }));
        let op = self.scheduled_operator(
            request,
            op,
            &parsed.base_uri,
            probe_allowed.clone(),
            expiry,
            workload,
        );
        ResolvedTarget::OpenDal(op, parsed, probe_allowed, err_ctx)
    }

    pub(crate) fn scheduled_operator(
        &self,
        request: Arc<IoRequestContext>,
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
            &request,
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
        let context = op
            .context()
            .with_http_transport(transport)
            .with_executor(Executor::with(GooseOpendalExecutor(request)));
        op.with_context(context)
    }

    pub(crate) async fn open_dal_target_async(
        &self,
        key: &str,
        for_write: bool,
        http_direct_err: impl FnOnce() -> String,
    ) -> exn::Result<(Operator, ParsedLocation, StorageErrorContext), IoError> {
        match self.resolve_target_async(key, for_write).await? {
            ResolvedTarget::OpenDal(op, parsed, _, err_ctx) => Ok((op, parsed, err_ctx)),
            ResolvedTarget::HttpDirect(_) => exn::bail!(IoError::invalid_sql(http_direct_err())),
        }
    }

    pub(crate) fn http_scan_client(&self) -> Client {
        let policy = self.credentials.location_policy().http;
        match policy {
            crate::HttpUrlPolicy::BlockMetadataAndLinkLocal => self.client.clone(),
            crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback => {
                self.io.http_client(policy, true)
            }
        }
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

    pub(crate) fn namespace_for_cred(
        &self,
        scheme: ParsedScheme,
        credential: Option<(std::borrow::Cow<'_, ScopedGrant>, u64)>,
    ) -> Option<String> {
        self.namespace_for(scheme, credential.as_ref().map(|(g, fp)| (g.as_ref(), *fp)))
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
    open_store_for_location_for_host(crate::opendal_store::default_host(), location, credentials)
}

pub fn open_store_for_location_for_host(
    host: Arc<goose_ir::GlobalContext>,
    location: &str,
    credentials: StorageCredentials,
) -> exn::Result<Arc<dyn ObjectStore>, IoError> {
    let io = crate::IoGlobalContext::of(&host);
    open_store_for_location_with_host_and_io(host, &io, location, credentials)
}

fn open_store_for_location_with_host_and_io(
    host: Arc<goose_ir::GlobalContext>,
    io: &Arc<crate::IoGlobalContext>,
    location: &str,
    credentials: StorageCredentials,
) -> exn::Result<Arc<dyn ObjectStore>, IoError> {
    let replay = credentials.location_policy().replay_off_owner;
    Ok(crate::caching::wrap_stage_cache_in(
        io,
        store_backend_with_host_and_io(host, Arc::clone(io), location, credentials)?,
        replay,
    ))
}

fn store_backend_with_host_and_io(
    host: Arc<goose_ir::GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
    location: &str,
    credentials: StorageCredentials,
) -> exn::Result<Arc<dyn ObjectStore>, IoError> {
    if is_remote_uri(location) {
        Ok(Arc::new(OpenDalObjectStore::from_uri_with_host_and_io(
            host,
            io,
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
pub fn open_reader_store(
    location: &str,
    credentials: StorageCredentials,
) -> exn::Result<Arc<dyn ObjectStore>, IoError> {
    open_reader_store_for_host(crate::opendal_store::default_host(), location, credentials)
}

pub(crate) fn open_reader_store_for_host(
    host: Arc<goose_ir::GlobalContext>,
    location: &str,
    credentials: StorageCredentials,
) -> exn::Result<Arc<dyn ObjectStore>, IoError> {
    let io = crate::IoGlobalContext::of(&host);
    open_reader_store_with_host_and_io(host, &io, location, credentials)
}

pub(crate) fn open_reader_store_in(
    io: &Arc<crate::IoGlobalContext>,
    location: &str,
    credentials: StorageCredentials,
) -> exn::Result<Arc<dyn ObjectStore>, IoError> {
    if !is_remote_uri(location) {
        credentials
            .location_policy()
            .local
            .check_path(&crate::local_path_from_location(location)?)?;
        return Ok(Arc::new(LocalFileStore::with_policy(
            credentials.location_policy().local.clone(),
        )));
    }
    open_store_for_location_with_host_and_io(
        crate::opendal_store::default_host(),
        io,
        location,
        credentials,
    )
}

fn open_reader_store_with_host_and_io(
    host: Arc<goose_ir::GlobalContext>,
    io: &Arc<crate::IoGlobalContext>,
    location: &str,
    credentials: StorageCredentials,
) -> exn::Result<Arc<dyn ObjectStore>, IoError> {
    if !is_remote_uri(location) {
        credentials
            .location_policy()
            .local
            .check_path(&crate::local_path_from_location(location)?)?;
        return store_backend_with_host_and_io(host, Arc::clone(io), location, credentials);
    }
    open_store_for_location_with_host_and_io(host, io, location, credentials)
}

/// Best-effort remote object cleanup guard that deletes uncommitted uploaded objects on error.
pub struct RemoteCommitArtifacts {
    store: Arc<OpenDalObjectStore>,
    pub keys: Vec<String>,
}

impl RemoteCommitArtifacts {
    pub fn new(store: Arc<OpenDalObjectStore>) -> Self {
        Self {
            store,
            keys: Vec::new(),
        }
    }

    pub fn push(&mut self, key: String) {
        self.keys.push(key);
    }

    pub fn disarm(&mut self) {
        self.keys.clear();
    }
}

impl Drop for RemoteCommitArtifacts {
    fn drop(&mut self) {
        for key in self.keys.iter().rev() {
            let store = Arc::clone(&self.store);
            let host = Arc::clone(&self.store.host);
            let key = key.clone();
            let _ = crate::object_store::run_cleanup_io_on(&host, async move {
                store.delete_object(&key).await
            });
        }
    }
}
