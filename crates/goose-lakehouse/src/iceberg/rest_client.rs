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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use asyncband::mutex::Mutex as AsyncMutex;
use goose_iceberg_catalog::AsyncLoadedView;
use goose_iceberg_catalog::AsyncRestAuth;
use goose_iceberg_catalog::AsyncRestClient;
use goose_iceberg_catalog::CatalogStoreError;
use goose_iceberg_catalog::CreateViewRequest;
use goose_iceberg_catalog::ReplaceViewRequest;
use goose_iceberg_catalog::async_io::BoxFuture;
use goose_iceberg_catalog::async_io::Clock;
use goose_iceberg_catalog::async_io::HttpIo;
use goose_iceberg_catalog::async_io::HttpRequest;
use goose_iceberg_catalog::async_io::HttpResponse;
use goose_iceberg_catalog::async_io::RequestSigner;
use goose_iceberg_catalog::async_io::SystemClock;
pub use goose_iceberg_catalog::rest_protocol::CommitTableRequest;
pub use goose_iceberg_catalog::rest_protocol::CommitTableResponse;
pub use goose_iceberg_catalog::rest_protocol::CreateTableRequest;
pub use goose_iceberg_catalog::rest_protocol::ListNamespacesResponse;
pub use goose_iceberg_catalog::rest_protocol::ListTablesResponse;
pub use goose_iceberg_catalog::rest_protocol::OAuthClientCredentials;
pub use goose_iceberg_catalog::rest_protocol::RestCatalogConfig;
pub use goose_iceberg_catalog::rest_protocol::RestTableIdentifier as TableIdentifier;
use goose_iceberg_catalog::rest_protocol::SigV4RejectionKind;
use goose_iceberg_catalog::rest_protocol::{self};
use goose_iceberg_spec::ViewMetadata;
use parking_lot::Mutex;

use crate::IoError;
use crate::RestErrorDetail;
use crate::aws_credentials::chain::Lease;
use crate::http_client::catalog_request;
use crate::http_client::validate_http_url;
use crate::iceberg::s3_cas_catalog::io_to_store_err;
use crate::iceberg::s3_cas_catalog::store_kind_to_error_code;
use crate::sigv4::Rejection;
pub use crate::sigv4::SigV4Auth;
use crate::sigv4::rejection;

pub type LoadTableResponse = rest_protocol::LoadTableResponse<
    crate::credentials::ScopedGrant,
    crate::credentials::CredentialProperties,
>;

/// A view returned by the REST view endpoints. The metadata location identifies the
/// version a replacement is based on.
#[derive(Clone, Debug)]
pub struct LoadViewResponse {
    pub metadata_location: String,
    pub metadata: ViewMetadata,
}

impl From<AsyncLoadedView> for LoadViewResponse {
    fn from(loaded: AsyncLoadedView) -> Self {
        Self {
            metadata_location: loaded.metadata_location,
            metadata: loaded.metadata,
        }
    }
}

/// Authentication for a catalog endpoint. Credential material is kept out of diagnostics.
#[derive(Clone, Default)]
pub enum RestCatalogAuth {
    #[default]
    None,
    Bearer(String),
    BearerFile(PathBuf),
    OAuth2(OAuthClientCredentials),
    /// Signs every request with AWS credentials.
    SigV4(SigV4Auth),
}

impl std::fmt::Debug for RestCatalogAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RestCatalogAuth([redacted])")
    }
}

/// Single-flight OAuth2 token response cache used by [`GooseHttpIo`] so concurrent 401 waves
/// coalesce into one token-endpoint refresh without interfering with TTL-based refreshes.
#[derive(Default)]
struct OAuthRefreshCache {
    #[cfg(feature = "test-utils")]
    primed: Option<HttpResponse>,
    rejected_token: Option<String>,
    refreshed_for_rejected: Option<(String, Option<u64>, HttpResponse)>,
}

/// [`HttpIo`] bridge over `goose_io::http_client::catalog_request` enforcing [`HttpUrlPolicy`],
/// recording structured [`RestErrorDetail`] for callers, and coalescing concurrent OAuth2 token
/// refreshes.
struct GooseHttpIo {
    http_policy: crate::HttpUrlPolicy,
    last_error_detail: Mutex<Option<RestErrorDetail>>,
    oauth_lock: AsyncMutex<()>,
    oauth_cache: Mutex<OAuthRefreshCache>,
}

impl GooseHttpIo {
    fn new(http_policy: crate::HttpUrlPolicy) -> Self {
        Self {
            http_policy,
            last_error_detail: Mutex::new(None),
            oauth_lock: AsyncMutex::new(()),
            oauth_cache: Mutex::new(OAuthRefreshCache::default()),
        }
    }

    fn is_oauth_token_request(req: &HttpRequest<'_>) -> bool {
        req.method == "POST"
            && req
                .body
                .is_some_and(|b| b.windows(29).any(|w| w == b"grant_type=client_credentials"))
    }

    fn bearer_token_header<'a>(headers: &'a [(&'a str, &'a str)]) -> Option<&'a str> {
        headers.iter().find_map(|(k, v)| {
            k.eq_ignore_ascii_case("authorization")
                .then(|| v.strip_prefix("Bearer "))
                .flatten()
        })
    }

    fn take_last_error_detail(&self) -> Option<RestErrorDetail> {
        self.last_error_detail.lock().take()
    }

    fn map_error(&self, err: CatalogStoreError) -> exn::Exn<IoError> {
        let code = store_kind_to_error_code(err.kind());
        let message = crate::redact_uri_in_text(err.message());
        let io = IoError::new(code, message);
        if let Some(detail) = self.take_last_error_detail()
            && err.message().contains("Iceberg REST returned HTTP ")
        {
            return exn::Exn::new(detail).raise(io);
        }
        exn::Exn::new(io)
    }

    async fn send_raw(
        &self,
        method: &str,
        url: &str,
        headers: &[(&str, &str)],
        body: Option<&[u8]>,
        idempotent: bool,
    ) -> Result<HttpResponse, CatalogStoreError> {
        let resp = catalog_request(
            method,
            url,
            body,
            headers,
            None,
            self.http_policy,
            idempotent,
        )
        .await
        .map_err(io_to_store_err)?;
        if !(200..300).contains(&resp.status) {
            let detail = RestErrorDetail {
                status: resp.status,
                error_type: rest_protocol::extract_iceberg_error_type(&resp.body),
            };
            *self.last_error_detail.lock() = Some(detail);
            if resp.status == 401
                && let Some(tok) = Self::bearer_token_header(headers)
            {
                self.oauth_cache.lock().rejected_token = Some(tok.to_owned());
            }
        }
        Ok(HttpResponse {
            status: resp.status,
            headers: resp.headers.into_iter().collect(),
            body: resp.body,
        })
    }
}

impl HttpIo for GooseHttpIo {
    fn send<'a>(
        &'a self,
        request: HttpRequest<'a>,
    ) -> BoxFuture<'a, Result<HttpResponse, CatalogStoreError>> {
        Box::pin(async move {
            if Self::is_oauth_token_request(&request) {
                let _guard = self.oauth_lock.lock().await;
                let rejected_at_entry = {
                    #[cfg(feature = "test-utils")]
                    {
                        if let Some(primed) = self.oauth_cache.lock().primed.take() {
                            return Ok(primed);
                        }
                    }
                    let now_ms = SystemClock.now_ms();
                    let cache = self.oauth_cache.lock();
                    if let (Some(rejected), Some((for_tok, exp_ms, resp))) =
                        (&cache.rejected_token, &cache.refreshed_for_rejected)
                        && rejected == for_tok
                        && exp_ms.is_none_or(|exp| now_ms < exp)
                    {
                        return Ok(resp.clone());
                    }
                    cache.rejected_token.clone()
                };
                let resp = self
                    .send_raw(
                        request.method,
                        request.url,
                        request.headers,
                        request.body,
                        request.idempotent,
                    )
                    .await?;
                if let (Some(rejected), Ok(parsed)) = (
                    rejected_at_entry,
                    rest_protocol::parse_oauth_token_response(
                        resp.status,
                        &resp.body,
                        rest_protocol::DEFAULT_OAUTH_EXPIRY_SKEW,
                    ),
                ) {
                    let exp_ms = parsed.effective_ttl.map(|ttl| {
                        let ttl_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
                        SystemClock.now_ms().saturating_add(ttl_ms)
                    });
                    self.oauth_cache.lock().refreshed_for_rejected =
                        Some((rejected, exp_ms, resp.clone()));
                }
                return Ok(resp);
            }
            self.send_raw(
                request.method,
                request.url,
                request.headers,
                request.body,
                request.idempotent,
            )
            .await
        })
    }
}

/// [`RequestSigner`] adapter over [`SigV4Auth`] preserving credential leasing and single-retry
/// renewal on expired tokens or clock skew.
struct SigV4RequestSigner {
    auth: SigV4Auth,
    lease: AsyncMutex<Option<Lease>>,
}

impl SigV4RequestSigner {
    fn new(auth: SigV4Auth) -> Self {
        Self {
            auth,
            lease: AsyncMutex::new(None),
        }
    }

    async fn current_lease(&self) -> Result<Lease, CatalogStoreError> {
        let mut guard = self.lease.lock().await;
        if let Some(lease) = guard.as_ref() {
            return Ok(lease.clone());
        }
        let lease = self.auth.lease().await.map_err(io_to_store_err)?;
        *guard = Some(lease.clone());
        Ok(lease)
    }
}

impl RequestSigner for SigV4RequestSigner {
    fn service(&self) -> &str {
        &self.auth.service
    }

    fn prepare<'a>(&'a self) -> BoxFuture<'a, Result<(), CatalogStoreError>> {
        Box::pin(async move {
            let _ = self.current_lease().await?;
            Ok(())
        })
    }

    fn sign<'a>(
        &'a self,
        method: &'a str,
        url: &'a str,
        headers: &'a [(&'a str, &'a str)],
        body: &'a [u8],
    ) -> BoxFuture<'a, Result<Vec<(String, String)>, CatalogStoreError>> {
        Box::pin(async move {
            let lease = self.current_lease().await?;
            let signed = self
                .auth
                .sign(method, url, headers, body, &lease)
                .await
                .map_err(io_to_store_err)?;
            Ok(signed.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
        })
    }

    fn classify_rejection(&self, response: &HttpResponse) -> Option<(String, SigV4RejectionKind)> {
        let headers: HashMap<String, String> = response.headers.iter().cloned().collect();
        let raw = crate::http_client::HttpResponse {
            status: response.status,
            headers,
            body: response.body.clone(),
        };
        let (reason, kind) = rejection(&raw)?;
        let mapped = match kind {
            Rejection::Credential => SigV4RejectionKind::ExpiredCredentials,
            Rejection::Clock => SigV4RejectionKind::ClockSkew,
            Rejection::Final => SigV4RejectionKind::Final,
        };
        Some((reason.to_owned(), mapped))
    }

    fn renew<'a>(
        &'a self,
        kind: SigV4RejectionKind,
    ) -> BoxFuture<'a, Result<bool, CatalogStoreError>> {
        Box::pin(async move {
            let mapped = match kind {
                SigV4RejectionKind::ExpiredCredentials => Rejection::Credential,
                SigV4RejectionKind::ClockSkew => Rejection::Clock,
                SigV4RejectionKind::Final => Rejection::Final,
            };
            let mut guard = self.lease.lock().await;
            let current = match guard.as_ref() {
                Some(lease) => lease.clone(),
                None => self.auth.lease().await.map_err(io_to_store_err)?,
            };
            match self
                .auth
                .renew(&current, mapped)
                .await
                .map_err(io_to_store_err)?
            {
                Some(renewed) => {
                    *guard = Some(renewed);
                    Ok(true)
                }
                None => Ok(false),
            }
        })
    }
}

#[derive(Clone)]
struct RestClientState {
    base_url: String,
    http_policy: crate::HttpUrlPolicy,
    auth: Arc<RestCatalogAuth>,
    delegated_expiry: Option<i64>,
    prefix: Option<String>,
    warehouse: Option<String>,
    http: Arc<GooseHttpIo>,
    inner: AsyncRestClient,
}

/// Async Apache Iceberg REST Catalog HTTP client (`GET /v1/config`, namespaces, tables, views)
/// backed by [`goose_iceberg_catalog::AsyncRestClient`].
#[derive(Clone)]
pub struct IcebergRestClient {
    state: Arc<RestClientState>,
}

impl std::fmt::Debug for IcebergRestClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("IcebergRestClient([redacted])")
    }
}

impl RestClientState {
    fn build_inner(
        base_url: &str,
        http: Arc<GooseHttpIo>,
        auth: &RestCatalogAuth,
        prefix: Option<&str>,
        warehouse: Option<&str>,
    ) -> AsyncRestClient {
        let async_auth = match auth {
            RestCatalogAuth::None => AsyncRestAuth::None,
            RestCatalogAuth::Bearer(tok) => AsyncRestAuth::Bearer(tok.clone()),
            RestCatalogAuth::BearerFile(path) => AsyncRestAuth::BearerFile(path.clone()),
            RestCatalogAuth::OAuth2(creds) => AsyncRestAuth::OAuth2(creds.clone()),
            RestCatalogAuth::SigV4(sigv4) => {
                AsyncRestAuth::SigV4(Arc::new(SigV4RequestSigner::new(sigv4.clone())))
            }
        };
        let mut client = AsyncRestClient::new(base_url, http)
            .with_clock(Arc::new(SystemClock))
            .with_auth(async_auth);
        if let Some(p) = prefix {
            client = client.with_prefix(p);
        }
        if let Some(w) = warehouse {
            client = client.with_warehouse(w);
        }
        client
    }

    fn rebuild(&mut self) {
        self.http = Arc::new(GooseHttpIo::new(self.http_policy));
        self.inner = Self::build_inner(
            &self.base_url,
            Arc::clone(&self.http),
            &self.auth,
            self.prefix.as_deref(),
            self.warehouse.as_deref(),
        );
    }
}

impl IcebergRestClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        let mut base = base_url.into();
        while base.ends_with('/') {
            base.pop();
        }
        let http_policy = crate::HttpUrlPolicy::default();
        let auth = Arc::new(RestCatalogAuth::None);
        let http = Arc::new(GooseHttpIo::new(http_policy));
        let inner = RestClientState::build_inner(&base, Arc::clone(&http), &auth, None, None);
        Self {
            state: Arc::new(RestClientState {
                base_url: base,
                http_policy,
                auth,
                delegated_expiry: None,
                prefix: None,
                warehouse: None,
                http,
                inner,
            }),
        }
    }

    pub fn with_auth(mut self, auth: RestCatalogAuth) -> Self {
        let st = Arc::make_mut(&mut self.state);
        st.auth = Arc::new(auth);
        st.rebuild();
        self
    }

    /// Authenticates as a verified caller whose identity `expires` at this Unix time.
    pub(crate) fn with_delegated_auth(self, auth: RestCatalogAuth, expires: u64) -> Self {
        let mut client = self.with_auth(auth);
        Arc::make_mut(&mut client.state).delegated_expiry =
            Some(i64::try_from(expires.saturating_mul(1000)).unwrap_or(i64::MAX));
        client
    }

    pub fn with_bearer_token(self, token: impl Into<String>) -> Self {
        self.with_auth(RestCatalogAuth::Bearer(token.into()))
    }

    pub fn with_oauth_client_credentials(
        self,
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
        scope: Option<String>,
    ) -> Self {
        self.with_auth(RestCatalogAuth::OAuth2(OAuthClientCredentials {
            client_id: client_id.into(),
            client_secret: client_secret.into(),
            scope,
            token_endpoint: None,
            audience: None,
        }))
    }

    pub fn with_http_policy(mut self, policy: crate::HttpUrlPolicy) -> Self {
        let st = Arc::make_mut(&mut self.state);
        st.http_policy = policy;
        st.rebuild();
        self
    }

    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        let st = Arc::make_mut(&mut self.state);
        st.prefix = Some(prefix.into());
        st.rebuild();
        self
    }

    /// Selects the warehouse passed to the catalog configuration endpoint.
    pub fn with_warehouse(mut self, warehouse: impl Into<String>) -> Self {
        let st = Arc::make_mut(&mut self.state);
        st.warehouse = Some(warehouse.into());
        st.rebuild();
        self
    }

    /// Validates the URL without requesting catalog data.
    pub fn validate_endpoint(&self) -> exn::Result<(), IoError> {
        self.state
            .inner
            .validate_endpoint()
            .map_err(|e| self.state.http.map_error(e))?;
        validate_http_url(&self.state.base_url)?;
        self.state
            .http_policy
            .validate_http_url(&self.state.base_url)?;
        Ok(())
    }

    pub fn base_url(&self) -> &str {
        self.state.inner.base_url()
    }

    /// Whether this client signs requests for Amazon S3 Tables. That catalog assigns every
    /// table location itself, does not stage creations, and drops a table only with its data.
    pub fn is_s3_tables(&self) -> bool {
        self.state.inner.is_s3_tables()
    }

    #[cfg(feature = "test-utils")]
    pub(crate) async fn resolve_bearer_token(
        &self,
        failed_token: Option<&str>,
    ) -> exn::Result<(Option<String>, bool), IoError> {
        match self.state.auth.as_ref() {
            RestCatalogAuth::Bearer(token) => Ok((Some(token.clone()), false)),
            RestCatalogAuth::BearerFile(path) => {
                let tok = rest_protocol::read_bearer_token_file(path)
                    .map_err(|err| IoError::auth_required(err.message().to_owned()))?;
                Ok((Some(tok), false))
            }
            RestCatalogAuth::OAuth2(creds) => {
                if let Some(failed) = failed_token {
                    self.state.http.oauth_cache.lock().rejected_token = Some(failed.to_owned());
                }
                let (endpoint, req) = creds.build_token_request(&self.state.base_url);
                let owned = req.headers(None);
                let headers: Vec<(&str, &str)> =
                    owned.iter().map(|(k, v)| (*k, v.as_str())).collect();
                let resp = self
                    .state
                    .http
                    .send(HttpRequest {
                        method: req.method,
                        url: &endpoint,
                        headers: &headers,
                        body: req.body.as_deref(),
                        idempotent: req.idempotent_read,
                    })
                    .await
                    .map_err(|e| self.state.http.map_error(e))?;
                let parsed = rest_protocol::parse_oauth_token_response(
                    resp.status,
                    &resp.body,
                    rest_protocol::DEFAULT_OAUTH_EXPIRY_SKEW,
                )
                .map_err(|err| {
                    let code = store_kind_to_error_code(err.kind());
                    let msg = format!(
                        "{} {}",
                        err.message(),
                        rest_protocol::oauth_token_remediation_hint(resp.status)
                    );
                    exn::Exn::new(IoError::new(code, msg))
                })?;
                if (200..300).contains(&resp.status) {
                    self.state.http.oauth_cache.lock().primed = Some(resp);
                }
                Ok((Some(parsed.access_token), true))
            }
            RestCatalogAuth::None | RestCatalogAuth::SigV4(_) => Ok((None, false)),
        }
    }

    pub async fn get_config(&self) -> exn::Result<RestCatalogConfig, IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .get_config()
            .await
            .map_err(|e| self.state.http.map_error(e))
    }

    pub async fn list_namespaces(&self) -> exn::Result<Vec<Vec<String>>, IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .list_namespaces()
            .await
            .map_err(|e| self.state.http.map_error(e))
    }

    /// Lists the namespaces directly below `parent`.
    pub async fn list_child_namespaces(
        &self,
        parent: &str,
    ) -> exn::Result<Vec<Vec<String>>, IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .list_child_namespaces(parent)
            .await
            .map_err(|e| self.state.http.map_error(e))
    }

    pub async fn list_tables(&self, namespace: &str) -> exn::Result<Vec<TableIdentifier>, IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .list_tables(namespace)
            .await
            .map_err(|e| self.state.http.map_error(e))
    }

    pub async fn load_table(
        &self,
        namespace: &str,
        table: &str,
    ) -> exn::Result<LoadTableResponse, IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .load_table(namespace, table)
            .await
            .map_err(|e| self.state.http.map_error(e))
    }

    /// Creates a namespace from its levels. An existing namespace is a conflict.
    pub async fn create_namespace(
        &self,
        levels: &[String],
        properties: &BTreeMap<String, String>,
    ) -> exn::Result<(), IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .create_namespace(levels, properties)
            .await
            .map_err(|e| self.state.http.map_error(e))
    }

    /// Drops an empty namespace.
    pub async fn drop_namespace(&self, namespace: &str) -> exn::Result<(), IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .drop_namespace(namespace)
            .await
            .map_err(|e| self.state.http.map_error(e))
    }

    /// Creates or stages a table and requests storage credentials for its location. When the
    /// response to a creation is lost, the error is [`goose_ir::ErrorCode::CommitUnknown`].
    pub async fn create_table(
        &self,
        namespace: &str,
        request: &CreateTableRequest,
    ) -> exn::Result<LoadTableResponse, IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .create_table(namespace, request)
            .await
            .map_err(|e| self.state.http.map_error(e))
    }

    /// Sends one table commit. A failed requirement is an [`goose_ir::ErrorCode::CasConflict`]: the
    /// catalog applied nothing, and the caller may rebase on the current table. Client,
    /// authorization and missing-table errors are final. Any failure that leaves the outcome
    /// open is an [`goose_ir::ErrorCode::CommitUnknown`].
    pub async fn commit_table(
        &self,
        namespace: &str,
        table: &str,
        request: &CommitTableRequest,
    ) -> exn::Result<CommitTableResponse, IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .commit_table(namespace, table, request)
            .await
            .map_err(|e| self.state.http.map_error(e))
    }

    /// Drops a table. `purge` asks the catalog to delete its files as well.
    pub async fn drop_table(
        &self,
        namespace: &str,
        table: &str,
        purge: bool,
    ) -> exn::Result<(), IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .drop_table(namespace, table, purge)
            .await
            .map_err(|e| self.state.http.map_error(e))
    }

    pub async fn rename_table(
        &self,
        source: &TableIdentifier,
        destination: &TableIdentifier,
    ) -> exn::Result<(), IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .rename_table(source, destination)
            .await
            .map_err(|e| self.state.http.map_error(e))
    }

    pub async fn list_views(&self, namespace: &str) -> exn::Result<Vec<TableIdentifier>, IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .list_views(namespace)
            .await
            .map_err(|e| self.state.http.map_error(e))
    }

    pub async fn load_view(
        &self,
        namespace: &str,
        view: &str,
    ) -> exn::Result<LoadViewResponse, IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .load_view(namespace, view)
            .await
            .map(LoadViewResponse::from)
            .map_err(|e| self.state.http.map_error(e))
    }

    /// Creates a view. The definition is validated locally before it is sent; the catalog
    /// assigns the view UUID and, unless the request names one, its location.
    pub async fn create_view(
        &self,
        namespace: &str,
        view: &str,
        request: CreateViewRequest,
    ) -> exn::Result<LoadViewResponse, IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .create_view(namespace, view, request)
            .await
            .map(LoadViewResponse::from)
            .map_err(|e| self.state.http.map_error(e))
    }

    /// Appends a new version to a view with an `assert-view-uuid` requirement. An
    /// `expected_etag` is compared with the current metadata location.
    pub async fn replace_view(
        &self,
        namespace: &str,
        view: &str,
        request: ReplaceViewRequest,
    ) -> exn::Result<LoadViewResponse, IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .replace_view(namespace, view, request)
            .await
            .map(LoadViewResponse::from)
            .map_err(|e| self.state.http.map_error(e))
    }

    pub async fn drop_view(&self, namespace: &str, view: &str) -> exn::Result<(), IoError> {
        self.validate_endpoint()?;
        self.state
            .inner
            .drop_view(namespace, view)
            .await
            .map_err(|e| self.state.http.map_error(e))
    }

    pub async fn load_registration(
        &self,
        namespace: &str,
        table: &str,
    ) -> exn::Result<(String, crate::credentials::StorageCredentials), IoError> {
        let loaded = self.load_table(namespace, table).await?;
        self.registration(loaded, namespace, table)
    }

    /// Reads the metadata location and storage grants of a loaded table. A staged table has
    /// no metadata file yet and reports its table location instead.
    pub(crate) fn registration(
        &self,
        loaded: LoadTableResponse,
        namespace: &str,
        table: &str,
    ) -> exn::Result<(String, crate::credentials::StorageCredentials), IoError> {
        let meta_loc = loaded
            .metadata_location
            .or_else(|| {
                loaded
                    .metadata
                    .as_ref()
                    .and_then(|m| m.get("location"))
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
            })
            .ok_or_else(|| {
                IoError::data_corruption(format!(
                    "Iceberg REST table '{namespace}.{table}' response missing metadata-location"
                ))
            })?;

        let location = normalize_metadata_location(&meta_loc)?;
        let prefix = loaded
            .metadata
            .as_ref()
            .and_then(|m| m.get("location"))
            .and_then(|v| v.as_str())
            .map(str::to_owned)
            .or_else(|| derive_table_prefix(&location))
            .unwrap_or_else(|| location.clone());
        let grants = crate::credentials::StorageCredentials::from_catalog(
            loaded.storage_credentials,
            prefix.clone(),
            loaded.config,
        )?;
        let grants = match self.state.delegated_expiry {
            // The session falls back to the AWS role of the caller.
            Some(_)
                if grants.is_empty() && matches!(*self.state.auth, RestCatalogAuth::SigV4(_)) =>
            {
                grants
            }
            Some(expiry) => grants.for_delegated_table(&prefix, expiry)?,
            None => grants,
        };
        Ok((
            location,
            grants.with_endpoint_policy(self.state.http_policy),
        ))
    }
}

pub(crate) fn derive_table_prefix(location: &str) -> Option<String> {
    if !crate::is_remote_uri(location) {
        let path = Path::new(location);
        if path.is_dir() {
            return Some(path.to_string_lossy().into_owned());
        }
    }
    rest_protocol::derive_table_prefix(location)
}

pub(crate) fn normalize_metadata_location(location: &str) -> exn::Result<String, IoError> {
    if location.is_empty() || location.contains(['?', '#', '\0']) {
        exn::bail!(IoError::invalid_sql(
            "Invalid characters in Iceberg metadata location"
        ));
    }
    if crate::is_remote_uri(location) {
        if crate::credentials::canonicalize_location_for_prefix(location).is_none() {
            exn::bail!(IoError::invalid_sql(
                "Iceberg metadata URI contains an invalid path segment"
            ));
        }
        return Ok(location.to_owned());
    }
    let path = crate::local_path_from_location(location)?;
    if !path.is_absolute() || path.to_string_lossy().contains('\0') {
        exn::bail!(IoError::invalid_sql(
            "Iceberg REST requires a remote object-storage URI or absolute local metadata path",
        ));
    }
    if path
        .components()
        .any(|part| part == std::path::Component::ParentDir)
    {
        exn::bail!(IoError::invalid_sql(
            "Iceberg metadata path must not contain parent traversal segments"
        ));
    }
    Ok(path.to_string_lossy().into_owned())
}
