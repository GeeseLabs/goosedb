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
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use asyncband::mutex::Mutex as AsyncMutex;
use fastant::Instant;
use goose_iceberg_catalog::CreateViewRequest;
use goose_iceberg_catalog::ReplaceViewRequest;
use goose_iceberg_spec::Schema;
use goose_iceberg_spec::ViewMetadata;
use goose_iceberg_spec::ViewVersion;
use goose_ir::ErrorCode;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;

use crate::IoError;
use crate::RestErrorDetail;
use crate::aws_credentials::sigv4::Rejection;
pub use crate::aws_credentials::sigv4::SigV4Auth;
use crate::aws_credentials::sigv4::rejection;
use crate::http_client::catalog_request;
use crate::http_client::validate_http_url;
use crate::iceberg::writer::publish::is_definite_publish_rejection;

const OAUTH_EXPIRY_SKEW: Duration = Duration::from_secs(30);

#[derive(Clone, Serialize, Deserialize)]
pub struct RestCatalogConfig {
    #[serde(default)]
    pub defaults: HashMap<String, String>,
    #[serde(default)]
    pub overrides: HashMap<String, String>,
}

impl std::fmt::Debug for RestCatalogConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RestCatalogConfig([redacted])")
    }
}

#[derive(Deserialize)]
struct ListPage<T> {
    #[serde(flatten)]
    items: T,
    #[serde(rename = "next-page-token")]
    next_page_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListNamespacesResponse {
    #[serde(default)]
    pub namespaces: Vec<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableIdentifier {
    pub namespace: Vec<String>,
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListTablesResponse {
    #[serde(default)]
    pub identifiers: Vec<TableIdentifier>,
}

#[derive(Clone, Deserialize)]
pub struct LoadTableResponse {
    #[serde(rename = "storage-credentials", default)]
    pub storage_credentials: Vec<crate::credentials::ScopedGrant>,
    #[serde(rename = "metadata-location")]
    pub metadata_location: Option<String>,
    pub metadata: Option<Value>,
    #[serde(default)]
    pub config: crate::credentials::CredentialProperties,
}

impl std::fmt::Debug for LoadTableResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LoadTableResponse([redacted])")
    }
}

/// Body of a table creation. With `stage_create` the catalog assigns an identity, a location
/// and storage credentials without creating the table; a commit that asserts creation
/// publishes it.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "kebab-case")]
pub struct CreateTableRequest {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    pub schema: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub partition_spec: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub write_order: Option<Value>,
    pub stage_create: bool,
    pub properties: BTreeMap<String, String>,
}

/// Preconditions and metadata changes of one table commit, in the catalog's JSON form.
#[derive(Clone, Debug, Default, Serialize)]
pub struct CommitTableRequest {
    pub requirements: Vec<Value>,
    pub updates: Vec<Value>,
}

/// The table state a commit published.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct CommitTableResponse {
    pub metadata_location: String,
    pub metadata: Value,
}

/// A view returned by the REST view endpoints. The metadata location identifies the
/// version a replacement is based on.
#[derive(Clone, Debug, Deserialize)]
pub struct LoadViewResponse {
    #[serde(rename = "metadata-location")]
    pub metadata_location: String,
    pub metadata: ViewMetadata,
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct CreateViewPayload<'a> {
    name: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    location: Option<&'a str>,
    schema: &'a Schema,
    view_version: &'a ViewVersion,
    properties: &'a BTreeMap<String, String>,
}

/// OAuth2 `client_credentials` configuration for Iceberg REST token acquisition & refresh.
#[derive(Clone)]
pub struct OAuthClientCredentials {
    pub client_id: String,
    pub client_secret: String,
    pub scope: Option<String>,
    pub token_endpoint: Option<String>,
    pub audience: Option<String>,
}

impl std::fmt::Debug for OAuthClientCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OAuthClientCredentials([redacted])")
    }
}

#[derive(Deserialize)]
struct OAuthTokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<u64>,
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

/// Cached OAuth2 bearer token state shared across clones of [`IcebergRestClient`].
#[derive(Default)]
struct OAuthTokenState {
    bearer_token: Option<String>,
    expires_at: Option<Instant>,
}

impl OAuthTokenState {
    fn needs_refresh(&self, now: Instant) -> bool {
        match (&self.bearer_token, self.expires_at) {
            (None, _) => true,
            (Some(_), Some(exp)) => now >= exp,
            (Some(_), None) => false,
        }
    }
}

/// Async Apache Iceberg REST Catalog HTTP client (`GET /v1/config`, namespaces, tables) with
/// static bearer tokens, auto-refreshing OAuth2 `client_credentials` sessions or AWS request
/// signatures.
#[derive(Clone)]
pub struct IcebergRestClient {
    base_url: String,
    http_policy: crate::HttpUrlPolicy,
    auth: Arc<RestCatalogAuth>,
    delegated_expiry: Option<i64>,
    prefix: Option<String>,
    warehouse: Option<String>,
    discovered_prefix: Arc<AsyncMutex<Option<String>>>,
    oauth_token: Arc<AsyncMutex<OAuthTokenState>>,
}

impl std::fmt::Debug for IcebergRestClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("IcebergRestClient([redacted])")
    }
}

impl IcebergRestClient {
    pub fn new(base_url: impl Into<String>) -> Self {
        let mut base = base_url.into();
        while base.ends_with('/') {
            base.pop();
        }
        Self {
            base_url: base,
            http_policy: Default::default(),
            auth: Arc::new(RestCatalogAuth::None),
            delegated_expiry: None,
            prefix: None,
            warehouse: None,
            discovered_prefix: Arc::new(AsyncMutex::new(None)),
            oauth_token: Arc::new(AsyncMutex::new(OAuthTokenState::default())),
        }
    }

    pub fn with_auth(mut self, auth: RestCatalogAuth) -> Self {
        self.auth = Arc::new(auth);
        self.oauth_token = Arc::new(AsyncMutex::new(OAuthTokenState::default()));
        self.discovered_prefix = Arc::new(AsyncMutex::new(None));
        self
    }

    /// Authenticates as a verified caller whose identity `expires` at this Unix time.
    pub(crate) fn with_delegated_auth(self, auth: RestCatalogAuth, expires: u64) -> Self {
        let mut client = self.with_auth(auth);
        client.delegated_expiry =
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
        self.http_policy = policy;
        self.discovered_prefix = Arc::new(AsyncMutex::new(None));
        self
    }

    pub fn with_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefix = Some(prefix.into());
        self
    }

    /// Selects the warehouse passed to the catalog configuration endpoint.
    pub fn with_warehouse(mut self, warehouse: impl Into<String>) -> Self {
        self.warehouse = Some(warehouse.into());
        self.discovered_prefix = Arc::new(AsyncMutex::new(None));
        self
    }

    /// Validates the URL without requesting catalog data.
    pub fn validate_endpoint(&self) -> exn::Result<(), IoError> {
        if self.base_url.contains(['?', '#']) {
            exn::bail!(IoError::invalid_sql(
                "Iceberg REST catalog URI must not contain a query or fragment"
            ));
        }
        validate_http_url(&self.base_url)?;
        self.http_policy.validate_http_url(&self.base_url)?;
        Ok(())
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Whether this client signs requests for Amazon S3 Tables. That catalog assigns every
    /// table location itself, does not stage creations, and drops a table only with its data.
    pub fn is_s3_tables(&self) -> bool {
        matches!(self.auth.as_ref(), RestCatalogAuth::SigV4(auth) if auth.service == "s3tables")
    }

    pub(crate) async fn resolve_bearer_token(
        &self,
        failed_token: Option<&str>,
    ) -> exn::Result<(Option<String>, bool), IoError> {
        let creds = match self.auth.as_ref() {
            RestCatalogAuth::Bearer(token) => return Ok((Some(token.clone()), false)),
            RestCatalogAuth::BearerFile(path) => return Ok((Some(read_bearer_file(path)?), false)),
            RestCatalogAuth::OAuth2(creds) => creds,
            RestCatalogAuth::None | RestCatalogAuth::SigV4(_) => return Ok((None, false)),
        };
        const MAX_OAUTH_TTL_SECS: u64 = 365 * 24 * 3600;
        let mut session = self.oauth_token.lock().await;
        let now = Instant::now();
        // Only force-refresh on 401 if no concurrent caller already rotated the token while we
        // waited on the session mutex (prevents N-way 401 refresh stampedes).
        let force_refresh =
            failed_token.is_some() && session.bearer_token.as_deref() == failed_token;
        if force_refresh || session.needs_refresh(now) {
            let endpoint = creds
                .token_endpoint
                .clone()
                .unwrap_or_else(|| format!("{}/v1/oauth/tokens", self.base_url));
            let mut form = format!(
                "grant_type=client_credentials&client_id={}&client_secret={}",
                percent_encode_form(&creds.client_id),
                percent_encode_form(&creds.client_secret)
            );
            if let Some(ref audience) = creds.audience {
                form.push_str("&audience=");
                form.push_str(&percent_encode_form(audience));
            }
            if let Some(ref scope) = creds.scope {
                form.push_str("&scope=");
                form.push_str(&percent_encode_form(scope));
            }
            let resp = catalog_request(
                "POST",
                &endpoint,
                Some(form.as_bytes()),
                &[
                    ("Accept", "application/json"),
                    ("Content-Type", "application/x-www-form-urlencoded"),
                ],
                None,
                self.http_policy,
                true,
            )
            .await?;
            if resp.status < 200 || resp.status >= 300 {
                let code = match resp.status {
                    400 | 401 | 403 => ErrorCode::AuthRequired,
                    _ => ErrorCode::Transport,
                };
                exn::bail!(IoError::new(
                    code,
                    format!(
                        "Iceberg REST OAuth2 token request returned HTTP {}",
                        resp.status
                    )
                ));
            }
            let parsed: OAuthTokenResponse = serde_json::from_slice(&resp.body).map_err(|_| {
                exn::Exn::new(IoError::auth_required(
                    "Invalid Iceberg REST OAuth2 token response",
                ))
            })?;
            let expires_at = parsed.expires_in.map(|secs| {
                let ttl = Duration::from_secs(secs.min(MAX_OAUTH_TTL_SECS));
                let effective = ttl.saturating_sub(OAUTH_EXPIRY_SKEW);
                Instant::now() + effective
            });
            session.bearer_token = Some(parsed.access_token.clone());
            session.expires_at = expires_at;
            return Ok((Some(parsed.access_token), true));
        }
        Ok((session.bearer_token.clone(), true))
    }

    async fn get_json<T: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        delegate: bool,
    ) -> exn::Result<T, IoError> {
        let body = self.send("GET", path, None, delegate).await?;
        parse_response(&body)
    }

    /// Sends one catalog request and returns the body of a successful response. Only reads
    /// are retried by the transport: a mutation may take effect before its response is lost.
    async fn send(
        &self,
        method: &str,
        path: &str,
        body: Option<&[u8]>,
        delegate: bool,
    ) -> exn::Result<Vec<u8>, IoError> {
        self.validate_endpoint()?;
        let url = format!("{}{path}", self.base_url);
        let (mut token, has_oauth) = self.resolve_bearer_token(None).await?;
        let mut signer = match self.auth.as_ref() {
            RestCatalogAuth::SigV4(auth) => Some((auth, auth.lease().await?)),
            _ => None,
        };
        for attempt in 0..2 {
            let mut headers = vec![("Accept", "application/json")];
            if body.is_some() {
                headers.push(("Content-Type", "application/json"));
            }
            if delegate {
                headers.push(("X-Iceberg-Access-Delegation", "vended-credentials"));
            }
            let auth_val = token.as_ref().map(|t| format!("Bearer {t}"));
            if let Some(ref auth) = auth_val {
                headers.push(("Authorization", auth.as_str()));
            }
            let signature = match &signer {
                Some((auth, lease)) => {
                    auth.sign(method, &url, &headers, body.unwrap_or_default(), lease)
                        .await?
                }
                None => Vec::new(),
            };
            headers.extend(
                signature
                    .iter()
                    .map(|(name, value)| (*name, value.as_str())),
            );
            let resp = catalog_request(
                method,
                &url,
                body,
                &headers,
                None,
                self.http_policy,
                method == "GET",
            )
            .await?;
            if resp.status == 401 && has_oauth && attempt == 0 {
                let (fresh, _) = self.resolve_bearer_token(token.as_deref()).await?;
                token = fresh;
                continue;
            }
            let rejected = signer.is_some().then(|| rejection(&resp)).flatten();
            if let Some((auth, lease)) = &mut signer
                && let Some((_, rejection)) = rejected
                && attempt == 0
                && let Some(renewed) = auth.renew(lease, rejection).await?
            {
                *lease = renewed;
                continue;
            }
            if !(200..300).contains(&resp.status) {
                let code = match resp.status {
                    _ if rejected.is_some_and(|(_, r)| r != Rejection::Final) => {
                        ErrorCode::AuthRequired
                    }
                    // 405, 406 and 501 refuse an operation the catalog does not offer.
                    400 | 405 | 406 | 422 | 501 => ErrorCode::InvalidSql,
                    401 => ErrorCode::AuthRequired,
                    403 => ErrorCode::AccessDenied,
                    404 => ErrorCode::TableNotFound,
                    409 => ErrorCode::CasConflict,
                    410 | 419 => ErrorCode::Expired,
                    _ => ErrorCode::Transport,
                };
                let mut message = format!("Iceberg REST returned HTTP {}", resp.status);
                if let Some((reason, _)) = rejected {
                    message.push_str(&format!(" ({reason})"));
                }
                if let Some(detail) = (token.is_none() && signer.is_none())
                    .then(|| iceberg_error_detail(&resp.body))
                    .flatten()
                {
                    message.push_str(": ");
                    message.push_str(&detail);
                }
                let detail = RestErrorDetail {
                    status: resp.status,
                    error_type: iceberg_error_type(&resp.body),
                };
                return Err(exn::Exn::new(detail).raise(IoError::new(code, message)));
            }
            return Ok(resp.body);
        }
        Err(exn::Exn::new(IoError::auth_required(
            "Iceberg REST authentication failed after token refresh",
        )))
    }

    async fn fetch_config(&self) -> exn::Result<RestCatalogConfig, IoError> {
        let path = self.warehouse.as_ref().map_or_else(
            || "/v1/config".to_owned(),
            |warehouse| {
                format!(
                    "/v1/config?warehouse={}",
                    encode_uri_segment(warehouse.as_bytes())
                )
            },
        );
        self.get_json(&path, false).await
    }

    pub async fn get_config(&self) -> exn::Result<RestCatalogConfig, IoError> {
        let config = self.fetch_config().await?;
        if self.prefix.is_none() {
            *self.discovered_prefix.lock().await = Some(advertised_prefix(&config));
        }
        Ok(config)
    }

    async fn namespaces_path(&self) -> exn::Result<String, IoError> {
        let prefix = if let Some(prefix) = &self.prefix {
            prefix.clone()
        } else {
            let mut cached = self.discovered_prefix.lock().await;
            if let Some(prefix) = cached.as_ref() {
                prefix.clone()
            } else {
                let prefix = match self.fetch_config().await {
                    Ok(config) => advertised_prefix(&config),
                    Err(err) if err.code == goose_ir::ErrorCode::TableNotFound => String::new(),
                    Err(err) => return Err(err),
                };
                *cached = Some(prefix.clone());
                prefix
            }
        };
        if prefix.is_empty() {
            Ok("/v1/namespaces".into())
        } else {
            let prefix = match self.auth.as_ref() {
                // S3 Tables advertises a percent-encoded ARN, and Glue a path of two segments.
                // Both route on the prefix as it is.
                RestCatalogAuth::SigV4(_) => encode_uri(prefix.as_bytes(), b"-_.~/:%"),
                _ => encode_uri_segment(prefix.as_bytes()),
            };
            Ok(format!("/v1/{prefix}/namespaces"))
        }
    }

    async fn list_pages<T: for<'de> Deserialize<'de>, I>(
        &self,
        path: &str,
        items: impl Fn(T) -> Vec<I>,
    ) -> exn::Result<Vec<I>, IoError> {
        let mut result = Vec::new();
        let mut seen = HashSet::new();
        let mut request = path.to_owned();
        loop {
            let page: ListPage<T> = self.get_json(&request, false).await?;
            result.extend(items(page.items));
            let Some(token) = page.next_page_token.filter(|s| !s.is_empty()) else {
                return Ok(result);
            };
            // A page may be empty. Only the token controls continuation.
            let separator = if path.contains('?') { '&' } else { '?' };
            request = format!(
                "{path}{separator}pageToken={}",
                encode_uri_segment(token.as_bytes())
            );
            if !seen.insert(token) {
                exn::bail!(IoError::data_corruption(
                    "Iceberg REST repeated a page token"
                ));
            }
        }
    }

    pub async fn list_namespaces(&self) -> exn::Result<Vec<Vec<String>>, IoError> {
        self.list_pages(
            &self.namespaces_path().await?,
            |page: ListNamespacesResponse| page.namespaces,
        )
        .await
    }

    /// Lists the namespaces directly below `parent`.
    pub async fn list_child_namespaces(
        &self,
        parent: &str,
    ) -> exn::Result<Vec<Vec<String>>, IoError> {
        let path = self.namespaces_path().await?;
        let parent = encode_uri_segment(parent.as_bytes());
        self.list_pages(
            &format!("{path}?parent={parent}"),
            |page: ListNamespacesResponse| page.namespaces,
        )
        .await
    }

    pub async fn list_tables(&self, namespace: &str) -> exn::Result<Vec<TableIdentifier>, IoError> {
        let path = self.namespaces_path().await?;
        let enc_ns = encode_uri_segment(namespace.as_bytes());
        self.list_pages(
            &format!("{path}/{enc_ns}/tables"),
            |page: ListTablesResponse| page.identifiers,
        )
        .await
    }

    pub async fn load_table(
        &self,
        namespace: &str,
        table: &str,
    ) -> exn::Result<LoadTableResponse, IoError> {
        self.get_json(&self.table_path(namespace, table).await?, true)
            .await
    }

    async fn table_path(&self, namespace: &str, table: &str) -> exn::Result<String, IoError> {
        let path = self.namespaces_path().await?;
        let enc_ns = encode_uri_segment(namespace.as_bytes());
        let enc_tbl = encode_uri_segment(table.as_bytes());
        Ok(format!("{path}/{enc_ns}/tables/{enc_tbl}"))
    }

    /// Creates a namespace from its levels. An existing namespace is a conflict.
    pub async fn create_namespace(
        &self,
        levels: &[String],
        properties: &BTreeMap<String, String>,
    ) -> exn::Result<(), IoError> {
        let path = self.namespaces_path().await?;
        let body = encode_payload(&json!({"namespace": levels, "properties": properties}))?;
        self.send("POST", &path, Some(&body), false).await?;
        Ok(())
    }

    /// Drops an empty namespace.
    pub async fn drop_namespace(&self, namespace: &str) -> exn::Result<(), IoError> {
        let path = self.namespaces_path().await?;
        let enc_ns = encode_uri_segment(namespace.as_bytes());
        self.send("DELETE", &format!("{path}/{enc_ns}"), None, false)
            .await?;
        Ok(())
    }

    /// Creates or stages a table and requests storage credentials for its location. When the
    /// response to a creation is lost, the error is [`ErrorCode::CommitUnknown`].
    pub async fn create_table(
        &self,
        namespace: &str,
        request: &CreateTableRequest,
    ) -> exn::Result<LoadTableResponse, IoError> {
        let path = self.namespaces_path().await?;
        let enc_ns = encode_uri_segment(namespace.as_bytes());
        let body = encode_payload(request)?;
        let path = format!("{path}/{enc_ns}/tables");
        if request.stage_create {
            return parse_response(&self.send("POST", &path, Some(&body), true).await?);
        }
        self.publish(&path, &body, true).await
    }

    /// Sends one table commit. A failed requirement is an [`ErrorCode::CasConflict`]: the
    /// catalog applied nothing, and the caller may rebase on the current table. Client,
    /// authorization and missing-table errors are final. Any failure that leaves the outcome
    /// open is an [`ErrorCode::CommitUnknown`].
    pub async fn commit_table(
        &self,
        namespace: &str,
        table: &str,
        request: &CommitTableRequest,
    ) -> exn::Result<CommitTableResponse, IoError> {
        let path = self.table_path(namespace, table).await?;
        let levels: Vec<&str> = namespace.split('\u{1f}').collect();
        let body = encode_payload(&json!({
            "identifier": {"namespace": levels, "name": table},
            "requirements": request.requirements,
            "updates": request.updates,
        }))?;
        self.publish(&path, &body, false).await
    }

    /// Posts a change that takes effect at most once and classifies its failures.
    async fn publish<T: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        body: &[u8],
        delegate: bool,
    ) -> exn::Result<T, IoError> {
        // Obtain the credential first: a failure to do so sends no change.
        self.resolve_bearer_token(None).await?;
        if let RestCatalogAuth::SigV4(auth) = self.auth.as_ref() {
            auth.lease().await?;
        }
        let response = self
            .send("POST", path, Some(body), delegate)
            .await
            .and_then(|body| parse_response(&body));
        response.map_err(|error| {
            if is_definite_publish_rejection(error.code) {
                return error;
            }
            let detail = error.message.clone();
            error.raise(IoError::commit_unknown(format!(
                "Iceberg REST commit outcome unknown: {detail}"
            )))
        })
    }

    /// Drops a table. `purge` asks the catalog to delete its files as well.
    pub async fn drop_table(
        &self,
        namespace: &str,
        table: &str,
        purge: bool,
    ) -> exn::Result<(), IoError> {
        let path = self.table_path(namespace, table).await?;
        self.send(
            "DELETE",
            &format!("{path}?purgeRequested={purge}"),
            None,
            false,
        )
        .await?;
        Ok(())
    }

    pub async fn rename_table(
        &self,
        source: &TableIdentifier,
        destination: &TableIdentifier,
    ) -> exn::Result<(), IoError> {
        let namespaces = self.namespaces_path().await?;
        let root = namespaces.trim_end_matches("/namespaces");
        let body = encode_payload(&json!({"source": source, "destination": destination}))?;
        self.send("POST", &format!("{root}/tables/rename"), Some(&body), false)
            .await?;
        Ok(())
    }

    pub async fn list_views(&self, namespace: &str) -> exn::Result<Vec<TableIdentifier>, IoError> {
        let path = self.namespaces_path().await?;
        let enc_ns = encode_uri_segment(namespace.as_bytes());
        self.list_pages(
            &format!("{path}/{enc_ns}/views"),
            |page: ListTablesResponse| page.identifiers,
        )
        .await
    }

    pub async fn load_view(
        &self,
        namespace: &str,
        view: &str,
    ) -> exn::Result<LoadViewResponse, IoError> {
        let path = self.view_path(namespace, view).await?;
        let body = self.send("GET", &path, None, false).await?;
        parse_view_response(&body)
    }

    /// Creates a view. The definition is validated locally before it is sent; the catalog
    /// assigns the view UUID and, unless the request names one, its location.
    pub async fn create_view(
        &self,
        namespace: &str,
        view: &str,
        request: CreateViewRequest,
    ) -> exn::Result<LoadViewResponse, IoError> {
        let path = self.namespaces_path().await?;
        let enc_ns = encode_uri_segment(namespace.as_bytes());
        let draft = ViewMetadata::create(
            crate::iceberg::writer::prepare::new_table_uuid(),
            request
                .location
                .clone()
                .unwrap_or_else(|| self.base_url.clone()),
            request.schema.clone(),
            request.representations,
            request.default_catalog,
            request.default_namespace,
            request.properties.clone(),
            request.timestamp_ms,
        )
        .map_err(invalid_view)?;
        let payload = CreateViewPayload {
            name: view,
            location: request.location.as_deref(),
            schema: &request.schema,
            view_version: draft.current_version().map_err(invalid_view)?,
            properties: &request.properties,
        };
        let body = encode_payload(&payload)?;
        let response = self
            .send(
                "POST",
                &format!("{path}/{enc_ns}/views"),
                Some(&body),
                false,
            )
            .await?;
        parse_view_response(&response)
    }

    /// Appends a new version to a view with an `assert-view-uuid` requirement. An
    /// `expected_etag` is compared with the current metadata location.
    pub async fn replace_view(
        &self,
        namespace: &str,
        view: &str,
        request: ReplaceViewRequest,
    ) -> exn::Result<LoadViewResponse, IoError> {
        let current = self.load_view(namespace, view).await?;
        if let Some(expected) = request.expected_etag.as_deref()
            && expected != current.metadata_location
        {
            exn::bail!(IoError::cas_conflict(format!(
                "Iceberg REST view '{namespace}.{view}' changed since it was loaded"
            )));
        }
        let prior = &current.metadata;
        let next = prior
            .replace(
                request.schema,
                request.representations,
                request.default_catalog,
                request.default_namespace,
                request.properties,
                request.timestamp_ms,
            )
            .map_err(invalid_view)?;
        next.validate_transition(prior).map_err(invalid_view)?;

        // `-1` refers to the schema or version added earlier in the same request.
        const LAST_ADDED: i32 = -1;
        let prior_schemas: BTreeSet<i32> = prior.schemas.iter().map(|s| s.schema_id).collect();
        let mut updates = Vec::new();
        let mut added_schema = None;
        for schema in next
            .schemas
            .iter()
            .filter(|s| !prior_schemas.contains(&s.schema_id))
        {
            added_schema = Some(schema.schema_id);
            updates.push(json!({"action": "add-schema", "schema": schema}));
        }
        let mut version = next.current_version().map_err(invalid_view)?.clone();
        if added_schema == Some(version.schema_id) {
            version.schema_id = LAST_ADDED;
        }
        updates.push(json!({"action": "add-view-version", "view-version": version}));
        updates.push(json!({
            "action": "set-current-view-version",
            "view-version-id": LAST_ADDED,
        }));
        let changed: BTreeMap<&String, &String> = next
            .properties
            .iter()
            .filter(|(key, value)| prior.properties.get(*key) != Some(*value))
            .collect();
        if !changed.is_empty() {
            updates.push(json!({"action": "set-properties", "updates": changed}));
        }
        let removed: Vec<&String> = prior
            .properties
            .keys()
            .filter(|key| !next.properties.contains_key(*key))
            .collect();
        if !removed.is_empty() {
            updates.push(json!({"action": "remove-properties", "removals": removed}));
        }
        let levels: Vec<&str> = namespace.split('\u{1f}').collect();
        let payload = json!({
            "identifier": {"namespace": levels, "name": view},
            "requirements": [{"type": "assert-view-uuid", "uuid": prior.view_uuid}],
            "updates": updates,
        });
        let body = encode_payload(&payload)?;
        let path = self.view_path(namespace, view).await?;
        let response = self.send("POST", &path, Some(&body), false).await?;
        parse_view_response(&response)
    }

    pub async fn drop_view(&self, namespace: &str, view: &str) -> exn::Result<(), IoError> {
        let path = self.view_path(namespace, view).await?;
        self.send("DELETE", &path, None, false).await?;
        Ok(())
    }

    async fn view_path(&self, namespace: &str, view: &str) -> exn::Result<String, IoError> {
        let path = self.namespaces_path().await?;
        let enc_ns = encode_uri_segment(namespace.as_bytes());
        let enc_view = encode_uri_segment(view.as_bytes());
        Ok(format!("{path}/{enc_ns}/views/{enc_view}"))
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
        let grants = match self.delegated_expiry {
            // The session falls back to the AWS role of the caller.
            Some(_) if grants.is_empty() && matches!(*self.auth, RestCatalogAuth::SigV4(_)) => {
                grants
            }
            Some(expiry) => grants.for_delegated_table(&prefix, expiry)?,
            None => grants,
        };
        Ok((location, grants.with_endpoint_policy(self.http_policy)))
    }
}

pub(crate) fn derive_table_prefix(location: &str) -> Option<String> {
    if crate::is_remote_uri(location) {
        let trimmed = location.trim_end_matches('/');
        if let Some((parent, _file)) = trimmed.rsplit_once('/') {
            if let Some((table_root, last)) = parent.rsplit_once('/')
                && last == "metadata"
            {
                return Some(table_root.to_owned());
            }
            return Some(parent.to_owned());
        }
        return Some(trimmed.to_owned());
    }
    let path = PathBuf::from(location);
    if path.is_dir() {
        return Some(path.to_string_lossy().into_owned());
    }
    path.parent()
        .and_then(|p| {
            if p.ends_with("metadata") {
                p.parent()
            } else {
                None
            }
        })
        .map(|p| p.to_string_lossy().into_owned())
}

/// The exception name in an error response. Anything that is not a plain name is dropped.
fn iceberg_error_type(body: &[u8]) -> Option<String> {
    let json = serde_json::from_slice::<serde_json::Value>(body).ok()?;
    let name = json.get("error")?.get("type")?.as_str()?;
    (!name.is_empty() && name.len() <= 128 && name.bytes().all(|b| b.is_ascii_alphanumeric()))
        .then(|| name.to_owned())
}

fn iceberg_error_detail(body: &[u8]) -> Option<String> {
    let json = serde_json::from_slice::<serde_json::Value>(body).ok()?;
    let detail = json.get("error")?.get("message")?.as_str()?;
    let safe = crate::redact_uri_in_text(detail);
    let lower = safe.to_ascii_lowercase();
    if ["token", "secret", "password", "authorization", "credential"]
        .iter()
        .any(|field| lower.contains(field))
    {
        return None;
    }
    Some(safe.chars().filter(|c| !c.is_control()).take(256).collect())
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

fn parse_response<T: for<'de> Deserialize<'de>>(body: &[u8]) -> exn::Result<T, IoError> {
    serde_json::from_slice(body)
        .map_err(|_| IoError::data_corruption("Invalid Iceberg REST response").into())
}

fn parse_view_response(body: &[u8]) -> exn::Result<LoadViewResponse, IoError> {
    let response: LoadViewResponse = parse_response(body)?;
    response.metadata.validate().map_err(|e| {
        IoError::data_corruption(format!("Invalid Iceberg REST view metadata: {e:#}"))
    })?;
    Ok(response)
}

fn encode_payload<T: Serialize>(payload: &T) -> exn::Result<Vec<u8>, IoError> {
    serde_json::to_vec(payload)
        .map_err(|e| IoError::internal(format!("Cannot encode Iceberg REST request: {e}")).into())
}

fn invalid_view(error: anyhow::Error) -> IoError {
    IoError::invalid_sql(format!("Invalid Iceberg view: {error:#}"))
}

/// The route prefix of a catalog. A default applies unless the catalog overrides it.
fn advertised_prefix(config: &RestCatalogConfig) -> String {
    let prefix = config.overrides.get("prefix");
    let prefix = prefix.or_else(|| config.defaults.get("prefix"));
    prefix.cloned().unwrap_or_default()
}

fn encode_uri_segment(bytes: &[u8]) -> String {
    encode_uri(bytes, b"-_.~")
}

/// Percent-encodes everything but ASCII letters, digits and the `literal` bytes.
fn encode_uri(bytes: &[u8], literal: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut result = String::with_capacity(bytes.len());
    for &byte in bytes {
        if byte.is_ascii_alphanumeric() || literal.contains(&byte) {
            result.push(byte as char);
        } else {
            result.push('%');
            result.push(HEX[(byte >> 4) as usize] as char);
            result.push(HEX[(byte & 15) as usize] as char);
        }
    }
    result
}

fn percent_encode_form(s: &str) -> String {
    encode_uri_segment(s.as_bytes())
}

fn read_bearer_file(path: &std::path::Path) -> exn::Result<String, IoError> {
    let file = std::fs::File::open(path)
        .map_err(|_| IoError::auth_required("Cannot open catalog token file"))?;
    let mut token = String::new();
    file.take((64 << 10) + 1)
        .read_to_string(&mut token)
        .map_err(|_| IoError::auth_required("Cannot read catalog token file"))?;
    if token.len() > 64 << 10 || token.trim().is_empty() {
        exn::bail!(IoError::auth_required("Invalid catalog token file"));
    }
    Ok(token.trim().to_owned())
}
