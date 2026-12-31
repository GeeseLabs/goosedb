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
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use asyncband::mutex::Mutex as AsyncMutex;
use fastant::Instant;
use goose_iceberg_catalog::CatalogStoreError;
use goose_iceberg_catalog::CreateViewRequest;
use goose_iceberg_catalog::ReplaceViewRequest;
pub use goose_iceberg_catalog::rest_protocol::CommitTableResponse;
pub use goose_iceberg_catalog::rest_protocol::CreateTableRequest;
pub use goose_iceberg_catalog::rest_protocol::ListNamespacesResponse;
pub use goose_iceberg_catalog::rest_protocol::ListTablesResponse;
pub use goose_iceberg_catalog::rest_protocol::OAuthClientCredentials;
pub use goose_iceberg_catalog::rest_protocol::RestCatalogConfig;
use goose_iceberg_catalog::rest_protocol::RestHttpRequest;
pub use goose_iceberg_catalog::rest_protocol::RestTableIdentifier as TableIdentifier;
use goose_iceberg_catalog::rest_protocol::{self};
use goose_iceberg_spec::ViewMetadata;
use goose_ir::ErrorCode;
pub use rest_protocol::CommitTableRequest;
use serde::Deserialize;
use serde::Serialize;

use crate::IoError;
use crate::RestErrorDetail;
use crate::aws_credentials::sigv4::Rejection;
pub use crate::aws_credentials::sigv4::SigV4Auth;
use crate::aws_credentials::sigv4::rejection;
use crate::http_client::catalog_request;
use crate::http_client::validate_http_url;
use crate::iceberg::writer::publish::is_definite_publish_rejection;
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
        let mut session = self.oauth_token.lock().await;
        let now = Instant::now();
        // Only force-refresh on 401 if no concurrent caller already rotated the token while we
        // waited on the session mutex (prevents N-way 401 refresh stampedes).
        let force_refresh =
            failed_token.is_some() && session.bearer_token.as_deref() == failed_token;
        if force_refresh || session.needs_refresh(now) {
            let (endpoint, req) = creds.build_token_request(&self.base_url);
            let owned = req.headers(None);
            let headers: Vec<_> = owned
                .iter()
                .map(|(key, value)| (*key, value.as_str()))
                .collect();
            let resp = catalog_request(
                req.method,
                &endpoint,
                req.body.as_deref(),
                &headers,
                None,
                self.http_policy,
                req.idempotent_read,
            )
            .await?;
            let parsed = rest_protocol::parse_oauth_token_response(
                resp.status,
                &resp.body,
                rest_protocol::DEFAULT_OAUTH_EXPIRY_SKEW,
            )
            .map_err(|err| {
                let code = crate::iceberg::s3_cas_catalog::store_kind_to_error_code(err.kind());
                let msg = format!(
                    "{} {}",
                    err.message(),
                    oauth_token_remediation_hint(resp.status)
                );
                exn::Exn::new(IoError::new(code, msg))
            })?;
            let expires_at = parsed
                .effective_ttl
                .and_then(|ttl| Instant::now().checked_add(ttl));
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
        let body = self.send(RestHttpRequest::get(path, delegate)).await?;
        parse_response(&body)
    }

    /// Sends one catalog request and returns the body of a successful response. Only reads
    /// are retried by the transport: a mutation may take effect before its response is lost.
    async fn send(&self, request: RestHttpRequest) -> exn::Result<Vec<u8>, IoError> {
        let method = request.method;
        let path = &request.path;
        let body = request.body.as_deref();
        self.validate_endpoint()?;
        let url = rest_protocol::RestRoutes::full_url(&self.base_url, path);
        let (mut token, has_oauth) = self.resolve_bearer_token(None).await?;
        let mut signer = match self.auth.as_ref() {
            RestCatalogAuth::SigV4(auth) => Some((auth, auth.lease().await?)),
            _ => None,
        };
        for attempt in 0..2 {
            let owned = request.headers(token.as_deref());
            let mut headers: Vec<_> = owned
                .iter()
                .map(|(key, value)| (*key, value.as_str()))
                .collect();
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
                request.idempotent_read,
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
                    // Unsupported catalog operations are definite rejections.
                    405 | 501 => ErrorCode::InvalidSql,
                    status => crate::iceberg::s3_cas_catalog::store_kind_to_error_code(
                        rest_protocol::classify_rest_http_status(status),
                    ),
                };
                let mut message = format!("Iceberg REST returned HTTP {}", resp.status);
                if let Some((reason, _)) = rejected {
                    message.push_str(&format!(" ({reason})"));
                }
                if let Some(detail) = (token.is_none() && signer.is_none())
                    .then(|| rest_protocol::extract_safe_iceberg_error_detail(&resp.body))
                    .flatten()
                {
                    let redacted = crate::redact_uri_in_text(&detail);
                    message.push_str(": ");
                    message.push_str(&redacted);
                }
                let error_type = iceberg_error_type(&resp.body);
                if let Some(hint) = iceberg_rest_remediation_hint(
                    resp.status,
                    path,
                    self.auth.as_ref(),
                    self.warehouse.as_deref(),
                    error_type.as_deref(),
                ) {
                    message.push(' ');
                    message.push_str(hint);
                }
                let detail = RestErrorDetail {
                    status: resp.status,
                    error_type,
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
        let path = rest_protocol::config_path(self.warehouse.as_deref());
        self.get_json(&path, false).await
    }

    pub async fn get_config(&self) -> exn::Result<RestCatalogConfig, IoError> {
        let config = self.fetch_config().await?;
        if self.prefix.is_none() {
            *self.discovered_prefix.lock().await = Some(config.advertised_prefix());
        }
        Ok(config)
    }

    async fn routes(&self) -> exn::Result<rest_protocol::RestRoutes, IoError> {
        let prefix = if let Some(prefix) = &self.prefix {
            prefix.clone()
        } else {
            let mut cached = self.discovered_prefix.lock().await;
            if let Some(prefix) = cached.as_ref() {
                prefix.clone()
            } else {
                let prefix = match self.fetch_config().await {
                    Ok(config) => config.advertised_prefix(),
                    Err(err) if err.code == ErrorCode::TableNotFound => String::new(),
                    Err(err) => return Err(err),
                };
                *cached = Some(prefix.clone());
                prefix
            }
        };
        // S3 Tables advertises a percent-encoded ARN, and Glue a path of two segments.
        // Both route on the prefix as it is.
        let preserve_structured = matches!(self.auth.as_ref(), RestCatalogAuth::SigV4(_));
        Ok(rest_protocol::RestRoutes::new(&prefix, preserve_structured))
    }

    async fn list_pages<T: for<'de> Deserialize<'de>, I>(
        &self,
        path: &str,
        items: impl Fn(T) -> Vec<I>,
    ) -> exn::Result<Vec<I>, IoError> {
        let mut result = Vec::new();
        let mut seen = BTreeSet::new();
        let mut request = path.to_owned();
        loop {
            let page: rest_protocol::RestPage<T> = self.get_json(&request, false).await?;
            result.extend(items(page.items));
            let Some(next_req) =
                rest_protocol::next_page_path(path, &mut seen, page.next_page_token)
                    .map_err(|e| IoError::data_corruption(e.to_string()))?
            else {
                return Ok(result);
            };
            request = next_req;
        }
    }

    pub async fn list_namespaces(&self) -> exn::Result<Vec<Vec<String>>, IoError> {
        let routes = self.routes().await?;
        self.list_pages(&routes.namespaces_path(), |page: ListNamespacesResponse| {
            page.namespaces
        })
        .await
    }

    /// Lists the namespaces directly below `parent`.
    pub async fn list_child_namespaces(
        &self,
        parent: &str,
    ) -> exn::Result<Vec<Vec<String>>, IoError> {
        let routes = self.routes().await?;
        self.list_pages(
            &routes.child_namespaces_path(parent),
            |page: ListNamespacesResponse| page.namespaces,
        )
        .await
    }

    pub async fn list_tables(&self, namespace: &str) -> exn::Result<Vec<TableIdentifier>, IoError> {
        let routes = self.routes().await?;
        self.list_pages(
            &routes.tables_path(namespace),
            |page: ListTablesResponse| page.identifiers,
        )
        .await
    }

    pub async fn load_table(
        &self,
        namespace: &str,
        table: &str,
    ) -> exn::Result<LoadTableResponse, IoError> {
        let routes = self.routes().await?;
        self.get_json(&routes.table_path(namespace, table), true)
            .await
    }

    /// Creates a namespace from its levels. An existing namespace is a conflict.
    pub async fn create_namespace(
        &self,
        levels: &[String],
        properties: &BTreeMap<String, String>,
    ) -> exn::Result<(), IoError> {
        let routes = self.routes().await?;
        let payload = rest_protocol::CreateNamespaceRequest {
            namespace: levels.to_vec(),
            properties: properties.clone(),
        };
        self.send(post(routes.namespaces_path(), &payload, false, false)?)
            .await?;
        Ok(())
    }

    /// Drops an empty namespace.
    pub async fn drop_namespace(&self, namespace: &str) -> exn::Result<(), IoError> {
        let routes = self.routes().await?;
        self.send(RestHttpRequest::delete(
            routes.namespace_path(namespace),
            false,
        ))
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
        let routes = self.routes().await?;
        let path = routes.tables_path(namespace);
        let http = post(path, request, true, !request.stage_create)?;
        if http.is_publication {
            self.publish(http).await
        } else {
            parse_response(&self.send(http).await?)
        }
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
        let routes = self.routes().await?;
        let path = routes.table_path(namespace, table);
        let levels: Vec<String> = rest_protocol::split_namespace_key(namespace)
            .into_iter()
            .map(str::to_owned)
            .collect();
        let wire = rest_protocol::CommitTableRequest {
            identifier: Some(TableIdentifier {
                namespace: levels,
                name: table.to_owned(),
            }),
            requirements: request.requirements.clone(),
            updates: request.updates.clone(),
        };
        self.publish(post(path, &wire, false, true)?).await
    }

    /// Posts a change that takes effect at most once and classifies its failures.
    async fn publish<T: for<'de> Deserialize<'de>>(
        &self,
        request: RestHttpRequest,
    ) -> exn::Result<T, IoError> {
        // Obtain the credential first: a failure to do so sends no change.
        self.resolve_bearer_token(None).await?;
        if let RestCatalogAuth::SigV4(auth) = self.auth.as_ref() {
            auth.lease().await?;
        }
        let response = self
            .send(request)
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
        let routes = self.routes().await?;
        self.send(RestHttpRequest::delete(
            routes.drop_table_path(namespace, table, purge),
            false,
        ))
        .await?;
        Ok(())
    }

    pub async fn rename_table(
        &self,
        source: &TableIdentifier,
        destination: &TableIdentifier,
    ) -> exn::Result<(), IoError> {
        let routes = self.routes().await?;
        let payload = rest_protocol::RenameTableRequest {
            source: source.clone(),
            destination: destination.clone(),
        };
        self.send(post(routes.rename_table_path(), &payload, false, false)?)
            .await?;
        Ok(())
    }

    pub async fn list_views(&self, namespace: &str) -> exn::Result<Vec<TableIdentifier>, IoError> {
        let routes = self.routes().await?;
        self.list_pages(&routes.views_path(namespace), |page: ListTablesResponse| {
            page.identifiers
        })
        .await
    }

    pub async fn load_view(
        &self,
        namespace: &str,
        view: &str,
    ) -> exn::Result<LoadViewResponse, IoError> {
        let routes = self.routes().await?;
        let body = self
            .send(RestHttpRequest::get(
                routes.view_path(namespace, view),
                false,
            ))
            .await?;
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
        let routes = self.routes().await?;
        let draft = rest_protocol::build_validated_view_draft(
            crate::iceberg::writer::prepare::new_table_uuid(),
            &self.base_url,
            &request,
        )
        .map_err(invalid_view)?;
        let payload = rest_protocol::CreateViewPayload {
            name: view,
            location: request.location.as_deref(),
            schema: &request.schema,
            view_version: draft
                .current_version()
                .map_err(|e| invalid_view(e.into()))?,
            properties: &request.properties,
        };
        let response = self
            .send(post(routes.views_path(namespace), &payload, false, false)?)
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
        let levels: Vec<String> = rest_protocol::split_namespace_key(namespace)
            .into_iter()
            .map(str::to_owned)
            .collect();
        let ident = TableIdentifier {
            namespace: levels,
            name: view.to_owned(),
        };
        let (_, payload) = rest_protocol::build_replace_view_commit(
            &ident,
            &current.metadata,
            Some(&current.metadata_location),
            request,
        )
        .map_err(|err| {
            if err.is_conflict() {
                IoError::cas_conflict(format!(
                    "Iceberg REST view '{namespace}.{view}' changed since it was loaded"
                ))
            } else {
                invalid_view(err)
            }
        })?;
        let routes = self.routes().await?;
        let response = self
            .send(post(
                routes.view_path(namespace, view),
                &payload,
                false,
                false,
            )?)
            .await?;
        parse_view_response(&response)
    }

    pub async fn drop_view(&self, namespace: &str, view: &str) -> exn::Result<(), IoError> {
        let routes = self.routes().await?;
        self.send(RestHttpRequest::delete(
            routes.view_path(namespace, view),
            false,
        ))
        .await?;
        Ok(())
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
    if !crate::is_remote_uri(location) {
        let path = Path::new(location);
        if path.is_dir() {
            return Some(path.to_string_lossy().into_owned());
        }
    }
    rest_protocol::derive_table_prefix(location)
}

/// The exception name in an error response. Anything that is not a plain name is dropped.
fn iceberg_error_type(body: &[u8]) -> Option<String> {
    let json = serde_json::from_slice::<serde_json::Value>(body).ok()?;
    let name = json.get("error")?.get("type")?.as_str()?;
    (!name.is_empty() && name.len() <= 128 && name.bytes().all(|b| b.is_ascii_alphanumeric()))
        .then(|| name.to_owned())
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
    rest_protocol::decode_json_response(body)
        .map_err(|e| IoError::data_corruption(e.to_string()).into())
}

fn parse_view_response(body: &[u8]) -> exn::Result<LoadViewResponse, IoError> {
    let (metadata_location, metadata) = rest_protocol::decode_validated_view_response(body)
        .map_err(|e| IoError::data_corruption(e.to_string()))?;
    Ok(LoadViewResponse {
        metadata_location,
        metadata,
    })
}

fn post<T: Serialize>(
    path: String,
    payload: &T,
    delegate: bool,
    publication: bool,
) -> exn::Result<RestHttpRequest, IoError> {
    RestHttpRequest::post_json(path, payload, delegate, publication)
        .map_err(|e| IoError::internal(e.to_string()).into())
}

fn invalid_view(error: CatalogStoreError) -> IoError {
    IoError::invalid_sql(format!("Invalid Iceberg view: {error}"))
}

fn oauth_token_remediation_hint(status: u16) -> &'static str {
    if matches!(status, 400 | 401 | 403) {
        "Hint: verify [auth.<name>] (`type = \"oauth2\"`) `token_url`, `client_id`, `client_secret`, `scope`, and `audience` in Goosefile.toml."
    } else {
        "Hint: verify `token_url` in [auth.<name>] (`type = \"oauth2\"`) and catalog `uri` under [catalogs.<name>] in Goosefile.toml."
    }
}

/// Single authoritative first-run remediation hint for Iceberg REST catalog HTTP errors.
/// Names exact Goosefile keys and environment variables and never echoes any credential value.
fn iceberg_rest_remediation_hint(
    status: u16,
    path: &str,
    auth: &RestCatalogAuth,
    warehouse: Option<&str>,
    error_type: Option<&str>,
) -> Option<&'static str> {
    if matches!(status, 401 | 403)
        || matches!(
            error_type,
            Some("NotAuthorizedException" | "ForbiddenException")
        )
    {
        return Some(match auth {
            RestCatalogAuth::None => {
                "Hint: catalog rejected an unauthenticated request. Configure [auth.<name>] (`type = \"bearer\"` with `token`, `type = \"oauth2\"` with `client_id`/`client_secret`/`token_url`, or `type = \"aws_chain\"` with `sigv4_service`/`sigv4_region`) and set `auth = \"<name>\"` under [catalogs.<name>] in Goosefile.toml."
            }
            RestCatalogAuth::Bearer(_) | RestCatalogAuth::BearerFile(_) => {
                "Hint: verify the bearer credential in [auth.<name>] (`token` or `token_file`, for example via `{ env = \"GOOSE_TOKEN\" }`) and confirm it has access to this catalog and warehouse."
            }
            RestCatalogAuth::OAuth2(_) => {
                "Hint: verify [auth.<name>] (`type = \"oauth2\"`) `client_id`, `client_secret`, `token_url`, `scope`, and `audience` in Goosefile.toml, and confirm permissions on this warehouse."
            }
            RestCatalogAuth::SigV4(_) => {
                "Hint: verify AWS credentials (AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_REGION or IAM role) and [catalogs.<name>] `sigv4_region` / `sigv4_service` permissions."
            }
        });
    }
    let normalized_path = path.trim_start_matches('/');
    let is_config_endpoint =
        normalized_path == "v1/config" || normalized_path.starts_with("v1/config?");
    let is_warehouse_error = matches!(
        error_type,
        Some("NoSuchWarehouseException" | "NoSuchCatalogException")
    );
    if is_warehouse_error || (is_config_endpoint && matches!(status, 400 | 404)) {
        return Some(if warehouse.is_none() {
            "Hint: this Iceberg REST catalog may require a warehouse identifier; set `warehouse = \"<name-or-uri>\"` and verify `uri` under [catalogs.<name>] in Goosefile.toml."
        } else {
            "Hint: verify `warehouse`, `uri`, and optional `prefix` under [catalogs.<name>] in Goosefile.toml match a warehouse registered on the Iceberg REST server."
        });
    }
    None
}

fn read_bearer_file(path: &std::path::Path) -> exn::Result<String, IoError> {
    let file = std::fs::File::open(path).map_err(|_| {
        IoError::auth_required(
            "Cannot open catalog token file; check `token_file` in [auth.<name>] (or GOOSE_TOKEN_FILE) and ensure the file is readable",
        )
    })?;
    let mut token = String::new();
    file.take((64 << 10) + 1).read_to_string(&mut token).map_err(|_| {
        IoError::auth_required(
            "Cannot read catalog token file; check `token_file` in [auth.<name>] (or GOOSE_TOKEN_FILE)",
        )
    })?;
    if token.len() > 64 << 10 || token.trim().is_empty() {
        exn::bail!(IoError::auth_required(
            "Invalid catalog token file; check `token_file` in [auth.<name>] (or GOOSE_TOKEN_FILE) and ensure it contains a non-empty token"
        ));
    }
    Ok(token.trim().to_owned())
}
