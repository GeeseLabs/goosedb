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

//! Scoped authentication definitions. Lookup alone never accesses ambient credentials.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fmt;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::sync::OnceLock;

use base64::Engine as _;

use crate::HttpUrlPolicy;
use crate::IoError;
use crate::aws_credentials::AwsCredentials;
use crate::aws_credentials::chain::Chain;
use crate::aws_credentials::chain::Contexts;
use crate::aws_credentials::chain::Resolver;
use crate::aws_credentials::chain::Role;
use crate::aws_credentials::chain::Source;
use crate::aws_credentials::sigv4::SigV4Auth;
use crate::aws_credentials::sigv4::SigV4Scope;
use crate::credentials::StorageCredentials;
use crate::credentials::canonicalize_location_for_prefix;
use crate::iceberg::rest_client::OAuthClientCredentials;
use crate::iceberg::rest_client::RestCatalogAuth;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SecretType {
    S3,
    Aws,
    Gcs,
    Azure,
    R2,
    Bearer,
    OAuth2,
    Iceberg,
}

impl SecretType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::Aws => "aws",
            Self::Gcs => "gcs",
            Self::Azure => "azure",
            Self::R2 => "r2",
            Self::Bearer => "bearer",
            Self::OAuth2 => "oauth2",
            Self::Iceberg => "iceberg",
        }
    }

    fn parse(value: &str) -> exn::Result<Self, IoError> {
        Ok(match value.to_ascii_lowercase().as_str() {
            "s3" => Self::S3,
            "aws" => Self::Aws,
            "gcs" => Self::Gcs,
            "azure" => Self::Azure,
            "r2" => Self::R2,
            "bearer" => Self::Bearer,
            "oauth2" => Self::OAuth2,
            "iceberg" => Self::Iceberg,
            _ => exn::bail!(IoError::invalid_sql("Unknown secret TYPE")),
        })
    }

    fn matches_object_uri(self, uri: &str) -> bool {
        let scheme = uri
            .split_once("://")
            .map(|(scheme, _)| scheme.to_ascii_lowercase());
        match self {
            Self::S3 | Self::Aws | Self::R2 => {
                matches!(scheme.as_deref(), Some("s3" | "s3a" | "s3n"))
            }
            Self::Gcs => matches!(scheme.as_deref(), Some("gs" | "gcs")),
            Self::Azure => matches!(scheme.as_deref(), Some("az" | "azblob" | "abfs" | "abfss")),
            _ => false,
        }
    }
}

#[derive(Clone)]
struct SecretWorkload {
    host: Arc<goose_ir::GlobalContext>,
    chain: Chain,
    resolver: Arc<OnceLock<Arc<Resolver>>>,
}

/// Secret definitions have no serialization and expose only redacted diagnostics.
#[derive(Clone)]
pub struct SecretSpec {
    pub(crate) name: String,
    kind: SecretType,
    scope: Option<String>,
    internal: bool,
    options: BTreeMap<String, String>,
    http_policy: HttpUrlPolicy,
    workload: Option<SecretWorkload>,
}

impl fmt::Debug for SecretSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecretSpec")
            .field("name", &self.name)
            .field("kind", &self.kind)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for SecretSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self, f)
    }
}

/// Fields suitable for listing in a session.
pub struct SecretMetadata<'a> {
    pub name: &'a str,
    pub kind: SecretType,
    pub scope: Option<&'a str>,
}

impl SecretSpec {
    pub fn new(
        name: impl Into<String>,
        options: impl IntoIterator<Item = (String, String)>,
    ) -> exn::Result<Self, IoError> {
        let name = name.into();
        if name.is_empty() {
            exn::bail!(IoError::invalid_sql("Secret name cannot be empty"));
        }
        let mut canonical = BTreeMap::new();
        for (key, value) in options {
            let key = match key.to_ascii_lowercase().as_str() {
                "token_url" => "oauth2_server_uri".to_owned(),
                "access_key_id" => "key_id".to_owned(),
                "secret_access_key" => "secret".to_owned(),
                key => key.to_owned(),
            };
            if canonical.insert(key, value).is_some() {
                exn::bail!(IoError::invalid_sql("Duplicate secret option"));
            }
        }
        let mut options = canonical;
        let kind = SecretType::parse(options.remove("type").as_deref().unwrap_or("s3"))?;
        if options
            .remove("provider")
            .is_some_and(|p| !p.eq_ignore_ascii_case("config"))
        {
            exn::bail!(IoError::invalid_sql("Secret PROVIDER must be config"));
        }
        let scope = options.remove("scope");
        let internal = match options.remove("internal") {
            Some(v) if v.eq_ignore_ascii_case("true") => true,
            Some(v) if v.eq_ignore_ascii_case("false") => false,
            Some(_) => exn::bail!(IoError::invalid_sql(
                "Secret INTERNAL must be true or false"
            )),
            None => false,
        };
        const ALLOWED: &[&str] = &[
            "key_id",
            "secret",
            "session_token",
            "region",
            "endpoint",
            "url_style",
            "token",
            "token_file",
            "client_id",
            "client_secret",
            "oauth2_server_uri",
            "oauth2_scope",
            "audience",
            "credential_path",
            "account_name",
            "sas_token",
        ];
        if let Some(bad) = options.keys().find(|key| !ALLOWED.contains(&key.as_str())) {
            exn::bail!(IoError::invalid_sql(format!(
                "Unsupported secret option '{bad}'"
            )));
        }
        if scope.as_deref().is_some_and(|scope| {
            !crate::is_remote_uri(scope)
                || scope.contains(['?', '#', '@'])
                || canonicalize_location_for_prefix(scope).is_none()
        }) {
            exn::bail!(IoError::invalid_sql("Invalid secret scope"));
        }
        if options.get("url_style").is_some_and(|v| {
            !matches!(
                v.to_ascii_lowercase().as_str(),
                "path" | "virtual" | "virtual_hosted"
            )
        }) {
            exn::bail!(IoError::invalid_sql("Unsupported secret URL_STYLE"));
        }
        let spec = Self {
            name,
            kind,
            scope,
            internal,
            options,
            http_policy: HttpUrlPolicy::default(),
            workload: None,
        };
        spec.validate_endpoints()?;
        Ok(spec)
    }

    pub fn aws_workload(
        host: Arc<goose_ir::GlobalContext>,
        name: &str,
        kind: &str,
        values: &BTreeMap<String, serde_json::Value>,
    ) -> exn::Result<Self, IoError> {
        if !matches!(kind, "s3" | "aws") {
            exn::bail!(IoError::invalid_sql(
                "AWS workload sources require an AWS S3 secret"
            ));
        }
        let mut values = values.clone();
        values.remove("auth");
        let raw = values
            .remove("sources")
            .ok_or_else(|| IoError::invalid_sql("Missing AWS sources"))?;
        let mut sources = Vec::new();
        for item in raw
            .as_array()
            .ok_or_else(|| IoError::invalid_sql("AWS sources must be a list"))?
        {
            let source = item
                .as_str()
                .and_then(Source::parse)
                .ok_or_else(|| IoError::invalid_sql("Unknown AWS credential source"))?;
            if sources.contains(&source) {
                exn::bail!(IoError::invalid_sql("Repeated AWS credential source"));
            }
            sources.push(source);
        }
        if sources.is_empty() {
            exn::bail!(IoError::invalid_sql("AWS sources list is empty"));
        }
        let mut opts = BTreeMap::new();
        for (key, value) in values {
            let oss_endpoint = key == "endpoint"
                && sources.contains(&Source::AliyunEcs)
                && value.as_str().is_some_and(|url| {
                    url.starts_with("https://") && crate::opendal_store::is_oss_endpoint(url)
                });
            if !oss_endpoint
                && !matches!(
                    key.as_str(),
                    "scope"
                        | "internal"
                        | "region"
                        | "profile"
                        | "url_style"
                        | "role_arn"
                        | "external_id"
                        | "role_session_name"
                        | "sts_endpoint"
                        | "refresh_before"
                        | "duration"
                )
            {
                exn::bail!(IoError::invalid_sql(
                    "Unsupported property on an AWS workload secret"
                ));
            }
            let text = if key == "internal" {
                match value {
                    serde_json::Value::Bool(b) => b.to_string(),
                    serde_json::Value::String(s) => s,
                    _ => exn::bail!(IoError::invalid_sql(
                        "Secret INTERNAL must be true or false"
                    )),
                }
            } else {
                value
                    .as_str()
                    .ok_or_else(|| IoError::invalid_sql("AWS property requires a string"))?
                    .to_owned()
            };
            opts.insert(key, text);
        }
        if sources.contains(&Source::AliyunEcs)
            && (!opts.contains_key("endpoint") || opts.contains_key("role_arn"))
        {
            exn::bail!(IoError::invalid_sql(
                "aliyun_ecs requires an HTTPS OSS endpoint and an ECS instance RAM role"
            ));
        }
        let seconds = |s: &str| -> exn::Result<u32, IoError> {
            let (n, scale) = if let Some(n) = s.strip_suffix('h') {
                (n, 3600)
            } else if let Some(n) = s.strip_suffix('m') {
                (n, 60)
            } else if let Some(n) = s.strip_suffix('s') {
                (n, 1)
            } else {
                exn::bail!(IoError::invalid_sql("Expected AWS duration in h, m, or s"));
            };
            n.parse::<u32>()
                .ok()
                .and_then(|v| v.checked_mul(scale))
                .filter(|v| *v > 0)
                .ok_or_else(|| IoError::invalid_sql("Invalid AWS duration").into())
        };
        let before = opts
            .remove("refresh_before")
            .map(|s| seconds(&s))
            .transpose()?
            .unwrap_or(300);
        let role = if let Some(arn) = opts.remove("role_arn") {
            Some(Role {
                arn,
                external_id: opts.remove("external_id"),
                session_name: opts.remove("role_session_name"),
                duration: opts.remove("duration").map(|v| seconds(&v)).transpose()?,
            })
        } else {
            None
        };
        let endpoint = opts.remove("sts_endpoint");
        let region = opts
            .get("region")
            .map(String::as_str)
            .unwrap_or("us-east-1");
        if !crate::aws_credentials::sigv4::is_scope_name(region) {
            exn::bail!(IoError::invalid_sql("Invalid AWS workload region"));
        }
        let suffix = if region.starts_with("cn-") {
            "amazonaws.com.cn"
        } else {
            "amazonaws.com"
        };
        let regional_sts = match endpoint
            .as_deref()
            .map(|s| s.strip_suffix('/').unwrap_or(s))
        {
            None => true,
            Some(url) if url == format!("https://sts.{region}.{suffix}") => true,
            Some(url)
                if url == format!("https://sts.{suffix}") && !region.starts_with("us-gov-") =>
            {
                false
            }
            _ => exn::bail!(IoError::invalid_sql(
                "Expected an AWS STS endpoint for the workload region"
            )),
        };
        let chain = Chain {
            regional_sts,
            sources,
            region: region.to_owned(),
            profile: opts.remove("profile"),
            role,
            refresh_before_ms: i64::from(before) * 1000,
        };
        opts.insert("type".into(), kind.into());
        let mut spec = Self::new(name, opts)?;
        spec.workload = Some(SecretWorkload {
            host,
            chain,
            resolver: Arc::new(OnceLock::new()),
        });
        Ok(spec)
    }

    /// Builds a dynamic AWS credential chain secret backed by environment variables,
    /// web identity tokens, shared profiles, ECS container credentials, and EC2 IMDSv2.
    pub(crate) fn aws_chain(
        name: &str,
        internal: bool,
        profile: Option<String>,
        region: Option<String>,
        endpoint: Option<String>,
        scope: Option<String>,
    ) -> exn::Result<Self, IoError> {
        Self::aws_chain_for_host(
            goose_ir::GlobalContext::current(),
            name,
            internal,
            profile,
            region,
            endpoint,
            scope,
        )
    }

    pub(crate) fn aws_chain_for_host(
        host: Arc<goose_ir::GlobalContext>,
        name: &str,
        internal: bool,
        profile: Option<String>,
        region: Option<String>,
        endpoint: Option<String>,
        scope: Option<String>,
    ) -> exn::Result<Self, IoError> {
        let resolved_region = region
            .or_else(|| {
                crate::aws_credentials::resolve_aws_region_for_profile(&host, profile.as_deref())
            })
            .map(|r| r.trim().to_owned())
            .unwrap_or_else(|| "us-east-1".to_owned());
        if !crate::aws_credentials::sigv4::is_scope_name(&resolved_region) {
            exn::bail!(IoError::invalid_sql("Invalid AWS region"));
        }
        let chain = Chain {
            sources: vec![
                Source::Env,
                Source::WebIdentity,
                Source::Profile,
                Source::Container,
                Source::Imds,
            ],
            profile,
            region: resolved_region.clone(),
            regional_sts: true,
            role: None,
            refresh_before_ms: 300_000,
        };
        let mut opts = BTreeMap::new();
        opts.insert("type".to_owned(), "s3".to_owned());
        opts.insert("region".to_owned(), resolved_region);
        if internal {
            opts.insert("internal".to_owned(), "true".to_owned());
        }
        if let Some(endpoint) = endpoint {
            opts.insert("endpoint".to_owned(), endpoint);
        }
        if let Some(scope) = scope {
            opts.insert("scope".to_owned(), scope);
        }
        let mut spec = Self::new(name, opts)?;
        spec.workload = Some(SecretWorkload {
            host,
            chain,
            resolver: Arc::new(OnceLock::new()),
        });
        Ok(spec)
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn aws_workload_chain(&self) -> Option<&Chain> {
        self.workload.as_ref().map(|w| &w.chain)
    }

    /// Rejects local or ambient authentication when the definition comes from confined SQL.
    pub fn confined(mut self) -> exn::Result<Self, IoError> {
        if self.internal {
            exn::bail!(IoError::access_denied(
                "Internal secrets require a trusted host workspace"
            ));
        }
        if self.workload.is_some()
            || self.options.contains_key("token_file")
            || self.options.contains_key("credential_path")
        {
            exn::bail!(IoError::access_denied(
                "This session cannot use local or ambient secrets"
            ));
        }
        self.http_policy = HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback;
        self.validate_endpoints()?;
        Ok(self)
    }

    pub(crate) fn kind(&self) -> SecretType {
        self.kind
    }

    pub fn is_confined(&self) -> bool {
        self.http_policy == HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback
    }

    pub fn is_internal(&self) -> bool {
        self.internal
    }

    fn validate_endpoints(&self) -> exn::Result<(), IoError> {
        for key in ["endpoint", "oauth2_server_uri"] {
            if let Some(value) = self.option(key) {
                let url = self.http_policy.validate_http_url(value).map_err(|err| {
                    let failure = IoError::new(
                        err.code,
                        format!("Invalid secret '{key}' URL: {}", err.message),
                    );
                    err.raise(failure)
                })?;
                if !url.username().is_empty()
                    || url.password().is_some()
                    || url.fragment().is_some()
                    || url.query().is_some()
                {
                    exn::bail!(IoError::invalid_sql(format!(
                        "Invalid secret '{key}' URL: userinfo, query, and fragment are unsupported"
                    )));
                }
            }
        }
        Ok(())
    }

    pub fn metadata(&self) -> SecretMetadata<'_> {
        SecretMetadata {
            name: &self.name,
            kind: self.kind,
            scope: self.scope.as_deref(),
        }
    }

    pub(crate) fn option(&self, key: &str) -> Option<&str> {
        self.options
            .get(key)
            .map(String::as_str)
            .filter(|s| !s.is_empty())
    }

    fn check_scope(&self, location: &str) -> exn::Result<(), IoError> {
        if self
            .scope
            .as_ref()
            .is_some_and(|scope| scope_match(scope, location).is_none())
        {
            exn::bail!(IoError::auth_required(
                "Location is outside the secret scope"
            ));
        }
        Ok(())
    }

    pub(crate) fn optional_aws_identity(&self) -> exn::Result<Option<AwsCredentials>, IoError> {
        match (self.option("key_id"), self.option("secret")) {
            (Some(id), Some(secret)) => Ok(Some(AwsCredentials {
                access_key_id: id.into(),
                secret_access_key: secret.into(),
                session_token: self.option("session_token").map(str::to_owned),
                region: self.option("region").map(str::to_owned),
            })),
            (None, None) if self.option("session_token").is_none() => Ok(None),
            _ => exn::bail!(IoError::auth_required("Incomplete AWS secret")),
        }
    }

    pub fn rest_auth(&self, location: &str) -> exn::Result<RestCatalogAuth, IoError> {
        self.check_scope(location)?;
        if self.kind == SecretType::OAuth2
            || (self.kind == SecretType::Iceberg && self.option("client_id").is_some())
        {
            let id = self
                .option("client_id")
                .map(str::to_owned)
                .ok_or_else(|| IoError::auth_required("Missing catalog OAuth2 client ID"))?;
            let secret = self
                .option("client_secret")
                .map(str::to_owned)
                .ok_or_else(|| IoError::auth_required("Missing catalog OAuth2 client secret"))?;
            return Ok(RestCatalogAuth::OAuth2(OAuthClientCredentials {
                client_id: id,
                client_secret: secret,
                audience: self.option("audience").map(str::to_owned),
                scope: self.option("oauth2_scope").map(str::to_owned),
                token_endpoint: self.option("oauth2_server_uri").map(str::to_owned),
            }));
        }
        if matches!(self.kind, SecretType::Bearer | SecretType::Iceberg) {
            if let Some(path) = self
                .option("token_file")
                .or_else(|| self.option("credential_path"))
            {
                return Ok(RestCatalogAuth::BearerFile(path.into()));
            }
            if let Some(token) = self.option("token").map(str::to_owned) {
                return Ok(RestCatalogAuth::Bearer(token));
            }
            if self.kind == SecretType::Iceberg {
                return Ok(RestCatalogAuth::None);
            }
        }
        exn::bail!(IoError::auth_required(
            "Secret does not configure catalog authentication"
        ))
    }

    /// Signs requests to the catalog at `endpoint` with this AWS identity. An object storage
    /// scope limits the data these credentials reach, not the catalog bound to them by name.
    pub(crate) fn sigv4_auth(
        &self,
        endpoint: &str,
        scope: &SigV4Scope,
    ) -> exn::Result<SigV4Auth, IoError> {
        if let Some(resolver) = self.workload_resolver()? {
            return SigV4Auth::with_workload(scope, endpoint, resolver);
        }
        let identity = self
            .optional_aws_identity()?
            .ok_or_else(|| IoError::auth_required("Mount secret has no AWS credentials"))?;
        SigV4Auth::with_static(scope, endpoint, identity)
    }

    /// The provider chain of a workload secret. Its users share one cached credential.
    fn workload_resolver(&self) -> exn::Result<Option<Arc<Resolver>>, IoError> {
        let Some(workload) = &self.workload else {
            return Ok(None);
        };
        if workload.resolver.get().is_none() {
            let contexts = Contexts::new(&workload.host, &workload.chain.sources)
                .map_err(|_| IoError::auth_required("Cannot initialize AWS workload"))?;
            let _ = workload.resolver.set(Arc::new(Resolver::new(
                workload.chain.clone(),
                contexts,
                Arc::clone(&workload.host),
            )));
        }
        Ok(workload.resolver.get().cloned())
    }

    /// Whether these are object storage credentials whose scope includes `location`.
    pub fn covers(&self, location: &str) -> bool {
        self.kind.matches_object_uri(location) && self.check_scope(location).is_ok()
    }

    pub fn storage_credentials(&self, location: &str) -> exn::Result<StorageCredentials, IoError> {
        self.check_scope(location)?;
        if !self.kind.matches_object_uri(location) {
            exn::bail!(IoError::auth_required(
                "Secret type does not match object storage"
            ));
        }
        let resolver = self.workload_resolver()?;
        let mut props = HashMap::new();
        let mut put = |key: &str, value: Option<String>| {
            if let Some(value) = value {
                props.insert(key.to_owned(), value);
            }
        };
        match self.kind {
            SecretType::S3 | SecretType::Aws | SecretType::R2 => {
                let region = self.option("region").map(str::to_owned);
                if let Some(resolver) = &resolver {
                    put("s3.region", Some(resolver.config.region.clone()));
                } else if let Some(credentials) = self.optional_aws_identity()? {
                    put("s3.access-key-id", Some(credentials.access_key_id));
                    put("s3.secret-access-key", Some(credentials.secret_access_key));
                    put("s3.session-token", credentials.session_token);
                    put("s3.region", credentials.region.or(region));
                } else {
                    put("s3.region", region);
                }
                put("s3.endpoint", self.option("endpoint").map(str::to_owned));
                put(
                    "s3.path-style-access",
                    self.option("url_style")
                        .map(|v| v.eq_ignore_ascii_case("path").to_string()),
                );
            }
            SecretType::Azure => {
                put(
                    "azure.account-name",
                    self.option("account_name")
                        .map(str::to_owned)
                        .or_else(|| self.option("key_id").map(str::to_owned)),
                );
                put(
                    "azure.account-key",
                    self.option("secret").map(str::to_owned),
                );
                put(
                    "azure.sas-token",
                    self.option("sas_token")
                        .map(str::to_owned)
                        .or_else(|| self.option("token").map(str::to_owned)),
                );
                put("azure.endpoint", self.option("endpoint").map(str::to_owned));
            }
            SecretType::Gcs => {
                if let Some(token) = self.option("token").map(str::to_owned) {
                    put("gcs.oauth2.token", Some(token));
                } else if let Some(path) = self.option("credential_path").map(str::to_owned) {
                    put(
                        "gcs.credential",
                        Some(
                            base64::engine::general_purpose::STANDARD
                                .encode(read_credential_file(Path::new(&path))?),
                        ),
                    );
                }
                put(
                    "gcs.service.host",
                    self.option("endpoint").map(str::to_owned),
                );
            }
            _ => unreachable!("checked secret storage type"),
        }
        let root;
        let prefix = if let Some(scope) = self.scope.as_deref() {
            scope
        } else {
            root = canonicalize_location_for_prefix(location)
                .ok_or_else(|| IoError::invalid_sql("Invalid object storage location"))?;
            let (_, path) = root
                .split_once("://")
                .ok_or_else(|| IoError::invalid_sql("Invalid object storage location"))?;
            let authority = path
                .split('/')
                .next()
                .filter(|part| !part.is_empty())
                .ok_or_else(|| {
                    IoError::invalid_sql("Missing object storage bucket or container")
                })?;
            &root[..root.len() - path.len() + authority.len()]
        };
        let credentials = StorageCredentials::from_properties(prefix, props)?
            .with_endpoint_policy(self.http_policy);
        match resolver {
            Some(provider) => credentials.with_aws_workload(provider),
            None => Ok(credentials),
        }
    }
}

fn scope_match(scope: &str, location: &str) -> Option<usize> {
    let scope = canonicalize_location_for_prefix(scope)?;
    let location = canonicalize_location_for_prefix(location)?;
    crate::credentials::path_within_prefix(&location, &scope).then_some(scope.len())
}

/// Session-owned definitions. The registry stores no materialized environment or file values.
#[derive(Clone, Default)]
pub struct SecretRegistry(BTreeMap<String, SecretSpec>);

impl fmt::Debug for SecretRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecretRegistry")
            .field("count", &self.0.len())
            .finish()
    }
}

impl SecretRegistry {
    pub fn get(&self, name: &str) -> Option<&SecretSpec> {
        self.0.get(name)
    }

    pub fn insert(&mut self, spec: SecretSpec) -> Option<SecretSpec> {
        self.0.insert(spec.name.clone(), spec)
    }

    pub fn remove(&mut self, name: &str) -> Option<SecretSpec> {
        self.0.remove(name)
    }

    pub fn metadata(&self) -> impl Iterator<Item = SecretMetadata<'_>> {
        self.0
            .values()
            .filter(|secret| !secret.is_internal())
            .map(SecretSpec::metadata)
    }

    pub fn scoped(&self, location: &str) -> Option<&SecretSpec> {
        self.for_object_location(location, false)
    }

    pub fn for_object_location(&self, location: &str, restricted: bool) -> Option<&SecretSpec> {
        canonicalize_location_for_prefix(location)?;
        self.matching(location, |secret| {
            !secret.is_internal()
                && secret.kind.matches_object_uri(location)
                && (!restricted || secret.is_confined() || secret.scope.is_some())
        })
    }

    /// Resolves operator-owned storage credentials (including `internal = true` secrets)
    /// for coordinator-managed infrastructure such as distributed object-store shuffle.
    pub fn for_operator_location(&self, location: &str) -> Option<&SecretSpec> {
        canonicalize_location_for_prefix(location)?;
        self.matching(location, |secret| secret.kind.matches_object_uri(location))
    }

    pub(crate) fn matching(
        &self,
        location: &str,
        eligible: impl Fn(&SecretSpec) -> bool,
    ) -> Option<&SecretSpec> {
        self.0
            .values()
            .filter(|secret| eligible(secret))
            .filter_map(|secret| {
                let score = match secret.scope.as_deref() {
                    Some(scope) => scope_match(scope, location)?,
                    None => 0,
                };
                Some((score, secret))
            })
            .max_by_key(|(score, _)| *score)
            .map(|(_, secret)| secret)
    }

    pub fn storage_credentials(&self, location: &str) -> exn::Result<StorageCredentials, IoError> {
        self.scoped(location)
            .map(|secret| secret.storage_credentials(location))
            .transpose()
            .map(Option::unwrap_or_default)
    }
}

fn read_credential_file(path: &Path) -> exn::Result<Vec<u8>, IoError> {
    const LIMIT: usize = 1 << 20;
    let file = std::fs::File::open(path)
        .map_err(|_| IoError::auth_required("Cannot open credential file"))?;
    let mut bytes = Vec::new();
    file.take((LIMIT + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| IoError::auth_required("Cannot read credential file"))?;
    if bytes.is_empty() || bytes.len() > LIMIT {
        exn::bail!(IoError::auth_required("Invalid credential file size"));
    }
    Ok(bytes)
}
