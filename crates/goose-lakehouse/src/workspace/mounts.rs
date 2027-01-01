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

//! Catalog and dataset mounts retain locations until requested by a session.

use std::collections::BTreeMap;
use std::fmt;

use goose_sample::SampleMountSpec;
use serde::Deserialize;
use serde::Serialize;

use crate::HttpUrlPolicy;
use crate::IoError;
use crate::LocationPolicy;
use crate::iceberg::rest_client::IcebergRestClient;
use crate::iceberg::rest_client::RestCatalogAuth;
use crate::iceberg::rest_client::SigV4Auth;
use crate::secrets::SecretRegistry;
use crate::secrets::SecretType;
use crate::sigv4::SigV4Scope;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MountKind {
    Directory,
    Iceberg,
    IcebergRest,
    Sample,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthMode {
    #[serde(rename = "secret")]
    SecretRef {
        name: String,
    },
    Passthrough,
    OidcSts,
}

impl MountKind {
    pub(crate) const EXPECTED: &str = "'cas', 'directory', 'iceberg', 'iceberg_rest', or 'sample'";

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Directory => "directory",
            Self::Iceberg => "iceberg",
            Self::IcebergRest => "iceberg_rest",
            Self::Sample => "sample",
        }
    }

    fn read(value: Option<&str>, source: &str) -> exn::Result<Self, IoError> {
        Ok(match value.map(str::to_ascii_lowercase).as_deref() {
            Some("goose") => {
                exn::bail!(IoError::invalid_sql(
                    "Single .goose files are immutable single-table data files; mount a directory catalog or register the file as a table"
                ));
            }
            Some("directory") => Self::Directory,
            Some("iceberg")
                if !(source.starts_with("https://") || source.starts_with("http://")) =>
            {
                Self::Iceberg
            }
            Some("iceberg" | "iceberg_rest" | "rest") => Self::IcebergRest,
            Some("cas" | "iceberg-s3" | "iceberg_s3") => Self::Iceberg,
            Some("sample") => Self::Sample,
            Some(other) => {
                let kind: String = other
                    .chars()
                    .take(32)
                    .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
                    .collect();
                let kind = if kind.is_empty() { "invalid" } else { &kind };
                exn::bail!(IoError::invalid_sql(format!(
                    "Unknown mount kind '{kind}'; expected {}",
                    Self::EXPECTED
                )));
            }
            None if goose_sample::is_sample_uri(source) => Self::Sample,
            None if crate::goose_db::is_goose_location(source) => {
                exn::bail!(IoError::invalid_sql(
                    "Single .goose files are immutable single-table data files; mount a directory catalog or register the file as a table"
                ));
            }
            None if source.starts_with("https://") || source.starts_with("http://") => {
                Self::IcebergRest
            }
            None => Self::Directory,
        })
    }
}

#[derive(Clone, PartialEq)]
enum MountTarget {
    Directory,
    Iceberg,
    IcebergRest {
        endpoint: Option<String>,
        prefix: Option<String>,
        warehouse: Option<String>,
        sigv4: SigV4Scope,
    },
    Sample(Option<SampleMountSpec>),
}

#[derive(Clone, PartialEq)]
pub struct MountSpec {
    pub alias: String,
    pub source: String,
    pub kind: MountKind,
    cas_label: bool,
    pub read_only: bool,
    pub restricted: bool,
    pub secret_name: Option<String>,
    pub(crate) delegated_auth: Option<AuthMode>,
    pub(crate) delegation: BTreeMap<String, String>,
    target: MountTarget,
    pub(crate) http_policy: HttpUrlPolicy,
}

impl fmt::Debug for MountSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MountSpec")
            .field("alias", &self.alias)
            .field("kind", &self.kind)
            .field("read_only", &self.read_only)
            .finish_non_exhaustive()
    }
}

impl MountSpec {
    pub fn new(
        source: impl Into<String>,
        alias: Option<String>,
        options: impl IntoIterator<Item = (String, String)>,
        policy: &LocationPolicy,
    ) -> exn::Result<Self, IoError> {
        let source = source.into();
        if source.is_empty() {
            exn::bail!(IoError::invalid_sql("Mount source cannot be empty"));
        }
        let mut options: BTreeMap<_, _> = options
            .into_iter()
            .map(|(key, val)| (key.to_ascii_lowercase(), val))
            .collect();
        let raw_type = options.remove("type");
        let cas_label = raw_type
            .as_deref()
            .is_some_and(|t| t.eq_ignore_ascii_case("cas"));
        let kind = MountKind::read(raw_type.as_deref(), &source)?;
        let read_only = match options
            .remove("read_only")
            .as_deref()
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("true" | "1" | "on") => true,
            None | Some("false" | "0" | "off") => false,
            _ => exn::bail!(IoError::invalid_sql("Invalid mount READ_ONLY value")),
        };
        let secret_name = options.remove("secret");
        let endpoint = options.remove("endpoint");
        let prefix = options.remove("prefix");
        let warehouse = options.remove("warehouse");
        let sigv4 = SigV4Scope {
            region: options.remove("sigv4_region"),
            service: options.remove("sigv4_service"),
        };
        let sample = if kind == MountKind::Sample {
            if secret_name.is_some()
                || endpoint.is_some()
                || prefix.is_some()
                || warehouse.is_some()
                || !sigv4.is_empty()
            {
                exn::bail!(IoError::invalid_sql(
                    "Sample mounts do not accept SECRET, ENDPOINT, PREFIX, WAREHOUSE, or SigV4 options"
                ));
            }
            let spec = SampleMountSpec::from_mount_options(
                &source,
                options
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
            )?;
            Some(spec)
        } else {
            None
        };
        let alias = alias.unwrap_or_else(|| match sample {
            Some(spec) => spec.dataset.as_str().to_owned(),
            None => infer_alias(&source),
        });
        if alias.is_empty() {
            exn::bail!(IoError::invalid_sql("Mount alias cannot be empty"));
        }
        let source = match sample {
            Some(spec) if !goose_sample::is_sample_uri(&source) || !options.is_empty() => {
                spec.uri()
            }
            _ => source,
        };
        if warehouse.is_some() && kind != MountKind::IcebergRest {
            exn::bail!(IoError::invalid_sql(
                "WAREHOUSE requires an Iceberg REST mount"
            ));
        }
        if !sigv4.is_empty() && kind != MountKind::IcebergRest {
            exn::bail!(IoError::invalid_sql(
                "SigV4 signing requires an Iceberg REST mount"
            ));
        }
        sigv4.validate()?;
        if sample.is_none() && !options.is_empty() {
            exn::bail!(IoError::invalid_sql("Unsupported mount option"));
        }
        let target = match kind {
            MountKind::Directory => {
                if endpoint.is_some() || prefix.is_some() {
                    exn::bail!(IoError::invalid_sql(
                        "Endpoint and prefix require a catalog mount"
                    ));
                }
                policy.check_read_path(&source)?;
                MountTarget::Directory
            }
            MountKind::Iceberg => {
                if endpoint.is_some() || prefix.is_some() {
                    exn::bail!(IoError::invalid_sql(
                        "Endpoint and prefix require a catalog mount"
                    ));
                }
                policy.check_read_path(&source)?;
                MountTarget::Iceberg
            }
            MountKind::IcebergRest => {
                validate_endpoint(&source, policy.http)?;
                if let Some(endpoint) = endpoint.as_deref() {
                    validate_endpoint(endpoint, policy.http)?;
                }
                MountTarget::IcebergRest {
                    endpoint,
                    prefix,
                    warehouse,
                    sigv4,
                }
            }
            MountKind::Sample => MountTarget::Sample(sample),
        };
        Ok(Self {
            alias,
            source,
            kind,
            cas_label,
            read_only: read_only || kind == MountKind::Sample,
            restricted: false,
            secret_name,
            delegated_auth: None,
            delegation: BTreeMap::new(),
            target,
            http_policy: policy.http,
        })
    }

    /// Restricts this mount to session-owned credential definitions.
    pub fn with_restricted(mut self, restricted: bool) -> Self {
        self.restricted = restricted;
        self
    }

    /// Attaches delegated caller authentication (`Passthrough` or `OidcSts`) validated
    /// against this mount's HTTP policy.
    pub fn with_delegation(
        mut self,
        auth: AuthMode,
        delegation: BTreeMap<String, String>,
    ) -> exn::Result<Self, IoError> {
        if self.kind == MountKind::Sample
            || (matches!(auth, AuthMode::Passthrough) && self.kind != MountKind::IcebergRest)
        {
            exn::bail!(IoError::invalid_sql(
                "Incompatible delegated mount authentication"
            ));
        }
        for (key, value) in &delegation {
            if key.ends_with("_uri") || key == "sts_endpoint" {
                crate::delegation::secure_url(value, self.http_policy)?;
            }
        }
        self.delegated_auth = Some(auth);
        self.delegation = delegation;
        Ok(self)
    }

    /// Indicates that this mount was created by a restricted SQL session.
    pub fn is_confined(&self) -> bool {
        self.restricted || self.http_policy == HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback
    }

    pub fn public_source(&self) -> String {
        if self.kind == MountKind::Sample {
            self.source.clone()
        } else {
            crate::redact_uri(&self.source)
        }
    }

    pub fn sample(&self) -> Option<SampleMountSpec> {
        match self.target {
            MountTarget::Sample(spec) => spec,
            _ => None,
        }
    }

    pub fn endpoint(&self) -> Option<&str> {
        match &self.target {
            MountTarget::IcebergRest { endpoint, .. } => endpoint.as_deref(),
            _ => None,
        }
    }

    pub fn prefix(&self) -> Option<&str> {
        match &self.target {
            MountTarget::IcebergRest { prefix, .. } => prefix.as_deref(),
            _ => None,
        }
    }

    pub fn check_auth(&self) -> exn::Result<(), IoError> {
        self.check_caller(None)
    }

    /// Declared catalog type label (`"cas"` when configured via `type = "cas"`, otherwise
    /// [`MountKind::as_str`]).
    pub fn catalog_type(&self) -> &'static str {
        if self.cas_label {
            "cas"
        } else {
            self.kind.as_str()
        }
    }

    /// Whether tables of this mount are published by an Iceberg catalog commit.
    pub fn is_iceberg_catalog(&self) -> bool {
        matches!(self.kind, MountKind::Iceberg | MountKind::IcebergRest)
    }

    pub fn is_delegated(&self) -> bool {
        self.delegated_auth.is_some()
    }

    /// Whether requests and table data use the AWS role that the caller assumes.
    pub fn assumes_caller_role(&self) -> bool {
        self.delegated_auth == Some(AuthMode::OidcSts)
    }

    pub fn check_caller(
        &self,
        caller: Option<&crate::auth::CallerIdentity>,
    ) -> exn::Result<(), IoError> {
        if self.is_delegated() && caller.is_none() {
            exn::bail!(IoError::auth_required(
                "Delegated authentication requires a caller identity"
            ));
        }
        Ok(())
    }

    /// Builds the remote resolver on demand. Constructing a client does not access the catalog.
    pub fn rest_client(&self, secrets: &SecretRegistry) -> exn::Result<IcebergRestClient, IoError> {
        self.rest_client_for(secrets, None)
    }

    pub fn rest_client_for(
        &self,
        secrets: &SecretRegistry,
        caller: Option<&crate::auth::CallerIdentity>,
    ) -> exn::Result<IcebergRestClient, IoError> {
        self.check_caller(caller)?;
        let MountTarget::IcebergRest {
            endpoint: rest_endpoint,
            prefix,
            warehouse,
            sigv4,
        } = &self.target
        else {
            exn::bail!(IoError::invalid_sql("Mount is not a REST catalog"));
        };
        let endpoint = rest_endpoint.as_deref().unwrap_or(&self.source);
        let restricted = self.is_confined();
        let mut client = IcebergRestClient::new(endpoint);
        if self.is_delegated() {
            let identity = caller.ok_or_else(|| {
                IoError::auth_required("Delegated authentication requires a caller identity")
            })?;
            crate::delegation::secure_url(endpoint, self.http_policy)?;
            let mount = self.clone();
            let identity_owned = identity.clone();
            let auth = if self.assumes_caller_role() {
                let auth = SigV4Auth::for_caller(sigv4, endpoint, mount, identity_owned)?;
                RestCatalogAuth::SigV4(auth)
            } else {
                RestCatalogAuth::Bearer(crate::run_io(async move {
                    mount.delegated_token(&identity_owned).await
                })?)
            };
            client = client.with_delegated_auth(auth, identity.expires);
        } else {
            let secret = match self.secret_name.as_deref() {
                Some(name) => {
                    let secret = secrets
                        .get(name)
                        .ok_or_else(|| IoError::auth_required("Mount secret is not defined"))?;
                    if restricted && !secret.is_confined() {
                        exn::bail!(IoError::access_denied(
                            "Cannot bind an operator secret to a session mount"
                        ));
                    }
                    Some(secret)
                }
                None => secrets.matching(endpoint, |secret| {
                    (!restricted || secret.is_confined())
                        && matches!(
                            secret.kind(),
                            SecretType::Bearer | SecretType::OAuth2 | SecretType::Iceberg
                        )
                }),
            };
            match secret {
                Some(secret) if matches!(secret.kind(), SecretType::S3 | SecretType::Aws) => {
                    let auth = secret.sigv4_auth(endpoint, sigv4)?;
                    client = client.with_auth(RestCatalogAuth::SigV4(auth));
                }
                _ if !sigv4.is_empty() => exn::bail!(IoError::auth_required(
                    "SigV4 signing requires a mount secret with AWS credentials"
                )),
                Some(secret) => client = client.with_auth(secret.rest_auth(endpoint)?),
                None => {}
            }
        }
        if let Some(prefix) = prefix.as_ref() {
            client = client.with_prefix(prefix);
        }
        if let Some(warehouse) = warehouse.as_ref() {
            client = client.with_warehouse(warehouse);
        }
        Ok(client.with_http_policy(self.http_policy))
    }
}

fn validate_endpoint(url: &str, policy: HttpUrlPolicy) -> exn::Result<(), IoError> {
    IcebergRestClient::new(url)
        .with_http_policy(policy)
        .validate_endpoint()
}

fn infer_alias(source: &str) -> String {
    let name = source
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(source);
    let stem = name
        .rsplit_once('.')
        .filter(|_| crate::goose_db::is_goose_location(name))
        .map_or(name, |(stem, _)| stem);
    let alias: String = stem
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' {
                ch.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    if alias.is_empty() {
        "main".into()
    } else if alias.as_bytes()[0].is_ascii_digit() {
        format!("db_{alias}")
    } else {
        alias
    }
}

fn builtin_sample_catalog() -> MountSpec {
    MountSpec {
        alias: "sample".into(),
        source: "sample://*".into(),
        kind: MountKind::Sample,
        cas_label: false,
        read_only: true,
        restricted: false,
        secret_name: None,
        delegated_auth: None,
        delegation: BTreeMap::new(),
        target: MountTarget::Sample(None),
        http_policy: HttpUrlPolicy::default(),
    }
}

/// Mount definitions are copied with the session catalog, with no external lookups.
#[derive(Clone, Debug)]
pub struct MountRegistry {
    mounts: BTreeMap<String, MountSpec>,
    sample: MountSpec,
}

impl Default for MountRegistry {
    fn default() -> Self {
        Self {
            mounts: BTreeMap::new(),
            sample: builtin_sample_catalog(),
        }
    }
}

impl MountRegistry {
    /// Resolves an explicit mount first, then the built-in read-only sample catalog.
    pub fn resolve(&self, alias: &str) -> Option<&MountSpec> {
        self.get(alias)
            .or_else(|| (alias == "sample").then_some(&self.sample))
    }

    /// Lists catalog descriptors, including the built-in when visible.
    pub fn catalogs(&self) -> impl Iterator<Item = &MountSpec> {
        self.iter()
            .chain(self.get("sample").is_none().then_some(&self.sample))
    }

    pub fn get(&self, alias: &str) -> Option<&MountSpec> {
        self.mounts.get(alias)
    }

    pub fn insert(&mut self, spec: MountSpec) -> Option<MountSpec> {
        self.mounts.insert(spec.alias.clone(), spec)
    }

    pub fn remove(&mut self, alias: &str) -> Option<MountSpec> {
        self.mounts.remove(alias)
    }

    pub fn iter(&self) -> impl Iterator<Item = &MountSpec> {
        self.mounts.values()
    }
}
