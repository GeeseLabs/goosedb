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

//! Goosefile. Parsing and rendering never materialize credentials.
//! Load a file under an explicit trust posture before using its resources.
//!
//! Parsing, rendering, `include` composition, relative-path anchoring, profile
//! overlay resolution, redaction, and structural diffing delegate to the shared
//! `goose-iceberg-workspace` single-source-of-truth crate while preserving
//! `goose-io`'s `IoError`, `GlobalContext`, `TrustPosture`, `LocationPolicy`,
//! and optional `schemars` schema surfaces.

mod auth;
mod codec;
mod composition;
mod tooling;
mod validate;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::path::PathBuf;

use goose_iceberg_workspace as shared;
use goose_sample::SampleDataset;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

pub use self::auth::compile_auth;
pub use self::codec::WorkspaceFormat;
pub use self::codec::parse_str;
pub use self::codec::to_string;
pub use self::composition::LoadedWorkspace;
pub use self::composition::ProfileOverlay;
pub use self::composition::ResourcePatch;
pub use self::composition::discover_in_dir;
pub use self::composition::load_from_path;
pub use self::composition::load_with_sources;
pub use self::tooling::Change;
pub use self::tooling::ChangeKind;
pub use self::tooling::WorkspaceDiff;
pub use self::tooling::diff;
#[cfg(feature = "workspace-schema")]
pub use self::tooling::json_schema;
pub use self::validate::LintWarning;
pub use self::validate::TrustPosture;
use crate::mounts::MountKind;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(from = "WireWorkspaceSpec", into = "WireWorkspaceSpec")]
pub struct WorkspaceSpec {
    pub version: u32,
    pub include: Vec<PathBuf>,
    pub defaults: WorkspaceDefaults,
    pub limits: WorkspaceLimits,
    pub auth: BTreeMap<String, AuthSpec>,
    pub catalogs: BTreeMap<String, CatalogSpec>,
    pub tables: BTreeMap<String, TableSpec>,
    pub views: BTreeMap<String, ViewSpec>,
    pub profiles: BTreeMap<String, ProfileOverlay>,
    /// Auth block names referenced exclusively by inactive `[profiles.*]` overlays
    /// after `resolve_profile` completes; skipped during routine session compilation.
    pub(crate) dormant_auth: BTreeSet<String>,
    /// Catalog names explicitly configured with `type = "cas"` (rather than `"iceberg"`).
    pub(crate) cas_catalogs: BTreeSet<String>,
}

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "workspace-schema", schemars(rename = "WorkspaceSpec"))]
struct WireWorkspaceSpec {
    #[serde(
        default = "codec::default_version",
        deserialize_with = "codec::version"
    )]
    #[cfg_attr(feature = "workspace-schema", schemars(extend("const" = 1)))]
    version: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    include: Vec<PathBuf>,
    #[serde(default)]
    defaults: WorkspaceDefaults,
    #[serde(default)]
    limits: WorkspaceLimits,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    auth: BTreeMap<String, AuthSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[cfg_attr(
        feature = "workspace-schema",
        schemars(with = "BTreeMap<String, CatalogSpec>")
    )]
    catalogs: BTreeMap<String, WireCatalogSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    tables: BTreeMap<String, TableSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    views: BTreeMap<String, ViewSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    profiles: BTreeMap<String, ProfileOverlay>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum WireCatalogSpec {
    IcebergRest {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        uri: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        warehouse: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        prefix: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        auth: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        sigv4_region: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        sigv4_service: Option<String>,
        #[serde(default = "read_only_default")]
        read_only: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        limits: Option<WorkspaceLimits>,
    },
    Cas {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        uri: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        auth: Option<String>,
        #[serde(default = "read_only_default")]
        read_only: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        limits: Option<WorkspaceLimits>,
    },
    #[serde(alias = "iceberg-s3", alias = "iceberg_s3")]
    Iceberg {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        uri: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        auth: Option<String>,
        #[serde(default = "read_only_default")]
        read_only: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        limits: Option<WorkspaceLimits>,
    },
    Directory {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        uri: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        auth: Option<String>,
        #[serde(default = "read_only_default")]
        read_only: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        limits: Option<WorkspaceLimits>,
    },
    Sample {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        dataset: SampleDataset,
        #[serde(skip_serializing_if = "Option::is_none")]
        sf: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        seed: Option<u64>,
    },
    Remote {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        endpoint: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        auth: Option<String>,
        #[serde(default = "read_only_default")]
        read_only: bool,
    },
}

impl WireCatalogSpec {
    fn into_catalog(self) -> (CatalogSpec, bool) {
        match self {
            Self::IcebergRest {
                description,
                uri,
                warehouse,
                prefix,
                auth,
                sigv4_region,
                sigv4_service,
                read_only,
                limits,
            } => (
                CatalogSpec::IcebergRest {
                    description,
                    uri,
                    warehouse,
                    prefix,
                    auth,
                    sigv4_region,
                    sigv4_service,
                    read_only,
                    limits,
                },
                false,
            ),
            Self::Cas {
                description,
                uri,
                auth,
                read_only,
                limits,
            } => (
                CatalogSpec::Iceberg {
                    description,
                    uri,
                    auth,
                    read_only,
                    limits,
                },
                true,
            ),
            Self::Iceberg {
                description,
                uri,
                auth,
                read_only,
                limits,
            } => (
                CatalogSpec::Iceberg {
                    description,
                    uri,
                    auth,
                    read_only,
                    limits,
                },
                false,
            ),
            Self::Directory {
                description,
                uri,
                auth,
                read_only,
                limits,
            } => (
                CatalogSpec::Directory {
                    description,
                    uri,
                    auth,
                    read_only,
                    limits,
                },
                false,
            ),
            Self::Sample {
                description,
                dataset,
                sf,
                seed,
            } => (
                CatalogSpec::Sample {
                    description,
                    dataset,
                    sf,
                    seed,
                },
                false,
            ),
            Self::Remote {
                description,
                endpoint,
                auth,
                read_only,
            } => (
                CatalogSpec::Remote {
                    description,
                    endpoint,
                    auth,
                    read_only,
                },
                false,
            ),
        }
    }

    fn from_catalog(catalog: CatalogSpec, is_cas: bool) -> Self {
        match catalog {
            CatalogSpec::IcebergRest {
                description,
                uri,
                warehouse,
                prefix,
                auth,
                sigv4_region,
                sigv4_service,
                read_only,
                limits,
            } => Self::IcebergRest {
                description,
                uri,
                warehouse,
                prefix,
                auth,
                sigv4_region,
                sigv4_service,
                read_only,
                limits,
            },
            CatalogSpec::Iceberg {
                description,
                uri,
                auth,
                read_only,
                limits,
            } if is_cas => Self::Cas {
                description,
                uri,
                auth,
                read_only,
                limits,
            },
            CatalogSpec::Iceberg {
                description,
                uri,
                auth,
                read_only,
                limits,
            } => Self::Iceberg {
                description,
                uri,
                auth,
                read_only,
                limits,
            },
            CatalogSpec::Directory {
                description,
                uri,
                auth,
                read_only,
                limits,
            } => Self::Directory {
                description,
                uri,
                auth,
                read_only,
                limits,
            },
            CatalogSpec::Sample {
                description,
                dataset,
                sf,
                seed,
            } => Self::Sample {
                description,
                dataset,
                sf,
                seed,
            },
            CatalogSpec::Remote {
                description,
                endpoint,
                auth,
                read_only,
            } => Self::Remote {
                description,
                endpoint,
                auth,
                read_only,
            },
        }
    }
}

impl From<WireWorkspaceSpec> for WorkspaceSpec {
    fn from(wire: WireWorkspaceSpec) -> Self {
        let mut cas_catalogs = BTreeSet::new();
        let catalogs = wire
            .catalogs
            .into_iter()
            .map(|(name, cat)| {
                let (spec, is_cas) = cat.into_catalog();
                if is_cas {
                    cas_catalogs.insert(name.clone());
                }
                (name, spec)
            })
            .collect();
        Self {
            version: wire.version,
            include: wire.include,
            defaults: wire.defaults,
            limits: wire.limits,
            auth: wire.auth,
            catalogs,
            tables: wire.tables,
            views: wire.views,
            profiles: wire.profiles,
            dormant_auth: BTreeSet::new(),
            cas_catalogs,
        }
    }
}

impl From<WorkspaceSpec> for WireWorkspaceSpec {
    fn from(spec: WorkspaceSpec) -> Self {
        let cas = &spec.cas_catalogs;
        let catalogs = spec
            .catalogs
            .into_iter()
            .map(|(name, cat)| {
                let is_cas = cas.contains(&name);
                (name, WireCatalogSpec::from_catalog(cat, is_cas))
            })
            .collect();
        Self {
            version: spec.version,
            include: spec.include,
            defaults: spec.defaults,
            limits: spec.limits,
            auth: spec.auth,
            catalogs,
            tables: spec.tables,
            views: spec.views,
            profiles: spec.profiles,
        }
    }
}

impl PartialEq for WorkspaceSpec {
    fn eq(&self, other: &Self) -> bool {
        self.version == other.version
            && self.include == other.include
            && self.defaults == other.defaults
            && self.limits == other.limits
            && self.auth == other.auth
            && self.catalogs == other.catalogs
            && self.cas_catalogs == other.cas_catalogs
            && self.tables == other.tables
            && self.views == other.views
            && self.profiles == other.profiles
    }
}

impl Default for WorkspaceSpec {
    fn default() -> Self {
        Self {
            version: 1,
            include: Vec::new(),
            defaults: WorkspaceDefaults::default(),
            limits: WorkspaceLimits::default(),
            auth: BTreeMap::new(),
            catalogs: BTreeMap::new(),
            tables: BTreeMap::new(),
            views: BTreeMap::new(),
            profiles: BTreeMap::new(),
            dormant_auth: BTreeSet::new(),
            cas_catalogs: BTreeSet::new(),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct WorkspaceDefaults {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub read_only: Option<bool>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct WorkspaceLimits {
    #[serde(
        rename = "timeout",
        deserialize_with = "codec::duration_ms",
        serialize_with = "codec::serialize_duration_ms"
    )]
    #[cfg_attr(
        feature = "workspace-schema",
        schemars(schema_with = "tooling::duration_ms_schema")
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
    #[serde(rename = "max_scan", deserialize_with = "codec::byte_size")]
    #[cfg_attr(
        feature = "workspace-schema",
        schemars(schema_with = "tooling::byte_size_schema")
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_scan_bytes: Option<u64>,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SecretValue {
    Env(String),
    File(PathBuf),
    Literal(String),
}

impl fmt::Debug for SecretValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Env(key) => f.debug_tuple("Env").field(key).finish(),
            Self::File(path) => f.debug_tuple("File").field(path).finish(),
            Self::Literal(_) => f.write_str("Literal(***)"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthSpec {
    S3 {
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        internal: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        region: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        url_style: Option<String>,
        access_key_id: SecretValue,
        secret_access_key: SecretValue,
        #[serde(skip_serializing_if = "Option::is_none")]
        session_token: Option<SecretValue>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
    AwsChain {
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        internal: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        profile: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        region: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
    OidcSts {
        role_arn: String,
        region: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        sts_endpoint: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        role_session_name: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        session_policy: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
    Gcs {
        #[serde(skip_serializing_if = "Option::is_none")]
        credential_file: Option<PathBuf>,
        #[serde(skip_serializing_if = "Option::is_none")]
        token: Option<SecretValue>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
    Azure {
        account_name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        endpoint: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        sas_token: Option<SecretValue>,
        #[serde(skip_serializing_if = "Option::is_none")]
        access_key: Option<SecretValue>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
    Bearer {
        token: SecretValue,
    },
    #[serde(rename = "oauth2")]
    OAuth2 {
        token_url: String,
        client_id: SecretValue,
        client_secret: SecretValue,
        #[serde(skip_serializing_if = "Option::is_none")]
        audience: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
    Passthrough {
        #[serde(skip_serializing_if = "Option::is_none")]
        token_exchange_uri: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        audience: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        scope: Option<String>,
    },
}

fn read_only_default() -> bool {
    true
}

fn hive_partitioning_default() -> bool {
    true
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum CatalogSpec {
    IcebergRest {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        uri: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        warehouse: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        prefix: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        auth: Option<String>,
        /// AWS region that signs requests. Defaults to the region in the endpoint's host name,
        /// then to the region of `auth`.
        #[serde(skip_serializing_if = "Option::is_none")]
        sigv4_region: Option<String>,
        /// AWS service that signs requests, such as `s3tables` or `glue`. Defaults to the
        /// service in the endpoint's host name, then to `execute-api`.
        #[serde(skip_serializing_if = "Option::is_none")]
        sigv4_service: Option<String>,
        #[serde(default = "read_only_default")]
        read_only: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        limits: Option<WorkspaceLimits>,
    },
    #[serde(alias = "cas", alias = "iceberg-s3", alias = "iceberg_s3")]
    Iceberg {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        uri: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        auth: Option<String>,
        #[serde(default = "read_only_default")]
        read_only: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        limits: Option<WorkspaceLimits>,
    },
    Directory {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        uri: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        auth: Option<String>,
        #[serde(default = "read_only_default")]
        read_only: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        limits: Option<WorkspaceLimits>,
    },
    Sample {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        #[cfg_attr(
            feature = "workspace-schema",
            schemars(schema_with = "tooling::dataset_schema")
        )]
        dataset: SampleDataset,
        #[cfg_attr(feature = "workspace-schema", schemars(range(min = 0, max = 1000)))]
        #[serde(skip_serializing_if = "Option::is_none")]
        sf: Option<f64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        seed: Option<u64>,
    },
    Remote {
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        endpoint: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        auth: Option<String>,
        #[serde(default = "read_only_default")]
        read_only: bool,
    },
}

impl AuthSpec {
    pub fn has_scope(&self) -> bool {
        match self {
            Self::S3 { scope, .. }
            | Self::AwsChain { scope, .. }
            | Self::OidcSts { scope, .. }
            | Self::Gcs { scope, .. }
            | Self::Azure { scope, .. }
            | Self::OAuth2 { scope, .. }
            | Self::Passthrough { scope, .. } => scope.is_some(),
            Self::Bearer { .. } => false,
        }
    }
}

impl CatalogSpec {
    pub fn is_read_only(&self) -> bool {
        match self {
            Self::IcebergRest { read_only, .. }
            | Self::Iceberg { read_only, .. }
            | Self::Directory { read_only, .. }
            | Self::Remote { read_only, .. } => *read_only,
            Self::Sample { .. } => true,
        }
    }

    pub fn auth(&self) -> Option<&str> {
        match self {
            Self::IcebergRest { auth, .. }
            | Self::Iceberg { auth, .. }
            | Self::Directory { auth, .. }
            | Self::Remote { auth, .. } => auth.as_deref().filter(|name| *name != "none"),
            Self::Sample { .. } => None,
        }
    }

    pub fn remote_target(&self) -> Option<(&str, Option<&str>)> {
        match self {
            Self::Remote { endpoint, auth, .. } => Some((
                endpoint.trim_end_matches('/'),
                auth.as_deref().filter(|name| *name != "none"),
            )),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(untagged)]
pub enum OneOrMany<T> {
    One(T),
    Many(#[cfg_attr(feature = "workspace-schema", schemars(length(min = 1)))] Vec<T>),
}

impl<T> AsRef<[T]> for OneOrMany<T> {
    fn as_ref(&self) -> &[T] {
        match self {
            Self::One(item) => std::slice::from_ref(item),
            Self::Many(items) => items,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct TableSpec {
    pub uri: OneOrMany<String>,
    #[serde(default, deserialize_with = "codec::table_format")]
    #[cfg_attr(
        feature = "workspace-schema",
        schemars(schema_with = "tooling::format_schema")
    )]
    pub format: TableFormatSpec,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth: Option<String>,
    #[serde(default = "read_only_default")]
    pub read_only: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limits: Option<WorkspaceLimits>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum TableFormatSpec {
    #[default]
    Auto,
    Parquet {
        #[serde(default = "hive_partitioning_default")]
        hive_partitioning: bool,
    },
    Csv {
        #[serde(skip_serializing_if = "Option::is_none")]
        delimiter: Option<char>,
        #[serde(skip_serializing_if = "Option::is_none")]
        header: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        compression: Option<String>,
    },
    Tsv {
        #[serde(skip_serializing_if = "Option::is_none")]
        header: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        compression: Option<String>,
    },
    Jsonl {
        #[serde(skip_serializing_if = "Option::is_none")]
        compression: Option<String>,
    },
    Avro,
    Iceberg {
        #[serde(skip_serializing_if = "Option::is_none")]
        snapshot_id: Option<i64>,
    },
    Goose,
    Plugin {
        driver: String,
        #[serde(default)]
        options: BTreeMap<String, Value>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ViewSpec {
    pub sql: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// Client-side projection forwarded to a remote coordinator.
/// Host credentials, local mounts, and unrelated catalogs are never forwarded.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RemoteRoute {
    pub endpoint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<String>,
    pub workspace: WorkspaceSpec,
}

impl WorkspaceSpec {
    pub fn remote_route(&self, endpoint: &str, auth: Option<&str>) -> RemoteRoute {
        shared::WorkspaceSpec::from(self)
            .remote_route(endpoint, auth)
            .into()
    }

    /// Machine-readable EXPLAIN PLACEMENT output, also available through Arrow.
    pub fn placement_json(route: Option<&RemoteRoute>) -> String {
        let shared_route = route.map(shared::RemoteRoute::from);
        shared::WorkspaceSpec::placement_json(shared_route.as_ref())
    }
}

pub fn scalar_text(value: &Value) -> exn::Result<String, crate::IoError> {
    match value {
        Value::String(s) => Ok(s.clone()),
        Value::Bool(_) | Value::Number(_) => Ok(value.to_string()),
        Value::Array(v)
            if v.iter()
                .all(|i| matches!(i, Value::String(_) | Value::Bool(_) | Value::Number(_))) =>
        {
            Ok(value.to_string())
        }
        _ => exn::bail!(crate::IoError::invalid_sql("Expected a workspace scalar")),
    }
}

impl CatalogSpec {
    pub fn from_location(
        kind: crate::mounts::MountKind,
        uri: String,
    ) -> exn::Result<Self, crate::IoError> {
        let kind = match kind {
            MountKind::Directory => "directory",
            MountKind::Iceberg => "iceberg",
            MountKind::IcebergRest => "iceberg_rest",
            MountKind::Sample => {
                let sample = goose_sample::SampleMountSpec::from_uri(&uri)?;
                return Ok(Self::Sample {
                    description: None,
                    dataset: sample.dataset,
                    sf: Some(sample.scale_factor),
                    seed: Some(sample.seed),
                });
            }
        };
        serde_json::from_value(serde_json::json!({"type":kind,"uri":uri,"read_only":false}))
            .map_err(|_| crate::IoError::invalid_sql("Invalid catalog location").into())
    }
}

impl WorkspaceSpec {
    /// Validates that every active `[auth.*]` profile resolves its credentials.
    ///
    /// Auth blocks reserved exclusively for inactive `[profiles.*]` overlays stay dormant
    /// unless that profile is selected; standalone and referenced auth blocks are validated.
    pub fn validate_all_auth(&self, posture: TrustPosture) -> exn::Result<(), crate::IoError> {
        for (name, auth) in &self.auth {
            if !self.is_auth_active(name, auth) {
                continue;
            }
            auth::compile_auth(name, auth, &posture)?;
        }
        Ok(())
    }

    /// Returns true when an `[auth.<name>]` entry should be compiled for this resolved
    /// workspace.
    ///
    /// Auth blocks reserved exclusively for inactive `[profiles.*]` overlays stay dormant
    /// so local execution does not require unselected profile credentials, while explicitly
    /// referenced, scoped, and ambient object-store auth blocks remain active.
    pub fn is_auth_active(&self, name: &str, auth: &AuthSpec) -> bool {
        auth.has_scope()
            || self.catalogs.values().any(|c| c.auth() == Some(name))
            || self
                .tables
                .values()
                .any(|t| t.auth.as_deref() == Some(name))
            || !self.dormant_auth.contains(name)
    }

    /// Returns true when `[catalogs.<name>]` was declared with `type = "cas"`.
    pub fn is_cas_catalog(&self, name: &str) -> bool {
        self.cas_catalogs.contains(name)
            && matches!(self.catalogs.get(name), Some(CatalogSpec::Iceberg { .. }))
    }

    /// Forces every catalog and table in this workspace specification to read-only mode.
    pub fn downgrade_untrusted_writes(&mut self) {
        let mut shared_spec = shared::WorkspaceSpec::from(&*self);
        shared_spec.downgrade_untrusted_writes();
        let dormant = std::mem::take(&mut self.dormant_auth);
        let cas = std::mem::take(&mut self.cas_catalogs);
        *self = WorkspaceSpec::from(shared_spec);
        self.dormant_auth = dormant;
        self.cas_catalogs = cas;
    }

    pub fn parse(text: &str) -> exn::Result<Self, crate::IoError> {
        let mut spec = shared::parse_embedded_or_wire(text)
            .map(Self::from)
            .map_err(|err| codec::map_workspace_error(err, None))?;
        spec.cas_catalogs =
            codec::extract_cas_catalogs_from_text(text, WorkspaceFormat::sniff(text));
        spec.cas_catalogs
            .retain(|name| matches!(spec.catalogs.get(name), Some(CatalogSpec::Iceberg { .. })));
        Ok(spec)
    }

    /// File callers of the embedded C ABI supply the source and its directory together.
    pub fn parse_embedded(text: &str, posture: &TrustPosture) -> exn::Result<Self, crate::IoError> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct FileInput {
            dsl: String,
            base_dir: PathBuf,
        }
        if let Ok(input) = serde_json::from_str::<FileInput>(text) {
            let mut spec = shared::parse_embedded_with_base_dir(
                &input.dsl,
                &input.base_dir,
                matches!(posture, TrustPosture::UntrustedProject { .. }),
            )
            .map(Self::from)
            .map_err(|err| codec::map_workspace_error(err, Some(posture)))?;
            spec.cas_catalogs = codec::extract_cas_catalogs_from_text(
                &input.dsl,
                WorkspaceFormat::sniff(&input.dsl),
            );
            spec.cas_catalogs.retain(|name| {
                matches!(spec.catalogs.get(name), Some(CatalogSpec::Iceberg { .. }))
            });
            Ok(spec)
        } else {
            Self::parse(text)
        }
    }
}

// ---------------------------------------------------------------------------
// Lossless conversions between `goose-io::workspace` and `goose-iceberg-workspace`
// ---------------------------------------------------------------------------

impl From<&WorkspaceDefaults> for shared::WorkspaceDefaults {
    fn from(v: &WorkspaceDefaults) -> Self {
        Self {
            catalog: v.catalog.clone(),
            read_only: v.read_only,
        }
    }
}

impl From<shared::WorkspaceDefaults> for WorkspaceDefaults {
    fn from(v: shared::WorkspaceDefaults) -> Self {
        Self {
            catalog: v.catalog,
            read_only: v.read_only,
        }
    }
}

impl From<&WorkspaceLimits> for shared::WorkspaceLimits {
    fn from(v: &WorkspaceLimits) -> Self {
        Self {
            timeout_ms: v.timeout_ms,
            max_scan_bytes: v.max_scan_bytes,
        }
    }
}

impl From<shared::WorkspaceLimits> for WorkspaceLimits {
    fn from(v: shared::WorkspaceLimits) -> Self {
        Self {
            timeout_ms: v.timeout_ms,
            max_scan_bytes: v.max_scan_bytes,
        }
    }
}

impl From<&SecretValue> for shared::SecretValue {
    fn from(v: &SecretValue) -> Self {
        match v {
            SecretValue::Env(k) => Self::Env(k.clone()),
            SecretValue::File(p) => Self::File(p.clone()),
            SecretValue::Literal(s) => Self::Literal(s.clone()),
        }
    }
}

impl From<shared::SecretValue> for SecretValue {
    fn from(v: shared::SecretValue) -> Self {
        match v {
            shared::SecretValue::Env(k) => Self::Env(k),
            shared::SecretValue::File(p) => Self::File(p),
            shared::SecretValue::Literal(s) => Self::Literal(s),
        }
    }
}

impl From<&AuthSpec> for shared::AuthSpec {
    fn from(v: &AuthSpec) -> Self {
        match v {
            AuthSpec::S3 {
                internal,
                region,
                endpoint,
                url_style,
                access_key_id,
                secret_access_key,
                session_token,
                scope,
            } => Self::S3 {
                internal: *internal,
                region: region.clone(),
                endpoint: endpoint.clone(),
                url_style: url_style.clone(),
                access_key_id: access_key_id.into(),
                secret_access_key: secret_access_key.into(),
                session_token: session_token.as_ref().map(Into::into),
                scope: scope.clone(),
            },
            AuthSpec::AwsChain {
                internal,
                profile,
                region,
                endpoint,
                scope,
            } => Self::AwsChain {
                internal: *internal,
                profile: profile.clone(),
                region: region.clone(),
                endpoint: endpoint.clone(),
                scope: scope.clone(),
            },
            AuthSpec::OidcSts {
                role_arn,
                region,
                sts_endpoint,
                role_session_name,
                session_policy,
                scope,
            } => Self::OidcSts {
                role_arn: role_arn.clone(),
                region: region.clone(),
                sts_endpoint: sts_endpoint.clone(),
                role_session_name: role_session_name.clone(),
                session_policy: session_policy.clone(),
                scope: scope.clone(),
            },
            AuthSpec::Gcs {
                credential_file,
                token,
                scope,
            } => Self::Gcs {
                credential_file: credential_file.clone(),
                token: token.as_ref().map(Into::into),
                scope: scope.clone(),
            },
            AuthSpec::Azure {
                account_name,
                endpoint,
                sas_token,
                access_key,
                scope,
            } => Self::Azure {
                account_name: account_name.clone(),
                endpoint: endpoint.clone(),
                sas_token: sas_token.as_ref().map(Into::into),
                access_key: access_key.as_ref().map(Into::into),
                scope: scope.clone(),
            },
            AuthSpec::Bearer { token } => Self::Bearer {
                token: token.into(),
            },
            AuthSpec::OAuth2 {
                token_url,
                client_id,
                client_secret,
                audience,
                scope,
            } => Self::OAuth2 {
                token_url: token_url.clone(),
                client_id: client_id.into(),
                client_secret: client_secret.into(),
                audience: audience.clone(),
                scope: scope.clone(),
            },
            AuthSpec::Passthrough {
                token_exchange_uri,
                audience,
                scope,
            } => Self::Passthrough {
                token_exchange_uri: token_exchange_uri.clone(),
                audience: audience.clone(),
                scope: scope.clone(),
            },
        }
    }
}

impl From<shared::AuthSpec> for AuthSpec {
    fn from(v: shared::AuthSpec) -> Self {
        match v {
            shared::AuthSpec::S3 {
                internal,
                region,
                endpoint,
                url_style,
                access_key_id,
                secret_access_key,
                session_token,
                scope,
            } => Self::S3 {
                internal,
                region,
                endpoint,
                url_style,
                access_key_id: access_key_id.into(),
                secret_access_key: secret_access_key.into(),
                session_token: session_token.map(Into::into),
                scope,
            },
            shared::AuthSpec::AwsChain {
                internal,
                profile,
                region,
                endpoint,
                scope,
            } => Self::AwsChain {
                internal,
                profile,
                region,
                endpoint,
                scope,
            },
            shared::AuthSpec::OidcSts {
                role_arn,
                region,
                sts_endpoint,
                role_session_name,
                session_policy,
                scope,
            } => Self::OidcSts {
                role_arn,
                region,
                sts_endpoint,
                role_session_name,
                session_policy,
                scope,
            },
            shared::AuthSpec::Gcs {
                credential_file,
                token,
                scope,
            } => Self::Gcs {
                credential_file,
                token: token.map(Into::into),
                scope,
            },
            shared::AuthSpec::Azure {
                account_name,
                endpoint,
                sas_token,
                access_key,
                scope,
            } => Self::Azure {
                account_name,
                endpoint,
                sas_token: sas_token.map(Into::into),
                access_key: access_key.map(Into::into),
                scope,
            },
            shared::AuthSpec::Bearer { token } => Self::Bearer {
                token: token.into(),
            },
            shared::AuthSpec::OAuth2 {
                token_url,
                client_id,
                client_secret,
                audience,
                scope,
            } => Self::OAuth2 {
                token_url,
                client_id: client_id.into(),
                client_secret: client_secret.into(),
                audience,
                scope,
            },
            shared::AuthSpec::Passthrough {
                token_exchange_uri,
                audience,
                scope,
            } => Self::Passthrough {
                token_exchange_uri,
                audience,
                scope,
            },
        }
    }
}

fn to_shared_dataset(dataset: SampleDataset) -> shared::SampleDataset {
    match dataset {
        SampleDataset::Tpch => shared::SampleDataset::Tpch,
        SampleDataset::Telemetry => shared::SampleDataset::Telemetry,
        SampleDataset::Market => shared::SampleDataset::Market,
    }
}

fn from_shared_dataset(dataset: shared::SampleDataset) -> SampleDataset {
    match dataset {
        shared::SampleDataset::Tpch => SampleDataset::Tpch,
        shared::SampleDataset::Telemetry => SampleDataset::Telemetry,
        shared::SampleDataset::Market => SampleDataset::Market,
    }
}

impl From<&CatalogSpec> for shared::CatalogSpec {
    fn from(v: &CatalogSpec) -> Self {
        match v {
            CatalogSpec::IcebergRest {
                description,
                uri,
                warehouse,
                prefix,
                auth,
                sigv4_region,
                sigv4_service,
                read_only,
                limits,
            } => Self::IcebergRest {
                description: description.clone(),
                uri: uri.clone(),
                warehouse: warehouse.clone(),
                prefix: prefix.clone(),
                auth: auth.clone(),
                sigv4_region: sigv4_region.clone(),
                sigv4_service: sigv4_service.clone(),
                read_only: *read_only,
                limits: limits.as_ref().map(Into::into),
            },
            CatalogSpec::Iceberg {
                description,
                uri,
                auth,
                read_only,
                limits,
            } => Self::Iceberg {
                description: description.clone(),
                uri: uri.clone(),
                auth: auth.clone(),
                read_only: *read_only,
                limits: limits.as_ref().map(Into::into),
            },
            CatalogSpec::Directory {
                description,
                uri,
                auth,
                read_only,
                limits,
            } => Self::Directory {
                description: description.clone(),
                uri: uri.clone(),
                auth: auth.clone(),
                read_only: *read_only,
                limits: limits.as_ref().map(Into::into),
            },
            CatalogSpec::Sample {
                description,
                dataset,
                sf,
                seed,
            } => Self::Sample {
                description: description.clone(),
                dataset: to_shared_dataset(*dataset),
                sf: *sf,
                seed: *seed,
            },
            CatalogSpec::Remote {
                description,
                endpoint,
                auth,
                read_only,
            } => Self::Remote {
                description: description.clone(),
                endpoint: endpoint.clone(),
                auth: auth.clone(),
                read_only: *read_only,
            },
        }
    }
}

impl From<shared::CatalogSpec> for CatalogSpec {
    fn from(v: shared::CatalogSpec) -> Self {
        match v {
            shared::CatalogSpec::IcebergRest {
                description,
                uri,
                warehouse,
                prefix,
                auth,
                sigv4_region,
                sigv4_service,
                read_only,
                limits,
            } => Self::IcebergRest {
                description,
                uri,
                warehouse,
                prefix,
                auth,
                sigv4_region,
                sigv4_service,
                read_only,
                limits: limits.map(Into::into),
            },
            shared::CatalogSpec::Iceberg {
                description,
                uri,
                auth,
                read_only,
                limits,
            } => Self::Iceberg {
                description,
                uri,
                auth,
                read_only,
                limits: limits.map(Into::into),
            },
            shared::CatalogSpec::Directory {
                description,
                uri,
                auth,
                read_only,
                limits,
            } => Self::Directory {
                description,
                uri,
                auth,
                read_only,
                limits: limits.map(Into::into),
            },
            shared::CatalogSpec::Sample {
                description,
                dataset,
                sf,
                seed,
            } => Self::Sample {
                description,
                dataset: from_shared_dataset(dataset),
                sf,
                seed,
            },
            shared::CatalogSpec::Remote {
                description,
                endpoint,
                auth,
                read_only,
            } => Self::Remote {
                description,
                endpoint,
                auth,
                read_only,
            },
        }
    }
}

impl<T: Clone> From<&OneOrMany<T>> for shared::OneOrMany<T> {
    fn from(v: &OneOrMany<T>) -> Self {
        match v {
            OneOrMany::One(x) => Self::One(x.clone()),
            OneOrMany::Many(xs) => Self::Many(xs.clone()),
        }
    }
}

impl<T> From<shared::OneOrMany<T>> for OneOrMany<T> {
    fn from(v: shared::OneOrMany<T>) -> Self {
        match v {
            shared::OneOrMany::One(x) => Self::One(x),
            shared::OneOrMany::Many(xs) => Self::Many(xs),
        }
    }
}

impl From<&TableFormatSpec> for shared::TableFormatSpec {
    fn from(v: &TableFormatSpec) -> Self {
        match v {
            TableFormatSpec::Auto => Self::Auto,
            TableFormatSpec::Parquet { hive_partitioning } => Self::Parquet {
                hive_partitioning: *hive_partitioning,
            },
            TableFormatSpec::Csv {
                delimiter,
                header,
                compression,
            } => Self::Csv {
                delimiter: *delimiter,
                header: *header,
                compression: compression.clone(),
            },
            TableFormatSpec::Tsv {
                header,
                compression,
            } => Self::Tsv {
                header: *header,
                compression: compression.clone(),
            },
            TableFormatSpec::Jsonl { compression } => Self::Jsonl {
                compression: compression.clone(),
            },
            TableFormatSpec::Avro => Self::Avro,
            TableFormatSpec::Iceberg { snapshot_id } => Self::Iceberg {
                snapshot_id: *snapshot_id,
            },
            TableFormatSpec::Goose => Self::Goose,
            TableFormatSpec::Plugin { driver, options } => Self::Plugin {
                driver: driver.clone(),
                options: options.clone(),
            },
        }
    }
}

impl From<shared::TableFormatSpec> for TableFormatSpec {
    fn from(v: shared::TableFormatSpec) -> Self {
        match v {
            shared::TableFormatSpec::Auto => Self::Auto,
            shared::TableFormatSpec::Parquet { hive_partitioning } => {
                Self::Parquet { hive_partitioning }
            }
            shared::TableFormatSpec::Csv {
                delimiter,
                header,
                compression,
            } => Self::Csv {
                delimiter,
                header,
                compression,
            },
            shared::TableFormatSpec::Tsv {
                header,
                compression,
            } => Self::Tsv {
                header,
                compression,
            },
            shared::TableFormatSpec::Jsonl { compression } => Self::Jsonl { compression },
            shared::TableFormatSpec::Avro => Self::Avro,
            shared::TableFormatSpec::Iceberg { snapshot_id } => Self::Iceberg { snapshot_id },
            shared::TableFormatSpec::Goose => Self::Goose,
            shared::TableFormatSpec::Plugin { driver, options } => Self::Plugin { driver, options },
        }
    }
}

impl From<&TableSpec> for shared::TableSpec {
    fn from(v: &TableSpec) -> Self {
        Self {
            uri: (&v.uri).into(),
            format: (&v.format).into(),
            auth: v.auth.clone(),
            read_only: v.read_only,
            limits: v.limits.as_ref().map(Into::into),
            description: v.description.clone(),
        }
    }
}

impl From<shared::TableSpec> for TableSpec {
    fn from(v: shared::TableSpec) -> Self {
        Self {
            uri: v.uri.into(),
            format: v.format.into(),
            auth: v.auth,
            read_only: v.read_only,
            limits: v.limits.map(Into::into),
            description: v.description,
        }
    }
}

impl From<&ViewSpec> for shared::ViewSpec {
    fn from(v: &ViewSpec) -> Self {
        Self {
            sql: v.sql.clone(),
            description: v.description.clone(),
        }
    }
}

impl From<shared::ViewSpec> for ViewSpec {
    fn from(v: shared::ViewSpec) -> Self {
        Self {
            sql: v.sql,
            description: v.description,
        }
    }
}

impl From<&ProfileOverlay> for shared::ProfileOverlay {
    fn from(v: &ProfileOverlay) -> Self {
        Self {
            defaults: (&v.defaults).into(),
            limits: (&v.limits).into(),
            auth: v.auth.clone(),
            catalogs: v.catalogs.clone(),
            tables: v.tables.clone(),
            views: v.views.clone(),
        }
    }
}

impl From<shared::ProfileOverlay> for ProfileOverlay {
    fn from(v: shared::ProfileOverlay) -> Self {
        Self {
            defaults: v.defaults.into(),
            limits: v.limits.into(),
            auth: v.auth,
            catalogs: v.catalogs,
            tables: v.tables,
            views: v.views,
        }
    }
}

impl From<&WorkspaceSpec> for shared::WorkspaceSpec {
    fn from(v: &WorkspaceSpec) -> Self {
        let mut out = Self::default();
        out.version = v.version;
        out.include = v.include.clone();
        out.defaults = (&v.defaults).into();
        out.limits = (&v.limits).into();
        out.auth = v.auth.iter().map(|(k, a)| (k.clone(), a.into())).collect();
        out.catalogs = v
            .catalogs
            .iter()
            .map(|(k, c)| (k.clone(), c.into()))
            .collect();
        out.tables = v
            .tables
            .iter()
            .map(|(k, t)| (k.clone(), t.into()))
            .collect();
        out.views = v
            .views
            .iter()
            .map(|(k, view)| (k.clone(), view.into()))
            .collect();
        out.profiles = v
            .profiles
            .iter()
            .map(|(k, p)| (k.clone(), p.into()))
            .collect();
        out
    }
}

impl From<shared::WorkspaceSpec> for WorkspaceSpec {
    fn from(v: shared::WorkspaceSpec) -> Self {
        let dormant_auth = v.dormant_auth().clone();
        Self {
            version: v.version,
            include: v.include,
            defaults: v.defaults.into(),
            limits: v.limits.into(),
            auth: v.auth.into_iter().map(|(k, a)| (k, a.into())).collect(),
            catalogs: v.catalogs.into_iter().map(|(k, c)| (k, c.into())).collect(),
            tables: v.tables.into_iter().map(|(k, t)| (k, t.into())).collect(),
            views: v
                .views
                .into_iter()
                .map(|(k, view)| (k, view.into()))
                .collect(),
            profiles: v.profiles.into_iter().map(|(k, p)| (k, p.into())).collect(),
            dormant_auth,
            cas_catalogs: BTreeSet::new(),
        }
    }
}

impl From<&RemoteRoute> for shared::RemoteRoute {
    fn from(v: &RemoteRoute) -> Self {
        Self {
            endpoint: v.endpoint.clone(),
            auth: v.auth.clone(),
            workspace: (&v.workspace).into(),
        }
    }
}

impl From<shared::RemoteRoute> for RemoteRoute {
    fn from(v: shared::RemoteRoute) -> Self {
        Self {
            endpoint: v.endpoint,
            auth: v.auth,
            workspace: v.workspace.into(),
        }
    }
}
