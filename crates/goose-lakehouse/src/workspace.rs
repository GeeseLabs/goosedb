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

mod auth_spec;
mod codec;
mod composition;
pub(crate) mod delegation;
pub mod governance;
pub mod mounts;
pub mod secrets;
mod shared_bridge;
pub(crate) mod sigv4;
mod tooling;
mod validate;
mod wire;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::path::PathBuf;

use goose_iceberg_workspace as shared;
use goose_sample::SampleDataset;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

pub use self::auth_spec::compile_auth;
pub use self::auth_spec::compile_auth_for_host;
pub use self::codec::WorkspaceFormat;
pub use self::codec::parse_str;
pub use self::codec::to_string;
pub use self::composition::LoadedWorkspace;
pub use self::composition::ProfileOverlay;
pub use self::composition::ResourcePatch;
pub use self::composition::discover_in_dir;
pub use self::composition::discover_in_dir_for_host;
pub use self::composition::load_from_path;
pub use self::composition::load_from_path_for_host;
pub use self::composition::load_with_sources;
pub use self::composition::load_with_sources_for_host;
pub use self::tooling::Change;
pub use self::tooling::ChangeKind;
pub use self::tooling::WorkspaceDiff;
pub use self::tooling::diff;
#[cfg(feature = "workspace-schema")]
pub use self::tooling::json_schema;
pub use self::validate::LintWarning;
pub use self::validate::TrustPosture;
use crate::mounts::MountKind;

pub(crate) fn default_host() -> std::sync::Arc<goose_ir::GlobalContext> {
    crate::object_store::default_host()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(from = "wire::WireWorkspaceSpec", into = "wire::WireWorkspaceSpec")]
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

impl WorkspaceLimits {
    /// Returns the numeric execution ceilings configured on this workspace.
    pub const fn execution_limits(&self) -> goose_ir::ExecutionLimits {
        goose_ir::ExecutionLimits {
            max_scan_bytes: self.max_scan_bytes,
            max_memory_bytes: None,
            timeout_ms: self.timeout_ms,
            max_recursion_depth: None,
        }
    }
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

pub(crate) fn read_only_default() -> bool {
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
            auth_spec::compile_auth(name, auth, &posture)?;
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
