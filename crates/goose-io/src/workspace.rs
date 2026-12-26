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

use crate::mounts::MountKind;
mod auth;
pub use auth::compile_auth;
mod codec;
mod composition;
mod tooling;
mod validate;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt;
use std::path::PathBuf;

use goose_sample::SampleDataset;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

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

#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct WorkspaceSpec {
    #[serde(
        default = "codec::default_version",
        deserialize_with = "codec::version"
    )]
    #[cfg_attr(feature = "workspace-schema", schemars(extend("const" = 1)))]
    pub version: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub include: Vec<PathBuf>,
    #[serde(default)]
    pub defaults: WorkspaceDefaults,
    #[serde(default)]
    pub limits: WorkspaceLimits,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub auth: BTreeMap<String, AuthSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub catalogs: BTreeMap<String, CatalogSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tables: BTreeMap<String, TableSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub views: BTreeMap<String, ViewSpec>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub profiles: BTreeMap<String, ProfileOverlay>,
    /// Auth block names referenced exclusively by inactive `[profiles.*]` overlays
    /// after `resolve_profile` completes; skipped during routine session compilation.
    #[serde(skip)]
    pub(crate) dormant_auth: BTreeSet<String>,
}

impl PartialEq for WorkspaceSpec {
    fn eq(&self, other: &Self) -> bool {
        self.version == other.version
            && self.include == other.include
            && self.defaults == other.defaults
            && self.limits == other.limits
            && self.auth == other.auth
            && self.catalogs == other.catalogs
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
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct WorkspaceDefaults {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    #[cfg_attr(feature = "workspace-schema", schemars(skip))]
    #[serde(
        skip_serializing_if = "Option::is_none",
        deserialize_with = "codec::reject_timezone"
    )]
    pub timezone: Option<String>,
    #[cfg_attr(
        feature = "workspace-schema",
        schemars(extend("enum"=["auto","interactive","batch",null]))
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stage_execution_mode: Option<String>,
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
    #[cfg_attr(feature = "workspace-schema", schemars(range(min = 1)))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_inflight_reads: Option<u32>,
    #[cfg_attr(feature = "workspace-schema", schemars(range(min = 1)))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_cell_input_rows: Option<usize>,
    #[serde(rename = "max_cell_input", deserialize_with = "codec::byte_size_usize")]
    #[cfg_attr(
        feature = "workspace-schema",
        schemars(schema_with = "tooling::byte_size_schema")
    )]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_cell_input_bytes: Option<usize>,
    #[cfg_attr(feature = "workspace-schema", schemars(range(min = 1)))]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_recursion_depth: Option<u64>,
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
        let endpoint = endpoint.trim_end_matches('/');
        let auth = auth.filter(|name| *name != "none");
        let mut workspace = WorkspaceSpec {
            limits: self.limits.clone(),
            ..WorkspaceSpec::default()
        };
        if let Some(db) = &self.defaults.catalog
            && self
                .catalogs
                .get(db.split('.').next().unwrap_or_default())
                .and_then(CatalogSpec::remote_target)
                == Some((endpoint, auth))
        {
            workspace.defaults.catalog = Some(db.clone());
        }
        workspace.defaults.timezone = self.defaults.timezone.clone();
        workspace.defaults.stage_execution_mode = self.defaults.stage_execution_mode.clone();
        workspace.defaults.read_only = self.defaults.read_only;
        RemoteRoute {
            endpoint: endpoint.to_owned(),
            auth: auth.map(str::to_owned),
            workspace,
        }
    }

    /// Machine-readable EXPLAIN PLACEMENT output, also available through Arrow.
    pub fn placement_json(route: Option<&RemoteRoute>) -> String {
        route.map_or_else(
            || r#"{"endpoint":null}"#.to_owned(),
            |r| serde_json::to_string(r).expect("route fields are JSON values"),
        )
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

    #[doc(hidden)]
    pub fn downgrade_untrusted_writes(&mut self) {
        self.defaults.read_only = Some(true);
        for catalog in self.catalogs.values_mut() {
            match catalog {
                CatalogSpec::Iceberg { read_only, .. }
                | CatalogSpec::Directory { read_only, .. }
                | CatalogSpec::IcebergRest { read_only, .. }
                | CatalogSpec::Remote { read_only, .. } => {
                    *read_only = true;
                }
                CatalogSpec::Sample { .. } => {}
            }
        }
        for table in self.tables.values_mut() {
            table.read_only = true;
        }
    }

    pub fn parse(text: &str) -> exn::Result<Self, crate::IoError> {
        parse_str(text, WorkspaceFormat::sniff(text))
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
            if !input.base_dir.is_absolute() {
                exn::bail!(crate::IoError::invalid_sql(
                    "Expected an absolute Goosefile directory"
                ));
            }
            let mut value = codec::document(&input.dsl, WorkspaceFormat::sniff(&input.dsl))?;
            codec::infer_catalogs(&mut value);
            composition::anchor(&mut value, &input.base_dir, posture)?;
            codec::decode(value)
        } else {
            Self::parse(text)
        }
    }

    pub fn read_limits(&self) -> exn::Result<goose_vector::ReadLimits, crate::IoError> {
        let mut reads = goose_vector::ReadLimits {
            max_inflight: self
                .limits
                .max_inflight_reads
                .and_then(std::num::NonZeroU32::new),
            ..Default::default()
        };
        for catalog in self.catalogs.values() {
            if let CatalogSpec::Iceberg {
                uri,
                limits: Some(limits),
                ..
            }
            | CatalogSpec::Directory {
                uri,
                limits: Some(limits),
                ..
            }
            | CatalogSpec::IcebergRest {
                uri,
                limits: Some(limits),
                ..
            } = catalog
                && let Some(limit) = limits
                    .max_inflight_reads
                    .and_then(std::num::NonZeroU32::new)
            {
                let scope = crate::opendal_store::read_limit_scope(uri)?;
                reads
                    .stores
                    .entry(scope)
                    .and_modify(|n| *n = (*n).min(limit))
                    .or_insert(limit);
            }
        }
        Ok(reads)
    }
}
