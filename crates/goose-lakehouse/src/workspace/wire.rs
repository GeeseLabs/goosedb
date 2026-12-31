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

//! Serde wire envelopes preserving `type = "cas"` catalog tags across Goosefile round-trips.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::PathBuf;

use goose_sample::SampleDataset;
use serde::Deserialize;
use serde::Serialize;

use crate::workspace::AuthSpec;
use crate::workspace::CatalogSpec;
use crate::workspace::ProfileOverlay;
use crate::workspace::TableSpec;
use crate::workspace::ViewSpec;
use crate::workspace::WorkspaceDefaults;
use crate::workspace::WorkspaceLimits;
use crate::workspace::WorkspaceSpec;
use crate::workspace::codec;
use crate::workspace::read_only_default;

#[derive(Serialize, Deserialize)]
#[cfg_attr(feature = "workspace-schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "workspace-schema", schemars(rename = "WorkspaceSpec"))]
pub(crate) struct WireWorkspaceSpec {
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
