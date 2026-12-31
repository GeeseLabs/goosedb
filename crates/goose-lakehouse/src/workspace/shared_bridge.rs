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

//! Lossless conversions between `goose-io::workspace` and `goose-iceberg-workspace`.

use std::collections::BTreeSet;

use goose_iceberg_workspace as shared;
use goose_sample::SampleDataset;

use crate::workspace::AuthSpec;
use crate::workspace::CatalogSpec;
use crate::workspace::OneOrMany;
use crate::workspace::ProfileOverlay;
use crate::workspace::RemoteRoute;
use crate::workspace::SecretValue;
use crate::workspace::TableFormatSpec;
use crate::workspace::TableSpec;
use crate::workspace::ViewSpec;
use crate::workspace::WorkspaceDefaults;
use crate::workspace::WorkspaceLimits;
use crate::workspace::WorkspaceSpec;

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
