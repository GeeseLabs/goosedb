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

use std::path::Component;
use std::path::Path;
use std::path::PathBuf;

use super::AuthSpec;
use super::CatalogSpec;
use super::SecretValue;
use super::TableFormatSpec;
use super::WorkspaceLimits;
use super::WorkspaceSpec;
use crate::IoError;
use crate::LocalPathPolicy;
use crate::LocationPolicy;
use crate::aws_credentials::sigv4::SigV4Scope;
use crate::mounts::MountRegistry;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TrustPosture {
    UntrustedProject { root: PathBuf },
    TrustedHost,
    RemoteUntrusted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LintWarning {
    pub path: String,
    pub message: String,
}

pub(super) fn trust_required(reason: &str) -> IoError {
    IoError::access_denied(format!(
        "{reason}. Review the Goosefile, then select it explicitly with -w or pass --no-workspace to ignore it"
    ))
}

impl TrustPosture {
    pub(super) fn check_document(&self, path: &Path) -> exn::Result<(), IoError> {
        if let Self::UntrustedProject { root } = self {
            check_project_path(root, path)?;
        }
        Ok(())
    }
}

fn has_parent_dir_segment(path: &Path) -> bool {
    if path.components().any(|part| part == Component::ParentDir) {
        return true;
    }
    // Windows verbatim (`\\?\`) paths disable Rust's normal `..` and `/` component parsing,
    // surfacing `sub/../data` inside `Component::Normal` before `std::path::absolute` collapses it.
    #[cfg(windows)]
    if let Some(raw) = path.to_str()
        && let Some(rest) = raw.strip_prefix(r"\\?\")
        && rest.split(['/', '\\']).any(|seg| seg == "..")
    {
        return true;
    }
    false
}

fn check_project_path(root: &Path, path: &Path) -> exn::Result<(), IoError> {
    let denied = || trust_required("Project paths must stay inside the project root");
    if has_parent_dir_segment(path) {
        exn::bail!(denied());
    }
    let root = LocalPathPolicy::resolve_path(root).map_err(|_| denied())?;
    LocationPolicy::confined(vec![root])
        .local
        .check_path(path)
        .map_err(|_| denied().into())
}

impl WorkspaceLimits {
    fn validate(&self) -> exn::Result<(), IoError> {
        if self.timeout_ms == Some(0)
            || self.max_scan_bytes == Some(0)
            || self.max_inflight_reads == Some(0)
            || self.max_cell_input_rows == Some(0)
            || self.max_cell_input_bytes == Some(0)
            || self.max_recursion_depth == Some(0)
        {
            exn::bail!(IoError::invalid_sql(
                "Workspace and source limits must be positive"
            ));
        }
        Ok(())
    }
}

impl AuthSpec {
    pub fn contains_literal(&self) -> bool {
        self.secrets()
            .into_iter()
            .flatten()
            .any(|s| matches!(s, SecretValue::Literal(_)))
    }

    fn is_aws(&self) -> bool {
        matches!(
            self,
            Self::S3 { .. } | Self::AwsChain { .. } | Self::OidcSts { .. }
        )
    }

    fn secrets(&self) -> [Option<&SecretValue>; 3] {
        match self {
            Self::S3 {
                access_key_id,
                secret_access_key,
                session_token,
                ..
            } => [
                Some(access_key_id),
                Some(secret_access_key),
                session_token.as_ref(),
            ],
            Self::OAuth2 {
                client_id,
                client_secret,
                ..
            } => [Some(client_id), Some(client_secret), None],
            Self::Gcs { token, .. } => [token.as_ref(), None, None],
            Self::Azure {
                sas_token,
                access_key,
                ..
            } => [sas_token.as_ref(), access_key.as_ref(), None],
            Self::Bearer { token } => [Some(token), None, None],
            Self::AwsChain { .. } | Self::OidcSts { .. } | Self::Passthrough { .. } => [None; 3],
        }
    }

    fn validate(&self, posture: &TrustPosture) -> exn::Result<bool, IoError> {
        if matches!(posture, TrustPosture::UntrustedProject { .. }) {
            exn::bail!(trust_required(
                "Authentication requires a trusted workspace"
            ));
        }
        let mut plaintext = false;
        for secret in self.secrets().into_iter().flatten() {
            match secret {
                SecretValue::Literal(_) => plaintext = true,
                SecretValue::Env(_) | SecretValue::File(_)
                    if *posture != TrustPosture::TrustedHost =>
                {
                    exn::bail!(IoError::access_denied(
                        "Remote authentication cannot read environment variables or host files"
                    ))
                }
                SecretValue::Env(key) if key.trim().is_empty() => {
                    exn::bail!(IoError::invalid_sql("Empty environment variable name"))
                }
                SecretValue::File(path) if path.as_os_str().is_empty() => {
                    exn::bail!(IoError::invalid_sql("Empty secret file path"))
                }
                _ => {}
            }
        }
        if *posture == TrustPosture::RemoteUntrusted {
            let endpoint = match self {
                Self::S3 { internal: true, .. }
                | Self::AwsChain { .. }
                | Self::Gcs {
                    credential_file: Some(_),
                    ..
                } => exn::bail!(IoError::access_denied(
                    "Remote authentication cannot use host credentials"
                )),
                Self::S3 { endpoint, .. } | Self::Azure { endpoint, .. } => endpoint.as_deref(),
                Self::OidcSts { sts_endpoint, .. } => sts_endpoint.as_deref(),
                Self::OAuth2 { token_url, .. } => Some(token_url.as_str()),
                Self::Passthrough {
                    token_exchange_uri, ..
                } => token_exchange_uri.as_deref(),
                Self::Gcs { .. } | Self::Bearer { .. } => None,
            };
            if let Some(endpoint) = endpoint {
                public_https(endpoint)?;
            }
        }
        Ok(plaintext)
    }
}

fn public_https(uri: &str) -> exn::Result<(), IoError> {
    crate::delegation::secure_url(uri, LocationPolicy::confined(Vec::new()).http)
}

fn check_uri(uri: &str, posture: &TrustPosture) -> exn::Result<(), IoError> {
    if uri.trim().is_empty() {
        exn::bail!(IoError::invalid_sql("Empty resource URI"));
    }
    match posture {
        TrustPosture::TrustedHost => Ok(()),
        TrustPosture::UntrustedProject { root } => {
            if uri
                .split_once("://")
                .is_some_and(|(scheme, _)| !scheme.eq_ignore_ascii_case("file"))
            {
                exn::bail!(trust_required(
                    "An automatically discovered Goosefile may only use local files"
                ));
            }
            let path = crate::local_path_from_location(uri)
                .map_err(|_| trust_required("Invalid project location"))?;
            check_project_path(root, &root.join(path))
        }
        TrustPosture::RemoteUntrusted => {
            if !crate::is_remote_uri(uri) {
                exn::bail!(IoError::access_denied(
                    "Remote workspaces cannot use local files"
                ));
            }
            let (scheme, rest) = uri
                .split_once("://")
                .ok_or_else(|| IoError::invalid_sql("Invalid remote URI"))?;
            if scheme.eq_ignore_ascii_case("https") || scheme.eq_ignore_ascii_case("http") {
                public_https(uri)
            } else {
                // Object store authorities must also satisfy the confined host policy.
                let authority = rest.split('/').next().unwrap_or_default();
                public_https(&format!("https://{authority}"))
            }
        }
    }
}

impl WorkspaceSpec {
    /// Validate the active workspace without fetching credentials or contacting endpoints.
    pub fn validate(&self, posture: TrustPosture) -> exn::Result<Vec<LintWarning>, IoError> {
        self.validate_with_mounts(posture, None)
    }

    /// Validate against the operator mounts available to the applying session.
    pub fn validate_with_mounts(
        &self,
        posture: TrustPosture,
        baseline: Option<&MountRegistry>,
    ) -> exn::Result<Vec<LintWarning>, IoError> {
        let isolated = matches!(posture, TrustPosture::UntrustedProject { .. });
        let warnings = self.validate_resources(posture)?;
        if let Some(selected) = &self.defaults.catalog {
            let (db, _) = selected.split_once('.').unwrap_or((selected, ""));
            let empty = MountRegistry::default();
            let mounts = baseline.filter(|_| !isolated).unwrap_or(&empty);
            if !self.catalogs.contains_key(db) && mounts.resolve(db).is_none() {
                exn::bail!(IoError::table_not_found("Catalog is not mounted"));
            }
        }
        Ok(warnings)
    }

    /// Check resource declarations before a remote request has a session baseline.
    pub fn validate_resources(
        &self,
        posture: TrustPosture,
    ) -> exn::Result<Vec<LintWarning>, IoError> {
        if self.version != 1 {
            exn::bail!(IoError::invalid_sql("Expected Goosefile version 1"));
        }
        if !self.include.is_empty() {
            exn::bail!(IoError::invalid_sql(
                "Resolve Goosefile includes with load_from_path before validation"
            ));
        }
        if self
            .auth
            .keys()
            .chain(self.catalogs.keys())
            .chain(self.tables.keys())
            .chain(self.views.keys())
            .chain(self.profiles.keys())
            .chain(&self.defaults.catalog)
            .any(|name| name.trim().is_empty())
        {
            exn::bail!(IoError::invalid_sql("Empty workspace name"));
        }
        let mut relations = std::collections::BTreeSet::new();
        for name in self.tables.keys().chain(self.views.keys()) {
            if !relations.insert(name.to_ascii_lowercase()) {
                exn::bail!(IoError::invalid_sql(format!(
                    "Invalid or conflicting workspace relation '{name}'. Tables and views must have distinct names"
                )));
            }
        }
        if self.defaults.timezone.is_some() {
            exn::bail!(IoError::invalid_sql(super::codec::UNSUPPORTED_TIMEZONE));
        }
        if let Some(mode) = &self.defaults.stage_execution_mode {
            mode.parse::<goose_ir::StageExecutionMode>()
                .map_err(|e| IoError::invalid_sql(e.to_string()))?;
        }
        self.limits.validate()?;
        let mut warnings = Vec::new();
        if matches!(posture, TrustPosture::UntrustedProject { .. })
            && self.defaults.read_only == Some(false)
        {
            warnings.push(LintWarning {
                path: "defaults.read_only".into(),
                message: "Automatically discovered Goosefile downgraded defaults.read_only = false to read-only; pass -w <path> to enable writes.".into(),
            });
        }
        for (name, auth) in &self.auth {
            if auth.validate(&posture)? && posture == TrustPosture::TrustedHost {
                warnings.push(LintWarning {
                    path: format!("auth.{name}"),
                    message: "Plaintext credential in Goosefile. Use an env or file reference."
                        .into(),
                });
            }
        }
        let reference = |auth: &Option<String>| -> exn::Result<(), IoError> {
            if let Some(name) = auth.as_deref().filter(|name| *name != "none") {
                if matches!(posture, TrustPosture::UntrustedProject { .. }) {
                    exn::bail!(trust_required("Authenticated resources require trust"));
                }
                if !self.auth.contains_key(name) {
                    exn::bail!(IoError::invalid_sql(format!(
                        "Undefined auth reference '{name}'"
                    )));
                }
            }
            Ok(())
        };
        let plugin = |driver: &str| -> exn::Result<(), IoError> {
            if posture != TrustPosture::TrustedHost {
                exn::bail!(trust_required("Plugins require a trusted host"));
            }
            if driver.trim().is_empty() {
                exn::bail!(IoError::invalid_sql("Empty plugin driver name"));
            }
            Ok(())
        };
        for (name, catalog) in &self.catalogs {
            match catalog {
                CatalogSpec::Sample { sf, .. } => {
                    if let Some(sf) = sf {
                        goose_sample::validate_scale_factor(*sf)?;
                    }
                }
                CatalogSpec::Remote { endpoint, auth, .. } => {
                    match posture {
                        TrustPosture::RemoteUntrusted => {
                            exn::bail!(IoError::access_denied(
                                "Remote catalog bindings are client-only"
                            ));
                        }
                        TrustPosture::UntrustedProject { .. } => {
                            exn::bail!(trust_required("Remote catalogs require trust"));
                        }
                        TrustPosture::TrustedHost => {}
                    }
                    let parsed = crate::HttpUrlPolicy::default().validate_http_url(endpoint)?;
                    if !parsed.username().is_empty()
                        || parsed.password().is_some()
                        || parsed.query().is_some()
                        || parsed.fragment().is_some()
                    {
                        exn::bail!(IoError::invalid_sql(
                            "Remote catalog endpoint must be an http:// or https:// base URL without credentials, query, or fragment"
                        ));
                    }
                    reference(auth)?;
                    if let Some(auth_name) = auth.as_deref().filter(|name| *name != "none")
                        && let Some(auth_spec) = self.auth.get(auth_name)
                        && !matches!(auth_spec, AuthSpec::Bearer { .. } | AuthSpec::OAuth2 { .. })
                    {
                        exn::bail!(IoError::invalid_sql(format!(
                            "Remote catalog auth '{auth_name}' must use type 'bearer' or 'oauth2'"
                        )));
                    }
                }
                CatalogSpec::Iceberg {
                    uri,
                    auth,
                    read_only,
                    limits,
                    ..
                }
                | CatalogSpec::Directory {
                    uri,
                    auth,
                    read_only,
                    limits,
                    ..
                }
                | CatalogSpec::IcebergRest {
                    uri,
                    auth,
                    read_only,
                    limits,
                    ..
                } => {
                    if matches!(catalog, CatalogSpec::IcebergRest { .. }) {
                        match posture {
                            TrustPosture::UntrustedProject { .. } => {
                                exn::bail!(trust_required("External catalogs require trust"))
                            }
                            TrustPosture::RemoteUntrusted => public_https(uri)?,
                            TrustPosture::TrustedHost => {
                                crate::HttpUrlPolicy::default().validate_http_url(uri)?;
                            }
                        }
                    } else {
                        if matches!(catalog, CatalogSpec::Iceberg { .. })
                            && crate::is_remote_uri(uri)
                            && !uri.starts_with("https://")
                            && !uri.starts_with("http://")
                            && !crate::iceberg::s3_cas_catalog::is_s3_warehouse_uri(uri)
                        {
                            exn::bail!(IoError::invalid_sql(
                                "Iceberg S3 catalog requires an s3:// warehouse URI"
                            ));
                        }
                        check_uri(uri, &posture)?;
                        if matches!(posture, TrustPosture::UntrustedProject { .. }) && !*read_only {
                            warnings.push(LintWarning {
                                path: format!("catalogs.{name}"),
                                message: format!(
                                    "Automatically discovered Goosefile downgraded catalog '{name}' from read_only = false to read-only; pass -w <path> to enable writes."
                                ),
                            });
                        }
                    }
                    reference(auth)?;
                    if let CatalogSpec::IcebergRest {
                        sigv4_region,
                        sigv4_service,
                        ..
                    } = catalog
                    {
                        let scope = SigV4Scope {
                            region: sigv4_region.clone(),
                            service: sigv4_service.clone(),
                        };
                        scope.validate()?;
                        let identity = auth.as_ref().and_then(|name| self.auth.get(name));
                        if !scope.is_empty() && !identity.is_some_and(AuthSpec::is_aws) {
                            exn::bail!(IoError::invalid_sql(format!(
                                "SigV4 signing of catalog '{name}' requires auth of type 's3', 'aws_chain' or 'oidc_sts'"
                            )));
                        }
                    }
                    if let Some(limits) = limits {
                        limits.validate()?;
                    }
                }
            }
        }
        for (name, table) in &self.tables {
            if let TableFormatSpec::Plugin { driver, .. } = &table.format {
                plugin(driver)?;
            }
            reference(&table.auth)?;
            if let Some(limits) = &table.limits {
                limits.validate()?;
            }
            if table.uri.as_ref().is_empty() {
                exn::bail!(IoError::invalid_sql("Empty table URI list"));
            }
            for uri in table.uri.as_ref() {
                check_uri(uri, &posture)?;
            }
            if matches!(posture, TrustPosture::UntrustedProject { .. }) && !table.read_only {
                warnings.push(LintWarning {
                    path: format!("tables.{name}"),
                    message: format!(
                        "Automatically discovered Goosefile downgraded table '{name}' from read_only = false to read-only; pass -w <path> to enable writes."
                    ),
                });
            }
        }
        Ok(warnings)
    }
}
