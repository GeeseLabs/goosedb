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
use std::sync::Arc;

use goose_io::auth::Principal;
use goose_lakehouse::workspace::WorkspaceSpec;
use goose_session::RuntimeContext;
use goose_session::context::location_within_directory as within;

use crate::ControlError;
use crate::ControlPlane;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TableAccess {
    Show,
    Select,
    Maintain,
    Write,
}

pub struct TableResource<'a> {
    pub table_name: &'a str,
    pub mount_alias: Option<&'a str>,
    pub location: Option<&'a str>,
}

pub trait TableAuthorizer: Send + Sync {
    fn authorize(
        &self,
        principal: &Principal,
        access: TableAccess,
        resource: &TableResource<'_>,
    ) -> exn::Result<(), ControlError>;
}

/// Server-owned role rules for a single catalog.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CatalogAccessRule {
    pub public: bool,
    pub allow_roles: Vec<String>,
    /// Effective maintainer grants (compaction, manifest rewrite, snapshot GC).
    /// An empty list grants maintenance only to `write_roles`.
    pub maintain_roles: Vec<String>,
    /// Effective writer grants. An empty list never grants writes.
    pub write_roles: Vec<String>,
}

impl CatalogAccessRule {
    pub fn permits(&self, principal: &Principal, access: TableAccess) -> bool {
        let intersects = |roles: &[String]| principal.roles.iter().any(|r| roles.contains(r));
        match access {
            TableAccess::Show | TableAccess::Select => {
                self.public
                    || intersects(&self.allow_roles)
                    || intersects(&self.maintain_roles)
                    || intersects(&self.write_roles)
            }
            TableAccess::Maintain => {
                intersects(&self.maintain_roles) || intersects(&self.write_roles)
            }
            TableAccess::Write => intersects(&self.write_roles),
        }
    }
}

/// Server-owned catalog visibility and role access policy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogAccessPolicy {
    pub default_deny: bool,
    pub catalogs: BTreeMap<String, CatalogAccessRule>,
}

impl CatalogAccessPolicy {
    pub fn deny_by_default(catalogs: BTreeMap<String, CatalogAccessRule>) -> Self {
        Self {
            default_deny: true,
            catalogs,
        }
    }

    pub fn allow_all() -> Self {
        Self {
            default_deny: false,
            catalogs: BTreeMap::new(),
        }
    }

    pub fn allows(&self, catalog: &str, principal: &Principal, access: TableAccess) -> bool {
        match self.catalogs.get(catalog) {
            Some(rule) => rule.permits(principal, access),
            None => !self.default_deny,
        }
    }
}

/// Apply server catalog access policy across every matching operator mount,
/// including overlapping storage prefixes and aliases shadowed by a per-job
/// workspace. Never take grants from per-job overlays.
pub struct CatalogPolicyAuthorizer {
    runtime: Arc<RuntimeContext>,
    policy: Arc<CatalogAccessPolicy>,
}

impl CatalogPolicyAuthorizer {
    pub fn new(runtime: Arc<RuntimeContext>, policy: Arc<CatalogAccessPolicy>) -> Self {
        Self { runtime, policy }
    }

    pub fn allow_all(runtime: Arc<RuntimeContext>) -> Self {
        Self {
            runtime,
            policy: Arc::new(CatalogAccessPolicy::allow_all()),
        }
    }
}

pub(crate) fn matches_location(root: &str, location: &str) -> bool {
    if within(root, location) {
        return true;
    }
    if goose_io::contains_glob(location) {
        let base = goose_io::glob_hive::split_glob_root(location).0;
        return within(root, &base) || within(&base, root);
    }
    false
}

impl TableAuthorizer for CatalogPolicyAuthorizer {
    fn authorize(
        &self,
        principal: &Principal,
        access: TableAccess,
        resource: &TableResource<'_>,
    ) -> exn::Result<(), ControlError> {
        if principal.scopes.contains("cluster:admin") {
            return Ok(());
        }
        let mut matched_mount = false;
        for mount in self.runtime.mounts().iter() {
            if resource.mount_alias == Some(mount.alias.as_str())
                || resource
                    .location
                    .is_some_and(|path| matches_location(&mount.source, path))
            {
                matched_mount = true;
                if !self.policy.allows(&mount.alias, principal, access) {
                    exn::bail!(ControlError::access_denied("Catalog role required"));
                }
            }
        }
        if !matched_mount
            && let Some(alias) = resource.mount_alias
            && !self.policy.allows(alias, principal, access)
        {
            exn::bail!(ControlError::access_denied("Catalog role required"));
        }
        Ok(())
    }
}

impl ControlPlane {
    pub(crate) fn authorize_write_origin(
        &self,
        origin: &goose_ir::WriteOriginWire,
        is_maintenance: bool,
    ) -> exn::Result<(), ControlError> {
        use goose_ir::WriteOriginWire;
        // Anonymous deployments also use the operator principal.
        let authenticated = self.auth_state().requires_auth();
        let admin = authenticated && self.principal.scopes.contains("cluster:admin");
        match origin {
            WriteOriginWire::Adhoc => Ok(()),
            WriteOriginWire::Managed(owner) => {
                if owner.trim().is_empty()
                    || owner.chars().count() > 128
                    || owner.chars().any(char::is_control)
                {
                    exn::bail!(ControlError::invalid_sql(
                        "Managed owner must be nonblank, at most 128 characters and contain no control characters"
                    ));
                }
                let authorized_scope = self.principal.scopes.contains("query:write")
                    || (is_maintenance && self.principal.scopes.contains("query:maintain"));
                if admin
                    || (!authenticated && authorized_scope)
                    || (authenticated
                        && authorized_scope
                        && self
                            .principal
                            .roles
                            .contains(&format!("managed-writer:{owner}")))
                {
                    return Ok(());
                }
                let message = if is_maintenance {
                    "Managed maintenance requires query:maintain or query:write and the matching managed-writer role"
                } else {
                    "Managed writes require query:write and the matching managed-writer role"
                };
                exn::bail!(ControlError::access_denied(message))
            }
            WriteOriginWire::Override if admin => Ok(()),
            WriteOriginWire::Override => exn::bail!(ControlError::access_denied(
                "Override requires an authenticated cluster:admin"
            )),
        }
    }

    /// Replaces the default mount role policy. Server and mount read-only checks still apply.
    pub fn with_table_authorizer(mut self, authorizer: Arc<dyn TableAuthorizer>) -> Self {
        self.table_authorizer = Some(authorizer);
        self
    }

    pub(crate) fn operator_runtime(&self) -> Arc<RuntimeContext> {
        self.operator_runtime
            .clone()
            .unwrap_or_else(|| self.baseline().runtime.clone())
    }

    pub(crate) fn has_table_policy(&self) -> bool {
        self.table_authorizer.is_some() || self.access_policy().is_some()
    }

    pub(crate) fn table_policy(&self) -> Arc<dyn TableAuthorizer> {
        if let Some(policy) = &self.table_authorizer {
            return policy.clone();
        }
        match self.access_policy() {
            Some(policy) => Arc::new(CatalogPolicyAuthorizer::new(
                self.operator_runtime(),
                policy,
            )),
            None => Arc::new(CatalogPolicyAuthorizer::allow_all(self.operator_runtime())),
        }
    }

    pub(crate) fn authorize_table(
        &self,
        access: TableAccess,
        name: &str,
        alias: Option<&str>,
        location: Option<&str>,
    ) -> exn::Result<(), ControlError> {
        if self.has_table_policy() {
            let resource = TableResource {
                table_name: name,
                mount_alias: alias,
                location,
            };
            self.table_policy()
                .authorize(&self.principal, access, &resource)?;
        }
        if matches!(access, TableAccess::Write | TableAccess::Maintain)
            && alias.is_some_and(|a| {
                self.operator_runtime()
                    .mounts()
                    .get(a)
                    .is_some_and(|m| m.read_only)
            })
        {
            let msg = if access == TableAccess::Maintain {
                "Cannot optimize a read-only mount"
            } else {
                "Cannot write into a read-only mount"
            };
            exn::bail!(ControlError::access_denied(msg));
        }
        Ok(())
    }

    /// Whether the caller may learn the names inside the catalog mounted as `alias` under
    /// `runtime`.
    pub(crate) fn may_show_catalog_in(
        &self,
        runtime: &goose_session::RuntimeContext,
        alias: &str,
    ) -> bool {
        let mount = runtime.mounts().get(alias);
        let location = mount.map(|m| m.source.as_str());
        if mount.is_some_and(|m| m.check_caller(self.caller.as_ref()).is_err()) {
            return false;
        }
        self.authorize_table(TableAccess::Show, alias, Some(alias), location)
            .is_ok()
    }

    pub(crate) fn authorize_workspace(
        &self,
        spec: &WorkspaceSpec,
    ) -> exn::Result<(), ControlError> {
        if spec == &WorkspaceSpec::default() {
            return Ok(());
        }
        self.authorize_workspace_override()
    }

    pub(crate) fn authorize_workspace_override(&self) -> exn::Result<(), ControlError> {
        if self.jobs.options.read_only {
            exn::bail!(ControlError::access_denied(
                "Server is running in read-only mode; workspace overrides are disabled"
            ));
        }
        if !self.principal.scopes.contains("workspace:override") {
            exn::bail!(ControlError::access_denied(
                "Workspace changes require workspace:override"
            ));
        }
        Ok(())
    }
}

#[cfg(feature = "test-utils")]
impl ControlPlane {
    /// Returns the active table authorizer configured on this control-plane snapshot.
    pub fn table_policy_for_test(&self) -> Arc<dyn TableAuthorizer> {
        self.table_policy()
    }

    pub fn operator_runtime_for_test(&self) -> Arc<RuntimeContext> {
        self.operator_runtime()
    }

    pub fn authorize_table_for_test(
        &self,
        principal: Principal,
        access: TableAccess,
        name: &str,
        alias: Option<&str>,
        location: Option<&str>,
    ) -> exn::Result<(), ControlError> {
        let mut plane = self.clone();
        plane.principal = Arc::new(principal);
        plane.authorize_table(access, name, alias, location)
    }
}
