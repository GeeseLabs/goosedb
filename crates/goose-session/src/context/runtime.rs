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

mod catalog_ddl;
mod iceberg_target;
mod mounts;
mod sql_views;
mod workspace;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;

pub(crate) use catalog_ddl::finish_created_table;
pub use catalog_ddl::settle_created_table;
use goose_io::IoError;
use goose_io::child_uri;
use goose_io::credentials::StorageCredentials;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::iceberg::rest_client::TableIdentifier;
use goose_lakehouse::iceberg::rest_table::RestTable;
use goose_lakehouse::mounts::MountKind;
use goose_lakehouse::mounts::MountRegistry;
use goose_lakehouse::mounts::MountSpec;
use goose_lakehouse::secrets::SecretRegistry;
use goose_lakehouse::workspace::WorkspaceSpec;
use goose_sql::ContextStatement;
pub(crate) use iceberg_target::IcebergTargetMode;
pub(crate) use iceberg_target::ResolvedIcebergTarget;
pub use mounts::CatalogMetadata;
pub(crate) use mounts::MetadataScanKind;
pub use mounts::MountedTable;
pub use workspace::RemoteView;
pub use workspace::ResolvedRemoteSources;
pub use workspace::resolve_remote_sources;
pub use workspace::workspace_limits;

use crate::DataFrameError;
use crate::context::SessionContext;
use crate::context::SqlOutput;

#[derive(Clone, Default)]
pub struct RuntimeContext {
    temp_views: BTreeMap<String, sql_views::TempView>,
    // In a view definition, only already resolved dependencies can supply view schemas.
    bound_dependencies: Option<BTreeMap<String, (u64, Schema)>>,
    mounts: MountRegistry,
    secrets: SecretRegistry,
    database: Option<String>,
    namespace: Option<String>,
    session_user: Option<String>,
    bound: Option<Arc<workspace::BoundWorkspace>>,
}

impl std::fmt::Debug for RuntimeContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeContext")
            .field("database", &self.database)
            .field("namespace", &self.namespace)
            .field("mounts", &self.mounts)
            .field("secrets", &self.secrets)
            .finish()
    }
}

/// Structured mount resolution for a SQL relation reference.
#[derive(Clone, Debug, PartialEq)]
pub struct MountedRelation<'a> {
    pub mount: &'a MountSpec,
    /// Ordered namespace segments (`None` when the reference omitted a schema and no default
    /// namespace applies; `Some(["a.b"])` for a 1-level literal dotted schema `"a.b"`;
    /// `Some(["nested1", "nested2"])` for a multi-level nested namespace).
    pub namespace: Option<Vec<String>>,
    pub table: String,
}

impl MountedRelation<'_> {
    /// Resolves the primary catalog namespace levels and table name.
    pub(crate) fn table_id(&self) -> TableIdentifier {
        directory_table_id(self.namespace.as_deref(), &self.table)
    }

    /// Alternate multi-level namespace when a single segment contains `.` (for clients such as
    /// SQLAlchemy that quote `"wh"."nested1.nested2"."tbl"` as 3 SQL segments).
    pub(crate) fn fallback_table_id(&self) -> Option<TableIdentifier> {
        let [single] = self.namespace.as_deref()? else {
            return None;
        };
        if single.contains('\x1f') || !single.contains('.') {
            return None;
        }
        let levels: Vec<String> = single.split('.').map(str::to_owned).collect();
        if levels.iter().any(String::is_empty) {
            return None;
        }
        Some(TableIdentifier {
            namespace: levels,
            name: self.table.clone(),
        })
    }

    /// Candidate table identifiers to probe on read: the structured literal namespace first,
    /// followed by the dot-split multi-level fallback when applicable.
    pub(crate) fn read_table_ids(&self) -> Vec<TableIdentifier> {
        let mut ids = vec![self.table_id()];
        if let Some(fallback) = self.fallback_table_id() {
            ids.push(fallback);
        }
        ids
    }

    /// Dot-joined schema name for `system.*` and `SHOW PROPERTIES` display.
    pub(crate) fn display_schema(&self) -> String {
        self.table_id().namespace.join(".")
    }

    /// Canonical SQL-quoted relation reference preserving segment boundaries.
    pub(crate) fn qualified_name(&self) -> String {
        let mut parts: Vec<&str> =
            Vec::with_capacity(2 + self.namespace.as_ref().map_or(0, Vec::len));
        parts.push(&self.mount.alias);
        if let Some(ns) = &self.namespace {
            parts.extend(ns.iter().map(String::as_str));
        }
        parts.push(&self.table);
        goose_ir::RelationRef::format_parts(parts)
    }
}

impl RuntimeContext {
    pub fn read_limits(&self) -> exn::Result<goose_vector::ReadLimits, goose_io::IoError> {
        Ok(self.bound_read_limits())
    }

    pub fn mounts(&self) -> &MountRegistry {
        &self.mounts
    }

    pub fn secrets(&self) -> &SecretRegistry {
        &self.secrets
    }

    pub fn database(&self) -> Option<&str> {
        self.database.as_deref()
    }

    pub fn namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }

    pub fn current_user(&self) -> Option<&str> {
        self.session_user.as_deref()
    }

    pub fn set_current_user(&mut self, user: Option<String>) {
        self.session_user = user.filter(|u| !u.is_empty());
    }

    /// Returns a clone with its default database and namespace cleared without touching mounted
    /// catalogs or secrets.
    pub fn without_default_database(&self) -> Self {
        let mut next = self.clone();
        next.database = None;
        next.namespace = None;
        if let Some(bound) = next.bound.as_mut() {
            Arc::make_mut(bound).set_default_database(None);
        }
        next
    }

    fn default_namespace_levels(&self, mount: &MountSpec) -> Option<Vec<String>> {
        let ns = self.namespace()?;
        if mount.kind == MountKind::Directory {
            Some(ns.split('.').map(str::to_owned).collect())
        } else {
            Some(ns.split('\x1f').map(str::to_owned).collect())
        }
    }

    pub(crate) fn name_parts<'a>(&'a self, name: &str) -> Option<MountedRelation<'a>> {
        if crate::context::is_builtin_metadata_table(name) {
            return None;
        }
        let rel = goose_ir::RelationRef::parse(name)?;
        self.qualified_name_parts(rel.parts())
    }

    pub(crate) fn qualified_name_parts<'a>(
        &'a self,
        parts: &[String],
    ) -> Option<MountedRelation<'a>> {
        match parts {
            [] => None,
            [table] => {
                let mount = self.mounts.resolve(self.database()?)?;
                let namespace = self.default_namespace_levels(mount);
                Some(MountedRelation {
                    mount,
                    namespace,
                    table: table.clone(),
                })
            }
            [first, table] => {
                if let Some(mount) = self.mounts.resolve(first) {
                    Some(MountedRelation {
                        mount,
                        namespace: None,
                        table: table.clone(),
                    })
                } else {
                    let mount = self.mounts.resolve(self.database()?)?;
                    Some(MountedRelation {
                        mount,
                        namespace: Some(vec![first.clone()]),
                        table: table.clone(),
                    })
                }
            }
            [first, middle @ .., table] => {
                if let Some(mount) = self.mounts.resolve(first) {
                    if mount.kind == MountKind::Sample && middle.len() > 1 {
                        return None;
                    }
                    Some(MountedRelation {
                        mount,
                        namespace: Some(middle.to_vec()),
                        table: table.clone(),
                    })
                } else {
                    if first.eq_ignore_ascii_case("memory") {
                        return None;
                    }
                    let mount = self.mounts.resolve(self.database()?)?;
                    if mount.kind != MountKind::Directory {
                        return None;
                    }
                    let mut namespace = Vec::with_capacity(1 + middle.len());
                    namespace.push(first.clone());
                    namespace.extend(middle.iter().cloned());
                    Some(MountedRelation {
                        mount,
                        namespace: Some(namespace),
                        table: table.clone(),
                    })
                }
            }
        }
    }
}

pub(crate) fn directory_table_id(namespace: Option<&[String]>, name: &str) -> TableIdentifier {
    let levels = match namespace {
        Some(parts) if !parts.is_empty() => parts
            .iter()
            .flat_map(|part| part.split('\x1f').map(str::to_owned))
            .collect(),
        _ => vec!["default".to_owned()],
    };
    TableIdentifier {
        namespace: levels,
        name: name.to_owned(),
    }
}

pub(crate) fn parse_legacy_namespace_levels(
    mount: &MountSpec,
    namespace: Option<&str>,
) -> Option<Vec<String>> {
    let ns = namespace?;
    if mount.kind == MountKind::Directory {
        Some(ns.split('.').map(str::to_owned).collect())
    } else {
        Some(ns.split('\x1f').map(str::to_owned).collect())
    }
}

/// Resolved target for `REGISTER TABLE ... USING ICEBERG LOCATION '...'`.
pub enum CatalogRegistrationPlan {
    S3Cas(
        goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter,
        Vec<String>,
        String,
    ),
}

impl SessionContext {
    /// Snapshots the context shared by new sessions and embedded handles.
    pub fn runtime_context(&self) -> Arc<RuntimeContext> {
        self.runtime.clone()
    }

    /// Install the snapshot's workspace sources. Independent registrations in this
    /// session keep precedence over external tables with the same name.
    pub fn with_runtime_context(mut self, runtime: Arc<RuntimeContext>) -> Self {
        self.workspace_baseline = None;
        if !Arc::ptr_eq(&self.runtime, &runtime) {
            self.replace_runtime(runtime);
        }
        self
    }

    pub fn install_database_mount(&mut self, mount: MountSpec) {
        Arc::make_mut(&mut self.runtime).mounts.insert(mount);
    }

    /// Disallows session SQL from using the host credential or filesystem authority.
    pub fn with_restricted_runtime(mut self, restricted: bool) -> Self {
        self.workspace_baseline = restricted.then(|| self.runtime.clone());
        self.restricted_runtime = restricted;
        self
    }

    pub fn credentials_for_location(
        &self,
        location: &str,
    ) -> exn::Result<StorageCredentials, IoError> {
        let _context = self.enter_context();
        self.storage_credentials(location, self.restricted_runtime)
    }

    fn storage_credentials(
        &self,
        location: &str,
        restricted: bool,
    ) -> exn::Result<StorageCredentials, IoError> {
        use goose_lakehouse::workspace::TrustPosture;
        match self.runtime.workspace_posture() {
            Some(TrustPosture::UntrustedProject { .. }) if goose_io::is_remote_uri(location) => {
                exn::bail!(IoError::access_denied("Projects may only read local files"));
            }
            Some(TrustPosture::RemoteUntrusted) if self.restricted_runtime => {}
            Some(TrustPosture::RemoteUntrusted | TrustPosture::UntrustedProject { .. }) => {
                return Ok(self.default_credentials());
            }
            _ => {}
        }
        let credentials = self
            .runtime
            .secrets
            .for_object_location(location, restricted)
            .map(|secret| secret.storage_credentials(location))
            .transpose()?
            .unwrap_or_else(|| self.default_credentials());
        Ok(credentials.with_location_policy(self.location_policy().clone()))
    }

    pub fn credentials_for_sink(
        &self,
        location: &str,
        table: Option<&str>,
    ) -> exn::Result<StorageCredentials, IoError> {
        let _context = self.enter_context();
        if let Some(mounted) = table.and_then(|name| self.runtime.name_parts(name)) {
            let mount = mounted.mount;
            if mount.kind == MountKind::IcebergRest {
                return self
                    .rest_table(mount, mounted.namespace.as_deref(), &mounted.table)?
                    .write_credentials(location, |grants| {
                        self.rest_credentials(mount, location, grants)
                    });
            }
            if matches!(mount.kind, MountKind::Iceberg) {
                if !location_within_directory(&mount.source, location) {
                    let catalog = self
                        .mount_credentials(mount, &mount.source)
                        .and_then(|creds| {
                            goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                                &mount.source,
                                creds,
                            )
                        });
                    let registered_external = catalog.is_ok_and(|cat| {
                        mounted.read_table_ids().into_iter().any(|id| {
                            cat.load_generic_table(&id.namespace, &id.name)
                                .ok()
                                .flatten()
                                .is_some_and(|loaded| {
                                    goose_lakehouse::same_storage_location(
                                        &loaded.pointer.location,
                                        location,
                                    )
                                })
                        })
                    });
                    if registered_external {
                        return self.credentials_for_location(location);
                    }
                    exn::bail!(IoError::access_denied(
                        "Table location is outside its Iceberg mount"
                    ));
                }
                // The publisher accesses both the table and its pointer at the warehouse root.
                return self.mount_credentials(mount, &mount.source);
            }
            if goose_lakehouse::same_storage_location(location, &mount.source)
                || (mount.kind == MountKind::Directory
                    && location_within_directory(&mount.source, location))
            {
                return self.mount_credentials(mount, location);
            }
        }
        self.credentials_for_location(location)
    }

    pub(crate) fn mount_credentials(
        &self,
        mount: &MountSpec,
        location: &str,
    ) -> exn::Result<StorageCredentials, IoError> {
        mount.check_caller(self.caller.as_ref())?;
        if mount.is_delegated() {
            let grant = mount.delegated_storage(self.caller.as_ref(), location)?;
            return Ok(grant.with_location_policy(self.location_policy().clone()));
        }
        let Some(secret_name) = &mount.secret_name else {
            return self.storage_credentials(location, mount.is_confined());
        };
        let secret = self
            .runtime
            .secrets
            .get(secret_name)
            .ok_or_else(|| IoError::auth_required("Mount secret no longer exists"))?;
        if mount.is_confined() && secret.is_internal() {
            exn::bail!(IoError::access_denied(
                "Untrusted mount cannot reference an internal secret"
            ));
        }
        Ok(secret
            .storage_credentials(location)?
            .with_location_policy(self.location_policy().clone()))
    }

    /// A table of an attached REST catalog, with the client session that may change it.
    pub(crate) fn rest_table(
        &self,
        mount: &MountSpec,
        namespace: Option<&[String]>,
        table: &str,
    ) -> exn::Result<RestTable, IoError> {
        let id = directory_table_id(namespace, table);
        let client = mount.rest_client_for(&self.runtime.secrets, self.caller.as_ref())?;
        Ok(RestTable::new(client, id.namespace, id.name))
    }

    /// Storage credentials of a REST table: the grants its catalog vended, or those of the
    /// mount or session when the catalog vends none.
    pub(crate) fn rest_credentials(
        &self,
        mount: &MountSpec,
        location: &str,
        grants: StorageCredentials,
    ) -> exn::Result<StorageCredentials, IoError> {
        // An AWS catalog may leave data access to the identity that signs its requests. Storage
        // credentials that the session scopes to the location are more specific.
        if grants.is_empty() {
            let secrets = &self.runtime.secrets;
            let signer = mount
                .secret_name
                .as_ref()
                .and_then(|name| secrets.get(name));
            let scoped = secrets
                .for_object_location(location, mount.is_confined())
                .is_some_and(|secret| secret.metadata().scope.is_some());
            if mount.assumes_caller_role()
                || (!scoped
                    && signer
                        .is_some_and(|secret| !secret.is_internal() && secret.covers(location)))
            {
                return self.mount_credentials(mount, location);
            }
        }
        if mount.is_delegated() {
            if grants.is_empty() || !goose_io::is_remote_uri(location) {
                exn::bail!(IoError::auth_required(
                    "Delegated catalog requires table-scoped storage credentials"
                ));
            }
            grants.lookup_location_now(location)?;
        }
        if grants.is_empty() {
            return self.storage_credentials(location, mount.is_confined());
        }
        Ok(grants.with_location_policy(self.location_policy().clone()))
    }

    /// Validates the target catalog and optional schema of a `SHOW` statement without querying
    /// remote services during schema-only planning.
    pub fn resolve_show_scope_for_control(
        &self,
        catalog: Option<&str>,
        schema: Option<&str>,
        default_to_session: bool,
    ) -> exn::Result<(Option<String>, Option<String>), goose_sql::SqlError> {
        let (cat, ns, implicit_default) = match catalog {
            Some(c) => (Some(c), schema, false),
            None if default_to_session => (
                Some(self.runtime.database().unwrap_or("memory")),
                self.runtime.namespace(),
                self.runtime.database().is_some(),
            ),
            None => (None, None, false),
        };
        let Some(c) = cat else {
            return Ok((None, None));
        };
        if c.eq_ignore_ascii_case("memory") && self.runtime.mounts.resolve(c).is_none() {
            if let Some(s) = ns
                && !s.eq_ignore_ascii_case("default")
            {
                exn::bail!(goose_sql::SqlError::invalid_sql(format!(
                    "Unknown schema '{s}' in catalog 'memory'"
                )));
            }
            return Ok((Some("memory".to_owned()), ns.map(|_| "default".to_owned())));
        }
        let Some(mount) = self
            .runtime
            .mounts
            .resolve(c)
            .filter(|m| self.visible_mount(m))
        else {
            if implicit_default {
                return Ok((Some("memory".to_owned()), None));
            }
            exn::bail!(goose_sql::SqlError::invalid_sql(format!(
                "Unknown catalog '{c}'"
            )));
        };
        if let Err(e) = mount.check_caller(self.caller.as_ref()) {
            if implicit_default {
                return Ok((Some("memory".to_owned()), None));
            }
            exn::bail!(goose_sql::SqlError::new(e.code, e.message.clone()));
        }
        if mount.kind == MountKind::Sample
            && mount.sample().is_none()
            && let Some(s) = ns
        {
            goose_sample::SampleDataset::parse(s)
                .map_err(|e| goose_sql::SqlError::new(e.code, e.message.clone()))?;
        }
        Ok((Some(mount.alias.clone()), ns.map(str::to_owned)))
    }

    /// Resolves a visible relation name to `[catalog_name, schema_name, table_name]` for
    /// `SHOW PROPERTIES FROM <relation>`.
    pub fn relation_identity_for_control(
        &self,
        name: &str,
    ) -> exn::Result<Option<[String; 3]>, goose_sql::SqlError> {
        use goose_sql::SchemaProvider;
        if self.table_schema_checked(name)?.is_none() {
            return Ok(None);
        }
        if self.view_schema(name).is_none()
            && !(self.registered_source(name).is_some() && self.is_memory_catalog_table(name))
            && let Some(mounted) = self.runtime_mount_for_table(name)
        {
            return Ok(Some([
                mounted.mount.alias.clone(),
                mounted.display_schema(),
                mounted.table,
            ]));
        }
        let leaf = goose_ir::RelationRef::parse(name)
            .and_then(|rel| match rel.into_parts().as_slice() {
                [single] => Some(single.clone()),
                _ => None,
            })
            .unwrap_or_else(|| {
                name.strip_prefix("memory.default.")
                    .or_else(|| name.strip_prefix("default."))
                    .unwrap_or(name)
                    .to_owned()
            });
        Ok(Some(["memory".to_owned(), "default".to_owned(), leaf]))
    }

    /// Resolve the writable catalog and identifier without registering a table.
    pub fn plan_registration(
        &self,
        name: &[String],
    ) -> exn::Result<CatalogRegistrationPlan, DataFrameError> {
        let _context = self.enter_context();
        let mounted = self.runtime.qualified_name_parts(name).ok_or_else(|| {
            DataFrameError::invalid_sql("REGISTER TABLE requires a mounted Iceberg catalog")
        })?;
        let mount = mounted.mount;
        if !matches!(mount.kind, MountKind::Iceberg) {
            exn::bail!(DataFrameError::invalid_sql(
                "REGISTER TABLE requires an Iceberg catalog"
            ));
        }
        if mount.read_only {
            exn::bail!(DataFrameError::access_denied(format!(
                "Cannot write into read-only catalog '{}'",
                mount.alias
            )));
        }
        let credentials = self
            .mount_credentials(mount, &mount.source)
            .map_err(DataFrameError::from_io)?;
        self.validate_write_location(&mount.source)?;
        let id = mounted.table_id();
        let catalog = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
            &mount.source,
            credentials,
        )
        .map_err(DataFrameError::from_io)?;
        Ok(CatalogRegistrationPlan::S3Cas(
            catalog,
            id.namespace,
            id.name,
        ))
    }

    pub fn execute_context_statement(
        &mut self,
        statement: ContextStatement,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        let _context = self.enter_context();
        if self.is_read_only() && !statement.allowed_read_only() {
            exn::bail!(DataFrameError::invalid_sql("Read-only SQL session"));
        }
        let schema = goose_sql::context_statement_result_schema(&statement);
        match statement {
            ContextStatement::SetRecursionDepth(limit) => {
                self.sandbox.check_recursion_depth_change(
                    limit,
                    self.max_recursion_ceiling,
                    goose_exec::config::DEFAULT_MAX_RECURSION_ITERATIONS,
                )?;
                self.set_max_recursion_depth(
                    limit.unwrap_or(goose_exec::config::DEFAULT_MAX_RECURSION_ITERATIONS),
                );
                context_rows(schema, self.setting_rows("max_recursion_depth"))
            }
            ContextStatement::SetSandbox(update) => {
                let name = goose_sql::sandbox_descriptor(update.setting()).name;
                self.apply_sandbox_update(update)?;
                context_rows(schema, self.setting_rows(name))
            }
            ContextStatement::Use {
                database,
                namespace,
            } => {
                if let Some(mount) = self
                    .runtime
                    .mounts
                    .resolve(&database)
                    .filter(|mount| self.visible_mount(mount))
                {
                    let alias = mount.alias.clone();
                    let selected = match &namespace {
                        Some(ns) => format!("{alias}.{ns}"),
                        None => alias.clone(),
                    };
                    let runtime = Arc::make_mut(&mut self.runtime);
                    runtime.database = Some(alias.clone());
                    runtime.namespace = namespace.clone();
                    if let Some(bound) = runtime.bound.as_mut() {
                        Arc::make_mut(bound).set_default_database(Some(selected));
                    }
                    return context_rows(
                        schema,
                        vec![vec![
                            ScalarValue::Utf8(alias),
                            ScalarValue::Utf8(namespace.unwrap_or_else(|| "default".to_owned())),
                        ]],
                    );
                }
                if database.eq_ignore_ascii_case("memory") {
                    if let Some(ns) = namespace.as_deref()
                        && !ns.eq_ignore_ascii_case("default")
                    {
                        exn::bail!(DataFrameError::invalid_sql(format!(
                            "Unknown schema '{ns}' in catalog 'memory'"
                        )));
                    }
                    let runtime = Arc::make_mut(&mut self.runtime);
                    runtime.database = None;
                    runtime.namespace = None;
                    if let Some(bound) = runtime.bound.as_mut() {
                        Arc::make_mut(bound).set_default_database(None);
                    }
                    return context_rows(
                        schema,
                        vec![vec![
                            ScalarValue::Utf8("memory".to_owned()),
                            ScalarValue::Utf8("default".to_owned()),
                        ]],
                    );
                }
                let available: Vec<&str> = self
                    .runtime
                    .mounts
                    .catalogs()
                    .filter(|mount| self.visible_mount(mount))
                    .map(|mount| mount.alias.as_str())
                    .collect();
                let hint = if available.is_empty() {
                    " (only 'memory' is active)".to_owned()
                } else {
                    format!(" (available: memory, {})", available.join(", "))
                };
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "Catalog '{database}' does not exist{hint}"
                )));
            }
            ContextStatement::RegisterTable {
                name,
                format,
                location,
            } => {
                let (table_name, table_uuid) = match self.plan_registration(&name)? {
                    CatalogRegistrationPlan::S3Cas(catalog, ns, tbl) => {
                        let effective_format = match format.as_deref() {
                            Some(fmt) => fmt,
                            None => match goose_ir::SinkFormat::infer_from_path(&location) {
                                Some(goose_ir::SinkFormat::Parquet) => "parquet",
                                Some(goose_ir::SinkFormat::Goose) => "goose",
                                Some(goose_ir::SinkFormat::Csv) => "csv",
                                Some(goose_ir::SinkFormat::Jsonl) => "jsonl",
                                _ => "iceberg",
                            },
                        };
                        if effective_format == "iceberg" {
                            let committed = catalog
                                .register_table(&ns, &tbl, &location)
                                .map_err(DataFrameError::from_io)?;
                            (committed.ident.name, committed.pointer.table_uuid)
                        } else {
                            let loc_creds = self
                                .credentials_for_location(&location)
                                .map_err(DataFrameError::from_io)?;
                            let registered = catalog
                                .register_generic_table(
                                    &ns,
                                    &tbl,
                                    goose_lakehouse::iceberg::s3_cas_catalog::GenericTableRegistration {
                                        format: effective_format,
                                        location: &location,
                                        credentials: loc_creds,
                                        origin: &self.write_origin,
                                    },
                                    &self.format_registry,
                                )
                                .map_err(DataFrameError::from_io)?;
                            (registered.ident.name, registered.pointer.table_uuid)
                        }
                    }
                };
                self.clear_adhoc_sources();
                context_rows(
                    schema,
                    vec![vec![
                        ScalarValue::Utf8(table_name),
                        ScalarValue::Utf8(table_uuid),
                    ]],
                )
            }
            ContextStatement::Optimize {
                kind,
                target,
                options,
            } => self.optimize_context(kind, target, options, schema),
        }
    }

    pub fn workspace(&self) -> &WorkspaceSpec {
        static EMPTY: std::sync::LazyLock<WorkspaceSpec> =
            std::sync::LazyLock::new(WorkspaceSpec::default);
        self.runtime.workspace().unwrap_or(&EMPTY)
    }

    pub fn apply_workspace_text(
        &mut self,
        text: &str,
        posture: goose_lakehouse::workspace::TrustPosture,
    ) -> exn::Result<(), DataFrameError> {
        let spec = goose_lakehouse::workspace::parse_str(
            text,
            goose_lakehouse::workspace::WorkspaceFormat::sniff(text),
        )
        .map_err(DataFrameError::from_io)?;
        self.apply_workspace(&spec, posture)
    }

    fn retains_mount(&self, name: &str, runtime: &RuntimeContext) -> bool {
        self.runtime.name_parts(name) == runtime.name_parts(name)
    }

    fn replace_runtime(&mut self, runtime: Arc<RuntimeContext>) {
        self.flush_pending_tables();
        // The same shared revision can expose different names under a new default.
        self.inherited_revision = None;
        self.remove_workspace_tables();
        let removed: Vec<_> = self
            .mounted_sinks()
            .filter(|name| !self.retains_mount(name, &runtime))
            .cloned()
            .collect();
        for name in removed {
            self.unregister_table(&name);
        }
        self.runtime = runtime;
        self.install_workspace_tables();
        self.clear_adhoc_sources();
    }

    pub(crate) fn unregister_sinks_at(&mut self, matches: impl Fn(&str) -> bool) {
        let names: Vec<_> = self
            .sink_targets
            .iter()
            .filter(|(_, target)| matches(&target.path))
            .map(|(name, _)| name.clone())
            .collect();
        for name in names {
            self.unregister_table(&name);
        }
    }

    pub(crate) fn is_workspace_relation(&self, name: &str) -> bool {
        self.external_locations(name).is_some() || self.view_schema(name).is_some()
    }

    /// Identifies the attached mount, optional namespace levels, and physical table name.
    pub fn runtime_mount_for_table<'a>(&'a self, name: &str) -> Option<MountedRelation<'a>> {
        if self.is_workspace_relation(name) {
            return None;
        }
        self.runtime.name_parts(name)
    }
}

/// Path canonicalization does not collapse hard links to the same local file.
#[cfg(unix)]
pub(crate) fn local_file_identity(location: &str) -> exn::Result<Option<(u64, u64)>, IoError> {
    if goose_io::is_remote_uri(location) {
        return Ok(None);
    }
    let path = goose_io::local_path_from_location(location)?;
    match path.metadata() {
        Ok(meta) if meta.is_file() => Ok(Some((meta.dev(), meta.ino()))),
        Ok(_) => Ok(None),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(goose_io::local_access_error(&path, e).into()),
    }
}

pub fn location_within_directory(root: &str, location: &str) -> bool {
    relative_location(root, location).is_some()
}

pub(crate) fn relative_location(root: &str, location: &str) -> Option<String> {
    match (
        goose_io::is_remote_uri(root),
        goose_io::is_remote_uri(location),
    ) {
        (true, true) => {
            let canonical = |uri: &str| {
                goose_io::canonicalize_remote_uri(uri).unwrap_or_else(|_| uri.to_owned())
            };
            let (root, location) = (canonical(root), canonical(location));
            let suffix = location.strip_prefix(root.trim_end_matches('/'))?;
            if suffix.is_empty() {
                Some(String::new())
            } else {
                suffix.strip_prefix('/').map(str::to_owned)
            }
        }
        (false, false) => {
            let resolve = |location: &str| {
                goose_io::local_path_from_location(location)
                    .and_then(|path| goose_io::LocalPathPolicy::resolve_path(&path))
                    .ok()
            };
            let path = resolve(location)?;
            let relative = path.strip_prefix(resolve(root)?).ok()?;
            Some(
                relative
                    .to_string_lossy()
                    .replace(std::path::MAIN_SEPARATOR, "/"),
            )
        }
        _ => None,
    }
}

pub(crate) fn namespace_root(root: &str, namespace: &[String]) -> exn::Result<String, IoError> {
    namespace
        .iter()
        .try_fold(root.to_owned(), |parent, part| safe_child(&parent, part))
}

pub(crate) fn safe_child(root: &str, child: &str) -> exn::Result<String, IoError> {
    if child.is_empty()
        || matches!(child, "." | "..")
        || child.contains(['/', '\\', '%', '?', '#', '\0'])
    {
        exn::bail!(IoError::invalid_sql("Invalid mounted path component"));
    }
    if goose_io::is_remote_uri(root) {
        Ok(child_uri(root, child))
    } else {
        let path = goose_io::local_path_from_location(root)?;
        Ok(Path::new(&path).join(child).to_string_lossy().into_owned())
    }
}

pub(crate) fn context_rows(
    schema: Schema,
    rows: Vec<Vec<ScalarValue>>,
) -> exn::Result<SqlOutput, DataFrameError> {
    let batch = rows_batch(&schema, rows)?;
    Ok(crate::context::rows_output(vec![batch], schema))
}

pub(crate) fn rows_batch(
    schema: &Schema,
    rows: Vec<Vec<ScalarValue>>,
) -> exn::Result<goose_vector::RowVector, DataFrameError> {
    let mut columns = vec![Vec::with_capacity(rows.len()); schema.len()];
    for row in rows {
        for (col, value) in columns.iter_mut().zip(row) {
            col.push(value);
        }
    }
    let num_rows = columns.first().map_or(0, Vec::len);
    crate::context::metadata::row_vector_from_columns(schema, &columns, num_rows)
}

#[cfg(feature = "test-utils")]
impl SessionContext {
    pub fn mount_credentials_for_test(
        &self,
        mount: &goose_lakehouse::mounts::MountSpec,
        location: &str,
    ) -> exn::Result<goose_io::credentials::StorageCredentials, goose_io::IoError> {
        self.mount_credentials(mount, location)
    }

    pub fn set_scan_byte_budget_for_test(&mut self, budget: goose_vector::ScanByteBudget) {
        self.config.scan_byte_budget = budget;
    }

    pub fn workspace_budget_for_test(
        &self,
        limits: &goose_lakehouse::workspace::WorkspaceLimits,
    ) -> exn::Result<goose_vector::ScanByteBudget, DataFrameError> {
        self.workspace_budget(limits, None, None)
    }
}
