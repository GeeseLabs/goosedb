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
use goose_io::IcebergTableSource;
use goose_io::IoError;
use goose_io::child_uri;
use goose_io::credentials::StorageCredentials;
use goose_io::iceberg::rest_client::TableIdentifier;
use goose_io::iceberg::rest_table::RestTable;
use goose_io::mounts::MountKind;
use goose_io::mounts::MountRegistry;
use goose_io::mounts::MountSpec;
use goose_io::secrets::SecretRegistry;
use goose_io::workspace::WorkspaceSpec;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_sample::SampleDataset;
use goose_sample::SampleMountSpec;
use goose_sql::ContextStatement;
use goose_vector::TableSource;
pub use workspace::RemoteView;
pub use workspace::workspace_limits;

use super::SessionContext;
use super::SqlOutput;
use crate::DataFrameError;

#[derive(Clone, Default)]
pub struct RuntimeContext {
    temp_views: BTreeMap<String, sql_views::TempView>,
    expanding: BTreeSet<String>,
    // Only child binders populate this. Discard with the view's binding scope.
    bound_dependencies: Arc<parking_lot::Mutex<BTreeMap<String, Option<goose_ir::LogicalPlan>>>>,
    mounts: MountRegistry,
    secrets: SecretRegistry,
    database: Option<String>,
    namespace: Option<String>,
    settings: BTreeMap<String, String>,
    stage_mode: Option<goose_ir::StageExecutionMode>,
    bound: Option<Arc<workspace::BoundWorkspace>>,
}

impl std::fmt::Debug for RuntimeContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeContext")
            .field("database", &self.database)
            .field("namespace", &self.namespace)
            .field("mounts", &self.mounts)
            .field("secrets", &self.secrets)
            .field("setting_count", &self.settings.len())
            .finish()
    }
}

impl RuntimeContext {
    pub fn read_limits(&self) -> exn::Result<goose_vector::ReadLimits, goose_io::IoError> {
        let mut reads = self.bound_read_limits();
        if let Some(spec) = self.workspace() {
            reads.intersect(spec.read_limits()?);
        }
        Ok(reads)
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

    pub fn settings(&self) -> &BTreeMap<String, String> {
        &self.settings
    }

    pub fn setting(&self, key: &str) -> Option<&str> {
        self.settings.get(key).map(String::as_str)
    }

    pub(super) fn name_parts<'a>(
        &'a self,
        name: &'a str,
    ) -> Option<(&'a MountSpec, Option<&'a str>, &'a str)> {
        if name.contains(['/', '\\', ':']) {
            return None;
        }
        // A directory namespace can span several child directories. Keep
        // the full prefix so reads and implicit write locations agree.
        if let Some((prefix, leaf)) = name.rsplit_once('.')
            && let Some((first, namespace)) = prefix.split_once('.')
        {
            if let Some(mount) = self.mounts.resolve(first) {
                if mount.kind == MountKind::Directory {
                    return Some((mount, Some(namespace), leaf));
                }
            } else if let Some(mount) = self.mounts.resolve(self.database()?)
                && mount.kind == MountKind::Directory
            {
                return Some((mount, Some(prefix), leaf));
            }
        }
        self.qualified_name_parts(name.split('.'))
    }

    fn qualified_name_parts<'a>(
        &'a self,
        mut parts: impl Iterator<Item = &'a str>,
    ) -> Option<(&'a MountSpec, Option<&'a str>, &'a str)> {
        let first = parts.next()?;
        match (parts.next(), parts.next(), parts.next()) {
            (None, None, None) => Some((
                self.mounts.resolve(self.database()?)?,
                self.namespace(),
                first,
            )),
            (Some(table), None, None) => {
                if let Some(mount) = self.mounts.resolve(first) {
                    Some((mount, None, table))
                } else {
                    Some((self.mounts.resolve(self.database()?)?, Some(first), table))
                }
            }
            (Some(ns), Some(table), None) => Some((self.mounts.resolve(first)?, Some(ns), table)),
            _ => None,
        }
    }
}

pub(super) fn directory_table_id(namespace: Option<&str>, name: &str) -> TableIdentifier {
    TableIdentifier {
        namespace: namespace
            .unwrap_or("default")
            .split('\x1f')
            .map(str::to_owned)
            .collect(),
        name: name.to_owned(),
    }
}

/// A resolved table with the storage authority of its mount.
pub struct MountedTable {
    pub source: Arc<dyn TableSource>,
    pub location: String,
    pub credentials: StorageCredentials,
}

/// Resolved target for `REGISTER TABLE ... USING ICEBERG LOCATION '...'`.
#[doc(hidden)]
pub enum CatalogRegistrationPlan {
    S3Cas(
        goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter,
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

    pub(crate) fn install_database_mount(&mut self, mount: MountSpec) {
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
        use goose_io::workspace::TrustPosture;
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
        if let Some((mount, namespace, table)) =
            table.and_then(|name| self.runtime.name_parts(name))
        {
            if mount.kind == MountKind::IcebergRest {
                return self
                    .rest_table(mount, namespace, table)?
                    .write_credentials(location, |grants| {
                        self.rest_credentials(mount, location, grants)
                    });
            }
            if matches!(mount.kind, MountKind::Iceberg) {
                if !location_within_directory(&mount.source, location) {
                    exn::bail!(IoError::access_denied(
                        "Table location is outside its Iceberg mount"
                    ));
                }
                // The publisher accesses both the table and its pointer at the warehouse root.
                return self.mount_credentials(mount, &mount.source);
            }
            if goose_io::same_storage_location(location, &mount.source)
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
    pub(super) fn rest_table(
        &self,
        mount: &MountSpec,
        namespace: Option<&str>,
        table: &str,
    ) -> exn::Result<RestTable, IoError> {
        let id = directory_table_id(namespace, table);
        let client = mount.rest_client_for(&self.runtime.secrets, self.caller.as_ref())?;
        Ok(RestTable::new(client, id.namespace, id.name))
    }

    /// Storage credentials of a REST table: the grants its catalog vended, or those of the
    /// mount or session when the catalog vends none.
    pub(super) fn rest_credentials(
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

    pub(crate) fn mounted_table(
        &self,
        name: &str,
    ) -> exn::Result<Option<Arc<dyn TableSource>>, IoError> {
        let Some((mount, namespace, table)) = self.runtime.name_parts(name) else {
            return Ok(None);
        };
        Ok(self
            .resolve_mount_table(mount, namespace, table, name, true)?
            .map(|table| table.source))
    }

    /// Resolves one table in an attached mount without adding it to the session catalog.
    pub fn inspect_mount_table(
        &self,
        database: &str,
        namespace: Option<&str>,
        table: &str,
        name: &str,
    ) -> exn::Result<Option<MountedTable>, IoError> {
        let _context = self.enter_context();
        let mount = self
            .runtime
            .mounts
            .resolve(database)
            .ok_or_else(|| IoError::table_not_found("Database is not attached"))?;
        self.resolve_mount_table(mount, namespace, table, name, false)
    }

    fn resolve_mount_table(
        &self,
        mount: &MountSpec,
        namespace: Option<&str>,
        table: &str,
        name: &str,
        scan: bool,
    ) -> exn::Result<Option<MountedTable>, IoError> {
        let check = |path: &str| -> exn::Result<(), IoError> {
            if self
                .catalog_filter
                .as_ref()
                .is_some_and(|filter| !filter(name, Some(&mount.alias), Some(path), scan))
            {
                exn::bail!(IoError::access_denied("Table access denied"));
            }
            Ok(())
        };
        check(&mount.source)?;
        mount.check_caller(self.caller.as_ref())?;
        let (source, location, credentials): (Arc<dyn TableSource>, _, _) = match mount.kind {
            MountKind::Sample => {
                let (sample, location) = match (mount.sample(), namespace) {
                    (Some(sample), None | Some("main" | "default")) => {
                        (sample, mount.public_source())
                    }
                    (None, Some(dataset)) => {
                        let Ok(dataset) = SampleDataset::parse(dataset) else {
                            return Ok(None);
                        };
                        let sample = SampleMountSpec::for_dataset(dataset);
                        (sample, sample.uri())
                    }
                    _ => return Ok(None),
                };
                let source = match sample.open(name, table) {
                    Ok(source) => source,
                    Err(error) if error.code == ErrorCode::TableNotFound => return Ok(None),
                    Err(error) => return Err(error),
                };
                (Arc::new(source), location, StorageCredentials::default())
            }
            MountKind::Directory => {
                return self.open_directory_table(mount, namespace, table, name, check);
            }
            MountKind::Iceberg => {
                let credentials = self.mount_credentials(mount, &mount.source)?;
                let catalog = goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                    &mount.source,
                    credentials.clone(),
                )?;
                let identifier = directory_table_id(namespace, table);
                let location = if let Some(loaded) =
                    catalog.load_table(&identifier.namespace, &identifier.name)?
                {
                    loaded.pointer.metadata_location
                } else if let Some(path) =
                    catalog.discover(&identifier.namespace, &identifier.name)?
                {
                    path
                } else {
                    return Ok(None);
                };
                check(&location)?;
                let source =
                    IcebergTableSource::open_location(name, &location, None, credentials.clone())?;
                (Arc::new(source), location, credentials)
            }
            MountKind::IcebergRest => {
                let client = mount.rest_client_for(&self.runtime.secrets, self.caller.as_ref())?;
                let ns_owned = namespace.unwrap_or("default").to_owned();
                let table_owned = table.to_owned();
                let found = goose_io::run_io(async move {
                    client.load_registration(&ns_owned, &table_owned).await
                });
                let (location, grants) = match found {
                    Ok(value) => value,
                    Err(err) if err.code == ErrorCode::TableNotFound => return Ok(None),
                    Err(err) => return Err(err),
                };
                check(&location)?;
                self.location_policy().check_read_path(&location)?;
                let grants = self.rest_credentials(mount, &location, grants)?;
                let source =
                    IcebergTableSource::open_location(name, &location, None, grants.clone())?;
                (Arc::new(source), location, grants)
            }
        };
        Ok(Some(MountedTable {
            source,
            location,
            credentials,
        }))
    }

    pub(super) fn active_directory_namespace(&self, mount: &MountSpec) -> Option<&str> {
        self.runtime.namespace().filter(|_| {
            mount.kind == MountKind::Directory
                && self.runtime.database() == Some(mount.alias.as_str())
        })
    }

    /// Resolves the physical root directory for a `Directory` mount namespace.
    /// Maps schema `"default"` to the mount root (`Ok(None)`) when no physical
    /// `<mount.source>/default` directory exists.
    pub(super) fn resolve_directory_namespace_root(
        &self,
        mount: &MountSpec,
        namespace: Option<&str>,
    ) -> exn::Result<Option<String>, IoError> {
        let Some(ns) = namespace else {
            return Ok(None);
        };
        let candidate = namespace_root(&mount.source, ns)?;
        if ns == "default" && self.active_directory_namespace(mount) != Some("default") {
            if goose_io::is_remote_uri(&candidate) {
                let store = goose_io::OpenDalObjectStore::from_uri(
                    &candidate,
                    self.mount_credentials(mount, &candidate)?,
                )?;
                let candidate_owned = candidate.clone();
                let entries =
                    goose_io::run_io(
                        async move { store.list_entries(&candidate_owned, false).await },
                    );
                match entries {
                    Ok(list) if !list.is_empty() => return Ok(Some(candidate)),
                    Ok(_) => return Ok(None),
                    Err(err) if err.code == ErrorCode::TableNotFound => return Ok(None),
                    Err(err) => return Err(err),
                }
            } else {
                self.location_policy().check_read_path(&candidate)?;
                if !goose_io::local_path_from_location(&candidate)?.is_dir() {
                    return Ok(None);
                }
            }
        }
        Ok(Some(candidate))
    }

    pub(super) fn is_active_namespace_root(
        &self,
        mount: &MountSpec,
        location: &str,
    ) -> exn::Result<bool, IoError> {
        let Some(namespace) = self.active_directory_namespace(mount) else {
            return Ok(false);
        };
        let Some(root) = self.resolve_directory_namespace_root(mount, Some(namespace))? else {
            return Ok(false);
        };
        Ok(location_within_directory(location, &root))
    }

    pub(super) fn read_only_mount_overlaps(&self, location: &str) -> exn::Result<bool, IoError> {
        for mount in self.runtime.mounts().iter().filter(|mount| mount.read_only) {
            if location_within_directory(&mount.source, location) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Validate the physical destination even when lookup hid a namespace,
    /// or a registration supplied a path under a different mount alias.
    pub(super) fn validate_table_boundary(&self, location: &str) -> exn::Result<(), IoError> {
        if self.sink_targets.values().any(|target| {
            !goose_io::same_storage_location(location, &target.path)
                && location_within_directory(location, &target.path)
        }) {
            exn::bail!(IoError::invalid_sql(
                "Cannot modify a directory containing another table"
            ));
        }
        for mount in self
            .runtime
            .mounts()
            .iter()
            .filter(|mount| mount.kind == MountKind::Directory)
        {
            if self.is_active_namespace_root(mount, location)?
                || location_within_directory(location, &mount.source)
            {
                exn::bail!(IoError::invalid_sql(
                    "Cannot modify a mount or active namespace root"
                ));
            }
        }
        // Remote inspection needs the per-table credentials selected for publication.
        if !goose_io::is_remote_uri(location) {
            goose_io::validate_dataset_ancestors(location, &self.default_credentials())?;
        }
        Ok(())
    }

    fn open_directory_table(
        &self,
        mount: &MountSpec,
        namespace: Option<&str>,
        table: &str,
        name: &str,
        check: impl Fn(&str) -> exn::Result<(), IoError>,
    ) -> exn::Result<Option<MountedTable>, IoError> {
        let open = |location: &str| -> exn::Result<MountedTable, IoError> {
            check(location)?;
            let credentials = self.mount_credentials(mount, location)?;
            let source = goose_io::open_any_location_with_registry(
                name,
                location,
                credentials.clone(),
                &self.format_registry,
            )?;
            Ok(MountedTable {
                source,
                location: location.to_owned(),
                credentials,
            })
        };
        let root = self.resolve_directory_namespace_root(mount, namespace)?;
        let location = safe_child(root.as_deref().unwrap_or(&mount.source), table)?;
        let open_dataset = || -> exn::Result<Option<MountedTable>, IoError> {
            if self.is_active_namespace_root(mount, &location)? {
                return Ok(None);
            }
            if !goose_io::is_remote_uri(&location) {
                check(&location)?;
                let path = goose_io::local_path_from_location(&location)?;
                if path.is_dir() && contains_child_tables(&path)? {
                    return Ok(None);
                }
            }
            let resolved = open(&location)?;
            if let Some(parquet) = resolved
                .source
                .as_any()
                .downcast_ref::<goose_io::ParquetTableSource>()
                && goose_io::is_dedicated_dir_location(&location, parquet.keys())
                && !goose_io::is_parquet_layout(&location, parquet.keys())?
            {
                return Ok(None);
            }
            Ok(Some(resolved))
        };
        if !goose_io::is_remote_uri(&location) {
            self.location_policy().check_read_path(&location)?;
            let path = goose_io::local_path_from_location(&location)?;
            if path.exists()
                && let Some(resolved) = open_dataset()?
            {
                return Ok(Some(resolved));
            }
        } else {
            // Opening a remote directory already discovers the schema and reads
            // the file footers. Keep that exact source for the rest of this bind.
            match open_dataset() {
                Ok(Some(resolved)) => return Ok(Some(resolved)),
                Ok(None) => {}
                Err(err) if err.code == ErrorCode::TableNotFound => {}
                Err(err) => return Err(err),
            }
        }
        let custom = self.format_registry.extensions();
        for extension in ["parquet", "csv", "tsv", "jsonl", "ndjson", "goose"]
            .into_iter()
            .chain(custom.iter().map(String::as_str))
        {
            let candidate = format!("{location}.{extension}");
            if goose_io::is_remote_uri(&candidate) {
                use goose_io::ObjectStore;
                let store = goose_io::OpenDalObjectStore::from_uri(
                    &candidate,
                    self.mount_credentials(mount, &candidate)?,
                )?;
                let candidate_check = candidate.clone();
                match goose_io::run_io(async move { store.file_len(&candidate_check).await }) {
                    Ok(_) => return open(&candidate).map(Some),
                    Err(err) if err.code == ErrorCode::TableNotFound => {}
                    Err(err) => return Err(err),
                }
            } else {
                self.location_policy().check_read_path(&candidate)?;
                if goose_io::local_path_from_location(&candidate)?.is_file() {
                    return open(&candidate).map(Some);
                }
            }
        }
        Ok(None)
    }

    // An independent registration can share a name or even a location with
    // a mounted table. Deduplicate only readers of the same physical table.
    pub(super) fn registration_matches_mount(
        &self,
        name: &str,
        alias: &str,
        resolved: &MountedTable,
    ) -> bool {
        let matches = |target: &goose_sql::SinkTableTarget| {
            goose_io::same_storage_location(&target.path, &resolved.location)
        };
        self.sink_mount(name).as_deref() == Some(alias)
            && self.registered_target(name).as_ref().is_some_and(matches)
    }

    pub(super) fn metadata_namespaces(
        &self,
        mount: &MountSpec,
    ) -> impl Iterator<Item = Option<&str>> {
        std::iter::once(None).chain(self.active_directory_namespace(mount).map(Some))
    }

    pub(crate) fn catalog_metadata(&self) -> crate::internal::CatalogMetadata {
        let _context = self.enter_context();
        let mut metadata = crate::internal::CatalogMetadata::default();
        let mut registered = self.registered_catalog();
        registered.retain(|name, source| {
            self.visible_table(name)
                && self
                    .check_registered_source_policy(name, source.as_ref())
                    .is_ok()
        });
        for mount in self
            .runtime
            .mounts
            .catalogs()
            .filter(|m| self.visible_mount(m))
        {
            metadata.databases.push(mount.alias.clone());
            let mut seen = BTreeSet::new();
            for active in self.metadata_namespaces(mount) {
                let Ok(tables) = self.list_mounted_tables(&mount.alias, active) else {
                    continue;
                };
                for (table, namespace) in tables {
                    let namespace =
                        (matches!(mount.kind, MountKind::IcebergRest | MountKind::Iceberg)
                            || active.is_some()
                            || namespace != "default")
                            .then_some(namespace.as_str());
                    let mut parts = vec![mount.alias.clone()];
                    if let Some(ns) = namespace {
                        let separator = if mount.kind == MountKind::Directory {
                            '.'
                        } else {
                            '\x1f'
                        };
                        parts.extend(ns.split(separator).map(str::to_owned));
                    }
                    parts.push(table.clone());
                    let full = parts.join(".");
                    let Ok(Some(resolved)) =
                        self.inspect_mount_table(&mount.alias, namespace, &table, &full)
                    else {
                        continue;
                    };
                    let relative = parts[1..].join(".");
                    for key in [&full, &relative, &table] {
                        if self.registration_matches_mount(key, &mount.alias, &resolved) {
                            registered.remove(key);
                        }
                    }
                    if mount.kind == MountKind::Directory
                        && let Some(path) = relative_location(&mount.source, &resolved.location)
                        && !seen.insert(path)
                    {
                        continue;
                    }
                    metadata
                        .tables
                        .insert(parts, resolved.source.schema().clone());
                }
            }
        }
        for (name, source) in registered {
            metadata.tables.insert(vec![name], source.schema().clone());
        }
        for (name, schema) in self.views().filter(|(name, _)| {
            self.visible_table(name) && self.check_view_sources_policy(name).is_ok()
        }) {
            metadata.tables.insert(vec![name.clone()], schema.clone());
        }
        metadata
    }

    /// Lists table names and namespaces in one mount. REST namespaces use the catalog separator.
    pub fn list_mounted_tables(
        &self,
        database: &str,
        namespace: Option<&str>,
    ) -> exn::Result<Vec<(String, String)>, IoError> {
        let _context = self.enter_context();
        let mount = self
            .runtime
            .mounts
            .resolve(database)
            .ok_or_else(|| IoError::table_not_found("Database is not attached"))?;
        mount.check_caller(self.caller.as_ref())?;
        let mut names = BTreeSet::new();
        match mount.kind {
            MountKind::Sample => {
                if let Some(sample) = mount.sample() {
                    let ns = namespace.unwrap_or("default");
                    if matches!(ns, "main" | "default") {
                        names.extend(
                            sample
                                .dataset
                                .tables()
                                .iter()
                                .map(|table| ((*table).to_owned(), "default".to_owned())),
                        );
                    }
                } else {
                    let selected = namespace.map(SampleDataset::parse).transpose()?;
                    for dataset in SampleDataset::ALL
                        .into_iter()
                        .filter(|ds| selected.is_none_or(|s| *ds == s))
                    {
                        names.extend(
                            dataset
                                .tables()
                                .iter()
                                .map(|table| ((*table).to_owned(), dataset.as_str().to_owned())),
                        );
                    }
                }
            }
            MountKind::Directory => {
                let root = self.resolve_directory_namespace_root(mount, namespace)?;
                let root = root.as_deref().unwrap_or(&mount.source);
                self.location_policy().check_read_path(root)?;
                let extensions = self.format_registry.extensions();
                let mut add = |name: &str, is_dir: bool| {
                    let stem = if is_dir {
                        Some(name)
                    } else if let Some((stem, extension)) = name.rsplit_once('.') {
                        let extension = extension.to_ascii_lowercase();
                        (matches!(
                            extension.as_str(),
                            "parquet" | "csv" | "tsv" | "jsonl" | "ndjson" | "goose"
                        ) || extensions.contains(&extension))
                        .then_some(stem)
                    } else {
                        None
                    };
                    if let Some(stem) = stem.filter(|stem| !stem.starts_with(['.', '_'])) {
                        names.insert((stem.to_owned(), namespace.unwrap_or("default").to_owned()));
                    }
                };
                if goose_io::is_remote_uri(root) {
                    let store = goose_io::OpenDalObjectStore::from_uri(
                        root,
                        self.mount_credentials(mount, root)?,
                    )?;
                    let root_owned = root.to_owned();
                    for entry in
                        goose_io::run_io(
                            async move { store.list_entries(&root_owned, false).await },
                        )?
                    {
                        if entry.is_dir && self.is_active_namespace_root(mount, &entry.uri)? {
                            continue;
                        }
                        if self.location_policy().check_read_path(&entry.uri).is_err() {
                            continue;
                        }
                        if let Some(name) = entry.uri.trim_end_matches('/').rsplit('/').next() {
                            add(name, entry.is_dir);
                        }
                    }
                } else {
                    let path = goose_io::local_path_from_location(root)?;
                    let entries = std::fs::read_dir(&path)
                        .map_err(|err| goose_io::local_access_error(&path, err))?;
                    for entry in entries {
                        let entry =
                            entry.map_err(|err| goose_io::local_access_error(&path, err))?;
                        if entry.file_name().to_string_lossy().starts_with(['.', '_']) {
                            continue;
                        }
                        if self
                            .location_policy()
                            .check_read_path(&entry.path().to_string_lossy())
                            .is_err()
                        {
                            continue;
                        }
                        let file_type = entry
                            .file_type()
                            .map_err(|err| goose_io::local_access_error(&path, err))?;
                        if file_type.is_dir()
                            && (self
                                .is_active_namespace_root(mount, &entry.path().to_string_lossy())?
                                || contains_child_tables(&entry.path())?)
                        {
                            continue;
                        }
                        add(&entry.file_name().to_string_lossy(), file_type.is_dir());
                    }
                }
            }
            MountKind::Iceberg => {
                let catalog = goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                    &mount.source,
                    self.mount_credentials(mount, &mount.source)?,
                )?;
                for (ns_parts, tbl) in catalog.list_all_tables()? {
                    let ns = ns_parts.join("\x1f");
                    if namespace.is_none_or(|want| want == ns) {
                        names.insert((tbl, ns));
                    }
                }
            }
            MountKind::IcebergRest => {
                let client = mount.rest_client_for(&self.runtime.secrets, self.caller.as_ref())?;
                let namespaces = if let Some(namespace) = namespace {
                    vec![namespace.to_owned()]
                } else {
                    let client_ns = client.clone();
                    goose_io::run_io(async move { client_ns.list_namespaces().await })?
                        .into_iter()
                        .map(|parts| parts.join("\x1f"))
                        .collect()
                };
                for ns in namespaces {
                    let client_tbl = client.clone();
                    for ident in goose_io::run_io(async move { client_tbl.list_tables(&ns).await })?
                    {
                        names.insert((ident.name, ident.namespace.join("\x1f")));
                    }
                }
            }
        }
        if let Some(filter) = &self.catalog_filter {
            names.retain(|(table, ns)| {
                let name = if namespace.is_none()
                    && ns == "default"
                    && !matches!(mount.kind, MountKind::IcebergRest | MountKind::Iceberg)
                {
                    format!("{database}.{table}")
                } else {
                    format!("{database}.{}.{table}", ns.replace('\x1f', "."))
                };
                filter(&name, Some(database), Some(&mount.source), false)
            });
        }
        Ok(names.into_iter().collect())
    }

    pub fn read_context_statement(
        &self,
        statement: &ContextStatement,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        let schema = goose_sql::context_statement_result_schema(statement);
        let rows = match statement {
            ContextStatement::ShowRecursionDepth => {
                vec![vec![ScalarValue::UInt64(
                    self.config.max_recursion_iterations,
                )]]
            }
            ContextStatement::ShowSandbox => self.sandbox_rows(),
            ContextStatement::ShowDatabases => {
                let mut rows: Vec<Vec<ScalarValue>> = self
                    .runtime
                    .mounts
                    .catalogs()
                    .filter(|mount| self.visible_mount(mount))
                    .map(|mount| {
                        vec![
                            ScalarValue::Utf8(mount.alias.clone()),
                            ScalarValue::Utf8(mount.kind.as_str().to_owned()),
                            ScalarValue::Utf8(mount.public_source()),
                            ScalarValue::Boolean(mount.read_only),
                            ScalarValue::Boolean(
                                self.runtime.database.as_ref() == Some(&mount.alias),
                            ),
                        ]
                    })
                    .collect();
                if self.runtime.mounts.resolve("memory").is_none() {
                    rows.push(vec![
                        ScalarValue::Utf8("memory".into()),
                        ScalarValue::Utf8("memory".into()),
                        ScalarValue::Utf8("memory://".into()),
                        ScalarValue::Boolean(self.is_read_only()),
                        ScalarValue::Boolean(self.runtime.database.is_none()),
                    ]);
                    rows.sort_by(|a, b| match (&a[0], &b[0]) {
                        (ScalarValue::Utf8(x), ScalarValue::Utf8(y)) => x.cmp(y),
                        _ => std::cmp::Ordering::Equal,
                    });
                }
                rows
            }
            ContextStatement::ShowSchemas { database } => self
                .catalog_schemas(database.as_deref())?
                .into_iter()
                .map(|(catalog, namespace)| {
                    vec![ScalarValue::Utf8(catalog), ScalarValue::Utf8(namespace)]
                })
                .collect(),
            ContextStatement::ShowViewsFrom {
                database,
                namespace,
            } if database.eq_ignore_ascii_case("memory")
                && self.runtime.mounts.resolve(database).is_none() =>
            {
                if let Some(ns) = namespace.as_deref()
                    && !ns.eq_ignore_ascii_case("default")
                {
                    exn::bail!(DataFrameError::invalid_sql(format!(
                        "Unknown schema '{ns}' in catalog 'memory'"
                    )));
                }
                let mut names: Vec<&String> = self
                    .views()
                    .map(|(name, _)| name)
                    .filter(|name| self.visible_table(name))
                    .collect();
                names.sort();
                names
                    .into_iter()
                    .map(|name| {
                        vec![
                            ScalarValue::Utf8(name.clone()),
                            ScalarValue::Utf8("default".into()),
                        ]
                    })
                    .collect()
            }
            ContextStatement::ShowViewsFrom {
                database,
                namespace,
            } => self
                .list_sql_views(database, namespace.as_deref())?
                .into_iter()
                .map(|(name, ns)| {
                    vec![
                        ScalarValue::Utf8(name),
                        ScalarValue::Utf8(ns.replace('\x1f', ".")),
                    ]
                })
                .collect(),
            ContextStatement::ShowTablesFrom {
                database,
                namespace,
            } if database.eq_ignore_ascii_case("memory")
                && self.runtime.mounts.resolve(database).is_none() =>
            {
                if let Some(ns) = namespace.as_deref()
                    && !ns.eq_ignore_ascii_case("default")
                {
                    exn::bail!(DataFrameError::invalid_sql(format!(
                        "Unknown schema '{ns}' in catalog 'memory'"
                    )));
                }
                let registered = self.registered_catalog();
                let mut names: Vec<&String> = registered
                    .keys()
                    .filter(|name| self.is_memory_catalog_table(name))
                    .chain(self.views().map(|(name, _)| name))
                    .filter(|name| self.visible_table(name))
                    .collect();
                names.sort();
                names.dedup();
                names
                    .into_iter()
                    .map(|name| {
                        vec![
                            ScalarValue::Utf8(name.clone()),
                            ScalarValue::Utf8("default".into()),
                        ]
                    })
                    .collect()
            }
            ContextStatement::ShowTablesFrom {
                database,
                namespace,
            } => self
                .list_mounted_tables(database, namespace.as_deref())
                .map_err(DataFrameError::from_io)?
                .into_iter()
                .map(|(name, namespace)| {
                    vec![
                        ScalarValue::Utf8(name),
                        ScalarValue::Utf8(namespace.replace('\x1f', ".")),
                    ]
                })
                .collect(),
            _ => exn::bail!(DataFrameError::invalid_sql(
                "Session statement requires a mutable SQL session"
            )),
        };
        context_rows(schema, rows)
    }

    /// Resolve the writable catalog and identifier without registering a table.
    #[doc(hidden)]
    pub fn plan_registration(
        &self,
        name: &[String],
    ) -> exn::Result<CatalogRegistrationPlan, DataFrameError> {
        let _context = self.enter_context();
        let (mount, namespace, table) = self
            .runtime
            .qualified_name_parts(name.iter().map(String::as_str))
            .ok_or_else(|| {
                DataFrameError::invalid_sql("REGISTER TABLE requires a mounted Iceberg catalog")
            })?;
        if !matches!(mount.kind, MountKind::Iceberg) {
            exn::bail!(DataFrameError::invalid_sql(
                "REGISTER TABLE requires an Iceberg catalog"
            ));
        }
        if mount.read_only {
            exn::bail!(DataFrameError::invalid_sql(
                "Cannot register a table on a read-only mount"
            ));
        }
        let credentials = self
            .mount_credentials(mount, &mount.source)
            .map_err(DataFrameError::from_io)?;
        self.validate_write_location(&mount.source)?;
        let id = directory_table_id(namespace, table);
        let catalog = goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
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
                self.read_context_statement(&ContextStatement::ShowRecursionDepth)
            }
            ContextStatement::SetSandbox(update) => {
                self.apply_sandbox_update(update)?;
                self.read_context_statement(&ContextStatement::ShowSandbox)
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
            ContextStatement::RegisterTable { name, location } => {
                let (table_name, table_uuid) = match self.plan_registration(&name)? {
                    CatalogRegistrationPlan::S3Cas(catalog, ns, tbl) => {
                        let committed = catalog
                            .register_table(&ns, &tbl, &location)
                            .map_err(DataFrameError::from_io)?;
                        (committed.ident.name, committed.pointer.table_uuid)
                    }
                };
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
            statement => self.read_context_statement(&statement),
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
        posture: goose_io::workspace::TrustPosture,
    ) -> exn::Result<(), DataFrameError> {
        let spec =
            goose_io::workspace::parse_str(text, goose_io::workspace::WorkspaceFormat::sniff(text))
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
        self.config.stage_execution_mode = runtime.stage_mode.unwrap_or(self.base_stage_mode);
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

    pub(super) fn unregister_sinks_at(&mut self, matches: impl Fn(&str) -> bool) {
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

    pub(super) fn is_workspace_relation(&self, name: &str) -> bool {
        self.external_locations(name).is_some() || self.view_schema(name).is_some()
    }

    /// Identifies the attached mount, optional namespace, and physical table name.
    pub fn runtime_mount_for_table<'a>(
        &'a self,
        name: &'a str,
    ) -> Option<(&'a MountSpec, Option<&'a str>, &'a str)> {
        if self.is_workspace_relation(name) {
            return None;
        }
        self.runtime.name_parts(name)
    }
}

/// Path canonicalization does not collapse hard links to the same local file.
#[cfg(unix)]
pub(super) fn local_file_identity(location: &str) -> exn::Result<Option<(u64, u64)>, IoError> {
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

pub(super) fn relative_location(root: &str, location: &str) -> Option<String> {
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

// Reject namespace directories before recursive discovery opens child table files.
fn contains_child_tables(path: &Path) -> exn::Result<bool, IoError> {
    let access_error = |err| goose_io::local_access_error(path, err);
    for entry in std::fs::read_dir(path).map_err(access_error)? {
        let entry = entry.map_err(access_error)?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if goose_io::glob_hive::hidden_entry(&name) {
            continue;
        }
        let dir = entry.file_type().map_err(access_error)?.is_dir();
        if dir && !goose_io::hive_partition(&name) && !matches!(name.as_ref(), "data" | "metadata")
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(super) fn namespace_root(root: &str, namespace: &str) -> exn::Result<String, IoError> {
    namespace
        .split('.')
        .try_fold(root.to_owned(), |parent, part| safe_child(&parent, part))
}

pub(super) fn safe_child(root: &str, child: &str) -> exn::Result<String, IoError> {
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
    Ok(SqlOutput::Rows {
        batches: vec![batch],
        schema,
        profile: Default::default(),
    })
}

pub(super) fn rows_batch(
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
    super::metadata::row_vector_from_columns(schema, &columns, num_rows)
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl SessionContext {
    pub fn mount_credentials_for_test(
        &self,
        mount: &goose_io::mounts::MountSpec,
        location: &str,
    ) -> exn::Result<goose_io::credentials::StorageCredentials, goose_io::IoError> {
        self.mount_credentials(mount, location)
    }

    pub fn set_scan_byte_budget_for_test(&mut self, budget: goose_vector::ScanByteBudget) {
        self.config.scan_byte_budget = budget;
    }

    pub fn workspace_budget_for_test(
        &self,
        limits: &goose_io::workspace::WorkspaceLimits,
    ) -> exn::Result<goose_vector::ScanByteBudget, DataFrameError> {
        self.workspace_budget(limits, None, None)
    }
}
