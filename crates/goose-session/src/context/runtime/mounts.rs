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

//! Mount resolution, directory discovery, table-boundary validation, and catalog enumeration.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use goose_io::IoError;
use goose_io::credentials::StorageCredentials;
use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_lakehouse::IcebergTableSource;
use goose_lakehouse::mounts::MountKind;
use goose_lakehouse::mounts::MountSpec;
use goose_sample::SampleDataset;
use goose_sample::SampleMountSpec;
use goose_vector::TableSource;

use crate::context::SessionContext;
use crate::context::runtime::MountedRelation;
use crate::context::runtime::location_within_directory;
use crate::context::runtime::namespace_root;
use crate::context::runtime::parse_legacy_namespace_levels;
use crate::context::runtime::relative_location;
use crate::context::runtime::safe_child;

/// A resolved table with the storage authority of its mount.
pub struct MountedTable {
    pub source: Arc<dyn TableSource>,
    pub location: String,
    pub credentials: StorageCredentials,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MetadataScanKind {
    RelationsOnly,
    ViewsOnly,
    WithSchemas,
}

/// Names and schemas for local catalog completion. Each name retains its SQL identifier components.
#[derive(Default)]
pub struct CatalogMetadata {
    pub databases: Vec<String>,
    pub tables: BTreeMap<Vec<String>, Schema>,
    pub views: BTreeSet<Vec<String>>,
}

impl SessionContext {
    pub(crate) fn mounted_table(
        &self,
        name: &str,
    ) -> exn::Result<Option<Arc<dyn TableSource>>, IoError> {
        let Some(mounted) = self.runtime.name_parts(name) else {
            return Ok(None);
        };
        Ok(self
            .resolve_mount_table(&mounted, name, true)?
            .map(|table| table.source))
    }

    /// Resolves the metadata location and credentials of a mounted Iceberg table without opening
    /// a base [`IcebergTableSource`] or reading any manifest list `.avro` files. Returns `Ok(None)`
    /// when `name` is not a mounted Iceberg table (including non-Iceberg mounts so callers can
    /// report the standard format error via `with_iceberg_source_checked`).
    pub(crate) fn mounted_iceberg_metadata_location(
        &self,
        name: &str,
    ) -> exn::Result<Option<(String, StorageCredentials)>, IoError> {
        let Some(mounted) = self.runtime.name_parts(name) else {
            return Ok(None);
        };
        let mount = mounted.mount;
        let check = |path: &str| -> exn::Result<(), IoError> {
            if self
                .catalog_filter
                .as_ref()
                .is_some_and(|filter| !filter(name, Some(&mount.alias), Some(path), true))
            {
                exn::bail!(IoError::access_denied("Table access denied"));
            }
            Ok(())
        };
        check(&mount.source)?;
        mount.check_caller(self.caller.as_ref())?;
        match mount.kind {
            MountKind::Sample => Ok(None),
            MountKind::Directory => {
                let root =
                    self.resolve_directory_namespace_root(mount, mounted.namespace.as_deref())?;
                let location =
                    safe_child(root.as_deref().unwrap_or(&mount.source), &mounted.table)?;
                if self.is_active_namespace_root(mount, &location)? {
                    return Ok(None);
                }
                if goose_io::is_remote_uri(&location) {
                    check(&location)?;
                    let credentials = self.mount_credentials(mount, &location)?;
                    let opendal =
                        goose_io::OpenDalObjectStore::from_uri(&location, credentials.clone())?;
                    match goose_lakehouse::iceberg::metadata::find_latest_metadata_location_in_store(
                        &opendal, &location,
                    ) {
                        Ok(Some((_, meta_uri, _))) => {
                            check(&meta_uri)?;
                            Ok(Some((meta_uri, credentials)))
                        }
                        Ok(None) => Ok(None),
                        Err(err) if err.code == ErrorCode::TableNotFound => Ok(None),
                        Err(err) => Err(err),
                    }
                } else {
                    self.location_policy().check_read_path(&location)?;
                    check(&location)?;
                    let path = goose_io::local_path_from_location(&location)?;
                    if path.is_dir()
                        && !contains_child_tables(&path)?
                        && goose_lakehouse::iceberg::metadata::try_is_iceberg_table_dir(&path)?
                    {
                        let credentials = self.mount_credentials(mount, &location)?;
                        Ok(Some((location, credentials)))
                    } else {
                        Ok(None)
                    }
                }
            }
            MountKind::Iceberg => {
                let credentials = self.mount_credentials(mount, &mount.source)?;
                let catalog =
                    goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open_for_global(
                        self.global_context(),
                        &mount.source,
                        credentials.clone(),
                    )?;
                for identifier in mounted.read_table_ids() {
                    match catalog.load_table_entry(&identifier.namespace, &identifier.name)? {
                        Some(
                            goose_lakehouse::iceberg::s3_cas_catalog::CatalogTableEntry::Iceberg(
                                loaded,
                            ),
                        ) => {
                            let location = loaded.pointer.metadata_location;
                            check(&location)?;
                            return Ok(Some((location, credentials)));
                        }
                        Some(
                            goose_lakehouse::iceberg::s3_cas_catalog::CatalogTableEntry::Generic(_),
                        ) => {
                            return Ok(None);
                        }
                        None => {
                            if let Some(location) =
                                catalog.discover(&identifier.namespace, &identifier.name)?
                            {
                                check(&location)?;
                                return Ok(Some((location, credentials)));
                            }
                        }
                    }
                }
                Ok(None)
            }
            MountKind::IcebergRest => {
                let client = mount.rest_client_for(&self.runtime.secrets, self.caller.as_ref())?;
                for identifier in mounted.read_table_ids() {
                    let client = client.clone();
                    let ns_owned = identifier.namespace.join("\x1f");
                    let table_owned = identifier.name;
                    let found = goose_io::run_io_on(self.global_context(), async move {
                        client.load_registration(&ns_owned, &table_owned).await
                    });
                    let (location, grants) = match found {
                        Ok(value) => value,
                        Err(err) if err.code == ErrorCode::TableNotFound => continue,
                        Err(err) => return Err(err),
                    };
                    check(&location)?;
                    self.location_policy().check_read_path(&location)?;
                    let grants = self.rest_credentials(mount, &location, grants)?;
                    return Ok(Some((location, grants)));
                }
                Ok(None)
            }
        }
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
        let mounted = MountedRelation {
            mount,
            namespace: parse_legacy_namespace_levels(mount, namespace),
            table: table.to_owned(),
        };
        self.resolve_mount_table(&mounted, name, false)
    }

    pub(crate) fn inspect_mount_table_parts(
        &self,
        database: &str,
        namespace: Option<&[String]>,
        table: &str,
        name: &str,
    ) -> exn::Result<Option<MountedTable>, IoError> {
        let _context = self.enter_context();
        let mount = self
            .runtime
            .mounts
            .resolve(database)
            .ok_or_else(|| IoError::table_not_found("Database is not attached"))?;
        let mounted = MountedRelation {
            mount,
            namespace: namespace.map(|ns| ns.to_vec()),
            table: table.to_owned(),
        };
        self.resolve_mount_table(&mounted, name, false)
    }

    fn resolve_mount_table(
        &self,
        mounted: &MountedRelation<'_>,
        name: &str,
        scan: bool,
    ) -> exn::Result<Option<MountedTable>, IoError> {
        let mount = mounted.mount;
        let namespace = mounted.namespace.as_deref();
        let table = mounted.table.as_str();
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
                let single_ns = namespace.and_then(|ns| match ns {
                    [only] => Some(only.as_str()),
                    _ => None,
                });
                let (sample, location) = match (mount.sample(), single_ns) {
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
                let catalog =
                    goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open_for_global(
                        self.global_context(),
                        &mount.source,
                        credentials.clone(),
                    )?;
                let mut resolved = None;
                for identifier in mounted.read_table_ids() {
                    match catalog.load_table_entry(&identifier.namespace, &identifier.name)? {
                        Some(
                            goose_lakehouse::iceberg::s3_cas_catalog::CatalogTableEntry::Iceberg(
                                loaded,
                            ),
                        ) => {
                            let location = loaded.pointer.metadata_location;
                            check(&location)?;
                            let source = IcebergTableSource::open_location(
                                name,
                                &location,
                                None,
                                credentials.clone(),
                            )?;
                            resolved = Some((
                                Arc::new(source) as Arc<dyn TableSource>,
                                location,
                                credentials.clone(),
                            ));
                            break;
                        }
                        Some(
                            goose_lakehouse::iceberg::s3_cas_catalog::CatalogTableEntry::Generic(
                                loaded,
                            ),
                        ) => {
                            let location = loaded.pointer.location.clone();
                            check(&location)?;
                            let table_creds = if location_within_directory(&mount.source, &location)
                            {
                                self.mount_credentials(mount, &location)?
                            } else {
                                self.credentials_for_location(&location)?
                            };
                            let source = goose_lakehouse::open_cas_generic_table(
                                name,
                                &loaded.pointer,
                                &Default::default(),
                                table_creds.clone(),
                                &self.format_registry,
                            )?;
                            resolved = Some((source, location, table_creds));
                            break;
                        }
                        None => {
                            if let Some(location) =
                                catalog.discover(&identifier.namespace, &identifier.name)?
                            {
                                check(&location)?;
                                let source = IcebergTableSource::open_location(
                                    name,
                                    &location,
                                    None,
                                    credentials.clone(),
                                )?;
                                resolved = Some((
                                    Arc::new(source) as Arc<dyn TableSource>,
                                    location,
                                    credentials.clone(),
                                ));
                                break;
                            }
                        }
                    }
                }
                let Some(found) = resolved else {
                    return Ok(None);
                };
                found
            }
            MountKind::IcebergRest => {
                let client = mount.rest_client_for(&self.runtime.secrets, self.caller.as_ref())?;
                let mut found_rest = None;
                for identifier in mounted.read_table_ids() {
                    let client = client.clone();
                    let ns_owned = identifier.namespace.join("\x1f");
                    let table_owned = identifier.name;
                    match goose_io::run_io_on(self.global_context(), async move {
                        client.load_registration(&ns_owned, &table_owned).await
                    }) {
                        Ok(value) => {
                            found_rest = Some(value);
                            break;
                        }
                        Err(err) if err.code == ErrorCode::TableNotFound => continue,
                        Err(err) => return Err(err),
                    }
                }
                let Some((location, grants)) = found_rest else {
                    return Ok(None);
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

    pub(crate) fn active_directory_namespace(&self, mount: &MountSpec) -> Option<&str> {
        self.runtime.namespace().filter(|_| {
            mount.kind == MountKind::Directory
                && self.runtime.database() == Some(mount.alias.as_str())
        })
    }

    /// Resolves the physical root directory for a `Directory` mount namespace.
    /// Maps schema `"default"` to the mount root (`Ok(None)`) when no physical
    /// `<mount.source>/default` directory exists.
    pub(crate) fn resolve_directory_namespace_root(
        &self,
        mount: &MountSpec,
        namespace: Option<&[String]>,
    ) -> exn::Result<Option<String>, IoError> {
        let Some(ns) = namespace.filter(|parts| !parts.is_empty()) else {
            return Ok(None);
        };
        let candidate = namespace_root(&mount.source, ns)?;
        if ns.len() == 1
            && ns[0] == "default"
            && self.active_directory_namespace(mount) != Some("default")
        {
            if goose_io::is_remote_uri(&candidate) {
                let store = goose_io::OpenDalObjectStore::from_uri_for_host(
                    Arc::clone(self.global_context()),
                    &candidate,
                    self.mount_credentials(mount, &candidate)?,
                )?;
                let candidate_owned = candidate.clone();
                let entries = goose_io::run_io_on(self.global_context(), async move {
                    store.list_entries(&candidate_owned, false).await
                });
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

    pub(crate) fn is_active_namespace_root(
        &self,
        mount: &MountSpec,
        location: &str,
    ) -> exn::Result<bool, IoError> {
        let Some(namespace) = self.active_directory_namespace(mount) else {
            return Ok(false);
        };
        let levels: Vec<String> = namespace.split('.').map(str::to_owned).collect();
        let Some(root) = self.resolve_directory_namespace_root(mount, Some(&levels))? else {
            return Ok(false);
        };
        Ok(location_within_directory(location, &root))
    }

    pub(crate) fn read_only_mount_overlaps(&self, location: &str) -> exn::Result<bool, IoError> {
        for mount in self.runtime.mounts().iter().filter(|mount| mount.read_only) {
            if location_within_directory(&mount.source, location) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Validate the physical destination even when lookup hid a namespace,
    /// or a registration supplied a path under a different mount alias.
    pub(crate) fn validate_table_boundary(&self, location: &str) -> exn::Result<(), IoError> {
        if self.sink_targets.values().any(|target| {
            !goose_lakehouse::same_storage_location(location, &target.path)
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
            goose_lakehouse::validate_dataset_ancestors(location, &self.default_credentials())?;
        }
        Ok(())
    }

    fn open_directory_table(
        &self,
        mount: &MountSpec,
        namespace: Option<&[String]>,
        table: &str,
        name: &str,
        check: impl Fn(&str) -> exn::Result<(), IoError>,
    ) -> exn::Result<Option<MountedTable>, IoError> {
        let open = |location: &str| -> exn::Result<MountedTable, IoError> {
            check(location)?;
            let credentials = self.mount_credentials(mount, location)?;
            let source = goose_lakehouse::open_any_location_with_registry(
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
            if let goose_vector::source::TableStorage::Parquet { keys, .. } =
                resolved.source.storage()
                && goose_lakehouse::is_dedicated_dir_location(&location, keys)
                && !goose_lakehouse::is_parquet_layout(&location, keys)?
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
        for extension in goose_io::dataset_layout::DIRECTORY_CATALOG_EXTENSIONS
            .iter()
            .copied()
            .chain(custom.iter().map(String::as_str))
        {
            let candidate = format!("{location}.{extension}");
            if goose_io::is_remote_uri(&candidate) {
                use goose_io::ObjectStore;
                let store = goose_io::OpenDalObjectStore::from_uri_for_host(
                    Arc::clone(self.global_context()),
                    &candidate,
                    self.mount_credentials(mount, &candidate)?,
                )?;
                let candidate_check = candidate.clone();
                match goose_io::run_io_on(self.global_context(), async move {
                    store.file_len(&candidate_check).await
                }) {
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
    pub(crate) fn registration_matches_mount(
        &self,
        name: &str,
        alias: &str,
        resolved: &MountedTable,
    ) -> bool {
        let matches = |target: &goose_sql::SinkTableTarget| {
            goose_lakehouse::same_storage_location(&target.path, &resolved.location)
        };
        self.sink_mount(name).as_deref() == Some(alias)
            && self.registered_target(name).as_ref().is_some_and(matches)
    }

    pub(crate) fn metadata_namespaces(
        &self,
        mount: &MountSpec,
    ) -> impl Iterator<Item = Option<&str>> {
        std::iter::once(None).chain(self.active_directory_namespace(mount).map(Some))
    }

    pub fn catalog_metadata(&self) -> CatalogMetadata {
        self.catalog_metadata_scoped(None, None, MetadataScanKind::WithSchemas)
            .expect("unscoped catalog_metadata skips unavailable mounts")
    }

    pub(crate) fn catalog_metadata_scoped(
        &self,
        catalog_filter: Option<&str>,
        schema_filter: Option<&str>,
        kind: MetadataScanKind,
    ) -> exn::Result<CatalogMetadata, crate::DataFrameError> {
        let _context = self.enter_context();
        let include_tables = kind != MetadataScanKind::ViewsOnly;
        let include_schemas = kind == MetadataScanKind::WithSchemas;
        let mut metadata = CatalogMetadata::default();
        let binder = goose_sql::SqlBinder::new(self);
        let mut walk = crate::context::runtime::sql_views::ViewWalk::default();
        let mut registered = if include_tables {
            let mut registered = self.registered_catalog();
            registered.retain(|name, source| {
                self.visible_table(name)
                    && self
                        .check_registered_source_policy(name, source.as_ref())
                        .is_ok()
            });
            registered
        } else {
            Default::default()
        };
        for mount in self
            .runtime
            .mounts
            .catalogs()
            .filter(|m| self.visible_mount(m) && catalog_filter.is_none_or(|c| m.alias == c))
        {
            metadata.databases.push(mount.alias.clone());
            if include_tables {
                let mut seen = BTreeSet::new();
                let namespaces: Vec<Option<String>> = match (catalog_filter, schema_filter) {
                    (Some(_), Some(ns)) => match mount.kind {
                        MountKind::Iceberg | MountKind::IcebergRest => {
                            if ns.is_empty() {
                                Vec::new()
                            } else {
                                let mut candidates = vec![Some(ns.to_owned())];
                                if ns.contains('.')
                                    && !ns.contains('\x1f')
                                    && !ns.split('.').any(str::is_empty)
                                {
                                    candidates.push(Some(ns.replace('.', "\x1f")));
                                }
                                candidates
                            }
                        }
                        MountKind::Sample if mount.sample().is_none() => {
                            if SampleDataset::parse(ns).is_ok() {
                                vec![Some(ns.to_owned())]
                            } else {
                                Vec::new()
                            }
                        }
                        MountKind::Directory if !ns.is_empty() && ns != "default" => {
                            vec![Some(ns.to_owned())]
                        }
                        _ => self
                            .metadata_namespaces(mount)
                            .map(|n| n.map(str::to_owned))
                            .collect(),
                    },
                    _ => self
                        .metadata_namespaces(mount)
                        .map(|n| n.map(str::to_owned))
                        .collect(),
                };
                for active in namespaces {
                    let active = active.as_deref();
                    let tables = match self.list_mounted_tables(&mount.alias, active) {
                        Ok(tables) => tables,
                        Err(err)
                            if schema_filter.is_some() && err.code == ErrorCode::TableNotFound =>
                        {
                            continue;
                        }
                        Err(err) if catalog_filter.is_some() => {
                            return Err(crate::DataFrameError::from_io(err));
                        }
                        Err(_) => continue,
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
                        let full =
                            goose_ir::RelationRef::format_parts(parts.iter().map(String::as_str));
                        let relative = goose_ir::RelationRef::format_parts(
                            parts[1..].iter().map(String::as_str),
                        );
                        if !include_schemas && mount.kind != MountKind::Directory {
                            for key in [&full, &relative, &table] {
                                if self.sink_mount(key).as_deref() == Some(mount.alias.as_str()) {
                                    registered.remove(key);
                                }
                            }
                            metadata.tables.insert(parts, goose_ir::Schema::empty());
                            continue;
                        }
                        let ns_parts = namespace.map(|_| parts[1..parts.len() - 1].to_vec());
                        let Ok(Some(resolved)) = self.inspect_mount_table_parts(
                            &mount.alias,
                            ns_parts.as_deref(),
                            &table,
                            &full,
                        ) else {
                            continue;
                        };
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
            let view_filters: Vec<Option<String>> = match schema_filter {
                Some("") => Vec::new(),
                Some(ns) => {
                    let mut candidates = vec![Some(ns.to_owned())];
                    if ns.contains('.') && !ns.contains('\x1f') && !ns.split('.').any(str::is_empty)
                    {
                        candidates.push(Some(ns.replace('.', "\x1f")));
                    }
                    candidates
                }
                None => vec![None],
            };
            let mut views = Vec::new();
            for ns_filter in view_filters {
                let batch = match self.catalog_views(&mount.alias, ns_filter.as_deref()) {
                    Ok(found) => found,
                    Err(err) if schema_filter.is_some() && err.code == ErrorCode::TableNotFound => {
                        Vec::new()
                    }
                    Err(err) if !include_tables && catalog_filter.is_some() => return Err(err),
                    Err(_) => Vec::new(),
                };
                views.extend(batch);
            }
            for (view_name, ns) in views {
                if ns.is_empty() {
                    continue;
                }
                let mut parts = vec![mount.alias.clone()];
                parts.extend(ns.split('\x1f').map(str::to_owned));
                parts.push(view_name.clone());
                if metadata.tables.contains_key(&parts) {
                    continue;
                }
                if !include_schemas {
                    metadata.views.insert(parts.clone());
                    metadata.tables.insert(parts, goose_ir::Schema::empty());
                    continue;
                }
                let full = goose_ir::RelationRef::format_parts(parts.iter().map(String::as_str));
                let schema = match self
                    .catalog_view_schema(mount, &ns, &view_name, &full, &binder, &mut walk)
                {
                    Ok(Some(schema)) => schema,
                    Ok(None) => continue,
                    Err(err) if err.code == ErrorCode::AccessDenied => continue,
                    Err(_) => goose_ir::Schema::empty(),
                };
                metadata.views.insert(parts.clone());
                metadata.tables.insert(parts, schema);
            }
        }
        if catalog_filter.is_none_or(|c| c == "memory") {
            if include_tables {
                for (name, source) in registered {
                    if catalog_filter == Some("memory") && !self.is_memory_catalog_table(&name) {
                        continue;
                    }
                    let display_name = goose_ir::RelationRef::parse(&name)
                        .and_then(|rel| match rel.into_parts().as_slice() {
                            [single] => Some(single.clone()),
                            _ => None,
                        })
                        .unwrap_or(name);
                    metadata
                        .tables
                        .insert(vec![display_name], source.schema().clone());
                }
            }
            for (name, schema) in self.views().filter(|(name, _)| {
                self.visible_table(name) && self.check_view_sources_policy(name).is_ok()
            }) {
                let display_name = goose_ir::RelationRef::parse(name)
                    .and_then(|rel| match rel.into_parts().as_slice() {
                        [single] => Some(single.clone()),
                        _ => None,
                    })
                    .unwrap_or_else(|| name.clone());
                let parts = vec![display_name];
                metadata.views.insert(parts.clone());
                metadata.tables.insert(parts, schema.clone());
            }
        }
        Ok(metadata)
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
                let ns_levels = parse_legacy_namespace_levels(mount, namespace);
                let root = self.resolve_directory_namespace_root(mount, ns_levels.as_deref())?;
                let root = root.as_deref().unwrap_or(&mount.source);
                self.location_policy().check_read_path(root)?;
                let extensions = self.format_registry.extensions();
                let mut add = |name: &str, is_dir: bool| {
                    let stem = if is_dir {
                        Some(name)
                    } else if let Some((stem, extension)) = name.rsplit_once('.') {
                        let extension = extension.to_ascii_lowercase();
                        (goose_io::dataset_layout::is_directory_catalog_extension(&extension)
                            || extensions.contains(&extension))
                        .then_some(stem)
                    } else {
                        None
                    };
                    if let Some(stem) = stem.filter(|stem| !stem.starts_with(['.', '_'])) {
                        names.insert((stem.to_owned(), namespace.unwrap_or("default").to_owned()));
                    }
                };
                if goose_io::is_remote_uri(root) {
                    let store = goose_io::OpenDalObjectStore::from_uri_for_host(
                        Arc::clone(self.global_context()),
                        root,
                        self.mount_credentials(mount, root)?,
                    )?;
                    let root_owned = root.to_owned();
                    for entry in goose_io::run_io_on(self.global_context(), async move {
                        store.list_entries(&root_owned, false).await
                    })? {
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
                let catalog =
                    goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open_for_global(
                        self.global_context(),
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
                    goose_io::run_io_on(self.global_context(), async move {
                        client_ns.list_namespaces().await
                    })?
                    .into_iter()
                    .map(|parts| parts.join("\x1f"))
                    .collect()
                };
                for ns in namespaces {
                    let client_tbl = client.clone();
                    for ident in goose_io::run_io_on(self.global_context(), async move {
                        client_tbl.list_tables(&ns).await
                    })? {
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
        if dir
            && !goose_lakehouse::hive_partition(&name)
            && !matches!(name.as_ref(), "data" | "metadata")
        {
            return Ok(true);
        }
    }
    Ok(false)
}
