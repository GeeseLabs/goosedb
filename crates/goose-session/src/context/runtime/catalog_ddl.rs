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

//! Schema DDL and table changes against attached Iceberg catalogs.

use goose_ir::ErrorCode;
use goose_ir::SinkFormat;
use goose_ir::SinkOptions;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;
use goose_ir::TableChange;
use goose_ir::plan::IcebergCatalogWrite;
use goose_lakehouse::iceberg::rest_table::CreatedRestTable;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter;

use crate::context::runtime::iceberg_target::LoadedCatalogBackend;
use crate::context::runtime::sql_views::MANAGED_BY;
use crate::context::runtime::sql_views::Store;
use crate::context::runtime::sql_views::optional_endpoint;
use crate::context::runtime::*;

/// The current revision of a table in an attached Iceberg catalog.
pub(crate) struct CatalogTable {
    pub metadata_location: String,
    pub location: String,
    pub credentials: StorageCredentials,
    pub binding: IcebergCatalogWrite,
}

/// The names in one schema. `None` in place of this value means that it does not exist.
struct SchemaContents {
    tables: Vec<String>,
    views: Vec<String>,
    children: usize,
}

impl SchemaContents {
    fn describe(&self) -> String {
        let count = |n: usize, one: &str| match n {
            0 => None,
            1 => Some(format!("1 {one}")),
            n => Some(format!("{n} {one}s")),
        };
        [
            count(self.tables.len(), "table"),
            count(self.views.len(), "view"),
            count(self.children, "nested schema"),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(", ")
    }
}

impl SessionContext {
    /// Loads a table of an Iceberg catalog mount and binds later commits to its revision.
    pub(crate) fn catalog_table(
        &self,
        mounted: &MountedRelation<'_>,
    ) -> exn::Result<Option<CatalogTable>, IoError> {
        let Some(entry) = self.load_iceberg_catalog_entry(mounted)? else {
            return Ok(None);
        };
        let credentials = match entry.backend {
            LoadedCatalogBackend::Rest { grants, .. } => {
                self.location_policy()
                    .check_read_path(&entry.metadata_location)?;
                self.rest_credentials(mounted.mount, &entry.metadata_location, grants)?
            }
            LoadedCatalogBackend::S3Cas { credentials, .. } => credentials,
        };
        Ok(Some(CatalogTable {
            metadata_location: entry.metadata_location,
            location: entry.location,
            credentials,
            binding: entry.binding,
        }))
    }

    /// The attached Iceberg catalog and the schema that `[catalog.]schema` names in it.
    fn schema_target<'a>(
        &'a self,
        name: &'a [String],
    ) -> exn::Result<(&'a MountSpec, &'a str), DataFrameError> {
        let mounts = &self.runtime.mounts;
        if let [schema] = name
            && let Some(msg) =
                crate::context::builtin_metadata_readonly_error(&format!("{schema}._"))
        {
            exn::bail!(DataFrameError::invalid_sql(msg));
        }
        let (mount, schema) = match name {
            [schema] => {
                let mount = self.runtime.database().and_then(|db| mounts.resolve(db));
                let mount = mount.ok_or_else(|| {
                    DataFrameError::invalid_sql(format!(
                        "Schema '{schema}' needs a catalog; use <catalog>.{schema} or run USE <catalog>"
                    ))
                })?;
                (mount, schema)
            }
            [catalog, schema] => {
                let mount = mounts.resolve(catalog).ok_or_else(|| {
                    DataFrameError::table_not_found(format!("Catalog '{catalog}' is not attached"))
                })?;
                (mount, schema)
            }
            _ => exn::bail!(DataFrameError::invalid_sql(
                "A schema name has the form [catalog.]schema"
            )),
        };
        mount
            .check_caller(self.caller.as_ref())
            .map_err(DataFrameError::from_io)?;
        if !mount.is_iceberg_catalog() {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Catalog '{}' does not support schema DDL; use an Iceberg catalog",
                mount.alias
            )));
        }
        if mount.read_only {
            exn::bail!(DataFrameError::access_denied(format!(
                "Cannot write into read-only catalog '{}'",
                mount.alias
            )));
        }
        Ok((mount, schema))
    }

    fn schema_store(&self, mount: &MountSpec) -> exn::Result<Store, DataFrameError> {
        self.view_store(mount)
            .map_err(DataFrameError::from_io)?
            .ok_or_else(|| DataFrameError::internal("Iceberg catalog has no session").into())
    }

    pub(crate) fn create_schema(
        &mut self,
        name: &[String],
        if_not_exists: bool,
    ) -> exn::Result<String, DataFrameError> {
        let (mount, schema) = self.schema_target(name)?;
        let label = format!("{}.{schema}", mount.alias);
        let levels = vec![schema.to_owned()];
        let created = match self.schema_store(mount)? {
            Store::Cas(catalog) => catalog.create_namespace(&levels, BTreeMap::new()).map(drop),
            Store::Rest(client) => goose_io::run_io_on(self.global_context(), async move {
                client.create_namespace(&levels, &BTreeMap::new()).await
            }),
        };
        match created {
            Ok(()) => {
                self.clear_adhoc_sources();
                Ok(format!("Created schema '{label}'"))
            }
            Err(error) if error.code == ErrorCode::CasConflict => {
                if if_not_exists {
                    return Ok(format!("Schema '{label}' already exists; skipped"));
                }
                Err(error.raise(DataFrameError::new(
                    ErrorCode::CasConflict,
                    format!("Schema '{label}' already exists"),
                )))
            }
            Err(error) => Err(DataFrameError::from_io(error)),
        }
    }

    /// Lists the tables and views that `DROP SCHEMA ... CASCADE` would drop, by the names that
    /// access policies apply to.
    pub fn schema_objects(&self, name: &[String]) -> exn::Result<Vec<String>, DataFrameError> {
        let _context = self.enter_context();
        let (mount, schema) = self.schema_target(name)?;
        let contents =
            Self::schema_contents(self.global_context(), &self.schema_store(mount)?, schema)
                .map_err(DataFrameError::from_io)?;
        Ok(contents
            .into_iter()
            .flat_map(|contents| contents.tables.into_iter().chain(contents.views))
            .map(|leaf| {
                goose_ir::RelationRef::format_parts([mount.alias.as_str(), schema, leaf.as_str()])
            })
            .collect())
    }

    fn schema_contents(
        host: &std::sync::Arc<goose_ir::GlobalContext>,
        store: &Store,
        schema: &str,
    ) -> exn::Result<Option<SchemaContents>, IoError> {
        let levels = [schema.to_owned()];
        match store {
            Store::Cas(catalog) => {
                let unregistered = catalog.unregistered_tables(&levels)?;
                if let Some(table) = unregistered.first() {
                    exn::bail!(IoError::invalid_sql(format!(
                        "Schema '{schema}' contains the unregistered table '{table}'; run REGISTER TABLE or remove its directory first"
                    )));
                }
                if !catalog.namespace_exists(&levels)? {
                    return Ok(None);
                }
                Ok(Some(SchemaContents {
                    tables: catalog.list_tables(&levels)?,
                    views: catalog.list_views(&levels)?,
                    children: catalog.list_namespaces(Some(&levels))?.len(),
                }))
            }
            Store::Rest(client) => {
                let names = |found: Vec<TableIdentifier>| -> Vec<String> {
                    found.into_iter().map(|id| id.name).collect()
                };
                let (tables, ns) = (client.clone(), schema.to_owned());
                let tables =
                    match goose_io::run_io_on(host, async move { tables.list_tables(&ns).await }) {
                        Ok(found) => names(found),
                        Err(error) if error.code == ErrorCode::TableNotFound => return Ok(None),
                        Err(error) => return Err(error),
                    };
                let optional = |error: exn::Exn<IoError>| {
                    if optional_endpoint(&error) {
                        Ok(Vec::new())
                    } else {
                        Err(error)
                    }
                };
                let (views, ns) = (client.clone(), schema.to_owned());
                let views = if client.is_s3_tables() {
                    Vec::new()
                } else {
                    goose_io::run_io_on(host, async move { views.list_views(&ns).await })
                        .map(names)
                        .or_else(optional)?
                };
                let (children, ns) = (client.clone(), schema.to_owned());
                // A catalog without nesting may answer with every namespace, or reject this.
                let children =
                    goose_io::run_io_on(
                        host,
                        async move { children.list_child_namespaces(&ns).await },
                    )
                    .unwrap_or_default();
                let children = children
                    .iter()
                    .filter(|child| child.len() > 1 && child[0] == schema)
                    .count();
                Ok(Some(SchemaContents {
                    tables,
                    views,
                    children,
                }))
            }
        }
    }

    pub(crate) fn drop_schema(
        &mut self,
        name: &[String],
        if_exists: bool,
        cascade: bool,
    ) -> exn::Result<String, DataFrameError> {
        let (mount, schema) = self.schema_target(name)?;
        let label = format!("{}.{schema}", mount.alias);
        let missing = || {
            if if_exists {
                return Ok(format!("Schema '{label}' does not exist; skipped"));
            }
            Err(DataFrameError::table_not_found(format!("Schema '{label}' not found")).into())
        };
        let store = self.schema_store(mount)?;
        let contents = Self::schema_contents(self.global_context(), &store, schema)
            .map_err(DataFrameError::from_io)?;
        let Some(contents) = contents else {
            return missing();
        };
        let occupied = contents.describe();
        if contents.children > 0 || (!cascade && !occupied.is_empty()) {
            let hint = if contents.children > 0 {
                "drop its nested schemas first"
            } else {
                "use DROP SCHEMA ... CASCADE to drop its contents"
            };
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Schema '{label}' is not empty ({occupied}); {hint}"
            )));
        }
        let mut dropped = Vec::new();
        let result = self.drop_schema_contents(&store, &label, schema, &contents, &mut dropped);
        for location in dropped {
            self.unregister_sinks_at(|path| {
                goose_lakehouse::same_storage_location(path, &location)
            });
            self.storage_committed(&location);
        }
        self.clear_adhoc_sources();
        match result {
            Ok(()) => Ok(format!("Dropped schema '{label}'")),
            // Some catalogs report a missing schema only when it is dropped.
            Err(error) if error.code == ErrorCode::TableNotFound && occupied.is_empty() => {
                missing()
            }
            Err(error) if error.code == ErrorCode::CasConflict => {
                Err(error.raise(DataFrameError::invalid_sql(format!(
                    "Schema '{label}' is not empty or changed while it was dropped"
                ))))
            }
            Err(error) => Err(DataFrameError::from_io(error)),
        }
    }

    /// Drops the tables and views of a schema and then the schema. Checks the owner of every
    /// object before it drops the first. Adds the location of each dropped table to `dropped`.
    fn drop_schema_contents(
        &self,
        store: &Store,
        label: &str,
        schema: &str,
        contents: &SchemaContents,
        dropped: &mut Vec<String>,
    ) -> exn::Result<(), IoError> {
        let levels = vec![schema.to_owned()];
        let rest = |client: &goose_lakehouse::iceberg::rest_client::IcebergRestClient,
                    table: &str| {
            RestTable::new(client.clone(), levels.clone(), table)
        };
        let mut tables = Vec::with_capacity(contents.tables.len());
        for table in &contents.tables {
            let found =
                match store {
                    Store::Cas(catalog) => catalog.load_table_entry(&levels, table)?.map(|entry| {
                        match entry {
                            goose_lakehouse::iceberg::s3_cas_catalog::CatalogTableEntry::Iceberg(
                                loaded,
                            ) => {
                                let json = loaded.metadata.json();
                                let location = json["location"].as_str().unwrap_or_default();
                                let owner = json["properties"][MANAGED_BY].as_str();
                                (location.to_owned(), owner.map(str::to_owned), true)
                            }
                            goose_lakehouse::iceberg::s3_cas_catalog::CatalogTableEntry::Generic(
                                loaded,
                            ) => {
                                let owner = loaded.pointer.properties.get(MANAGED_BY).cloned();
                                (loaded.pointer.location, owner, false)
                            }
                        }
                    }),
                    Store::Rest(client) => rest(client, table).load()?.map(|mut loaded| {
                        let owner = loaded.metadata.properties.remove(MANAGED_BY);
                        (loaded.metadata.location, owner, true)
                    }),
                };
            // A table that disappeared meanwhile needs no further action.
            if let Some((location, owner, is_iceberg)) = found {
                self.check_owner(&format!("{label}.{table}"), owner.as_deref())?;
                tables.push((table, location, is_iceberg));
            }
        }
        let mut views = Vec::with_capacity(contents.views.len());
        for view in &contents.views {
            let id = TableIdentifier {
                namespace: levels.clone(),
                name: view.clone(),
            };
            if let Some((metadata, tag)) = store.load(self.global_context(), &id)? {
                let owner = metadata.properties.get(MANAGED_BY).map(String::as_str);
                self.check_owner(&format!("{label}.{view}"), owner)?;
                views.push((id, tag));
            }
        }
        for (id, tag) in views {
            store
                .clone()
                .remove(self.global_context(), id, tag, &self.write_origin)?;
        }
        for (table, location, is_iceberg) in tables {
            match store {
                Store::Cas(catalog) => {
                    if is_iceberg {
                        catalog.drop_table_with_origin(
                            &levels,
                            table,
                            false,
                            &self.write_origin,
                        )?;
                    } else {
                        catalog.drop_generic_table_with_origin(
                            &levels,
                            table,
                            false,
                            &self.write_origin,
                        )?;
                    }
                }
                Store::Rest(client) => {
                    // This catalog cannot drop a table and keep its data.
                    rest(client, table).drop_table(client.is_s3_tables())?;
                }
            }
            dropped.push(location);
        }
        match store {
            Store::Cas(catalog) => catalog.drop_namespace(&levels),
            Store::Rest(client) => {
                let (client, schema) = (client.clone(), schema.to_owned());
                goose_io::run_io_on(self.global_context(), async move {
                    client.drop_namespace(&schema).await
                })
            }
        }
    }

    /// The catalog mount of a table to change, after rejecting views and registered names that
    /// hide it.
    fn alterable_mount<'a>(
        &'a self,
        name: &str,
    ) -> exn::Result<Option<MountedRelation<'a>>, DataFrameError> {
        if self.view_schema(name).is_some() {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "'{name}' is a view, not a table"
            )));
        }
        if self.registered_source(name).is_some() {
            return Ok(None);
        }
        let Some(mounted) = self.runtime_mount_for_table(name) else {
            return Ok(None);
        };
        if !mounted.mount.is_iceberg_catalog() {
            return Ok(None);
        }
        // This also rejects a catalog view and a table with another owner.
        self.catalog_mutation(name, &mounted, None)
            .map_err(DataFrameError::from_io)?;
        Ok(Some(mounted))
    }

    fn missing_catalog_table(
        &self,
        name: &str,
        mounted: &MountedRelation<'_>,
    ) -> exn::Exn<DataFrameError> {
        let mount = mounted.mount;
        if mount.kind == MountKind::Iceberg
            && let Ok(catalog) = self
                .mount_credentials(mount, &mount.source)
                .and_then(|creds| {
                    S3CasCatalogAdapter::open_for_global(
                        self.global_context(),
                        &mount.source,
                        creds,
                    )
                })
            && mounted.read_table_ids().into_iter().any(|id| {
                catalog
                    .discover(&id.namespace, &id.name)
                    .ok()
                    .flatten()
                    .is_some()
            })
        {
            return DataFrameError::invalid_sql(format!(
                "Run REGISTER TABLE before changing the discovered table '{name}'"
            ))
            .into();
        }
        DataFrameError::table_not_found(goose_sql::SchemaProvider::missing_table_message(
            self, name,
        ))
        .into()
    }

    pub(crate) fn alter_table(
        &mut self,
        name: &str,
        change: &TableChange,
    ) -> exn::Result<String, DataFrameError> {
        self.flush_pending_tables();
        self.validate_write_mount(Some(name))?;
        let mut options = SinkOptions {
            write_origin: self.write_origin.clone(),
            ..Default::default()
        };
        let location = if let Some(mounted) = self.alterable_mount(name)? {
            let found = self
                .catalog_table(&mounted)
                .map_err(DataFrameError::from_io)?;
            match found {
                Some(found) => {
                    options.iceberg_catalog = Some(Box::new(found.binding));
                    found.location
                }
                None if mounted.mount.kind == MountKind::Iceberg => {
                    let credentials = self
                        .mount_credentials(mounted.mount, &mounted.mount.source)
                        .map_err(DataFrameError::from_io)?;
                    let catalog = S3CasCatalogAdapter::open_for_global(
                        self.global_context(),
                        &mounted.mount.source,
                        credentials,
                    )
                    .map_err(DataFrameError::from_io)?;
                    let mut loaded = None;
                    for id in mounted.read_table_ids() {
                        if let Some(found) = catalog
                            .load_generic_table(&id.namespace, &id.name)
                            .map_err(DataFrameError::from_io)?
                        {
                            loaded = Some(found);
                            break;
                        }
                    }
                    let Some(loaded) = loaded else {
                        return Err(self.missing_catalog_table(name, &mounted));
                    };
                    return self.alter_generic_cas_table(name, &catalog, loaded, change);
                }
                None => return Err(self.missing_catalog_table(name, &mounted)),
            }
        } else {
            let target = goose_sql::SchemaProvider::resolve_write_target(self, name)
                .map_err(DataFrameError::from_sql)?;
            match target {
                goose_sql::SinkResolution::ExistingWritable(target)
                    if target.format == SinkFormat::Iceberg =>
                {
                    options.explicit_location = target.options.explicit_location;
                    target.path
                }
                goose_sql::SinkResolution::Absent => {
                    exn::bail!(DataFrameError::table_not_found(
                        goose_sql::SchemaProvider::missing_table_message(self, name)
                    ))
                }
                _ => exn::bail!(DataFrameError::invalid_sql(format!(
                    "ALTER TABLE requires a writable Iceberg table, which '{name}' is not"
                ))),
            }
        };
        self.validate_sink_path(&location, true)?;
        let credentials = self
            .credentials_for_sink(&location, Some(name))
            .map_err(DataFrameError::from_io)?;
        let changed = goose_lakehouse::iceberg::writer::alter_table(
            &location,
            change,
            &options,
            &credentials,
        )
        .map_err(DataFrameError::from_io)?;
        if !changed {
            return Ok(format!("Table '{name}' is unchanged"));
        }
        self.storage_committed(&location);
        if options.iceberg_catalog.is_none()
            && let Some(registered) = self.resolve_registered_key(name).map(str::to_owned)
        {
            Self::after_commit(self.refresh_iceberg_table(
                &registered,
                &location,
                credentials,
                options.explicit_location,
            ));
        }
        Ok(format!("Altered table '{name}'"))
    }

    pub(crate) fn rename_table(
        &mut self,
        name: &str,
        new_name: &[String],
    ) -> exn::Result<String, DataFrameError> {
        self.flush_pending_tables();
        self.validate_write_mount(Some(name))?;
        let Some(mounted) = self.alterable_mount(name)? else {
            exn::bail!(DataFrameError::invalid_sql(
                "RENAME TO is only supported for tables of an attached Iceberg catalog"
            ));
        };
        let mount = mounted.mount;
        let (levels, leaf) =
            self.renamed_identifier(mount, mounted.namespace.as_deref(), new_name)?;
        let found = self
            .catalog_table(&mounted)
            .map_err(DataFrameError::from_io)?;
        let label = format!("{}.{}.{leaf}", mount.alias, levels.join("."));
        let (old_location, renamed) = match found {
            Some(found) => {
                let res = match self.schema_store(mount)? {
                    Store::Cas(catalog) => catalog
                        .rename_table_with_origin(
                            &found.binding.namespace,
                            &found.binding.name,
                            &levels,
                            &leaf,
                            &self.write_origin,
                        )
                        .map(drop),
                    Store::Rest(client) => {
                        let IcebergCatalogWrite {
                            namespace, name, ..
                        } = found.binding;
                        RestTable::new(*client, namespace, name).rename(levels, leaf)
                    }
                };
                (found.location, res)
            }
            None if mount.kind == MountKind::Iceberg => {
                let Store::Cas(catalog) = self.schema_store(mount)? else {
                    unreachable!("CAS mount resolves to Store::Cas");
                };
                let mut loaded = None;
                for id in mounted.read_table_ids() {
                    if let Some(found) = catalog
                        .load_generic_table(&id.namespace, &id.name)
                        .map_err(DataFrameError::from_io)?
                    {
                        loaded = Some((id, found));
                        break;
                    }
                }
                let Some((id, loaded)) = loaded else {
                    return Err(self.missing_catalog_table(name, &mounted));
                };
                let res = catalog
                    .rename_generic_table_with_origin(
                        &id.namespace,
                        &id.name,
                        &levels,
                        &leaf,
                        &self.write_origin,
                    )
                    .map(drop);
                (loaded.pointer.location, res)
            }
            None => return Err(self.missing_catalog_table(name, &mounted)),
        };
        renamed.map_err(|error| {
            let message = match error.code {
                ErrorCode::CasConflict => {
                    format!("Table or view '{label}' already exists, or '{name}' changed meanwhile")
                }
                _ if mount.kind == MountKind::IcebergRest && optional_endpoint(&error) => format!(
                    "Cannot rename '{name}' to '{label}': the schema does not exist or the catalog does not support renaming tables"
                ),
                _ => return DataFrameError::from_io(error),
            };
            let code = error.code;
            error.raise(DataFrameError::new(code, message))
        })?;
        self.unregister_sinks_at(|path| {
            goose_lakehouse::same_storage_location(path, &old_location)
        });
        self.clear_adhoc_sources();
        self.storage_committed(&old_location);
        Ok(format!("Renamed table '{name}' to '{label}'"))
    }

    fn alter_generic_cas_table(
        &mut self,
        name: &str,
        catalog: &S3CasCatalogAdapter,
        loaded: goose_lakehouse::iceberg::s3_cas_catalog::LoadedGenericTable,
        change: &TableChange,
    ) -> exn::Result<String, DataFrameError> {
        goose_lakehouse::governance::check_managed_write(
            name,
            &loaded.pointer.properties,
            &self.write_origin,
        )
        .map_err(DataFrameError::from_io)?;
        let (updates, removals, changed) = match change {
            TableChange::SetProperties(entries) => {
                let mut changed = false;
                for (key, value) in entries {
                    if key.is_empty() {
                        exn::bail!(DataFrameError::invalid_sql(
                            "Table property names cannot be empty"
                        ));
                    }
                    if goose_io::dataset_layout::is_reserved_generic_table_property(key) {
                        exn::bail!(DataFrameError::invalid_sql(format!(
                            "Cannot modify reserved catalog property '{key}'"
                        )));
                    }
                    changed |= loaded.pointer.properties.get(key) != Some(value);
                }
                (entries.clone(), Vec::new(), changed)
            }
            TableChange::UnsetProperties { keys, if_exists } => {
                let mut changed = false;
                for key in keys {
                    if key.is_empty() {
                        exn::bail!(DataFrameError::invalid_sql(
                            "Table property names cannot be empty"
                        ));
                    }
                    if goose_io::dataset_layout::is_reserved_generic_table_property(key) {
                        exn::bail!(DataFrameError::invalid_sql(format!(
                            "Cannot modify reserved catalog property '{key}'"
                        )));
                    }
                    if loaded.pointer.properties.contains_key(key) {
                        changed = true;
                    } else if !*if_exists {
                        exn::bail!(DataFrameError::invalid_sql(format!(
                            "Table property '{key}' does not exist"
                        )));
                    }
                }
                (BTreeMap::new(), keys.clone(), changed)
            }
            _ => exn::bail!(DataFrameError::invalid_sql(format!(
                "ALTER TABLE schema or partition changes require an Iceberg table; '{name}' has format '{}'",
                loaded.pointer.format
            ))),
        };
        if !changed {
            return Ok(format!("Table '{name}' is unchanged"));
        }
        catalog
            .update_generic_table_properties_with_origin(
                loaded.ident.namespace.levels(),
                &loaded.ident.name,
                Some(&loaded.etag),
                updates,
                &removals,
                &self.write_origin,
            )
            .map_err(DataFrameError::from_io)?;
        self.clear_adhoc_sources();
        self.storage_committed(&loaded.pointer.location);
        Ok(format!("Altered table '{name}'"))
    }

    /// The qualified name `ALTER TABLE name RENAME TO new_name` gives a table, for access
    /// checks. An invalid new name is returned as written and fails on execution.
    pub fn renamed_table(&self, name: &str, new_name: &[String]) -> String {
        self.runtime_mount_for_table(name)
            .and_then(|mounted| {
                let (levels, leaf) = self
                    .renamed_identifier(mounted.mount, mounted.namespace.as_deref(), new_name)
                    .ok()?;
                let mut parts: Vec<&str> = Vec::with_capacity(2 + levels.len());
                parts.push(&mounted.mount.alias);
                parts.extend(levels.iter().map(String::as_str));
                parts.push(&leaf);
                Some(goose_ir::RelationRef::format_parts(parts))
            })
            .unwrap_or_else(|| {
                goose_ir::RelationRef::format_parts(new_name.iter().map(String::as_str))
            })
    }

    /// Resolves the new name of a table. Parts it omits stay those of the renamed table.
    fn renamed_identifier(
        &self,
        mount: &MountSpec,
        namespace: Option<&[String]>,
        new_name: &[String],
    ) -> exn::Result<(Vec<String>, String), DataFrameError> {
        let same_catalog = |alias: &str| {
            let target = self.runtime.mounts.resolve(alias);
            if target.is_some_and(|target| target.alias == mount.alias) {
                return Ok(());
            }
            Err(DataFrameError::invalid_sql(format!(
                "RENAME TO cannot move a table out of catalog '{}'",
                mount.alias
            )))
        };
        let (schema, leaf): (Option<Vec<String>>, &String) = match new_name {
            [leaf] => (namespace.map(|ns| ns.to_vec()), leaf),
            [first, leaf] if self.runtime.mounts.resolve(first).is_some() => {
                same_catalog(first)?;
                (None, leaf)
            }
            [schema, leaf] => (Some(vec![schema.clone()]), leaf),
            [catalog, middle @ .., leaf] if !middle.is_empty() => {
                same_catalog(catalog)?;
                (Some(middle.to_vec()), leaf)
            }
            _ => exn::bail!(DataFrameError::invalid_sql(
                "RENAME TO requires a name of the form [[catalog.]schema.]table"
            )),
        };
        if matches!(leaf.as_str(), "." | "..") || leaf.contains(['/', '\\', ':', '\0']) {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Invalid table name '{leaf}'"
            )));
        }
        Ok((
            directory_table_id(schema.as_deref(), leaf).namespace,
            leaf.clone(),
        ))
    }

    /// Creates the table of a `CREATE TABLE AS` whose catalog assigns a location only then, and
    /// turns `spec` into an append to it. Returns `None` when `spec` already has a location.
    ///
    /// The caller keeps the returned table once the append commits, or passes the failure to
    /// [`settle_created_table`].
    pub fn create_assigned_table(
        &self,
        spec: &mut SinkSpec,
        schema: &Schema,
    ) -> exn::Result<Option<CreatedRestTable>, DataFrameError> {
        if !spec.target_path.is_empty() {
            return Ok(None);
        }
        let _context = self.enter_context();
        self.ensure_writable()?;
        let name = spec
            .table_name
            .clone()
            .ok_or_else(|| DataFrameError::internal("New table has no name or location"))?;
        self.validate_write_mount(Some(&name))?;
        let mounted = self
            .runtime_mount_for_table(&name)
            .filter(|mounted| mounted.mount.kind == MountKind::IcebergRest)
            .ok_or_else(|| DataFrameError::internal("New table has no location"))?;
        let mount = mounted.mount;
        let rest = self
            .rest_table(mount, mounted.namespace.as_deref(), &mounted.table)
            .map_err(DataFrameError::from_io)?;
        let commit_props = std::mem::take(&mut spec.options.commit_properties);
        let idempotency_key = spec.options.idempotency_key.take();
        let create_options = spec.options.with_legacy_iceberg_format_option();
        let loaded = rest
            .create_assigned(schema, &spec.partition_by, &create_options)
            .map_err(DataFrameError::from_io)?;
        let created = rest.created(loaded.metadata.table_uuid.clone());
        let binding = rest.bind(Some(&loaded));
        let source = loaded
            .into_source(&name, |location, grants| {
                self.location_policy().check_read_path(location)?;
                self.rest_credentials(mount, location, grants)
            })
            .map_err(DataFrameError::from_io)?;
        let mut options = source.write_options().map_err(DataFrameError::from_io)?;
        options
            .normalize_iceberg_write_options()
            .map_err(DataFrameError::from)?;
        let requested = std::mem::replace(&mut spec.options, options);
        spec.options.iceberg_catalog = Some(Box::new(binding));
        spec.options.commit_properties = commit_props;
        spec.options.idempotency_key = idempotency_key;
        spec.options.expected_version = requested.expected_version;
        spec.options.write_origin = requested.write_origin;
        spec.options.sort_order = requested.sort_order;
        spec.target_path = source.table_location().to_owned();
        spec.partition_by = source.partition_columns();
        spec.write_mode = SinkWriteMode::Append;
        Ok(Some(created))
    }
}

/// Reports a possible leftover table when the first write failed.
pub fn settle_created_table(created: Option<CreatedRestTable>, committed: bool) -> Option<String> {
    let created = created?;
    if committed {
        created.keep();
        return None;
    }
    let label = created.label();
    created.discard().err().map(|_| {
        format!(
            "The table '{label}' created for this statement may remain. Verify its identity and contents before retrying"
        )
    })
}

pub(crate) fn finish_created_table<T>(
    created: Option<CreatedRestTable>,
    result: exn::Result<T, DataFrameError>,
) -> exn::Result<T, DataFrameError> {
    let note = settle_created_table(created, result.is_ok());
    match (result, note) {
        (Err(error), Some(note)) => {
            let mut noted = (*error).clone();
            noted.message = format!("{}. {note}", noted.message);
            if let Some(report) = &mut noted.report {
                report.message = noted.message.clone();
            }
            Err(error.raise(noted))
        }
        (result, _) => result,
    }
}
