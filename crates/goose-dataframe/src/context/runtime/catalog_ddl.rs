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

use goose_io::iceberg::rest_table::CreatedRestTable;
use goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use goose_ir::SinkFormat;
use goose_ir::SinkOptions;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;
use goose_ir::TableChange;
use goose_ir::plan::IcebergCatalogKind;
use goose_ir::plan::IcebergCatalogWrite;

use super::sql_views::MANAGED_BY;
use super::sql_views::Store;
use super::sql_views::optional_endpoint;
use super::*;

/// A table name split into its mount, namespace and leaf.
type MountedName<'a> = (&'a MountSpec, Option<&'a str>, &'a str);

/// The current revision of a table in an attached Iceberg catalog.
pub(in crate::context) struct CatalogTable {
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
    pub(in crate::context) fn catalog_table(
        &self,
        mount: &MountSpec,
        namespace: Option<&str>,
        table: &str,
    ) -> exn::Result<Option<CatalogTable>, IoError> {
        if mount.kind == MountKind::IcebergRest {
            let rest = self.rest_table(mount, namespace, table)?;
            let Some(loaded) = rest.load()? else {
                return Ok(None);
            };
            let binding = rest.bind(Some(&loaded));
            self.location_policy()
                .check_read_path(&loaded.metadata_location)?;
            let credentials =
                self.rest_credentials(mount, &loaded.metadata_location, loaded.credentials)?;
            return Ok(Some(CatalogTable {
                metadata_location: loaded.metadata_location,
                location: loaded.metadata.location,
                credentials,
                binding,
            }));
        }
        let credentials = self.mount_credentials(mount, &mount.source)?;
        let catalog = S3CasCatalogAdapter::open(&mount.source, credentials.clone())?;
        let id = directory_table_id(namespace, table);
        let Some(loaded) = catalog.load_table(&id.namespace, &id.name)? else {
            return Ok(None);
        };
        let location = loaded.metadata.json()["location"]
            .as_str()
            .ok_or_else(|| IoError::data_corruption("Iceberg table metadata has no location"))?
            .to_owned();
        let metadata_location = loaded.pointer.metadata_location;
        Ok(Some(CatalogTable {
            binding: IcebergCatalogWrite {
                kind: IcebergCatalogKind::S3Cas,
                warehouse: catalog.warehouse().to_owned(),
                namespace: id.namespace,
                name: id.name,
                base: Some((loaded.etag, metadata_location.clone())),
            },
            metadata_location,
            location,
            credentials,
        }))
    }

    /// The attached Iceberg catalog and the schema that `[catalog.]schema` names in it.
    fn schema_target<'a>(
        &'a self,
        name: &'a [String],
    ) -> exn::Result<(&'a MountSpec, &'a str), DataFrameError> {
        let mounts = &self.runtime.mounts;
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
            exn::bail!(DataFrameError::access_denied(
                "Cannot modify a read-only mount"
            ));
        }
        Ok((mount, schema))
    }

    fn schema_store(&self, mount: &MountSpec) -> exn::Result<Store, DataFrameError> {
        self.view_store(mount)
            .map_err(DataFrameError::from_io)?
            .ok_or_else(|| DataFrameError::internal("Iceberg catalog has no session").into())
    }

    pub(in crate::context) fn create_schema(
        &mut self,
        name: &[String],
        if_not_exists: bool,
    ) -> exn::Result<String, DataFrameError> {
        let (mount, schema) = self.schema_target(name)?;
        let label = format!("{}.{schema}", mount.alias);
        let levels = vec![schema.to_owned()];
        let created =
            match self.schema_store(mount)? {
                Store::Cas(catalog) => catalog.create_namespace(&levels, BTreeMap::new()).map(drop),
                Store::Rest(client) => goose_io::run_io(async move {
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
    #[doc(hidden)]
    pub fn schema_objects(&self, name: &[String]) -> exn::Result<Vec<String>, DataFrameError> {
        let _context = self.enter_context();
        let (mount, schema) = self.schema_target(name)?;
        let contents = Self::schema_contents(&self.schema_store(mount)?, schema)
            .map_err(DataFrameError::from_io)?;
        Ok(contents
            .into_iter()
            .flat_map(|contents| contents.tables.into_iter().chain(contents.views))
            .map(|leaf| format!("{}.{schema}.{leaf}", mount.alias))
            .collect())
    }

    fn schema_contents(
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
                let tables = match goose_io::run_io(async move { tables.list_tables(&ns).await }) {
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
                    goose_io::run_io(async move { views.list_views(&ns).await })
                        .map(names)
                        .or_else(optional)?
                };
                let (children, ns) = (client.clone(), schema.to_owned());
                // A catalog without nesting may answer with every namespace, or reject this.
                let children =
                    goose_io::run_io(async move { children.list_child_namespaces(&ns).await })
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

    pub(in crate::context) fn drop_schema(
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
        let contents = Self::schema_contents(&store, schema).map_err(DataFrameError::from_io)?;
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
            self.unregister_sinks_at(|path| goose_io::same_storage_location(path, &location));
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
        let rest = |client: &goose_io::iceberg::rest_client::IcebergRestClient, table: &str| {
            RestTable::new(client.clone(), levels.clone(), table)
        };
        let mut tables = Vec::with_capacity(contents.tables.len());
        for table in &contents.tables {
            let found = match store {
                Store::Cas(catalog) => catalog.load_table(&levels, table)?.map(|loaded| {
                    let json = loaded.metadata.json();
                    let location = json["location"].as_str().unwrap_or_default();
                    let owner = json["properties"][MANAGED_BY].as_str();
                    (location.to_owned(), owner.map(str::to_owned))
                }),
                Store::Rest(client) => rest(client, table).load()?.map(|mut loaded| {
                    let owner = loaded.metadata.properties.remove(MANAGED_BY);
                    (loaded.metadata.location, owner)
                }),
            };
            // A table that disappeared meanwhile needs no further action.
            if let Some((location, owner)) = found {
                self.check_owner(&format!("{label}.{table}"), owner.as_deref())?;
                tables.push((table, location));
            }
        }
        let mut views = Vec::with_capacity(contents.views.len());
        for view in &contents.views {
            let id = TableIdentifier {
                namespace: levels.clone(),
                name: view.clone(),
            };
            if let Some((metadata, tag)) = store.load(&id)? {
                let owner = metadata.properties.get(MANAGED_BY).map(String::as_str);
                self.check_owner(&format!("{label}.{view}"), owner)?;
                views.push((id, tag));
            }
        }
        for (id, tag) in views {
            store.clone().remove(id, tag, &self.write_origin)?;
        }
        for (table, location) in tables {
            match store {
                Store::Cas(catalog) => {
                    catalog.drop_table_with_origin(&levels, table, false, &self.write_origin)?;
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
                goose_io::run_io(async move { client.drop_namespace(&schema).await })
            }
        }
    }

    /// The catalog mount of a table to change, after rejecting views and registered names that
    /// hide it.
    fn alterable_mount<'a>(
        &'a self,
        name: &'a str,
    ) -> exn::Result<Option<MountedName<'a>>, DataFrameError> {
        if self.view_schema(name).is_some() {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "'{name}' is a view, not a table"
            )));
        }
        if self.registered_source(name).is_some() {
            return Ok(None);
        }
        let Some((mount, namespace, table)) = self.runtime_mount_for_table(name) else {
            return Ok(None);
        };
        if !mount.is_iceberg_catalog() {
            return Ok(None);
        }
        // This also rejects a catalog view and a table with another owner.
        self.catalog_mutation(name, mount, namespace, table, None)
            .map_err(DataFrameError::from_io)?;
        Ok(Some((mount, namespace, table)))
    }

    fn missing_catalog_table(
        &self,
        name: &str,
        mount: &MountSpec,
        namespace: Option<&str>,
        table: &str,
    ) -> exn::Exn<DataFrameError> {
        if mount.kind == MountKind::Iceberg
            && let Ok(Some(_)) = self
                .mount_credentials(mount, &mount.source)
                .and_then(|creds| {
                    let id = directory_table_id(namespace, table);
                    S3CasCatalogAdapter::open(&mount.source, creds)?
                        .discover(&id.namespace, &id.name)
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

    pub(in crate::context) fn alter_table(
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
        let location = if let Some((mount, namespace, table)) = self.alterable_mount(name)? {
            let found = self
                .catalog_table(mount, namespace, table)
                .map_err(DataFrameError::from_io)?;
            let Some(found) = found else {
                return Err(self.missing_catalog_table(name, mount, namespace, table));
            };
            options.iceberg_catalog = Some(Box::new(found.binding));
            found.location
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
        let changed =
            goose_io::iceberg::writer::alter_table(&location, change, &options, &credentials)
                .map_err(DataFrameError::from_io)?;
        if !changed {
            return Ok(format!("Table '{name}' is unchanged"));
        }
        self.storage_committed(&location);
        if options.iceberg_catalog.is_none()
            && let Some(registered) = self.resolve_registered_key(name).map(str::to_owned)
        {
            self.refresh_iceberg_table(
                &registered,
                &location,
                credentials,
                options.explicit_location,
            )?;
        }
        Ok(format!("Altered table '{name}'"))
    }

    pub(in crate::context) fn rename_table(
        &mut self,
        name: &str,
        new_name: &[String],
    ) -> exn::Result<String, DataFrameError> {
        self.flush_pending_tables();
        self.validate_write_mount(Some(name))?;
        let Some((mount, namespace, table)) = self.alterable_mount(name)? else {
            exn::bail!(DataFrameError::invalid_sql(
                "RENAME TO is only supported for tables of an attached Iceberg catalog"
            ));
        };
        let (levels, leaf) = self.renamed_identifier(mount, namespace, new_name)?;
        let found = self
            .catalog_table(mount, namespace, table)
            .map_err(DataFrameError::from_io)?;
        let Some(found) = found else {
            return Err(self.missing_catalog_table(name, mount, namespace, table));
        };
        let label = format!("{}.{}.{leaf}", mount.alias, levels.join("."));
        let renamed = match self.schema_store(mount)? {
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
        self.unregister_sinks_at(|path| goose_io::same_storage_location(path, &found.location));
        self.clear_adhoc_sources();
        self.storage_committed(&found.location);
        Ok(format!("Renamed table '{name}' to '{label}'"))
    }

    /// The qualified name `ALTER TABLE name RENAME TO new_name` gives a table, for access
    /// checks. An invalid new name is returned as written and fails on execution.
    #[doc(hidden)]
    pub fn renamed_table(&self, name: &str, new_name: &[String]) -> String {
        self.runtime_mount_for_table(name)
            .and_then(|(mount, namespace, _)| {
                let (levels, leaf) = self.renamed_identifier(mount, namespace, new_name).ok()?;
                Some(format!("{}.{}.{leaf}", mount.alias, levels.join(".")))
            })
            .unwrap_or_else(|| new_name.join("."))
    }

    /// Resolves the new name of a table. Parts it omits stay those of the renamed table.
    fn renamed_identifier(
        &self,
        mount: &MountSpec,
        namespace: Option<&str>,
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
        let (schema, leaf) = match new_name {
            [leaf] => (namespace, leaf),
            [first, leaf] if self.runtime.mounts.resolve(first).is_some() => {
                same_catalog(first)?;
                (None, leaf)
            }
            [schema, leaf] => (Some(schema.as_str()), leaf),
            [catalog, schema, leaf] => {
                same_catalog(catalog)?;
                (Some(schema.as_str()), leaf)
            }
            _ => exn::bail!(DataFrameError::invalid_sql(
                "RENAME TO requires a name of the form [[catalog.]schema.]table"
            )),
        };
        if matches!(leaf.as_str(), "." | "..") || leaf.contains(['.', '/', '\\', ':', '\0']) {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Invalid table name '{leaf}'"
            )));
        }
        Ok((directory_table_id(schema, leaf).namespace, leaf.clone()))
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
        let (mount, namespace, table) = self
            .runtime_mount_for_table(&name)
            .filter(|(mount, _, _)| mount.kind == MountKind::IcebergRest)
            .ok_or_else(|| DataFrameError::internal("New table has no location"))?;
        let rest = self
            .rest_table(mount, namespace, table)
            .map_err(DataFrameError::from_io)?;
        let summary = std::mem::take(&mut spec.options.iceberg_summary_properties);
        let create = |credentials| {
            goose_io::IcebergTableWriter::create_empty_table_with_options(
                "",
                schema,
                &spec.partition_by,
                &spec.options,
                false,
                &credentials,
            )
        };
        self.credentials_for_sink("", Some(&name))
            .and_then(create)
            .map_err(DataFrameError::from_io)?;
        let loaded = rest
            .load()
            .map_err(DataFrameError::from_io)?
            .ok_or_else(|| {
                DataFrameError::table_not_found(format!("Table '{name}' was dropped meanwhile"))
            })?;
        let created = rest.created(loaded.metadata.table_uuid);
        let target = goose_sql::SchemaProvider::resolve_write_target(self, &name)
            .and_then(|target| target.implicit_target(&name))
            .map_err(DataFrameError::from_sql)?
            .ok_or_else(|| {
                DataFrameError::table_not_found(format!("Table '{name}' was dropped meanwhile"))
            })?;
        let requested = std::mem::replace(&mut spec.options, target.options);
        spec.options.iceberg_summary_properties = summary;
        spec.options.iceberg_expected_snapshot_id = requested.iceberg_expected_snapshot_id;
        spec.options.write_origin = requested.write_origin;
        spec.options.sort_order = requested.sort_order;
        spec.target_path = target.path;
        spec.partition_by = target.partition_by;
        spec.write_mode = SinkWriteMode::Append;
        Ok(Some(created))
    }
}

/// Keeps or removes a table made by [`SessionContext::create_assigned_table`], depending on
/// whether its first write committed. Returns a note for the error of a failed write when the
/// table could not be removed.
pub fn settle_created_table(created: Option<CreatedRestTable>, committed: bool) -> Option<String> {
    let created = created?;
    if committed {
        created.keep();
        return None;
    }
    let label = created.label();
    created.discard().err().map(|_| {
        format!(
            "The empty table '{label}' created for this statement could not be removed; run DROP TABLE before retrying"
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
