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

mod clone;
mod truncate;
mod validation;

use std::sync::Arc;

use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_sql::SchemaProvider;
use goose_sql::SinkTableTarget;
use goose_sql::SqlStatement;
use goose_vector::RowVector;

use crate::context::SessionContext;
use crate::context::SqlOutput;
use crate::context::TableStorageOwnership;
use crate::context::ddl_status_output;
use crate::context::registration::CommittedTable;
use crate::context::registration::SinkOrigin;
use crate::context::registration::directory_sink_target;
use crate::context::registration::goose_sink_target;
use crate::context::registration::infer_storage_ownership;
use crate::context::rows_output;
use crate::context::runtime::location_within_directory;
use crate::error::DataFrameError;

struct EmptyTableSpec<'a> {
    name: &'a str,
    schema: &'a Schema,
    partition_by: &'a [String],
    location: &'a str,
    options: &'a goose_ir::SinkOptions,
    or_replace: bool,
    if_not_exists: bool,
}

impl SessionContext {
    /// Executes a bound metadata or DDL statement with an optional virtual-table schema lookup.
    pub fn execute_direct_ddl_or_metadata(
        &mut self,
        statement: SqlStatement,
        virtual_table_schema: impl FnOnce(&str) -> Option<Schema>,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        let changed_stamp = match &statement {
            SqlStatement::DropTable { name, .. }
            | SqlStatement::TruncateTable { name, .. }
            | SqlStatement::CreateTable { name, .. }
            | SqlStatement::CloneTable { name, .. }
            | SqlStatement::AlterTable { name, .. }
            | SqlStatement::RenameTable { name, .. } => Some(name.clone()),
            SqlStatement::DropSchema { name, .. } => Some(name.join(".")),
            _ => None,
        };
        let mutates_catalog = matches!(
            &statement,
            SqlStatement::CreateTable { .. }
                | SqlStatement::CloneTable { .. }
                | SqlStatement::DropTable { .. }
                | SqlStatement::TruncateTable { .. }
                | SqlStatement::CreateSchema { .. }
                | SqlStatement::DropSchema { .. }
                | SqlStatement::AlterTable { .. }
                | SqlStatement::RenameTable { .. }
                | SqlStatement::CreateView { .. }
                | SqlStatement::DropView { .. }
        );
        let output = self.execute_direct_ddl_inner(statement, virtual_table_schema)?;
        if let Some(name) = changed_stamp {
            if let Some(canonical) = self.resolve_registered_key(&name).map(str::to_owned) {
                self.table_stamps.remove(&canonical);
            }
            self.table_stamps.remove(&name);
        }
        if mutates_catalog {
            self.catalog_changed();
        }
        Ok(output)
    }

    fn execute_direct_ddl_inner(
        &mut self,
        statement: SqlStatement,
        virtual_table_schema: impl FnOnce(&str) -> Option<Schema>,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        let _context = self.enter_context();
        self.validate_statement_location(&statement)?;
        if self.is_read_only()
            && matches!(
                &statement,
                SqlStatement::CreateView { .. }
                    | SqlStatement::DropView { .. }
                    | SqlStatement::CreateTable { .. }
                    | SqlStatement::CloneTable { .. }
                    | SqlStatement::DropTable { .. }
                    | SqlStatement::TruncateTable { .. }
                    | SqlStatement::CreateSchema { .. }
                    | SqlStatement::DropSchema { .. }
                    | SqlStatement::AlterTable { .. }
                    | SqlStatement::RenameTable { .. }
                    | SqlStatement::Delete { .. }
                    | SqlStatement::Update { .. }
                    | SqlStatement::Merge { .. }
            )
        {
            exn::bail!(DataFrameError::access_denied(
                "Mutating SQL is disabled for this session"
            ));
        }
        match statement {
            metadata
            @ (SqlStatement::DescribeTable { .. } | SqlStatement::DescribeQuery { .. }) => {
                let (batches, schema) = self.metadata_batches(metadata, virtual_table_schema)?;
                Ok(rows_output(batches, schema))
            }
            SqlStatement::CreateTable {
                name,
                temporary,
                schema,
                partition_by,
                location,
                format,
                format_version,
                options,
                conflict,
            } => {
                let or_replace = conflict == goose_sql::CreateConflict::Replace;
                let if_not_exists = conflict == goose_sql::CreateConflict::Ignore;
                let mut options = *options;
                let msg = if temporary {
                    let mode = if or_replace {
                        goose_ir::SinkWriteMode::Overwrite
                    } else {
                        goose_ir::SinkWriteMode::ErrorIfExists
                    };
                    let name = self.write_temp_table(&name, schema, Vec::new(), mode)?;
                    format!("Created temporary table '{name}'")
                } else if format != SinkFormat::Iceberg {
                    let spec = SinkSpec {
                        target_path: location.clone(),
                        table_name: Some(name.clone()),
                        format: format.clone(),
                        write_mode: if or_replace {
                            goose_ir::SinkWriteMode::Overwrite
                        } else {
                            goose_ir::SinkWriteMode::ErrorIfExists
                        },
                        partition_by,
                        options,
                    };
                    self.validate_sink_write(&spec, &schema)?;
                    let credentials = self
                        .credentials_for_sink(&location, Some(&name))
                        .map_err(DataFrameError::from_io)?;
                    let cfg = goose_lakehouse::sink::sink_spec_to_config(&spec)
                        .with_credentials(credentials.clone())
                        .with_format_registry(Arc::clone(self.format_registry()));
                    let msg = match goose_lakehouse::commit_sink(&cfg, &schema, Vec::new()) {
                        Ok(_) => format!("Created table '{name}' at {location}"),
                        Err(err)
                            if if_not_exists && err.code == goose_ir::ErrorCode::CasConflict =>
                        {
                            if spec.options.cas_generic_catalog.is_some() {
                                if self
                                    .mounted_table(&name)
                                    .map_err(DataFrameError::from_io)?
                                    .is_some()
                                {
                                    return ddl_status_output(&format!(
                                        "Table '{name}' already exists; skipped"
                                    ));
                                }
                                return Err(DataFrameError::from_io(err));
                            }
                            if format == SinkFormat::Goose {
                                let _ = goose_lakehouse::BuiltinFileFormat::Goose
                                    .open(
                                        &name,
                                        &location,
                                        credentials,
                                        None,
                                        None,
                                        Default::default(),
                                    )
                                    .map_err(DataFrameError::from_io)?;
                            }
                            format!("Table '{name}' already exists; registered")
                        }
                        Err(err) => return Err(DataFrameError::from_io(err)),
                    };
                    self.storage_committed(&location);
                    let result = self.record_sink_commit(&spec);
                    self.flush_pending_tables();
                    result?;
                    msg
                } else {
                    options.format_version = Some(format_version);
                    self.execute_create_table_ddl(EmptyTableSpec {
                        name: &name,
                        schema: &schema,
                        partition_by: &partition_by,
                        location: &location,
                        options: &options,
                        or_replace,
                        if_not_exists,
                    })?
                };
                ddl_status_output(&msg)
            }
            SqlStatement::CloneTable {
                name,
                source,
                time_travel,
                location,
                options,
                conflict,
            } => {
                let msg = self.execute_clone_table_ddl(
                    &name,
                    &source,
                    time_travel.as_ref(),
                    &location,
                    &options,
                    conflict,
                )?;
                ddl_status_output(&msg)
            }
            SqlStatement::DropTable {
                name,
                temporary,
                if_exists,
                purge,
            } => {
                let msg = self.execute_drop_table_ddl(&name, if_exists, purge, temporary)?;
                ddl_status_output(&msg)
            }
            SqlStatement::TruncateTable { name, if_exists } => {
                let msg = self.execute_truncate_table_ddl(&name, if_exists)?;
                ddl_status_output(&msg)
            }
            view @ (SqlStatement::CreateView { .. } | SqlStatement::DropView { .. }) => {
                ddl_status_output(&self.execute_view(view)?)
            }
            SqlStatement::CreateSchema {
                name,
                if_not_exists,
            } => ddl_status_output(&self.create_schema(&name, if_not_exists)?),
            SqlStatement::DropSchema {
                name,
                if_exists,
                cascade,
            } => ddl_status_output(&self.drop_schema(&name, if_exists, cascade)?),
            SqlStatement::AlterTable { name, change } => {
                ddl_status_output(&self.alter_table(&name, &change)?)
            }
            SqlStatement::RenameTable { name, new_name } => {
                ddl_status_output(&self.rename_table(&name, &new_name)?)
            }
            SqlStatement::Delete {
                table,
                file_col,
                pos_col,
                plan,
            } => self.execute_dml(crate::context::DmlExecutionRequest {
                kind: crate::context::DmlKind::Delete,
                table,
                file_col,
                pos_col,
                row_id_col: None,
                plan,
                explain: None,
            }),
            SqlStatement::Update {
                table,
                file_col,
                pos_col,
                row_id_col,
                plan,
            } => self.execute_dml(crate::context::DmlExecutionRequest {
                kind: crate::context::DmlKind::Update,
                table,
                file_col,
                pos_col,
                row_id_col: Some(row_id_col),
                plan,
                explain: None,
            }),
            SqlStatement::Merge {
                table,
                file_col,
                pos_col,
                row_id_col,
                plan,
                ..
            } => self.execute_dml(crate::context::DmlExecutionRequest {
                kind: crate::context::DmlKind::Merge,
                table,
                file_col,
                pos_col,
                row_id_col: Some(row_id_col),
                plan,
                explain: None,
            }),
            SqlStatement::Explain { statement, options } => match *statement {
                SqlStatement::Delete {
                    table,
                    file_col,
                    pos_col,
                    plan,
                } => self.execute_dml(crate::context::DmlExecutionRequest {
                    kind: crate::context::DmlKind::Delete,
                    table,
                    file_col,
                    pos_col,
                    row_id_col: None,
                    plan,
                    explain: Some(options),
                }),
                SqlStatement::Update {
                    table,
                    file_col,
                    pos_col,
                    row_id_col,
                    plan,
                } => self.execute_dml(crate::context::DmlExecutionRequest {
                    kind: crate::context::DmlKind::Update,
                    table,
                    file_col,
                    pos_col,
                    row_id_col: Some(row_id_col),
                    plan,
                    explain: Some(options),
                }),
                SqlStatement::Merge {
                    table,
                    file_col,
                    pos_col,
                    row_id_col,
                    plan,
                    ..
                } => self.execute_dml(crate::context::DmlExecutionRequest {
                    kind: crate::context::DmlKind::Merge,
                    table,
                    file_col,
                    pos_col,
                    row_id_col: Some(row_id_col),
                    plan,
                    explain: Some(options),
                }),
                _ => exn::bail!(DataFrameError::invalid_sql(
                    "Expected a metadata or DDL statement"
                )),
            },
            SqlStatement::NoOp { message } => ddl_status_output(&message),
            _ => exn::bail!(DataFrameError::invalid_sql(
                "Expected a metadata or DDL statement"
            )),
        }
    }

    pub(crate) fn sink_owner(
        &self,
        name: &str,
        location: &str,
        explicit_location: bool,
    ) -> SinkOrigin {
        if explicit_location {
            return SinkOrigin::Explicit;
        }
        if self
            .registered_target(name)
            .is_some_and(|target| goose_lakehouse::same_storage_location(&target.path, location))
        {
            return self.sink_origin(name).unwrap_or(SinkOrigin::Explicit);
        }
        let Some(mounted) = self.runtime_mount_for_table(name) else {
            return SinkOrigin::Explicit;
        };
        if mounted.mount.kind != goose_lakehouse::mounts::MountKind::Directory {
            return SinkOrigin::Explicit;
        }
        SinkOrigin::Mounted(mounted.mount.alias.clone())
    }

    pub(crate) fn refresh_iceberg_table(
        &mut self,
        name: &str,
        location: &str,
        credentials: goose_io::credentials::StorageCredentials,
        explicit_location: bool,
    ) -> exn::Result<(), DataFrameError> {
        let explicit_location = explicit_location
            || self.registered_target(name).is_some_and(|target| {
                target.options.explicit_location
                    && goose_lakehouse::same_storage_location(&target.path, location)
            });
        let owner = self.sink_owner(name, location, explicit_location);
        self.register_iceberg_location(name, location, None, credentials)?;
        if let Some(target) = self.sink_targets.get_mut(name) {
            target.options.explicit_location = explicit_location;
        }
        self.invalidate_mounted_readers(location);
        self.sink_origins.insert(name.into(), owner);
        Ok(())
    }

    fn execute_create_table_ddl(
        &mut self,
        spec: EmptyTableSpec<'_>,
    ) -> exn::Result<String, DataFrameError> {
        let EmptyTableSpec {
            name,
            schema,
            partition_by,
            location,
            options,
            or_replace,
            if_not_exists,
        } = spec;
        let creds = self
            .credentials_for_sink(location, Some(name))
            .map_err(DataFrameError::from_io)?;
        let writer_options = options.with_legacy_iceberg_format_option();
        match goose_lakehouse::IcebergTableWriter::create_empty_table_with_options(
            location,
            schema,
            partition_by,
            &writer_options,
            or_replace,
            &creds,
        ) {
            Ok(metadata) if location.is_empty() => {
                let assigned = metadata.rsplit_once("/metadata/").map(|(root, _)| root);
                let Some(assigned) = assigned else {
                    self.clear_adhoc_sources();
                    return Ok(format!("Created table '{name}'"));
                };
                self.storage_committed(assigned);
                return Ok(format!("Created table '{name}' at {assigned}"));
            }
            Ok(_) => {}
            Err(err)
                if if_not_exists
                    && options.expected_version.is_unchecked()
                    && err.code == goose_ir::ErrorCode::CasConflict =>
            {
                if options.iceberg_catalog.is_some() {
                    if self
                        .mounted_table(name)
                        .map_err(DataFrameError::from_io)?
                        .is_some()
                    {
                        return Ok(format!("Table '{name}' already exists; skipped"));
                    }
                    return Err(DataFrameError::from_io(err));
                }
                self.refresh_iceberg_table(name, location, creds, options.explicit_location)?;
                return Ok(format!("Table '{name}' already exists; registered"));
            }
            Err(err) => return Err(DataFrameError::from_io(err)),
        }
        self.storage_committed(location);
        if options.iceberg_catalog.is_none() {
            Self::after_commit(self.refresh_iceberg_table(
                name,
                location,
                creds,
                options.explicit_location,
            ));
        }
        Ok(format!("Created table '{name}' at {location}"))
    }

    /// Drops a table belonging to a writable attached database.
    pub fn drop_mounted_table(
        &mut self,
        name: &str,
        _if_exists: bool,
        purge: bool,
    ) -> exn::Result<Option<String>, DataFrameError> {
        let _context = self.enter_context();
        // A registered name shadows mount discovery, even when its path
        // happens to be a sibling of the mount's default destination.
        if self.registered_source(name).is_some() {
            return Ok(None);
        }
        let Some(mounted) = self.runtime_mount_for_table(name) else {
            return Ok(None);
        };
        let mount = mounted.mount;
        mount
            .check_caller(self.caller.as_ref())
            .map_err(DataFrameError::from_io)?;
        if mount.read_only {
            exn::bail!(DataFrameError::access_denied(format!(
                "Cannot write into read-only catalog '{}'",
                mount.alias
            )));
        }
        let dropped = format!(
            "Dropped {}table '{name}'",
            if purge { "and purged " } else { "" }
        );
        if let Some(location) = self
            .catalog_mutation(name, &mounted, Some(purge))
            .map_err(DataFrameError::from_io)?
        {
            self.unregister_sinks_at(|path| {
                goose_lakehouse::same_storage_location(path, &location)
            });
            self.clear_adhoc_sources();
            self.storage_committed(&location);
            return Ok(Some(dropped));
        }
        if mount.kind == goose_lakehouse::mounts::MountKind::Iceberg {
            let credentials = self
                .mount_credentials(mount, &mount.source)
                .map_err(DataFrameError::from_io)?;
            let catalog =
                goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open_for_global(
                    self.global_context(),
                    &mount.source,
                    credentials,
                )
                .map_err(DataFrameError::from_io)?;
            let mut found = None;
            for id in mounted.read_table_ids() {
                if let Some(entry) = catalog
                    .load_table_entry(&id.namespace, &id.name)
                    .map_err(DataFrameError::from_io)?
                {
                    found = Some((id, entry));
                    break;
                }
            }
            let Some((id, entry)) = found else {
                return Ok(None);
            };
            let table_loc = match entry {
                goose_lakehouse::iceberg::s3_cas_catalog::CatalogTableEntry::Iceberg(loaded) => {
                    self.check_owner(
                        name,
                        loaded
                            .metadata
                            .json()
                            .pointer("/properties/goose.managed_by")
                            .and_then(|o| o.as_str()),
                    )
                    .map_err(DataFrameError::from_io)?;
                    let loc = loaded
                        .metadata
                        .json()
                        .get("location")
                        .and_then(|v| v.as_str())
                        .unwrap_or(&mount.source)
                        .to_owned();
                    catalog
                        .drop_table_with_origin(&id.namespace, &id.name, purge, &self.write_origin)
                        .map_err(DataFrameError::from_io)?;
                    loc
                }
                goose_lakehouse::iceberg::s3_cas_catalog::CatalogTableEntry::Generic(loaded) => {
                    self.check_owner(
                        name,
                        loaded
                            .pointer
                            .properties
                            .get(goose_lakehouse::governance::MANAGED_BY_PROPERTY)
                            .map(String::as_str),
                    )
                    .map_err(DataFrameError::from_io)?;
                    let loc = loaded.pointer.location.clone();
                    catalog
                        .drop_generic_table_with_origin(
                            &id.namespace,
                            &id.name,
                            purge,
                            &self.write_origin,
                        )
                        .map_err(DataFrameError::from_io)?;
                    loc
                }
            };
            self.unregister_sinks_at(|path| {
                goose_lakehouse::same_storage_location(path, &table_loc)
            });
            self.clear_adhoc_sources();
            self.storage_committed(&table_loc);
            return Ok(Some(dropped));
        }
        if mount.kind != goose_lakehouse::mounts::MountKind::Directory {
            return Ok(None);
        }
        let resolved = self
            .inspect_mount_table_parts(
                &mount.alias,
                mounted.namespace.as_deref(),
                &mounted.table,
                name,
            )
            .map_err(DataFrameError::from_io)?;
        let Some(resolved) = resolved else {
            return Ok(None);
        };
        self.validate_directory_drop(&mount.source, &resolved.location, purge)?;
        let target = directory_sink_target(&resolved).map_err(DataFrameError::from_io)?;
        let ownership = infer_storage_ownership(resolved.source.as_ref(), target.as_ref());
        self.purge_table_storage(
            name,
            &ownership,
            resolved.source.as_ref(),
            &resolved.credentials,
        )?;
        self.unregister_sinks_at(|path| {
            goose_lakehouse::same_storage_location(path, &resolved.location)
        });
        self.clear_adhoc_sources();
        self.storage_committed(&resolved.location);
        Ok(Some(format!("Dropped and purged table '{name}'")))
    }

    fn execute_drop_table_ddl(
        &mut self,
        name: &str,
        if_exists: bool,
        purge: bool,
        temporary: bool,
    ) -> exn::Result<String, DataFrameError> {
        self.flush_pending_tables();
        if self.view_schema(name).is_some() {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "'{name}' is a view, use DROP VIEW"
            )));
        }
        if !temporary && let Some(message) = self.drop_mounted_table(name, if_exists, purge)? {
            return Ok(message);
        }
        let canonical = self.resolve_registered_key(name).map(str::to_owned);
        let Some(canonical) = canonical else {
            if if_exists {
                return Ok(format!("Table '{name}' does not exist; skipped"));
            }
            let message = if temporary {
                format!("Temporary table '{name}' not found")
            } else {
                self.missing_table_message(name)
            };
            exn::bail!(DataFrameError::table_not_found(message));
        };
        if temporary
            && self
                .sink_targets
                .get(&canonical)
                .is_none_or(|t| t.format != SinkFormat::Memory)
        {
            if if_exists {
                return Ok(format!("Temporary table '{name}' does not exist; skipped"));
            }
            exn::bail!(DataFrameError::table_not_found(format!(
                "Temporary table '{name}' not found"
            )));
        }
        if !temporary {
            self.validate_write_mount(Some(name))?;
            if let Some(alias) = self.sink_mount(name)
                && let Some(mount) = self.runtime.mounts().resolve(&alias)
                && let Some(target) = self.sink_targets.get(name)
            {
                self.validate_directory_drop(&mount.source, &target.path, purge)?;
            }
        }
        let ownership = self.table_storage.get(&canonical).cloned().unwrap_or(
            TableStorageOwnership::PinnedOrExternal {
                reason: "tables without tracked physical storage",
            },
        );
        let credentials = if purge {
            let source = &self.catalog[&canonical];
            let credentials = goose_io::credentials::StorageCredentials::from_wire_entries(
                source.storage_credentials_wire(),
            )
            .map_err(DataFrameError::from_io)?;
            if credentials.is_empty() {
                self.default_credentials()
            } else {
                credentials.with_location_policy(self.location_policy().clone())
            }
        } else {
            Default::default()
        };
        if purge {
            let purged = self.purge_table_storage(
                &canonical,
                &ownership,
                self.catalog[&canonical].as_ref(),
                &credentials,
            );
            self.clear_adhoc_sources();
            if let Err(error) = purged {
                if !matches!(
                    error.code,
                    goose_ir::ErrorCode::AccessDenied | goose_ir::ErrorCode::InvalidSql
                ) {
                    self.unregister_table(&canonical);
                }
                return Err(error);
            }
            if let Some(target) = self.sink_targets.get(&canonical) {
                self.storage_committed(&target.path.clone());
            }
        }
        self.unregister_table(&canonical);
        self.clear_adhoc_sources();
        Ok(if purge {
            format!("Dropped and purged table '{canonical}'")
        } else {
            format!("Dropped table '{canonical}'")
        })
    }

    fn purge_table_storage(
        &self,
        name: &str,
        ownership: &TableStorageOwnership,
        source: &dyn goose_io::TableSource,
        credentials: &goose_io::credentials::StorageCredentials,
    ) -> exn::Result<(), DataFrameError> {
        match ownership {
            TableStorageOwnership::PinnedOrExternal { reason } => {
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "DROP TABLE '{name}' PURGE is not supported for {reason}"
                )));
            }
            TableStorageOwnership::Directory { location } => {
                self.validate_sink_path(location, true)?;
                for mount in self.runtime.mounts().iter() {
                    if matches!(mount.kind, goose_lakehouse::mounts::MountKind::Iceberg)
                        && location_within_directory(location, &mount.source)
                    {
                        exn::bail!(DataFrameError::invalid_sql(format!(
                            "Refusing to PURGE table '{name}' at a mount or namespace root"
                        )));
                    }
                }
                goose_lakehouse::purge_dataset_directory(location, source, credentials)
                    .map_err(DataFrameError::from_io)
            }
            TableStorageOwnership::Files { paths } => {
                for path in paths {
                    self.validate_sink_path(path, true)?;
                    goose_lakehouse::validate_dataset_ancestors(path, credentials)
                        .map_err(DataFrameError::from_io)?;
                }
                goose_lakehouse::delete_location_files(paths, credentials)
                    .map_err(DataFrameError::from_io)
            }
            TableStorageOwnership::Memory => Ok(()),
        }
    }

    pub(crate) fn sink_names_at(&self, format: SinkFormat, location: &str) -> Vec<String> {
        self.sink_targets
            .iter()
            .filter(|(_, target)| {
                target.format == format
                    && goose_lakehouse::same_storage_location(&target.path, location)
            })
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// Mounted databases discover their own tables. Preserve a registered
    /// mapping even when its name also resolves through that mount.
    pub fn sink_registration_name<'a>(&self, spec: &'a SinkSpec) -> Option<&'a str> {
        spec.table_name.as_deref().filter(|_| {
            spec.options.iceberg_catalog.is_none() && spec.options.cas_generic_catalog.is_none()
        })
    }

    pub(crate) fn after_commit(refresh: exn::Result<(), DataFrameError>) {
        if let Err(error) = refresh {
            goose_io::execution_log::warn_message(
                "catalog_refresh_failed",
                &goose_io::redact_uri_in_text(&error.message),
            );
        }
    }

    pub(crate) fn record_sink_commit(&self, spec: &SinkSpec) -> exn::Result<(), DataFrameError> {
        let location = &spec.target_path;
        let named = self.sink_registration_name(spec).map(|name| {
            let canonical = self.resolve_registered_key(name).unwrap_or(name);
            (
                canonical,
                self.sink_owner(canonical, location, spec.options.explicit_location),
            )
        });
        let aliases = self.detach_committed_readers(location);
        let canonical_name = named.as_ref().map(|(name, _)| *name);
        if let Some((name, origin)) = named {
            self.pending_tables.write().insert(name.to_owned(), None);
            Self::after_commit(self.reopen_sink(
                name,
                SinkTableTarget {
                    path: location.clone(),
                    format: spec.format.clone(),
                    partition_by: spec.partition_by.clone(),
                    options: spec.options.clone(),
                },
                origin,
            ));
        }
        for (alias, target) in aliases {
            if canonical_name != Some(alias.as_str()) {
                Self::after_commit(self.reopen_sink(&alias, target, SinkOrigin::Explicit));
            }
        }
        Ok(())
    }

    pub(crate) fn reopen_sink(
        &self,
        name: &str,
        mut target: SinkTableTarget,
        origin: SinkOrigin,
    ) -> exn::Result<(), DataFrameError> {
        let location = &target.path;
        let explicit_location = target.options.explicit_location;
        let credentials = self
            .credentials_for_sink(location, Some(name))
            .map_err(DataFrameError::from_io)?;
        let source: Arc<dyn goose_io::TableSource> = match &target.format {
            SinkFormat::Memory => exn::bail!(DataFrameError::invalid_sql(
                "Memory sink requires TEMP execution"
            )),
            SinkFormat::Goose => {
                let prev_partition_by = std::mem::take(&mut target.partition_by);
                let source = goose_lakehouse::BuiltinFileFormat::Goose
                    .open(name, location, credentials, None, None, Default::default())
                    .map_err(DataFrameError::from_io)?;
                if matches!(
                    source.storage(),
                    goose_vector::source::TableStorage::Goose(_)
                ) {
                    target = goose_sink_target(location.clone(), source.as_ref())?;
                }
                target.partition_by = prev_partition_by;
                source
            }
            SinkFormat::Parquet => {
                let source = goose_io::ParquetTableSource::open_locations(
                    name,
                    vec![location.clone()],
                    credentials,
                )
                .map_err(DataFrameError::from_io)?;
                if target.partition_by.is_empty() {
                    target.partition_by = source.partition_columns();
                }
                Arc::new(source)
            }
            SinkFormat::Iceberg => {
                let source = goose_lakehouse::IcebergTableSource::open_location(
                    name,
                    location,
                    None,
                    credentials,
                )
                .map_err(DataFrameError::from_io)?;
                target.partition_by = source.partition_columns();
                let mut options = source.write_options().map_err(DataFrameError::from_io)?;
                options
                    .normalize_iceberg_write_options()
                    .map_err(DataFrameError::from)?;
                target.options = options;
                Arc::new(source)
            }
            SinkFormat::Jsonl => {
                target.options = Default::default();
                let source = goose_io::TextTableSource::open_locations_with_options(
                    name,
                    vec![location.clone()],
                    Some(goose_io::TextFormat::Jsonl),
                    Default::default(),
                    credentials,
                )
                .map_err(DataFrameError::from_io)?;
                if target.partition_by.is_empty() {
                    target.partition_by = source.partition_columns();
                }
                Arc::new(source)
            }
            SinkFormat::Csv => {
                let csv = target.options.csv;
                csv.validate().map_err(DataFrameError::from)?;
                let scan_options = goose_io::TextScanOptions {
                    delimiter: Some(csv.delimiter),
                    has_header: Some(csv.header),
                    quote: csv.quote,
                    ..Default::default()
                };
                target.options = goose_ir::SinkOptions {
                    csv,
                    ..Default::default()
                };
                let source = goose_io::TextTableSource::open_locations_with_options(
                    name,
                    vec![location.clone()],
                    Some(goose_io::TextFormat::Csv),
                    scan_options,
                    credentials,
                )
                .map_err(DataFrameError::from_io)?;
                if target.partition_by.is_empty() {
                    target.partition_by = source.partition_columns();
                }
                Arc::new(source)
            }
            SinkFormat::Custom(driver) => goose_lakehouse::open_with_format(
                name,
                location,
                driver,
                &target.options.format_options,
                credentials,
                self.format_registry(),
            )
            .map_err(DataFrameError::from_io)?,
        };
        target.options.explicit_location = explicit_location;
        self.pending_tables.write().insert(
            name.to_owned(),
            Some(CommittedTable {
                source,
                target,
                origin,
            }),
        );
        Ok(())
    }
}

pub fn single_utf8_batch(
    col_name: &str,
    value: &str,
) -> exn::Result<(Vec<RowVector>, Schema), DataFrameError> {
    let schema = Schema::new(vec![goose_ir::Field::new(
        col_name,
        goose_ir::DataType::Utf8,
        false,
    )]);
    let batch = crate::context::metadata::row_vector_from_columns(
        &schema,
        &[vec![goose_ir::ScalarValue::Utf8(value.to_string())]],
        1,
    )?;
    Ok((vec![batch], schema))
}

pub(crate) fn build_ddl_status_batch(
    msg: &str,
) -> exn::Result<(Vec<RowVector>, Schema), DataFrameError> {
    single_utf8_batch("status", msg)
}

pub(crate) fn ddl_status_schema() -> Schema {
    Schema::new(vec![goose_ir::Field::new(
        "status",
        goose_ir::DataType::Utf8,
        false,
    )])
}
