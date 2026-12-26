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

use std::sync::Arc;

use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_sql::SchemaProvider;
use goose_sql::SinkTableTarget;
use goose_sql::SqlStatement;
use goose_vector::RowVector;

use super::SessionContext;
use super::SqlOutput;
use super::TableStorageOwnership;
use super::ddl_status_output;
use super::registration::CommittedTable;
use super::registration::SinkOrigin;
use super::registration::directory_sink_target;
use super::registration::goose_sink_target;
use super::registration::infer_storage_ownership;
use super::rows_output;
use super::runtime::location_within_directory;
use crate::error::DataFrameError;

const DIRECTORY_DROP_REQUIRES_PURGE: &str = "Directory-mounted tables mirror storage entries. Use DROP TABLE ... PURGE or unmount the directory in your workspace";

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
                    | SqlStatement::CreateSchema { .. }
                    | SqlStatement::DropSchema { .. }
                    | SqlStatement::AlterTable { .. }
                    | SqlStatement::RenameTable { .. }
                    | SqlStatement::Delete { explain: None, .. }
                    | SqlStatement::Update { explain: None, .. }
                    | SqlStatement::Merge { explain: None, .. }
            )
        {
            exn::bail!(DataFrameError::access_denied(
                "Mutating SQL is disabled for this session"
            ));
        }
        match statement {
            metadata @ (SqlStatement::ShowViews
            | SqlStatement::ShowTables
            | SqlStatement::DescribeTable { .. }) => {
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
                } else if format == SinkFormat::Goose {
                    let credentials = self
                        .credentials_for_sink(&location, Some(&name))
                        .map_err(DataFrameError::from_io)?;
                    let goose_opts = goose_io::GooseWriteOptions::from_sink_options(&options);
                    goose_opts
                        .validate_for_schema(&schema)
                        .map_err(DataFrameError::from_io)?;
                    let mut config = goose_io::sink::SinkConfig::new(&location)
                        .with_credentials(credentials.clone());
                    config.format = goose_io::sink::SinkFormat::Goose;
                    config.goose_options = Some(goose_opts);
                    config.write_mode = if or_replace {
                        goose_io::sink::SinkWriteMode::Overwrite
                    } else {
                        goose_io::sink::SinkWriteMode::ErrorIfExists
                    };
                    let created = goose_io::sink::commit_sink(&config, &schema, Vec::new());
                    let msg = match created {
                        Ok(_) => format!("Created table '{name}' at {location}"),
                        Err(e) if if_not_exists && e.code == goose_ir::ErrorCode::CasConflict => {
                            let _ = goose_io::BuiltinFileFormat::Goose
                                .open(
                                    &name,
                                    &location,
                                    credentials,
                                    None,
                                    None,
                                    Default::default(),
                                )
                                .map_err(DataFrameError::from_io)?;
                            format!("Table '{name}' already exists; registered")
                        }
                        Err(e) => return Err(DataFrameError::from_io(e)),
                    };
                    let mut spec =
                        SinkSpec::new(&location, format, goose_ir::SinkWriteMode::Append);
                    spec.table_name = Some(name);
                    spec.options = options;
                    let result = self.record_sink_commit(&spec);
                    self.flush_pending_tables();
                    result?;
                    msg
                } else if matches!(format, SinkFormat::Custom(_)) {
                    let spec = SinkSpec {
                        target_path: location.clone(),
                        table_name: Some(name.clone()),
                        format,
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
                    let cfg = goose_io::sink::sink_spec_to_config(&spec)
                        .with_credentials(credentials)
                        .with_format_registry(Arc::clone(self.format_registry()));
                    let msg = match goose_io::commit_sink(&cfg, &schema, Vec::new()) {
                        Ok(_) => format!("Created table '{name}' at {location}"),
                        Err(err)
                            if if_not_exists && err.code == goose_ir::ErrorCode::CasConflict =>
                        {
                            format!("Table '{name}' already exists; registered")
                        }
                        Err(err) => return Err(DataFrameError::from_io(err)),
                    };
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
                explain,
            } => self.execute_delete(table, file_col, pos_col, plan, explain),
            SqlStatement::Update {
                table,
                file_col,
                pos_col,
                row_id_col,
                plan,
                explain,
            } => self.execute_update(table, file_col, pos_col, row_id_col, plan, explain),
            SqlStatement::Merge {
                table,
                file_col,
                pos_col,
                row_id_col,
                plan,
                explain,
                ..
            } => self.execute_merge(table, file_col, pos_col, row_id_col, plan, explain),
            SqlStatement::NoOp { message } => ddl_status_output(&message),
            _ => exn::bail!(DataFrameError::invalid_sql(
                "Expected a metadata or DDL statement"
            )),
        }
    }

    pub(crate) fn validate_sink_write(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
    ) -> exn::Result<(), DataFrameError> {
        self.validate_sink_location(spec)?;
        let fallback_iceberg_goose = self.is_existing_goose_iceberg_sink(spec, schema)?;
        Self::validate_storage_options(&spec.format, &spec.options, schema, fallback_iceberg_goose)
    }

    fn is_existing_goose_iceberg_sink(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
    ) -> exn::Result<bool, DataFrameError> {
        if spec.format != SinkFormat::Iceberg
            || spec
                .options
                .format_options
                .contains_key("write.format.default")
        {
            return Ok(false);
        }
        let only_goose_valid = !goose_io::is_remote_uri(&spec.target_path)
            || (goose_io::AdaptiveEncoderConfig::from_sink_options(&spec.options)
                .validate_for_schema(schema)
                .is_err()
                && goose_io::GooseWriteOptions::from_sink_options(&spec.options)
                    .validate_for_schema(schema)
                    .is_ok());
        if !only_goose_valid {
            return Ok(false);
        }
        let creds = self
            .credentials_for_sink(&spec.target_path, spec.table_name.as_deref())
            .map_err(DataFrameError::from_io)?;
        Ok(
            goose_io::iceberg::writer::resolve_existing_iceberg_write_format(
                &spec.target_path,
                &creds,
                spec.options.iceberg_catalog.as_deref(),
            )
            .map_err(DataFrameError::from_io)?
                == Some(goose_io::iceberg::metadata::IcebergDataFormat::Goose),
        )
    }

    fn validate_storage_options(
        format: &SinkFormat,
        options: &goose_ir::SinkOptions,
        schema: &Schema,
        fallback_iceberg_goose: bool,
    ) -> exn::Result<(), DataFrameError> {
        match format {
            SinkFormat::Goose => goose_io::GooseWriteOptions::from_sink_options(options)
                .validate_for_schema(schema)
                .map_err(DataFrameError::from_io),
            SinkFormat::Iceberg
                if options
                    .format_options
                    .get("write.format.default")
                    .map_or(fallback_iceberg_goose, |v| v.eq_ignore_ascii_case("goose")) =>
            {
                goose_io::GooseWriteOptions::from_sink_options(options)
                    .validate_for_schema(schema)
                    .map_err(DataFrameError::from_io)
            }
            SinkFormat::Parquet | SinkFormat::Iceberg => {
                goose_io::AdaptiveEncoderConfig::from_sink_options(options)
                    .validate_for_schema(schema)
                    .map_err(DataFrameError::from_io)
            }
            SinkFormat::Csv | SinkFormat::Jsonl | SinkFormat::Memory
                if !options.column_options.is_empty() =>
            {
                Err(DataFrameError::invalid_sql(format!(
                    "{format} does not support column ENCODING/COMPRESSION"
                ))
                .into())
            }
            _ => Ok(()),
        }
    }

    pub(super) fn validate_sink_location(
        &self,
        spec: &SinkSpec,
    ) -> exn::Result<(), DataFrameError> {
        self.ensure_writable()?;
        spec.options
            .validate_format_options(&spec.format)
            .map_err(DataFrameError::from)?;
        if spec.format == SinkFormat::Memory {
            return Ok(());
        }
        self.validate_write_mount(spec.table_name.as_deref())?;
        self.validate_sink_path(&spec.target_path, spec.table_name.is_some())?;
        if spec
            .format
            .custom_driver()
            .is_some_and(|driver| self.format_driver(driver).is_none())
        {
            exn::bail!(DataFrameError::invalid_sql(
                "Custom sink format driver is not registered"
            ));
        }
        Ok(())
    }

    pub(super) fn validate_sink_path(
        &self,
        location: &str,
        named: bool,
    ) -> exn::Result<(), DataFrameError> {
        // The catalog of a new table has yet to assign its location.
        if location.is_empty() {
            return Ok(());
        }
        self.validate_write_location(location)?;
        if named {
            self.validate_table_boundary(location)
                .map_err(DataFrameError::from_io)?;
        }
        Ok(())
    }

    pub(super) fn validate_write_mount(
        &self,
        name: Option<&str>,
    ) -> exn::Result<(), DataFrameError> {
        if let Some((mount, _, _)) = name.and_then(|name| self.runtime_mount_for_table(name)) {
            mount
                .check_caller(self.caller.as_ref())
                .map_err(DataFrameError::from_io)?;
            if !mount.read_only {
                return Ok(());
            }
            exn::bail!(DataFrameError::invalid_sql(
                "Cannot write to a read-only mount"
            ));
        }
        Ok(())
    }

    pub(crate) fn ensure_writable(&self) -> exn::Result<(), DataFrameError> {
        if self.is_read_only() {
            exn::bail!(DataFrameError::access_denied(
                "Read-only SQL session: writes are disabled"
            ));
        }
        Ok(())
    }

    pub(crate) fn validate_write_location(
        &self,
        location: &str,
    ) -> exn::Result<(), DataFrameError> {
        self.validate_mutating_location(location, false)
    }

    pub(crate) fn validate_maintain_location(
        &self,
        location: &str,
    ) -> exn::Result<(), DataFrameError> {
        self.validate_mutating_location(location, true)
    }

    fn validate_mutating_location(
        &self,
        location: &str,
        maintain_only: bool,
    ) -> exn::Result<(), DataFrameError> {
        let catalog_target = location
            .trim()
            .to_ascii_lowercase()
            .strip_prefix("sample.")
            .and_then(|name| name.split_once('.'))
            .is_some_and(|(dataset, table)| {
                goose_sample::SampleDataset::ALL
                    .iter()
                    .any(|ds| ds.as_str() == dataset)
                    && !table.is_empty()
                    && table
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || c == b'_')
            });
        if goose_sample::is_sample_uri(location)
            || (catalog_target && self.runtime.mounts().get("sample").is_none())
        {
            exn::bail!(DataFrameError::invalid_sql(
                "Cannot write to the read-only sample catalog"
            ));
        }
        if self
            .read_only_mount_overlaps(location)
            .map_err(DataFrameError::from_io)?
        {
            exn::bail!(DataFrameError::invalid_sql(
                "Cannot write to a read-only mount"
            ));
        }
        if maintain_only {
            self.location_policy()
                .check_maintain_path(location)
                .map_err(DataFrameError::from_io)?;
        } else {
            self.location_policy()
                .check_write_path(location)
                .map_err(DataFrameError::from_io)?;
        }
        if self
            .external_storage_overlaps(location)
            .map_err(DataFrameError::from_io)?
        {
            exn::bail!(DataFrameError::invalid_sql(
                "Workspace relation is read-only"
            ));
        }
        Ok(())
    }

    pub(super) fn validate_workspace_write(&self, name: &str) -> exn::Result<(), DataFrameError> {
        if self.is_workspace_relation(name) {
            exn::bail!(DataFrameError::invalid_sql(
                "Workspace relation is read-only"
            ));
        }
        Ok(())
    }

    pub fn validate_statement_location(
        &self,
        statement: &SqlStatement,
    ) -> exn::Result<(), DataFrameError> {
        let target = match statement {
            SqlStatement::DropTable { name, .. }
            | SqlStatement::CreateTable { name, .. }
            | SqlStatement::CloneTable { name, .. }
            | SqlStatement::AlterTable { name, .. }
            | SqlStatement::RenameTable { name, .. } => Some(name.as_str()),
            SqlStatement::Delete { table, .. }
            | SqlStatement::Update { table, .. }
            | SqlStatement::Merge { table, .. } => Some(table.as_str()),
            SqlStatement::Sink { spec, .. }
            | SqlStatement::Explain {
                sink: Some(spec), ..
            } => spec.table_name.as_deref(),
            _ => None,
        };
        if let Some(name) = target {
            self.validate_workspace_write(name)?;
        }
        let table = match statement {
            SqlStatement::CreateTable {
                name,
                temporary: false,
                ..
            }
            | SqlStatement::CloneTable { name, .. }
            | SqlStatement::AlterTable { name, .. }
            | SqlStatement::RenameTable { name, .. } => Some(name.as_str()),
            SqlStatement::Delete { table, .. }
            | SqlStatement::Update { table, .. }
            | SqlStatement::Merge { table, .. } => Some(table.as_str()),
            SqlStatement::Sink { spec, .. }
            | SqlStatement::Explain {
                sink: Some(spec), ..
            } if spec.format != SinkFormat::Memory => spec.table_name.as_deref(),
            _ => None,
        };
        self.validate_write_mount(table)?;

        match statement {
            SqlStatement::CreateTable {
                format,
                options,
                schema,
                ..
            } => {
                options
                    .validate_format_options(format)
                    .map_err(DataFrameError::from)?;
                Self::validate_storage_options(format, options, schema, false)?;
            }
            SqlStatement::Sink { spec, input }
            | SqlStatement::Explain {
                plan: input,
                sink: Some(spec),
                ..
            } => {
                spec.options
                    .validate_format_options(&spec.format)
                    .map_err(DataFrameError::from)?;
                let schema = input.schema();
                let fallback_iceberg_goose = self.is_existing_goose_iceberg_sink(spec, &schema)?;
                Self::validate_storage_options(
                    &spec.format,
                    &spec.options,
                    &schema,
                    fallback_iceberg_goose,
                )?;
            }
            _ => {}
        }
        let check = |location: &str| self.validate_sink_path(location, table.is_some());
        match statement {
            SqlStatement::CreateTable {
                temporary: true, ..
            } => (),
            SqlStatement::Sink { spec, .. }
            | SqlStatement::Explain {
                sink: Some(spec), ..
            } if spec.format == SinkFormat::Memory => (),
            SqlStatement::CreateTable { location, .. }
            | SqlStatement::CloneTable { location, .. } => check(location)?,
            SqlStatement::Sink { spec, .. }
            | SqlStatement::Explain {
                sink: Some(spec),
                options: goose_sql::ExplainOptions { analyze: true, .. },
                ..
            } => check(&spec.target_path)?,
            _ => {}
        }
        Ok(())
    }

    pub(super) fn sink_owner(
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
            .is_some_and(|target| goose_io::same_storage_location(&target.path, location))
        {
            return self.sink_origin(name).unwrap_or(SinkOrigin::Explicit);
        }
        let Some((mount, _, _)) = self.runtime_mount_for_table(name) else {
            return SinkOrigin::Explicit;
        };
        if mount.kind != goose_io::mounts::MountKind::Directory {
            return SinkOrigin::Explicit;
        }
        SinkOrigin::Mounted(mount.alias.clone())
    }

    pub(super) fn refresh_iceberg_table(
        &mut self,
        name: &str,
        location: &str,
        credentials: goose_io::credentials::StorageCredentials,
        explicit_location: bool,
    ) -> exn::Result<(), DataFrameError> {
        let explicit_location = explicit_location
            || self.registered_target(name).is_some_and(|target| {
                target.options.explicit_location
                    && goose_io::same_storage_location(&target.path, location)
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
        match goose_io::IcebergTableWriter::create_empty_table_with_options(
            location,
            schema,
            partition_by,
            options,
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
                    && options.iceberg_expected_snapshot.is_unchecked()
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
            self.refresh_iceberg_table(name, location, creds, options.explicit_location)?;
        }
        Ok(format!("Created table '{name}' at {location}"))
    }

    fn resolve_clone_source(
        &self,
        source: &str,
    ) -> exn::Result<
        (
            String,
            Option<goose_io::iceberg::CatalogTableTarget>,
            goose_io::credentials::StorageCredentials,
            Option<i64>,
        ),
        DataFrameError,
    > {
        let io = DataFrameError::from_io;
        let resolve_registered_or_adhoc = |resolved: Arc<dyn goose_vector::TableSource>| -> exn::Result<
            (
                String,
                Option<goose_io::iceberg::CatalogTableTarget>,
                goose_io::credentials::StorageCredentials,
                Option<i64>,
            ),
            DataFrameError,
        > {
            let Some(iceberg) = resolved
                .as_any()
                .downcast_ref::<goose_io::IcebergTableSource>()
            else {
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "CREATE TABLE ... CLONE requires an Iceberg source table, but '{source}' is not an Iceberg table"
                )));
            };
            let location = iceberg
                .metadata_location()
                .unwrap_or_else(|| iceberg.table_location())
                .to_owned();
            if let Some(filter) = &self.catalog_filter {
                let canonical = self.resolve_registered_key(source);
                for candidate in std::iter::once(source).chain(canonical) {
                    if !filter(candidate, None, Some(&location), true)
                        || !filter(candidate, None, Some(iceberg.table_location()), true)
                    {
                        exn::bail!(DataFrameError::access_denied("Table access denied"));
                    }
                }
            }
            let pinned_snapshot_id = iceberg.active_snapshot_id().filter(|_| {
                iceberg.metadata_location().is_none()
                    || iceberg.active_snapshot_id() != iceberg.current_snapshot_id()
            });
            let wire_creds = goose_io::credentials::StorageCredentials::from_wire_entries(
                resolved.storage_credentials_wire(),
            )
            .map_err(io)?
            .with_location_policy(self.location_policy().clone());
            let credentials = if wire_creds.is_empty() {
                self.credentials_for_location(&location).map_err(io)?
            } else {
                wire_creds
            };
            credentials
                .location_policy()
                .check_read_path(&location)
                .map_err(io)?;
            credentials
                .location_policy()
                .check_read_path(iceberg.table_location())
                .map_err(io)?;
            Ok((location, None, credentials, pinned_snapshot_id))
        };

        // Match SELECT precedence: registered session sources take priority over active mounts.
        if let Some(src) = self.registered_source(source) {
            return resolve_registered_or_adhoc(src);
        }

        if let Some((mount, namespace, table)) = self.runtime_mount_for_table(source) {
            let check_filter = |path: &str| -> exn::Result<(), DataFrameError> {
                if self
                    .catalog_filter
                    .as_ref()
                    .is_some_and(|filter| !filter(source, Some(&mount.alias), Some(path), true))
                {
                    exn::bail!(DataFrameError::access_denied("Table access denied"));
                }
                Ok(())
            };
            check_filter(&mount.source)?;
            mount.check_caller(self.caller.as_ref()).map_err(io)?;
            if mount.kind == goose_io::mounts::MountKind::Iceberg {
                let credentials = self.mount_credentials(mount, &mount.source).map_err(io)?;
                let catalog = goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                    &mount.source,
                    credentials.clone(),
                )
                .map_err(io)?;
                let id = super::runtime::directory_table_id(namespace, table);
                let Some(loaded) = catalog.load_table(&id.namespace, &id.name).map_err(io)? else {
                    exn::bail!(DataFrameError::table_not_found(
                        self.missing_table_message(source)
                    ));
                };
                let location = loaded
                    .metadata
                    .json()
                    .get("location")
                    .and_then(|v| v.as_str())
                    .map(|s| s.trim_end_matches('/').to_owned())
                    .ok_or_else(|| {
                        DataFrameError::invalid_sql("Iceberg S3 table metadata missing location")
                    })?;
                check_filter(&loaded.pointer.metadata_location)?;
                check_filter(&location)?;
                if !location_within_directory(&mount.source, &location) {
                    exn::bail!(DataFrameError::access_denied(
                        "Source table location is outside its Iceberg mount"
                    ));
                }
                credentials
                    .location_policy()
                    .check_read_path(&loaded.pointer.metadata_location)
                    .map_err(io)?;
                credentials
                    .location_policy()
                    .check_read_path(&location)
                    .map_err(io)?;
                return Ok((
                    location,
                    Some(goose_io::iceberg::CatalogTableTarget::S3Cas(
                        goose_io::iceberg::s3_cas_catalog::S3CasTableTarget {
                            warehouse: catalog.warehouse().to_owned(),
                            namespace: id.namespace,
                            name: id.name,
                        },
                    )),
                    credentials,
                    None,
                ));
            }
            if mount.kind == goose_io::mounts::MountKind::IcebergRest {
                let rest = self.rest_table(mount, namespace, table).map_err(io)?;
                let Some(loaded) = rest.load().map_err(io)? else {
                    exn::bail!(DataFrameError::table_not_found(
                        self.missing_table_message(source)
                    ));
                };
                let location = loaded.metadata.location.trim_end_matches('/').to_owned();
                check_filter(&loaded.metadata_location)?;
                check_filter(&location)?;
                self.location_policy()
                    .check_read_path(&loaded.metadata_location)
                    .map_err(io)?;
                let credentials = self
                    .rest_credentials(mount, &location, loaded.credentials)
                    .map_err(io)?;
                credentials
                    .location_policy()
                    .check_read_path(&loaded.metadata_location)
                    .map_err(io)?;
                credentials
                    .location_policy()
                    .check_read_path(&location)
                    .map_err(io)?;
                return Ok((
                    location,
                    Some(goose_io::iceberg::CatalogTableTarget::Rest(Box::new(rest))),
                    credentials,
                    None,
                ));
            }
            if mount.kind == goose_io::mounts::MountKind::Directory {
                let Some(resolved) = self.mounted_table(source).map_err(io)? else {
                    exn::bail!(DataFrameError::table_not_found(
                        self.missing_table_message(source)
                    ));
                };
                let Some(iceberg) = resolved
                    .as_any()
                    .downcast_ref::<goose_io::IcebergTableSource>()
                else {
                    exn::bail!(DataFrameError::invalid_sql(format!(
                        "CREATE TABLE ... CLONE requires an Iceberg source table, but '{source}' is not an Iceberg table"
                    )));
                };
                let table_loc = iceberg.table_location().to_owned();
                let meta_loc = iceberg
                    .metadata_location()
                    .unwrap_or(iceberg.table_location())
                    .to_owned();
                check_filter(&meta_loc)?;
                check_filter(&table_loc)?;
                if !location_within_directory(&mount.source, &meta_loc)
                    || !location_within_directory(&mount.source, &table_loc)
                {
                    exn::bail!(DataFrameError::access_denied(
                        "Source table location is outside its directory mount"
                    ));
                }
                let credentials = self.mount_credentials(mount, &meta_loc).map_err(io)?;
                credentials
                    .location_policy()
                    .check_read_path(&meta_loc)
                    .map_err(io)?;
                credentials
                    .location_policy()
                    .check_read_path(&table_loc)
                    .map_err(io)?;
                return Ok((meta_loc, None, credentials, None));
            }
        }

        if let Some(src) = self.resolve_adhoc_uri_source_checked(source).map_err(io)? {
            return resolve_registered_or_adhoc(src);
        }
        exn::bail!(DataFrameError::table_not_found(
            self.missing_table_message(source)
        ));
    }

    fn execute_clone_table_ddl(
        &mut self,
        name: &str,
        source: &str,
        time_travel: Option<&goose_sql::TimeTravel>,
        location: &str,
        options: &goose_ir::SinkOptions,
        conflict: goose_sql::CreateConflict,
    ) -> exn::Result<String, DataFrameError> {
        let or_replace = conflict == goose_sql::CreateConflict::Replace;
        let if_not_exists = conflict == goose_sql::CreateConflict::Ignore;
        let (src_location, src_catalog, src_creds, pinned_snapshot_id) =
            self.resolve_clone_source(source)?;
        if location.is_empty() {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "CREATE TABLE '{name}' CLONE requires a concrete destination location"
            )));
        }
        let dst_creds = self
            .credentials_for_sink(location, Some(name))
            .map_err(DataFrameError::from_io)?;
        if if_not_exists {
            if options.iceberg_catalog.is_some() {
                if self
                    .mounted_table(name)
                    .map_err(DataFrameError::from_io)?
                    .is_some()
                {
                    return Ok(format!("Table '{name}' already exists; skipped"));
                }
            } else if goose_io::IcebergTableSource::open_location(
                name,
                location,
                None,
                dst_creds.clone(),
            )
            .is_ok()
            {
                self.refresh_iceberg_table(name, location, dst_creds, options.explicit_location)?;
                return Ok(format!("Table '{name}' already exists; registered"));
            }
        }
        let selector = match time_travel {
            None => match pinned_snapshot_id {
                Some(id) => goose_io::IcebergSnapshotSelector::SnapshotId(id),
                None => goose_io::IcebergSnapshotSelector::Current,
            },
            Some(goose_sql::TimeTravel::SnapshotId(id)) => {
                goose_io::IcebergSnapshotSelector::SnapshotId(*id)
            }
            Some(goose_sql::TimeTravel::TimestampMs(ts)) => {
                goose_io::IcebergSnapshotSelector::TimestampMs(*ts)
            }
            Some(goose_sql::TimeTravel::Branch(branch)) => {
                goose_io::IcebergSnapshotSelector::Branch(branch.clone())
            }
            Some(goose_sql::TimeTravel::Tag(tag)) => {
                goose_io::IcebergSnapshotSelector::Tag(tag.clone())
            }
        };
        let req = goose_io::IcebergCloneRequest {
            selector,
            replace: or_replace,
            target_catalog: options.iceberg_catalog.as_deref().cloned(),
            write_origin: self.write_origin.clone(),
        };
        let report = match goose_io::clone_iceberg_table(
            &src_location,
            src_catalog,
            &src_creds,
            location,
            &dst_creds,
            req,
        ) {
            Ok(report) => report,
            Err(err) if if_not_exists && err.code == goose_ir::ErrorCode::CasConflict => {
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
                self.refresh_iceberg_table(name, location, dst_creds, options.explicit_location)?;
                return Ok(format!("Table '{name}' already exists; registered"));
            }
            Err(err) => return Err(DataFrameError::from_io(err)),
        };
        self.storage_committed(location);
        if options.iceberg_catalog.is_none() {
            self.refresh_iceberg_table(name, location, dst_creds, options.explicit_location)?;
        }
        Ok(format!(
            "Cloned table '{name}' from '{source}' ({} rows)",
            report.cloned_rows
        ))
    }

    fn validate_directory_drop(
        &self,
        root: &str,
        location: &str,
        purge: bool,
    ) -> exn::Result<(), DataFrameError> {
        if !purge {
            exn::bail!(DataFrameError::invalid_sql(DIRECTORY_DROP_REQUIRES_PURGE));
        }
        if goose_io::same_storage_location(root, location)
            || !location_within_directory(root, location)
        {
            exn::bail!(DataFrameError::invalid_sql(
                "Refusing to purge storage outside or at the mount root"
            ));
        }
        self.location_policy()
            .check_write_path(location)
            .map_err(DataFrameError::from_io)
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
        let Some((mount, namespace, table)) = self.runtime_mount_for_table(name) else {
            return Ok(None);
        };
        mount
            .check_caller(self.caller.as_ref())
            .map_err(DataFrameError::from_io)?;
        if mount.read_only {
            exn::bail!(DataFrameError::access_denied(
                "Cannot modify a read-only mounted table"
            ));
        }
        let dropped = format!(
            "Dropped {}table '{name}'",
            if purge { "and purged " } else { "" }
        );
        if let Some(location) = self
            .catalog_mutation(name, mount, namespace, table, Some(purge))
            .map_err(DataFrameError::from_io)?
        {
            self.unregister_sinks_at(|path| goose_io::same_storage_location(path, &location));
            self.clear_adhoc_sources();
            self.storage_committed(&location);
            return Ok(Some(dropped));
        }
        if mount.kind == goose_io::mounts::MountKind::Iceberg {
            let credentials = self
                .mount_credentials(mount, &mount.source)
                .map_err(DataFrameError::from_io)?;
            let catalog = goose_io::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                &mount.source,
                credentials,
            )
            .map_err(DataFrameError::from_io)?;
            let id = super::runtime::directory_table_id(namespace, table);
            let Some(loaded) = catalog
                .load_table(&id.namespace, &id.name)
                .map_err(DataFrameError::from_io)?
            else {
                return Ok(None);
            };
            self.check_owner(
                name,
                loaded
                    .metadata
                    .json()
                    .pointer("/properties/goose.managed_by")
                    .and_then(|o| o.as_str()),
            )
            .map_err(DataFrameError::from_io)?;
            let table_loc = loaded
                .metadata
                .json()
                .get("location")
                .and_then(|v| v.as_str())
                .unwrap_or(&mount.source)
                .to_owned();
            catalog
                .drop_table_with_origin(&id.namespace, &id.name, purge, &self.write_origin)
                .map_err(DataFrameError::from_io)?;
            self.unregister_sinks_at(|path| goose_io::same_storage_location(path, &table_loc));
            self.clear_adhoc_sources();
            self.storage_committed(&table_loc);
            return Ok(Some(dropped));
        }
        if mount.kind != goose_io::mounts::MountKind::Directory {
            return Ok(None);
        }
        let resolved = self
            .inspect_mount_table(&mount.alias, namespace, table, name)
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
        self.unregister_sinks_at(|path| goose_io::same_storage_location(path, &resolved.location));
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
                    if matches!(mount.kind, goose_io::mounts::MountKind::Iceberg)
                        && location_within_directory(location, &mount.source)
                    {
                        exn::bail!(DataFrameError::invalid_sql(format!(
                            "Refusing to PURGE table '{name}' at a mount or namespace root"
                        )));
                    }
                }
                goose_io::purge_dataset_directory(location, source, credentials)
                    .map_err(DataFrameError::from_io)
            }
            TableStorageOwnership::Files { paths } => {
                for path in paths {
                    self.validate_sink_path(path, true)?;
                    goose_io::validate_dataset_ancestors(path, credentials)
                        .map_err(DataFrameError::from_io)?;
                }
                goose_io::delete_location_files(paths, credentials).map_err(DataFrameError::from_io)
            }
            TableStorageOwnership::Memory => Ok(()),
        }
    }

    pub(super) fn sink_names_at(&self, format: SinkFormat, location: &str) -> Vec<String> {
        self.sink_targets
            .iter()
            .filter(|(_, target)| {
                target.format == format && goose_io::same_storage_location(&target.path, location)
            })
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// Mounted databases discover their own tables. Preserve a registered
    /// mapping even when its name also resolves through that mount.
    pub fn sink_registration_name<'a>(&self, spec: &'a SinkSpec) -> Option<&'a str> {
        spec.table_name
            .as_deref()
            .filter(|_| spec.options.iceberg_catalog.is_none())
    }

    pub(super) fn record_sink_commit(&self, spec: &SinkSpec) -> exn::Result<(), DataFrameError> {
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
            self.reopen_sink(
                name,
                SinkTableTarget {
                    path: location.clone(),
                    format: spec.format.clone(),
                    partition_by: spec.partition_by.clone(),
                    options: spec.options.clone(),
                },
                origin,
            )?;
        }
        for (alias, target) in aliases {
            if canonical_name != Some(alias.as_str()) {
                self.reopen_sink(&alias, target, SinkOrigin::Explicit)?;
            }
        }
        Ok(())
    }

    pub(super) fn reopen_sink(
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
                let source = goose_io::BuiltinFileFormat::Goose
                    .open(name, location, credentials, None, None, Default::default())
                    .map_err(DataFrameError::from_io)?;
                if let Some(goose) = source.as_any().downcast_ref::<goose_io::GooseTableSource>() {
                    target = goose_sink_target(location.clone(), goose);
                }
                source
            }
            SinkFormat::Parquet => Arc::new(
                goose_io::ParquetTableSource::open_locations(
                    name,
                    vec![location.clone()],
                    credentials,
                )
                .map_err(DataFrameError::from_io)?,
            ),
            SinkFormat::Iceberg => {
                let source =
                    goose_io::IcebergTableSource::open_location(name, location, None, credentials)
                        .map_err(DataFrameError::from_io)?;
                target.partition_by = source.partition_columns();
                target.options = source.write_options().map_err(DataFrameError::from_io)?;
                Arc::new(source)
            }
            SinkFormat::Jsonl => {
                target.options = Default::default();
                Arc::new(
                    goose_io::TextTableSource::open_locations_with_options(
                        name,
                        vec![location.clone()],
                        Some(goose_io::TextFormat::Jsonl),
                        Default::default(),
                        credentials,
                    )
                    .map_err(DataFrameError::from_io)?,
                )
            }
            SinkFormat::Csv => {
                let format_options = std::mem::take(&mut target.options.format_options);
                let csv = goose_ir::SinkOptions::parse_csv_write_options(&format_options)
                    .map_err(DataFrameError::from)?;
                let scan_options = goose_io::TextScanOptions {
                    delimiter: Some(csv.delimiter),
                    has_header: Some(csv.header),
                    quote: csv.quote,
                    ..Default::default()
                };
                target.options = Default::default();
                target.options.format_options = format_options;
                Arc::new(
                    goose_io::TextTableSource::open_locations_with_options(
                        name,
                        vec![location.clone()],
                        Some(goose_io::TextFormat::Csv),
                        scan_options,
                        credentials,
                    )
                    .map_err(DataFrameError::from_io)?,
                )
            }
            SinkFormat::Custom(driver) => goose_io::open_with_format(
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

pub(crate) fn single_utf8_batch(
    col_name: &str,
    value: &str,
) -> exn::Result<(Vec<RowVector>, Schema), DataFrameError> {
    let schema = Schema::new(vec![goose_ir::Field::new(
        col_name,
        goose_ir::DataType::Utf8,
        false,
    )]);
    let batch = super::metadata::row_vector_from_columns(
        &schema,
        &[vec![goose_ir::ScalarValue::Utf8(value.to_string())]],
        1,
    )?;
    Ok((vec![batch], schema))
}

pub(super) fn build_ddl_status_batch(
    msg: &str,
) -> exn::Result<(Vec<RowVector>, Schema), DataFrameError> {
    single_utf8_batch("status", msg)
}

pub(super) fn ddl_status_schema() -> Schema {
    Schema::new(vec![goose_ir::Field::new(
        "status",
        goose_ir::DataType::Utf8,
        false,
    )])
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl SessionContext {
    pub fn validate_sink_write_for_test(
        &self,
        spec: &SinkSpec,
        schema: &Schema,
    ) -> exn::Result<(), DataFrameError> {
        self.validate_sink_write(spec, schema)
    }

    pub fn validate_write_location_for_test(
        &self,
        location: &str,
    ) -> exn::Result<(), DataFrameError> {
        self.validate_write_location(location)
    }
}
