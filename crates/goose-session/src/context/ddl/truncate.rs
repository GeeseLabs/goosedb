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

//! O(1) metadata-only `TRUNCATE TABLE` execution across in-memory, `.goose`, and Iceberg tables.

use std::sync::Arc;

use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkOptions;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;
use goose_lakehouse::IcebergTableWriter;
use goose_lakehouse::iceberg::s3_cas_catalog::CatalogTableEntry;
use goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter;
use goose_lakehouse::mounts::MountKind;
use goose_sql::SchemaProvider;
use goose_vector::source::TableStorage;

use crate::context::SessionContext;
use crate::context::runtime::IcebergTargetMode;
use crate::context::runtime::ResolvedIcebergTarget;
use crate::context::runtime::location_within_directory;
use crate::error::DataFrameError;

impl SessionContext {
    pub(crate) fn execute_truncate_table_ddl(
        &mut self,
        name: &str,
        if_exists: bool,
    ) -> exn::Result<String, DataFrameError> {
        self.flush_pending_tables();
        if let Some(msg) = crate::context::builtin_metadata_readonly_error(name) {
            exn::bail!(DataFrameError::invalid_sql(msg));
        }
        if self.view_schema(name).is_some() {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "'{name}' is a view and cannot be truncated"
            )));
        }
        if let Some(canonical) = self.resolve_registered_key(name).map(str::to_owned) {
            return self.truncate_registered_table(&canonical);
        }
        if let Some(mounted) = self.runtime_mount_for_table(name) {
            let mount = mounted.mount;
            mount
                .check_caller(self.caller.as_ref())
                .map_err(DataFrameError::from_io)?;
            if mount.read_only {
                if mount.kind == MountKind::Sample {
                    exn::bail!(DataFrameError::invalid_sql(
                        "Cannot write to a read-only mount"
                    ));
                }
                exn::bail!(DataFrameError::access_denied(format!(
                    "Cannot write into read-only catalog '{}'",
                    mount.alias
                )));
            }
            match mount.kind {
                MountKind::Iceberg => {
                    if let Some(msg) = self.truncate_s3_cas_mounted_table(name)? {
                        return Ok(msg);
                    }
                }
                MountKind::IcebergRest => {
                    if let Some(msg) = self.truncate_rest_mounted_table(name)? {
                        return Ok(msg);
                    }
                }
                MountKind::Directory => {
                    if let Some(msg) = self.truncate_directory_mounted_table(name)? {
                        return Ok(msg);
                    }
                }
                MountKind::Sample => {
                    exn::bail!(DataFrameError::invalid_sql(
                        "Cannot write to a read-only mount"
                    ));
                }
            }
        }
        if if_exists {
            return Ok(format!("Table '{name}' does not exist; skipped"));
        }
        exn::bail!(DataFrameError::table_not_found(
            self.missing_table_message(name)
        ));
    }

    fn truncate_registered_table(
        &mut self,
        canonical: &str,
    ) -> exn::Result<String, DataFrameError> {
        let source = Arc::clone(&self.catalog[canonical]);
        let target = self.registered_target(canonical);
        if target
            .as_ref()
            .is_some_and(|t| t.format == SinkFormat::Memory)
            || matches!(source.storage(), TableStorage::Memory)
        {
            let schema = source.schema().clone();
            let empty = Arc::new(goose_io::MemoryTableSource::new(
                canonical,
                schema,
                Vec::new(),
            ));
            self.register_table_with_sink_target(canonical.to_owned(), empty, target);
            return Ok(format!("Truncated table '{canonical}'"));
        }
        if matches!(source.storage(), TableStorage::Iceberg { .. }) {
            let resolved = self
                .resolve_iceberg_target(
                    canonical,
                    IcebergTargetMode::WriteDml {
                        require_write: true,
                        op: "TRUNCATE",
                    },
                )?
                .ok_or_else(|| {
                    DataFrameError::table_not_found(self.missing_table_message(canonical))
                })?;
            return self.truncate_iceberg_target(canonical, resolved, true);
        }
        if matches!(source.storage(), TableStorage::Goose(_)) {
            let Some(target) = target.filter(|t| t.format == SinkFormat::Goose) else {
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "Table '{canonical}' (format 'goose') is not a writable table"
                )));
            };
            self.validate_write_mount(Some(canonical))?;
            let schema = source.schema().clone();
            let mut options = target.options;
            options.write_origin = self.write_origin.clone();
            let spec = SinkSpec {
                target_path: target.path,
                table_name: Some(canonical.to_owned()),
                format: SinkFormat::Goose,
                write_mode: SinkWriteMode::Overwrite,
                partition_by: target.partition_by,
                options,
            };
            self.validate_sink_write(&spec, &schema)?;
            let credentials = self
                .credentials_for_sink(&spec.target_path, Some(canonical))
                .map_err(DataFrameError::from_io)?;
            let cfg = goose_lakehouse::sink::sink_spec_to_config(&spec)
                .with_credentials(credentials)
                .with_format_registry(Arc::clone(self.format_registry()));
            goose_lakehouse::commit_sink(&cfg, &schema, Vec::new())
                .map_err(DataFrameError::from_io)?;
            self.storage_committed(&spec.target_path);
            let result = self.record_sink_commit(&spec);
            self.flush_pending_tables();
            result?;
            return Ok(format!("Truncated table '{canonical}'"));
        }
        let fmt = goose_io::source_format_name(source.as_ref());
        exn::bail!(DataFrameError::invalid_sql(format!(
            "Table '{canonical}' (format '{fmt}') does not support TRUNCATE"
        )));
    }

    fn truncate_s3_cas_mounted_table(
        &mut self,
        name: &str,
    ) -> exn::Result<Option<String>, DataFrameError> {
        let Some(mounted) = self.runtime_mount_for_table(name) else {
            return Ok(None);
        };
        let mount = mounted.mount;
        let credentials = self
            .mount_credentials(mount, &mount.source)
            .map_err(DataFrameError::from_io)?;
        let catalog =
            S3CasCatalogAdapter::open_for_global(self.global_context(), &mount.source, credentials)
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
            if catalog
                .view_exists(&id.namespace, &id.name)
                .map_err(DataFrameError::from_io)?
            {
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "'{name}' is a view and cannot be truncated"
                )));
            }
        }
        let Some((id, entry)) = found else {
            return Ok(None);
        };
        match entry {
            CatalogTableEntry::Iceberg(_) => {
                let Some(resolved) = self.resolve_iceberg_target(
                    name,
                    IcebergTargetMode::WriteDml {
                        require_write: true,
                        op: "TRUNCATE",
                    },
                )?
                else {
                    return Ok(None);
                };
                self.truncate_iceberg_target(name, resolved, false)
                    .map(Some)
            }
            CatalogTableEntry::Generic(loaded) => {
                self.check_owner(
                    name,
                    loaded
                        .pointer
                        .properties
                        .get(goose_lakehouse::governance::MANAGED_BY_PROPERTY)
                        .map(String::as_str),
                )
                .map_err(DataFrameError::from_io)?;
                if !loaded.pointer.format.eq_ignore_ascii_case("goose") {
                    exn::bail!(DataFrameError::invalid_sql(format!(
                        "Table '{name}' (format '{}') does not support TRUNCATE",
                        loaded.pointer.format
                    )));
                }
                let loc = loaded.pointer.location.clone();
                let mount_source = mount.source.clone();
                let table_creds = if location_within_directory(&mount_source, &loc) {
                    self.mount_credentials(mount, &loc)
                        .map_err(DataFrameError::from_io)?
                } else {
                    self.credentials_for_location(&loc)
                        .map_err(DataFrameError::from_io)?
                };
                let source = goose_lakehouse::open_cas_generic_table(
                    name,
                    &loaded.pointer,
                    &Default::default(),
                    table_creds.clone(),
                    self.format_registry(),
                )
                .map_err(DataFrameError::from_io)?;
                let schema = source.schema().clone();
                let cas_partitions = goose_io::dataset_layout::decode_cas_partition_columns(
                    &loaded.pointer.properties,
                );
                let partition_by = goose_io::dataset_layout::PartitionLayoutSpec::merge(
                    &cas_partitions,
                    &goose_io::source_partition_columns(source.as_ref()),
                    None,
                )
                .columns;
                let mut options = source
                    .append_options()
                    .map_err(DataFrameError::from_io)?
                    .unwrap_or_default();
                options
                    .normalize_iceberg_write_options()
                    .map_err(DataFrameError::from)?;
                options.write_origin = self.write_origin.clone();
                options.cas_generic_catalog = Some(Box::new(goose_ir::CasGenericCatalogWrite {
                    warehouse: catalog.warehouse().to_owned(),
                    namespace: id.namespace,
                    name: id.name,
                    base: Some(goose_ir::CasGenericCatalogBase {
                        etag: loaded.etag,
                        table_uuid: loaded.pointer.table_uuid,
                        format: loaded.pointer.format,
                        properties: loaded.pointer.properties,
                    }),
                    is_dml_write: true,
                }));
                self.commit_truncated_goose_dataset(
                    name,
                    loc,
                    schema,
                    partition_by,
                    options,
                    table_creds,
                )
                .map(Some)
            }
        }
    }

    fn truncate_rest_mounted_table(
        &mut self,
        name: &str,
    ) -> exn::Result<Option<String>, DataFrameError> {
        if let Some(resolved) = self.resolve_iceberg_target(
            name,
            IcebergTargetMode::WriteDml {
                require_write: true,
                op: "TRUNCATE",
            },
        )? {
            return self
                .truncate_iceberg_target(name, resolved, false)
                .map(Some);
        }
        if let Some(mounted) = self.runtime_mount_for_table(name)
            && let Some(store) = self
                .view_store(mounted.mount)
                .map_err(DataFrameError::from_io)?
        {
            for id in mounted.read_table_ids() {
                if store
                    .load(self.global_context(), &id)
                    .map_err(DataFrameError::from_io)?
                    .is_some()
                {
                    exn::bail!(DataFrameError::invalid_sql(format!(
                        "'{name}' is a view and cannot be truncated"
                    )));
                }
            }
        }
        Ok(None)
    }

    fn truncate_directory_mounted_table(
        &mut self,
        name: &str,
    ) -> exn::Result<Option<String>, DataFrameError> {
        let Some(mounted) = self.runtime_mount_for_table(name) else {
            return Ok(None);
        };
        let mount_alias = mounted.mount.alias.clone();
        let mount_source = mounted.mount.source.clone();
        let namespace = mounted.namespace.clone();
        let table = mounted.table.clone();
        let Some(resolved) = self
            .inspect_mount_table_parts(&mount_alias, namespace.as_deref(), &table, name)
            .map_err(DataFrameError::from_io)?
        else {
            return Ok(None);
        };
        match resolved.source.storage() {
            TableStorage::Iceberg { .. } => {
                let Some(target) = self.resolve_iceberg_target(
                    name,
                    IcebergTargetMode::WriteDml {
                        require_write: true,
                        op: "TRUNCATE",
                    },
                )?
                else {
                    return Ok(None);
                };
                self.truncate_iceberg_target(name, target, false).map(Some)
            }
            TableStorage::Goose(_) => {
                if !location_within_directory(&mount_source, &resolved.location) {
                    exn::bail!(DataFrameError::access_denied(
                        "Table location is outside its directory mount"
                    ));
                }
                let schema = resolved.source.schema().clone();
                let partition_by = goose_io::source_partition_columns(resolved.source.as_ref());
                let mut options = resolved
                    .source
                    .append_options()
                    .map_err(DataFrameError::from_io)?
                    .unwrap_or_default();
                options.write_origin = self.write_origin.clone();
                self.commit_truncated_goose_dataset(
                    name,
                    resolved.location,
                    schema,
                    partition_by,
                    options,
                    resolved.credentials,
                )
                .map(Some)
            }
            _ => {
                let fmt = goose_io::source_format_name(resolved.source.as_ref());
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "Table '{name}' (format '{fmt}') does not support TRUNCATE"
                )));
            }
        }
    }

    fn commit_truncated_goose_dataset(
        &mut self,
        name: &str,
        location: String,
        schema: Schema,
        partition_by: Vec<String>,
        options: SinkOptions,
        credentials: goose_io::credentials::StorageCredentials,
    ) -> exn::Result<String, DataFrameError> {
        let spec = SinkSpec {
            target_path: location.clone(),
            table_name: None,
            format: SinkFormat::Goose,
            write_mode: SinkWriteMode::Overwrite,
            partition_by,
            options,
        };
        self.validate_sink_path(&location, true)?;
        self.validate_sink_write(&spec, &schema)?;
        let cfg = goose_lakehouse::sink::sink_spec_to_config(&spec)
            .with_credentials(credentials)
            .with_format_registry(Arc::clone(self.format_registry()));
        goose_lakehouse::commit_sink(&cfg, &schema, Vec::new()).map_err(DataFrameError::from_io)?;
        self.storage_committed(&location);
        self.invalidate_mounted_readers(&location);
        self.clear_adhoc_sources();
        Ok(format!("Truncated table '{name}'"))
    }

    fn truncate_iceberg_target(
        &mut self,
        name: &str,
        resolved: ResolvedIcebergTarget,
        refresh_registered: bool,
    ) -> exn::Result<String, DataFrameError> {
        let options = SinkOptions {
            iceberg_catalog: resolved.catalog_write.map(Box::new),
            write_origin: self.write_origin.clone(),
            idempotency_key: self.commit_idempotency_key.as_deref().map(Into::into),
            ..Default::default()
        };
        IcebergTableWriter::truncate_table(&resolved.location, &options, &resolved.credentials)
            .map_err(DataFrameError::from_io)?;
        self.storage_committed(&resolved.location);
        let aliases = self.sink_names_at(SinkFormat::Iceberg, &resolved.location);
        if refresh_registered {
            Self::after_commit(self.refresh_iceberg_table(
                name,
                &resolved.location,
                resolved.credentials.clone(),
                false,
            ));
        }
        for alias in aliases {
            if !refresh_registered || alias != name {
                Self::after_commit(self.refresh_iceberg_table(
                    &alias,
                    &resolved.location,
                    resolved.credentials.clone(),
                    false,
                ));
            }
        }
        self.invalidate_mounted_readers(&resolved.location);
        self.clear_adhoc_sources();
        Ok(format!("Truncated table '{name}'"))
    }
}
