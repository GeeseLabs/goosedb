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

//! `SchemaProvider`, `StatisticsProvider`, and sink-target resolution for `SessionContext`.

use std::sync::Arc;

use goose_io::TableSource;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::StatisticsProvider;
use goose_ir::TableStatistics;
use goose_sql::SchemaProvider;
use goose_sql::SinkResolution;
use goose_sql::SinkTableTarget;
use goose_vector::source::TableStorage;

use crate::context::SessionContext;
use crate::context::builtin_metadata_readonly_error;
use crate::context::information_schema::InformationView;
use crate::context::is_builtin_metadata_table;
use crate::context::registration;
use crate::context::runtime;
use crate::context::scan_uri;
use crate::error::DataFrameError;

impl SessionContext {
    // The same file may belong to several mounts. A physical name is an
    // alias only when its qualification matches the path below one of them.
    fn directory_goose_aliases(&self, location: &str) -> Vec<String> {
        let mut aliases = Vec::new();
        for mount in self
            .runtime
            .mounts()
            .iter()
            .filter(|m| m.kind == goose_lakehouse::mounts::MountKind::Directory)
        {
            let Some(relative) = runtime::relative_location(&mount.source, location) else {
                continue;
            };
            let Some(stem) = relative.strip_suffix(".goose") else {
                continue;
            };
            let mut parts = stem.split('/');
            let Some(leaf) = parts.next_back().filter(|leaf| !leaf.is_empty()) else {
                continue;
            };
            if parts.any(|s| s.is_empty() || s.contains('.')) {
                continue;
            }
            aliases.push(leaf.to_owned());
            let qualified = stem.replace('/', ".");
            aliases.push(format!("{}.{qualified}", mount.alias));
            if qualified != leaf {
                aliases.push(qualified);
            }
        }
        aliases
    }

    fn matches_directory_goose_table(&self, location: &str, name: &str, physical: &str) -> bool {
        let aliases = self.directory_goose_aliases(location);
        [name, physical]
            .iter()
            .all(|n| aliases.iter().any(|alias| alias == n))
    }

    /// Supply the writer with the names proven by the executing workspace.
    /// Only the catalog being committed can select an anonymous COPY target.
    pub fn configure_sink_runtime(
        &self,
        runtime: goose_lakehouse::IoStorageProvider,
        spec: &SinkSpec,
    ) -> goose_lakehouse::IoStorageProvider {
        if spec.format == SinkFormat::Goose
            && spec.table_name.is_none()
            && spec.options.goose_table.is_none()
        {
            runtime.with_goose_aliases(self.directory_goose_aliases(&spec.target_path))
        } else {
            runtime
        }
    }

    fn resolve_sink_target(&self, name: &str) -> exn::Result<SinkResolution, goose_io::IoError> {
        use goose_lakehouse::mounts::MountKind;

        let mounted = self.runtime_mount_for_table(name);
        if is_builtin_metadata_table(name) || self.view_schema(name).is_some() {
            return Ok(SinkResolution::ExistingNonWritable);
        }
        if self.registered_source(name).is_some() {
            let target = self.registered_target(name).filter(|t| {
                t.format == SinkFormat::Memory
                    || self.sink_mount(name).is_none()
                    || !mounted.as_ref().is_some_and(|m| m.mount.read_only)
            });
            return Ok(SinkResolution::existing(target));
        }
        let Some(mounted) = mounted else {
            return Ok(SinkResolution::Absent);
        };
        let mount = mounted.mount;
        match mount.kind {
            MountKind::Iceberg | MountKind::IcebergRest if !mount.read_only => {
                if let Some(table) = self.catalog_table(&mounted)? {
                    let source = goose_lakehouse::IcebergTableSource::open_location(
                        name,
                        &table.metadata_location,
                        None,
                        table.credentials,
                    )?;
                    let mut options = source.write_options()?;
                    options
                        .normalize_iceberg_write_options()
                        .map_err(|e| goose_io::IoError::invalid_sql(e.to_string()))?;
                    options.iceberg_catalog = Some(Box::new(table.binding));
                    return Ok(SinkResolution::ExistingWritable(Box::new(
                        SinkTableTarget {
                            path: source.table_location().to_owned(),
                            format: SinkFormat::Iceberg,
                            partition_by: source.partition_columns(),
                            options,
                        },
                    )));
                }
                if mount.kind == MountKind::Iceberg {
                    let credentials = self.mount_credentials(mount, &mount.source)?;
                    let catalog =
                        goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                            &mount.source,
                            credentials,
                        )?;
                    for id in mounted.read_table_ids() {
                        if let Some(loaded) = catalog.load_generic_table(&id.namespace, &id.name)? {
                            let format = SinkFormat::from_str_or_custom(&loaded.pointer.format)
                                .map_err(|e| goose_io::IoError::invalid_sql(e.to_string()))?;
                            let loc = loaded.pointer.location.clone();
                            let table_creds =
                                if runtime::location_within_directory(&mount.source, &loc) {
                                    self.mount_credentials(mount, &loc)?
                                } else {
                                    self.credentials_for_location(&loc)?
                                };
                            let source = goose_lakehouse::open_cas_generic_table(
                                name,
                                &loaded.pointer,
                                &Default::default(),
                                table_creds,
                                &self.format_registry,
                            )?;
                            let cas_partitions =
                                goose_io::dataset_layout::decode_cas_partition_columns(
                                    &loaded.pointer.properties,
                                );
                            let partition_by =
                                goose_io::dataset_layout::PartitionLayoutSpec::merge(
                                    &cas_partitions,
                                    &goose_io::source_partition_columns(source.as_ref()),
                                    None,
                                )
                                .columns;
                            let mut options = source.append_options()?.unwrap_or_default();
                            options
                                .normalize_iceberg_write_options()
                                .map_err(|e| goose_io::IoError::invalid_sql(e.to_string()))?;
                            options.cas_generic_catalog =
                                Some(Box::new(goose_ir::CasGenericCatalogWrite {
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
                            return Ok(SinkResolution::ExistingWritable(Box::new(
                                SinkTableTarget {
                                    path: loc,
                                    format,
                                    partition_by,
                                    options,
                                },
                            )));
                        }
                    }
                }
                Ok(SinkResolution::Absent)
            }
            MountKind::Directory if !mount.read_only => {
                let Some(resolved) = self.inspect_mount_table_parts(
                    &mount.alias,
                    mounted.namespace.as_deref(),
                    &mounted.table,
                    name,
                )?
                else {
                    // A hidden namespace is occupied even though it has no readable table.
                    if let Some(path) = self.default_table_location(name)
                        && (self.is_active_namespace_root(mount, &path)?
                            || (!goose_io::is_remote_uri(&path)
                                && goose_io::local_path_from_location(&path)?.is_dir()))
                    {
                        return Ok(SinkResolution::ExistingNonWritable);
                    }
                    return Ok(SinkResolution::Absent);
                };
                if !runtime::location_within_directory(&mount.source, &resolved.location) {
                    return Ok(SinkResolution::ExistingNonWritable);
                }
                match resolved.source.storage() {
                    TableStorage::Parquet { keys, .. }
                        if goose_lakehouse::is_dedicated_dir_location(&resolved.location, keys)
                            && !goose_lakehouse::is_parquet_dataset(&resolved.location, keys)? =>
                    {
                        return Ok(SinkResolution::ExistingNonWritable);
                    }
                    storage @ (TableStorage::Csv(keys)
                    | TableStorage::Tsv(keys)
                    | TableStorage::Jsonl(keys))
                        if goose_lakehouse::is_dedicated_dir_location(&resolved.location, keys)
                            && !goose_lakehouse::is_text_dataset(
                                &resolved.location,
                                keys,
                                storage.format_name(),
                            )? =>
                    {
                        return Ok(SinkResolution::ExistingNonWritable);
                    }
                    _ => {}
                }
                let target = registration::directory_sink_target(&resolved)?;
                if let Some(physical) = target
                    .as_ref()
                    .and_then(|t| t.options.goose_table.as_deref())
                    && physical != name
                    && !self.matches_directory_goose_table(&resolved.location, name, physical)
                {
                    return Ok(SinkResolution::ExistingNonWritable);
                }
                Ok(SinkResolution::existing(target))
            }
            _ => Ok(if self.mounted_table(name)?.is_some() {
                SinkResolution::ExistingNonWritable
            } else {
                SinkResolution::Absent
            }),
        }
    }

    fn checked_schema(
        &self,
        name: &str,
        binder: &goose_sql::SqlBinder<'_>,
        schema: impl Fn(&dyn TableSource) -> &Schema,
    ) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        if is_builtin_metadata_table(name) {
            return Ok(InformationView::named(name).map(|view| view.schema()));
        }
        if let Some(schema) = self.workspace_view_schema(name) {
            return Ok(Some(schema.clone()));
        }
        if let Some(source) = self.registered_source(name) {
            self.check_registered_source_policy(name, source.as_ref())
                .map_err(io_to_sql)?;
            let source = self.statement_reader(name, source).map_err(io_to_sql)?;
            return Ok(Some(schema(source.as_ref()).clone()));
        }
        if let Some(view) = self.dynamic_view_schema(name, binder).map_err(df_to_sql)? {
            return Ok(Some(view.with_qualifier(name)));
        }
        self.resolve_adhoc_uri_source_checked(name)
            .map(|source| source.map(|source| schema(source.as_ref()).clone()))
            .map_err(io_to_sql)
    }

    /// Statistics lookups may inspect sources already opened by binding.
    pub(crate) fn resident_source(&self, name: &str) -> Option<Arc<dyn TableSource>> {
        if is_builtin_metadata_table(name) {
            return None;
        }
        self.registered_source(name)
            .or_else(|| self.adhoc_sources.read().get(name).cloned())
    }

    pub(crate) fn current_database_name(&self) -> String {
        self.runtime.database().unwrap_or("memory").to_owned()
    }

    pub fn set_current_user(&mut self, user: Option<String>) {
        Arc::make_mut(&mut self.runtime).set_current_user(user);
    }

    pub fn explicit_current_user(&self) -> Option<&str> {
        self.runtime.current_user()
    }

    pub fn current_user_name(&self) -> String {
        self.runtime.current_user().unwrap_or("goose").to_owned()
    }

    pub(crate) fn current_schema_name(&self) -> String {
        match (self.runtime.database(), self.runtime.namespace()) {
            (_, Some(ns)) if !ns.is_empty() => ns.to_owned(),
            (Some(db), _) => {
                let root = self.root_schema(db);
                if root.is_empty() {
                    "default".to_owned()
                } else {
                    root.to_owned()
                }
            }
            (None, _) => "default".to_owned(),
        }
    }
}

fn io_to_sql(err: exn::Exn<goose_io::IoError>) -> exn::Exn<goose_sql::SqlError> {
    let sql = goose_sql::SqlError::new(err.code, err.message.clone());
    err.raise(sql)
}

fn df_to_sql(err: exn::Exn<DataFrameError>) -> exn::Exn<goose_sql::SqlError> {
    let sql = goose_sql::SqlError::new(err.code, err.message.clone());
    err.raise(sql)
}

impl SchemaProvider for SessionContext {
    fn allow_temp_view_local_sources(&self) -> bool {
        self.temp_view_allows_local_sources()
    }

    fn candidate_table_names(&self, parts: &[String]) -> Vec<String> {
        use goose_lakehouse::mounts::MountKind;
        if !self.catalog_suggestions {
            return Vec::new();
        }
        let mut names: Vec<_> = self
            .catalog
            .keys()
            .chain(self.views().map(|(name, _)| name))
            .filter(|name| self.visible_table(name))
            .cloned()
            .collect();
        names.extend(
            InformationView::ALL
                .iter()
                .map(|view| view.qualified_name().to_owned()),
        );
        let active = self.runtime.database();
        for mount in self.runtime.mounts().catalogs() {
            if !self.visible_mount(mount)
                || matches!(mount.kind, MountKind::IcebergRest | MountKind::Iceberg)
                || mount.is_delegated()
                || goose_io::is_remote_uri(&mount.source)
                || (mount.kind != MountKind::Sample
                    && self
                        .location_policy()
                        .check_read_path(&mount.source)
                        .is_err())
            {
                continue;
            }
            let namespace = match parts {
                [_, ns, _] => Some(ns.as_str()),
                [ns, _]
                    if active == Some(&mount.alias)
                        && self.runtime.mounts().resolve(ns).is_none() =>
                {
                    Some(ns.as_str())
                }
                [_] if active == Some(&mount.alias) => self.runtime.namespace(),
                _ => None,
            };
            let mut tables = self
                .list_mounted_tables(&mount.alias, namespace)
                .unwrap_or_default();
            if tables.is_empty() && namespace.is_some() {
                tables = self
                    .list_mounted_tables(&mount.alias, None)
                    .unwrap_or_default();
            }
            for (table, ns) in tables {
                if parts.len() == 2
                    && active == Some(&mount.alias)
                    && namespace == Some(ns.as_str())
                {
                    names.push(format!("{ns}.{table}"));
                }
                names.push(if ns == "default" && namespace != Some("default") {
                    format!("{}.{table}", mount.alias)
                } else {
                    format!("{}.{ns}.{table}", mount.alias)
                });
            }
        }
        names
    }

    fn sample_query(
        &self,
        dataset: &str,
        query_nr: i32,
    ) -> exn::Result<&'static str, goose_sql::SqlError> {
        goose_sample::lookup_sample_query(dataset, query_nr).map_err(io_to_sql)
    }

    fn sample_dataset_tables(
        &self,
        dataset: &str,
    ) -> exn::Result<Option<&'static [&'static str]>, goose_sql::SqlError> {
        goose_sample::sample_dataset_tables(dataset)
            .map(Some)
            .map_err(io_to_sql)
    }

    fn validate_table_write(
        &self,
        name: &str,
        temporary: bool,
    ) -> exn::Result<(), goose_sql::SqlError> {
        self.validate_workspace_write(name).map_err(df_to_sql)?;
        if let Some(message) = builtin_metadata_readonly_error(name) {
            exn::bail!(goose_sql::SqlError::invalid_sql(message));
        }
        if (!temporary || name.contains('.'))
            && self.runtime_mount_for_table(name).is_some_and(|mounted| {
                mounted.mount.kind == goose_lakehouse::mounts::MountKind::Sample
                    && mounted.mount.sample().is_none()
            })
        {
            exn::bail!(goose_sql::SqlError::invalid_sql(
                "Cannot write to the read-only sample catalog"
            ));
        }
        if !temporary
            && !(self.registered_source(name).is_some() && self.sink_mount(name).is_none())
            && let Some(mounted) = self.runtime_mount_for_table(name)
            && mounted.mount.read_only
        {
            let mount = mounted.mount;
            if mount.kind == goose_lakehouse::mounts::MountKind::Sample {
                exn::bail!(goose_sql::SqlError::invalid_sql(
                    "Cannot write to a read-only mount"
                ));
            }
            exn::bail!(goose_sql::SqlError::new(
                goose_ir::ErrorCode::AccessDenied,
                format!("Cannot write into read-only catalog '{}'", mount.alias),
            ));
        }
        Ok(())
    }

    fn bind_catalog_definition(
        &self,
        name: &str,
        sql: &str,
    ) -> exn::Result<Option<LogicalPlan>, goose_sql::SqlError> {
        self.catalog_definition(name, sql).map_err(df_to_sql)
    }

    fn has_custom_format(&self, name: &str) -> bool {
        self.format_driver(name).is_some()
    }

    fn table_schema(&self, name: &str) -> Option<Schema> {
        if is_builtin_metadata_table(name) {
            return InformationView::named(name).map(|view| view.schema());
        }
        if let Some(schema) = self.view_schema(name) {
            return Some(schema.clone());
        }
        if let Some(ts) = self.registered_source(name) {
            return Some(ts.schema().clone());
        }
        self.resolve_adhoc_uri_source(name)
            .map(|ts| ts.schema().clone())
    }

    fn catalog_table_exists(&self, name: &str) -> exn::Result<bool, goose_sql::SqlError> {
        let _context = self.enter_context();
        if is_builtin_metadata_table(name) {
            return Ok(InformationView::named(name).is_some());
        }
        Ok(self.view_schema(name).is_some()
            || self.registered_source(name).is_some()
            || self.mounted_table(name).map_err(io_to_sql)?.is_some()
            || self.catalog_view_exists(name).map_err(io_to_sql)?)
    }

    fn binding_schema(
        &self,
        name: &str,
        scan: bool,
        binder: &goose_sql::SqlBinder<'_>,
    ) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        self.checked_schema(name, binder, |source| {
            if scan {
                source.scan_schema()
            } else {
                source.schema()
            }
        })
    }

    fn table_schema_checked(&self, name: &str) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        self.binding_schema(name, false, &goose_sql::SqlBinder::new(self))
    }

    fn table_scan_schema_checked(
        &self,
        name: &str,
    ) -> exn::Result<Option<Schema>, goose_sql::SqlError> {
        self.binding_schema(name, true, &goose_sql::SqlBinder::new(self))
    }

    fn resolve_table_function(
        &self,
        spec: &goose_sql::TableFunctionSpec,
    ) -> exn::Result<Option<goose_sql::ResolvedTableSource>, goose_sql::SqlError> {
        let key = scan_uri::encode_table_function_uri(spec).map_err(io_to_sql)?;
        let Some(source) = self
            .resolve_adhoc_uri_source_checked(&key)
            .map_err(io_to_sql)?
        else {
            return Ok(None);
        };
        Ok(Some(
            goose_sql::ResolvedTableSource::new(key, source.schema().clone())
                .with_scan_schema(source.scan_schema().clone()),
        ))
    }

    fn resolve_sample_fallback_table(
        &self,
        dataset: &str,
        table: &str,
    ) -> exn::Result<Option<goose_sql::ResolvedTableSource>, goose_sql::SqlError> {
        if !self
            .sample_dataset_tables(dataset)?
            .is_some_and(|tables| tables.contains(&table))
        {
            return Ok(None);
        }
        let name = format!("sample.{dataset}.{table}");
        let Some(schema) = self.table_schema_checked(&name)? else {
            return Ok(None);
        };
        let scan_schema = self
            .table_scan_schema_checked(&name)?
            .unwrap_or_else(|| schema.clone());
        Ok(Some(
            goose_sql::ResolvedTableSource::new(name, schema).with_scan_schema(scan_schema),
        ))
    }

    fn expand_views(
        &self,
        plan: &mut LogicalPlan,
        binder: &goose_sql::SqlBinder<'_>,
    ) -> exn::Result<(), goose_sql::SqlError> {
        self.expand_workspace_views(plan, binder)
            .map_err(df_to_sql)?;
        self.expand_dynamic_views(plan, binder).map_err(df_to_sql)
    }

    fn discover_pivot_values(
        &self,
        plan: LogicalPlan,
    ) -> exn::Result<Vec<ScalarValue>, goose_sql::SqlError> {
        self.pivot_values(plan).map_err(df_to_sql)
    }

    fn sink_target(&self, name: &str) -> Option<SinkTableTarget> {
        self.sink_target_checked(name).ok().flatten()
    }

    fn sink_target_checked(
        &self,
        name: &str,
    ) -> exn::Result<Option<SinkTableTarget>, goose_sql::SqlError> {
        Ok(self.resolve_write_target(name)?.into_target())
    }

    fn resolve_write_target(&self, name: &str) -> exn::Result<SinkResolution, goose_sql::SqlError> {
        self.resolve_sink_target(name).map_err(io_to_sql)
    }

    fn default_table_format(&self) -> Option<SinkFormat> {
        self.default_table_format_for("")
    }

    fn default_table_format_for(&self, name: &str) -> Option<SinkFormat> {
        let mounted = self.runtime_mount_for_table(name)?;
        (!mounted.mount.read_only && mounted.mount.is_iceberg_catalog())
            .then_some(SinkFormat::Iceberg)
    }

    fn goose_table_for_overwrite(
        &self,
        name: &str,
        location: &str,
    ) -> exn::Result<Option<String>, goose_sql::SqlError> {
        self.validate_write_mount(Some(name)).map_err(df_to_sql)?;
        self.validate_write_location(location).map_err(df_to_sql)?;
        Ok(None)
    }

    fn iceberg_catalog_for_create(
        &self,
        name: &str,
        location: &str,
        format: &SinkFormat,
        replace: bool,
    ) -> exn::Result<Option<goose_ir::plan::IcebergCatalogWrite>, goose_sql::SqlError> {
        let Some(mounted) = self.runtime_mount_for_table(name) else {
            return Ok(None);
        };
        let mount = mounted.mount;
        if !mount.is_iceberg_catalog() {
            return Ok(None);
        }
        if mount.kind == goose_lakehouse::mounts::MountKind::IcebergRest {
            if mount.read_only || *format != SinkFormat::Iceberg {
                exn::bail!(goose_sql::SqlError::invalid_sql(
                    "A writable Iceberg REST mount and the Iceberg format are required"
                ));
            }
            return self
                .rest_table(mount, mounted.namespace.as_deref(), &mounted.table)
                .and_then(|rest| rest.bind_create(location, replace))
                .map(Some)
                .map_err(io_to_sql);
        }
        if mount.read_only {
            exn::bail!(goose_sql::SqlError::invalid_sql(
                "A writable catalog mount is required"
            ));
        }
        if *format != SinkFormat::Iceberg {
            return Ok(None);
        }
        let credentials = self
            .mount_credentials(mount, &mount.source)
            .map_err(io_to_sql)?;
        let id = mounted.table_id();
        let catalog = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
            &mount.source,
            credentials,
        )
        .map_err(io_to_sql)?;
        catalog
            .bind_write(&id.namespace, &id.name, location, replace)
            .map(Some)
            .map_err(io_to_sql)
    }

    fn cas_generic_catalog_for_create(
        &self,
        name: &str,
        location: &str,
        format: &SinkFormat,
        replace: bool,
    ) -> exn::Result<Option<goose_ir::plan::CasGenericCatalogWrite>, goose_sql::SqlError> {
        let Some(mounted) = self.runtime_mount_for_table(name) else {
            return Ok(None);
        };
        let mount = mounted.mount;
        if mount.kind != goose_lakehouse::mounts::MountKind::Iceberg
            || matches!(format, SinkFormat::Iceberg | SinkFormat::Memory)
        {
            return Ok(None);
        }
        if mount.read_only {
            exn::bail!(goose_sql::SqlError::invalid_sql(
                "A writable catalog mount is required"
            ));
        }
        let credentials = self
            .mount_credentials(mount, &mount.source)
            .map_err(io_to_sql)?;
        let id = mounted.table_id();
        let catalog = goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
            &mount.source,
            credentials,
        )
        .map_err(io_to_sql)?;
        catalog
            .bind_generic_write(&id.namespace, &id.name, location, format.as_str(), replace)
            .map(Some)
            .map_err(io_to_sql)
    }

    fn supports_catalog_table_properties(&self, name: &str) -> bool {
        self.runtime_mount_for_table(name).is_some_and(|mounted| {
            !mounted.mount.read_only
                && mounted.mount.kind == goose_lakehouse::mounts::MountKind::Iceberg
        })
    }

    fn default_table_location(&self, name: &str) -> Option<String> {
        use goose_lakehouse::mounts::MountKind;

        use crate::context::runtime::safe_child;

        let mounted = self.runtime_mount_for_table(name)?;
        let mount = mounted.mount;
        if mount.read_only {
            return None;
        }
        match mount.kind {
            MountKind::Iceberg => {
                let id = mounted.table_id();
                goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::default_location(
                    &mount.source,
                    &id.namespace,
                    &id.name,
                )
                .ok()
            }
            MountKind::Directory => {
                let parent = self
                    .resolve_directory_namespace_root(mount, mounted.namespace.as_deref())
                    .ok()?
                    .unwrap_or_else(|| mount.source.clone());
                safe_child(&parent, &mounted.table).ok()
            }
            _ => None,
        }
    }

    fn new_table_location(
        &self,
        name: &str,
        has_query: bool,
        create_namespace: bool,
    ) -> exn::Result<Option<String>, goose_sql::SqlError> {
        use goose_lakehouse::mounts::MountKind;
        let Some(mounted) = self
            .runtime_mount_for_table(name)
            .filter(|mounted| !mounted.mount.read_only)
        else {
            return Ok(self.default_table_location(name));
        };
        let mount = mounted.mount;
        match mount.kind {
            // One request creates an empty table. Only a query writes files first.
            MountKind::IcebergRest if !has_query => Ok(Some(String::new())),
            MountKind::IcebergRest => self
                .rest_table(mount, mounted.namespace.as_deref(), &mounted.table)
                .and_then(|rest| rest.assigned_location(create_namespace))
                .map(Some)
                .map_err(io_to_sql),
            MountKind::Iceberg => {
                let id = mounted.table_id();
                self.mount_credentials(mount, &mount.source)
                    .and_then(|credentials| {
                        goose_lakehouse::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                            &mount.source,
                            credentials,
                        )
                    })
                    .and_then(|catalog| catalog.new_table_location(&id.namespace, &id.name))
                    .map(Some)
                    .map_err(io_to_sql)
            }
            _ => Ok(self.default_table_location(name)),
        }
    }

    fn read_only_catalog_for_table(&self, name: &str) -> Option<String> {
        let mounted = self.runtime_mount_for_table(name)?;
        mounted.mount.read_only.then(|| mounted.mount.alias.clone())
    }

    fn current_database(&self) -> String {
        self.current_database_name()
    }

    fn current_schema(&self) -> String {
        self.current_schema_name()
    }

    fn current_user(&self) -> String {
        self.current_user_name()
    }

    fn current_settings(&self) -> Vec<(String, String)> {
        self.session_settings()
            .into_iter()
            .map(|row| (row.name.to_owned(), row.value))
            .collect()
    }

    fn is_session_read_only(&self) -> bool {
        self.is_read_only()
    }

    fn statement_time(&self) -> std::time::SystemTime {
        self.global_context().now_system_time()
    }

    fn session_timeout_ms(&self) -> Option<u64> {
        let eff = self.sandbox_effective();
        self.sandbox
            .timeout_ms
            .into_iter()
            .chain(eff.timeout_ms)
            .min()
    }

    fn resolve_show_scope(
        &self,
        catalog: Option<&str>,
        schema: Option<&str>,
        default_to_session: bool,
    ) -> exn::Result<(Option<String>, Option<String>), goose_sql::SqlError> {
        self.resolve_show_scope_for_control(catalog, schema, default_to_session)
    }

    fn relation_identity(
        &self,
        name: &str,
    ) -> exn::Result<Option<[String; 3]>, goose_sql::SqlError> {
        self.relation_identity_for_control(name)
    }
}

impl StatisticsProvider for SessionContext {
    fn integer_bounds(&self, table: &str, column: &str) -> Option<(i128, i128)> {
        self.resident_source(table)?.integer_bounds(column)
    }

    fn column_stats(&self, table: &str, column: &str) -> Option<goose_ir::ColumnStatistics> {
        self.resident_source(table)?.column_stats(column)
    }

    fn distinct_estimate(
        &self,
        table: &str,
        column: &str,
    ) -> Option<goose_ir::stats::Estimate<u64>> {
        self.resident_source(table)?.distinct_estimate(column)
    }

    fn equi_join_distinct_estimate(
        &self,
        table: &str,
        column: &str,
    ) -> Option<goose_ir::stats::Estimate<u64>> {
        self.resident_source(table)?
            .equi_join_distinct_estimate(column)
    }

    fn equality_rows(
        &self,
        table: &str,
        column: &str,
        value: &goose_ir::ScalarValue,
    ) -> Option<f64> {
        self.resident_source(table)?
            .estimated_equality_rows(column, value)
    }

    fn column_distinct_count(&self, table: &str, column: &str) -> Option<u64> {
        self.resident_source(table)?
            .estimated_distinct_count(column)
    }

    fn sampled_selectivity(&self, table: &str, filters: &[goose_ir::Expr]) -> Option<f64> {
        let source = self.resident_source(table)?;
        let version = source.statistics_version()?;
        self.filter_samples.lookup(table, &version, filters)
    }

    fn ignored_statistics(&self, name: &str) -> Vec<&'static str> {
        self.resident_source(name)
            .map(|source| source.ignored_statistics().to_vec())
            .unwrap_or_default()
    }

    fn table_stats(&self, name: &str) -> Option<TableStatistics> {
        let ts = self.resident_source(name)?;
        Some(TableStatistics {
            num_rows: ts.estimated_row_count(),
            total_byte_size: ts.estimated_size_bytes(),
        })
    }

    fn supports_sub_column_projection(
        &self,
        table: &str,
        column_idx: usize,
        projection: goose_ir::ColumnProjection,
    ) -> bool {
        self.resident_source(table)
            .is_some_and(|s| s.supports_sub_column_projection(column_idx, projection))
    }

    fn column_length_stats(
        &self,
        table: &str,
        column: &str,
    ) -> Option<goose_ir::ColumnLengthStats> {
        self.resident_source(table)?.column_length_stats(column)
    }

    fn table_length_partitions(
        &self,
        table: &str,
        length_columns: &[&str],
        filter_columns: &[&str],
    ) -> Option<Vec<goose_ir::PartitionLengthSummary>> {
        self.resident_source(table)?
            .length_partitions(length_columns, filter_columns)
    }
}
