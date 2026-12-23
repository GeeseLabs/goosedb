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

//! Shared preflight and input planning for built-in sample imports.

use std::collections::HashMap;

use goose_io::TableSource;
use goose_ir::ErrorCode;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;
use goose_ir::TableScanSpec;
use goose_sample::DEFAULT_SAMPLE_SEED;
use goose_sample::SampleDataset;
use goose_sample::SampleTableSource;
use goose_sql::SampleLoadSpec;
use goose_sql::SchemaProvider;
use goose_sql::SqlStatement;

use super::SessionContext;
use super::SqlOutput;
use super::runtime::context_rows;
use super::runtime::safe_child;
use crate::DataFrameError;

#[derive(Eq, Hash, PartialEq)]
enum Destination {
    Location(String),
    #[cfg(unix)]
    File(u64, u64),
}

pub struct SampleLoadTable {
    pub sink: SinkSpec,
    pub skipped: bool,
    input_uri: String,
}

impl SampleLoadTable {
    pub fn plan(
        &self,
        session: &SessionContext,
    ) -> exn::Result<(LogicalPlan, SinkSpec), DataFrameError> {
        if self.skipped {
            exn::bail!(DataFrameError::invalid_sql(
                "Cannot plan a skipped sample table"
            ));
        }
        let source = session
            .resolve_adhoc_uri_source_checked(&self.input_uri)
            .map_err(DataFrameError::from_io)?
            .ok_or_else(|| DataFrameError::internal("Missing generated sample source"))?;
        let input = LogicalPlan::TableScan(TableScanSpec::new(
            &self.input_uri,
            source.schema().with_global_ids(),
        ));
        Ok((input, self.sink.clone()))
    }

    pub fn summary_row(&self, rows: u64, bytes: u64) -> Vec<ScalarValue> {
        vec![
            ScalarValue::Utf8(self.sink.table_name.as_deref().unwrap_or_default().into()),
            ScalarValue::Int64(rows as i64),
            ScalarValue::Utf8(self.sink.format.as_str().into()),
            ScalarValue::Int64(i64::try_from(bytes).unwrap_or(i64::MAX)),
            ScalarValue::Utf8(if self.skipped { "skipped" } else { "loaded" }.into()),
        ]
    }
}

impl SessionContext {
    /// Validates all destination names, conflicts and write locations before writing any table.
    pub fn plan_sample_load(
        &self,
        spec: &SampleLoadSpec,
        provider: &dyn SchemaProvider,
    ) -> exn::Result<Vec<SampleLoadTable>, DataFrameError> {
        let _context = self.enter_context();
        self.ensure_writable()?;
        if spec.overwrite && spec.if_not_exists {
            exn::bail!(DataFrameError::invalid_sql(
                "OVERWRITE and IF_NOT_EXISTS conflict"
            ));
        }
        let dataset = SampleDataset::parse(&spec.dataset).map_err(DataFrameError::from_io)?;
        let sf = spec.scale_factor.unwrap_or_else(|| dataset.default_sf());
        goose_sample::validate_scale_factor(sf).map_err(DataFrameError::from_io)?;
        let sf = if sf == 0.0 { 0.0 } else { sf };
        let seed = spec.seed.unwrap_or(DEFAULT_SAMPLE_SEED);
        let selected = selected_tables(dataset, spec.tables.as_deref())?;
        let temporary = spec.temporary || spec.format == Some(SinkFormat::Memory);
        if temporary && spec.location.is_some() {
            exn::bail!(DataFrameError::invalid_sql(
                "TEMP sample load cannot specify a location"
            ));
        }

        if spec.temporary
            && spec
                .format
                .as_ref()
                .is_some_and(|format| *format != SinkFormat::Memory)
        {
            exn::bail!(DataFrameError::invalid_sql(
                "TEMP sample load requires a memory format"
            ));
        }
        if spec
            .location
            .as_deref()
            .is_some_and(|location| location.trim().is_empty())
        {
            exn::bail!(DataFrameError::invalid_sql(
                "Sample destination location cannot be empty"
            ));
        }
        if let Some(catalog) = spec.catalog.as_deref()
            && self.runtime.mounts().resolve(catalog).is_none()
        {
            exn::bail!(DataFrameError::invalid_sql(format!(
                "Sample catalog '{catalog}' is not attached"
            )));
        }
        let catalog = spec.catalog.as_deref().or_else(|| {
            spec.schema.as_ref()?;
            self.runtime.database()
        });

        let schema = spec.schema.as_deref().or_else(|| {
            self.runtime
                .namespace()
                .filter(|_| catalog == self.runtime.database())
        });
        let single = selected.len() == 1;
        let mut destinations = HashMap::with_capacity(selected.len());
        let mut tables = Vec::with_capacity(selected.len());
        for table in selected {
            let leaf = format!(
                "{}{table}{}",
                spec.prefix.as_deref().unwrap_or_default(),
                spec.suffix.as_deref().unwrap_or_default(),
            );
            let name = sample_target_name(catalog, schema, &leaf)?;
            if spec.if_not_exists
                && provider
                    .catalog_table_exists(&name)
                    .map_err(DataFrameError::from_sql)?
            {
                // Only the name and format are used in the summary. A skipped
                // relation may have no storage destination at all.
                let format = if let Some(target) = self.registered_target(&name) {
                    target.format
                } else {
                    let source = match self.registered_source(&name) {
                        Some(source) => Some(source),
                        None if self.view_schema(&name).is_some() => None,
                        None => self.mounted_table(&name).map_err(DataFrameError::from_io)?,
                    };
                    source
                        .as_deref()
                        .and_then(|source| {
                            SinkFormat::from_str_name(goose_io::source_format_name(source)).ok()
                        })
                        .or_else(|| spec.format.clone())
                        .or_else(|| provider.default_table_format_for(&name))
                        .unwrap_or(SinkFormat::Memory)
                };
                let mut sink = SinkSpec::new(String::new(), format, SinkWriteMode::ErrorIfExists);
                sink.table_name = Some(name);
                tables.push(SampleLoadTable {
                    sink,
                    skipped: true,
                    input_uri: String::new(),
                });
                continue;
            }
            self.validate_workspace_write(&name)?;
            if !temporary || catalog.is_some() {
                self.validate_write_mount(Some(&name))?;
            }
            let sink = self.sample_sink(spec, provider, &name, &leaf, single)?;
            let sample = SampleTableSource::new(&name, dataset, table, sf, seed)
                .map_err(DataFrameError::from_io)?;
            if spec.overwrite {
                self.validate_sink_write(&sink, sample.schema())?;
                for column in &sink.partition_by {
                    if sample.schema().field_by_name(column).is_none() {
                        exn::bail!(DataFrameError::invalid_sql(format!(
                            "Sample table '{name}' lacks partition column '{column}'"
                        )));
                    }
                }
            } else {
                self.validate_sink_location(&sink)?;
            }
            let path_exists = if sink.format == SinkFormat::Memory {
                false
            } else {
                self.sample_sink_exists(&sink, &name)?
            };
            let exists = path_exists
                || (!spec.if_not_exists
                    && provider
                        .catalog_table_exists(&name)
                        .map_err(DataFrameError::from_sql)?);

            if exists {
                if !spec.overwrite && !spec.if_not_exists {
                    exn::bail!(DataFrameError::invalid_sql(format!(
                        "Table '{name}' already exists"
                    )));
                }
                if spec.overwrite
                    && sink.format == SinkFormat::Memory
                    && provider
                        .sink_target_checked(&name)
                        .map_err(DataFrameError::from_sql)?
                        .is_none_or(|target| target.format != SinkFormat::Memory)
                {
                    exn::bail!(DataFrameError::invalid_sql(format!(
                        "Table '{name}' is not a TEMP table"
                    )));
                }
            }
            let skipped = exists && spec.if_not_exists;
            if !skipped {
                self.preflight_sample_write(&sink, &sample)?;
                Self::reserve_sample_destination(&mut destinations, &name, &sink)?;
            }
            tables.push(SampleLoadTable {
                sink,
                skipped,
                input_uri: format!(
                    "goose_scan://sample?dataset={}&table={table}&sf={sf}&seed={seed}",
                    dataset.as_str()
                ),
            });
        }
        Ok(tables)
    }

    fn preflight_sample_write(
        &self,
        sink: &SinkSpec,
        sample: &SampleTableSource,
    ) -> exn::Result<(), DataFrameError> {
        if matches!(sink.format, SinkFormat::Memory | SinkFormat::Custom(_)) {
            return Ok(());
        }
        let path = &sink.target_path;
        let credentials = self
            .credentials_for_sink(path, sink.table_name.as_deref())
            .map_err(DataFrameError::from_io)?;
        let mut config = goose_io::sink::sink_spec_to_config(sink).with_credentials(credentials);
        if !goose_io::is_remote_uri(path) {
            config.target_path =
                goose_io::local_path_from_location(path).map_err(DataFrameError::from_io)?;
        }
        goose_io::sink::validate_sample_target(&config, sample.schema(), sample.generated_rows())
            .map_err(DataFrameError::from_io)
    }

    fn reserve_sample_destination(
        destinations: &mut HashMap<(Destination, Option<String>), String>,
        name: &str,
        sink: &SinkSpec,
    ) -> exn::Result<(), DataFrameError> {
        let mut reserve = |destination| -> exn::Result<(), DataFrameError> {
            let key = (destination, sink.options.goose_table.clone());
            if let Some(previous) = destinations.insert(key, name.to_owned()) {
                exn::bail!(DataFrameError::invalid_sql(format!(
                    "Sample tables '{previous}' and '{name}' resolve to the same physical destination"
                )));
            }
            Ok(())
        };
        let location = Self::canonical_sink_location(sink)?;
        #[cfg(unix)]
        if sink.format != SinkFormat::Memory
            && let Some((device, inode)) =
                super::runtime::local_file_identity(&location).map_err(DataFrameError::from_io)?
        {
            reserve(Destination::File(device, inode))?;
        }
        reserve(Destination::Location(location))
    }

    fn sample_sink(
        &self,
        spec: &SampleLoadSpec,
        provider: &dyn SchemaProvider,
        name: &str,
        leaf: &str,
        single: bool,
    ) -> exn::Result<SinkSpec, DataFrameError> {
        let temporary = spec.temporary || spec.format == Some(SinkFormat::Memory);
        let mut options = goose_ir::SinkOptions {
            explicit_location: spec.location.is_some(),
            ..Default::default()
        };
        let mut partition_by = Vec::new();
        let catalog_destination = self
            .runtime_mount_for_table(name)
            .is_some_and(|(mount, _, _)| mount.is_iceberg_catalog());
        let (location, format) = if temporary {
            (format!("memory://{name}"), SinkFormat::Memory)
        } else if (spec.location.is_none() || catalog_destination)
            && (spec.overwrite || self.registered_source(name).is_some())
            && let Some(target) = provider
                .resolve_write_target(name)
                .and_then(|resolved| resolved.implicit_target(name))
                .map_err(DataFrameError::from_sql)?
        {
            require_compatible_format(spec.format.as_ref(), &target.format)?;
            // Keep the physical table and the catalog revision together with its write settings.
            options = target.options;
            if let Some(root) = spec.location.as_deref() {
                let requested = sample_child(root.trim(), leaf, &target.format)?;
                if !goose_io::same_storage_location(&requested, &target.path) {
                    exn::bail!(DataFrameError::invalid_sql(format!(
                        "Sample location does not match the catalog location for '{name}'"
                    )));
                }
                options.explicit_location = true;
            }
            if spec.overwrite {
                // Sample overwrite replaces the table schema and layout rather than inheriting
                // the prior table's bound Iceberg spec or temporal column map.
                options.iceberg_base_spec_id = None;
                options.iceberg_base_table_uuid = None;
                options.iceberg_temporal_columns.clear();
                options.iceberg_partitions.clear();
            } else {
                partition_by = target.partition_by;
            }
            (target.path, target.format)
        } else if let Some(location) = spec.location.as_deref().map(str::trim) {
            if let Some(inferred) = self.sample_file_format(location, spec.format.as_ref()) {
                if !single {
                    exn::bail!(DataFrameError::invalid_sql(
                        "Sample location is a single file but multiple tables were selected"
                    ));
                }
                require_compatible_format(spec.format.as_ref(), &inferred)?;
                (location.to_owned(), inferred)
            } else {
                let format = spec.format.clone().unwrap_or(SinkFormat::Iceberg);
                (sample_child(location, leaf, &format)?, format)
            }
        } else if let Some(location) = provider
            .new_table_location(name, true, true)
            .map_err(DataFrameError::from_sql)?
        {
            if let Some(default) = provider.default_table_format_for(name) {
                require_compatible_format(spec.format.as_ref(), &default)?;
                (location, default)
            } else {
                let format = spec.format.clone().unwrap_or(SinkFormat::Iceberg);
                (location, format)
            }
        } else {
            if self.runtime_mount_for_table(name).is_some() {
                exn::bail!(DataFrameError::invalid_sql(
                    "Sample destination mount has no writable default location"
                ));
            }
            if spec
                .format
                .as_ref()
                .is_some_and(|format| *format != SinkFormat::Memory)
            {
                exn::bail!(DataFrameError::invalid_sql(
                    "Durable sample format requires a destination location"
                ));
            }
            (format!("memory://{name}"), SinkFormat::Memory)
        };
        let mut sink = SinkSpec::new(
            location,
            format,
            if spec.overwrite {
                SinkWriteMode::Overwrite
            } else {
                SinkWriteMode::ErrorIfExists
            },
        );
        sink.table_name = Some(name.to_owned());
        sink.options = options;
        sink.partition_by = partition_by;
        if sink.format == SinkFormat::Goose && sink.options.goose_table.is_none() {
            if spec.overwrite {
                sink.options.goose_table = provider
                    .goose_table_for_overwrite(name, &sink.target_path)
                    .map_err(DataFrameError::from_sql)?;
            }
            sink.options
                .goose_table
                .get_or_insert_with(|| leaf.to_owned());
        }
        if !temporary && sink.format != SinkFormat::Memory && sink.options.iceberg_catalog.is_none()
        {
            sink.options.iceberg_catalog = provider
                .iceberg_catalog_for_create(name, &sink.target_path, &sink.format, spec.overwrite)
                .map_err(DataFrameError::from_sql)?
                .map(Box::new);
        }
        Ok(sink)
    }

    fn sample_file_format(&self, path: &str, requested: Option<&SinkFormat>) -> Option<SinkFormat> {
        if path.ends_with('/') {
            return None;
        }
        let basename = path.split(['?', '#']).next()?.rsplit('/').next()?;
        let extension = basename.rsplit_once('.')?.1.to_ascii_lowercase();
        match extension.as_str() {
            "goose" => Some(SinkFormat::Goose),
            "parquet" => Some(SinkFormat::Parquet),
            _ => requested
                .and_then(SinkFormat::custom_driver)
                .and_then(|name| self.format_driver(name))
                .filter(|driver| {
                    driver
                        .extensions()
                        .iter()
                        .any(|ext| ext.eq_ignore_ascii_case(&extension))
                })
                .map(|driver| SinkFormat::Custom(driver.name().into())),
        }
    }

    fn sample_sink_exists(&self, sink: &SinkSpec, name: &str) -> exn::Result<bool, DataFrameError> {
        let overwrite = sink.write_mode == SinkWriteMode::Overwrite;
        let path = &sink.target_path;
        if !goose_io::is_remote_uri(path) {
            let local =
                goose_io::local_path_from_location(path).map_err(DataFrameError::from_io)?;
            let io_error =
                |error| DataFrameError::from_io(goose_io::local_access_error(&local, error).into());
            let metadata = match local.metadata() {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
                Err(error) => return Err(io_error(error)),
            };
            let file_target = sink.is_single_file_target()
                || sink
                    .format
                    .custom_driver()
                    .and_then(|name| self.format_driver(name))
                    .is_some_and(|driver| driver.is_single_file_sink_target(path));
            if file_target && !metadata.is_file() {
                exn::bail!(DataFrameError::invalid_sql(
                    "Sample file target is not a regular file"
                ));
            }
            if !file_target {
                if !metadata.is_dir() {
                    exn::bail!(DataFrameError::invalid_sql(
                        "Sample directory target is not a directory"
                    ));
                }
                if overwrite {
                    return Ok(false);
                }
                let first = local
                    .read_dir()
                    .map_err(io_error)?
                    .next()
                    .transpose()
                    .map_err(io_error)?;
                return Ok(first.is_some() || sink.format.custom_driver().is_some());
            }
            return Ok(!overwrite);
        }
        if overwrite {
            return Ok(false);
        }
        let credentials = self
            .credentials_for_sink(path, Some(name))
            .map_err(DataFrameError::from_io)?;
        if sink.format == SinkFormat::Iceberg {
            let store = goose_io::OpenDalObjectStore::from_uri(path, credentials)
                .map_err(DataFrameError::from_io)?;
            return goose_io::iceberg::metadata::find_latest_metadata_location_in_store(
                &store, path,
            )
            .map(|metadata| metadata.is_some())
            .map_err(DataFrameError::from_io);
        }
        let result = goose_io::open_with_format(
            name,
            path,
            sink.format.as_str(),
            &Default::default(),
            credentials,
            self.format_registry(),
        )
        .map(|_| ());
        match result {
            Ok(()) => Ok(true),
            Err(error) if error.code == ErrorCode::TableNotFound => Ok(false),
            Err(error) => Err(DataFrameError::from_io(error)),
        }
    }

    pub(super) fn execute_sample_load(
        &mut self,
        spec: &SampleLoadSpec,
    ) -> exn::Result<SqlOutput, DataFrameError> {
        let tables = self.plan_sample_load(spec, self)?;
        let mut rows = Vec::with_capacity(tables.len());
        for table in tables {
            if table.skipped {
                rows.push(table.summary_row(0, 0));
                continue;
            }
            let (input, sink_spec) = table.plan(self)?;
            let SqlOutput::Rows { profile, .. } =
                self.execute_bound_etl_statement(SqlStatement::Sink {
                    input,
                    spec: Box::new(sink_spec),
                })?
            else {
                unreachable!("Sample sinks return rows");
            };
            let summary = profile.sink_summary.ok_or_else(|| {
                DataFrameError::internal("Sample load committed without statistics")
            })?;
            rows.push(table.summary_row(summary.rows_written, summary.bytes_written));
        }
        sample_load_output(rows)
    }
}

/// Returns the import summary using the procedure's result schema.
pub fn sample_load_output(rows: Vec<Vec<ScalarValue>>) -> exn::Result<SqlOutput, DataFrameError> {
    context_rows(goose_sql::load_sample_result_schema(), rows)
}

fn selected_tables(
    dataset: SampleDataset,
    selected: Option<&[String]>,
) -> exn::Result<Vec<&'static str>, DataFrameError> {
    let available = dataset.tables();
    let Some(selected) = selected else {
        return Ok(available.to_vec());
    };
    let mut tables = Vec::with_capacity(selected.len());
    for name in selected {
        let table = available
            .iter()
            .copied()
            .find(|table| table.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                DataFrameError::invalid_sql(format!(
                    "Unknown {} sample table '{name}'",
                    dataset.as_str()
                ))
            })?;
        if tables.contains(&table) {
            exn::bail!(DataFrameError::invalid_sql("Duplicate sample table"));
        }
        tables.push(table);
    }
    if tables.is_empty() {
        exn::bail!(DataFrameError::invalid_sql(
            "Select at least one sample table"
        ));
    }
    Ok(tables)
}

fn sample_target_name(
    catalog: Option<&str>,
    schema: Option<&str>,
    leaf: &str,
) -> exn::Result<String, DataFrameError> {
    let components = catalog.into_iter().chain(schema).chain([leaf]);
    let mut name = String::new();
    for part in components {
        if part.is_empty() || !part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            exn::bail!(DataFrameError::invalid_sql(
                "Invalid sample destination identifier"
            ));
        }
        if !name.is_empty() {
            name.push('.');
        }
        name.push_str(part);
    }
    Ok(name)
}

fn sample_child(
    path: &str,
    leaf: &str,
    _format: &SinkFormat,
) -> exn::Result<String, DataFrameError> {
    safe_child(path, leaf).map_err(DataFrameError::from_io)
}

fn require_compatible_format(
    requested: Option<&SinkFormat>,
    inferred: &SinkFormat,
) -> exn::Result<(), DataFrameError> {
    if requested.is_some_and(|format| format != inferred) {
        exn::bail!(DataFrameError::invalid_sql(
            "Sample format does not match the destination"
        ));
    }
    Ok(())
}
