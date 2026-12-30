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

//! Write-path, mount, location, and format-option validation for DDL, DML, and sinks.

use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_sql::SqlStatement;

use crate::context::SessionContext;
use crate::context::runtime::location_within_directory;
use crate::error::DataFrameError;

const DIRECTORY_DROP_REQUIRES_PURGE: &str = "Directory-mounted tables mirror storage entries. Use DROP TABLE ... PURGE or unmount the directory in your workspace";

impl SessionContext {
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

    pub(in crate::context) fn validate_sink_location(
        &self,
        spec: &SinkSpec,
    ) -> exn::Result<(), DataFrameError> {
        self.ensure_writable()?;
        spec.options
            .validate_format_options_for_table(spec.table_name.as_deref(), &spec.format)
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

    pub(in crate::context) fn validate_sink_path(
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

    pub(in crate::context) fn validate_write_mount(
        &self,
        name: Option<&str>,
    ) -> exn::Result<(), DataFrameError> {
        let Some(table_name) = name else {
            return Ok(());
        };
        if self.registered_source(table_name).is_some() && self.sink_mount(table_name).is_none() {
            return Ok(());
        }
        if let Some((mount, _, _)) = self.runtime_mount_for_table(table_name) {
            mount
                .check_caller(self.caller.as_ref())
                .map_err(DataFrameError::from_io)?;
            if !mount.read_only {
                return Ok(());
            }
            if mount.kind == goose_io::mounts::MountKind::Sample {
                exn::bail!(DataFrameError::invalid_sql(
                    "Cannot write to a read-only mount"
                ));
            }
            exn::bail!(DataFrameError::access_denied(format!(
                "Cannot write into read-only catalog '{}'",
                mount.alias
            )));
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

    pub(in crate::context) fn validate_workspace_write(
        &self,
        name: &str,
    ) -> exn::Result<(), DataFrameError> {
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

    pub(super) fn validate_directory_drop(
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
