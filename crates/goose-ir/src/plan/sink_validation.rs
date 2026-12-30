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

use std::collections::BTreeMap;

use goose_common::error::IrError;
use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;

use crate::plan::CommitPrecondition;
use crate::plan::CsvSinkOptions;
use crate::plan::IcebergDataFormat;
use crate::plan::SinkFormat;
use crate::plan::SinkOptions;
use crate::plan::SinkWriteMode;

impl SinkOptions {
    pub const MAX_FORMAT_OPTIONS: usize = 128;
    pub const MAX_FORMAT_OPTION_KEY_BYTES: usize = 1024;
    pub const MAX_FORMAT_OPTION_VALUE_BYTES: usize = 64 * 1024;
    pub const MAX_FORMAT_OPTION_TOTAL_BYTES: usize = 1024 * 1024;
    pub const MAX_COMMIT_PROPERTIES: usize = 128;
    pub const MAX_COMMIT_PROPERTY_KEY_BYTES: usize = 1024;
    pub const MAX_COMMIT_PROPERTY_VALUE_BYTES: usize = 64 * 1024;
    pub const MAX_COMMIT_PROPERTY_TOTAL_BYTES: usize = 256 * 1024;
    /// Iceberg table property key naming the default data file format (`write.format.default`).
    pub const WRITE_FORMAT_DEFAULT: &'static str = "write.format.default";
    /// Table property key recording a managed writer component (`goose.managed_by`).
    pub const MANAGED_BY_PROPERTY: &'static str = "goose.managed_by";
    /// Commit metadata key recording a caller-supplied commit idempotency token.
    pub const IDEMPOTENCY_KEY: &'static str = "goose.idempotency_key";
    pub const MAX_IDEMPOTENCY_KEY_BYTES: usize = 1024;

    pub fn is_reserved_commit_property_key(key: &str) -> bool {
        matches!(
            key,
            "operation"
                | "added-data-files"
                | "deleted-data-files"
                | "added-records"
                | "deleted-records"
                | "added-files-size"
                | "removed-files-size"
                | "changed-partition-count"
                | "total-data-files"
                | "total-records"
                | "total-files-size"
                | "total-delete-files"
                | "total-position-deletes"
                | "total-equality-deletes"
                | "added-delete-files"
                | "removed-delete-files"
                | "added-position-deletes"
                | "removed-position-deletes"
                | "added-equality-deletes"
                | "removed-equality-deletes"
                | "added-position-delete-files"
                | "removed-position-delete-files"
                | "added-equality-delete-files"
                | "removed-equality-delete-files"
                | "added-dvs"
                | "removed-dvs"
                | "manifests-replaced"
                | "manifests-created"
                | "manifests-kept"
                | "manifests-deleted"
                | "manifests-added"
                | "goose.small_data_files"
                | "goose.puffin_dv_files"
                | "goose.delete_row_ratio"
                | "goose.unclustered_bytes"
        )
    }

    pub fn unsupported_expected_version_error(
        table_name: Option<&str>,
        format: &SinkFormat,
    ) -> IrError {
        match table_name.filter(|name| !name.is_empty()) {
            Some(name) => IrError::invalid_sql(format!(
                "Table '{name}' (format '{}') does not support expected_version commit preconditions",
                format.as_str()
            )),
            None => IrError::invalid_sql(format!(
                "Format '{}' does not support expected_version commit preconditions",
                format.as_str()
            )),
        }
    }

    pub fn validate_expected_version(&self) -> Result<(), IrError> {
        if let CommitPrecondition::RequireVersion(id) = self.expected_version
            && id < 0
        {
            return Err(IrError::invalid_sql(format!(
                "Option 'expected_version' must be >= 0 or NULL, got {id}"
            )));
        }
        Ok(())
    }

    pub fn validate_idempotency_key_value(value: &str) -> Result<(), IrError> {
        if value.is_empty()
            || value.trim() != value
            || value.len() > Self::MAX_IDEMPOTENCY_KEY_BYTES
            || value.chars().any(char::is_control)
        {
            return Err(IrError::invalid_sql(format!(
                "Invalid commit idempotency key value for '{}'",
                Self::IDEMPOTENCY_KEY
            )));
        }
        Ok(())
    }

    pub fn validate_commit_property_entry(key: &str, value: &str) -> Result<(), IrError> {
        if key.is_empty()
            || key.trim() != key
            || key.len() > Self::MAX_COMMIT_PROPERTY_KEY_BYTES
            || key.chars().any(char::is_control)
        {
            return Err(IrError::invalid_sql(format!(
                "Invalid commit property key '{key}'"
            )));
        }
        if Self::is_reserved_commit_property_key(key) {
            return Err(IrError::invalid_sql(format!(
                "Cannot overwrite reserved commit summary key '{key}'"
            )));
        }
        if value.is_empty() || value.len() > Self::MAX_COMMIT_PROPERTY_VALUE_BYTES {
            return Err(IrError::invalid_sql(format!(
                "Invalid commit property value for key '{key}'"
            )));
        }
        if key == Self::IDEMPOTENCY_KEY {
            Self::validate_idempotency_key_value(value)?;
        }
        Ok(())
    }

    pub fn validate_commit_properties(&self) -> Result<(), IrError> {
        if let Some(key) = self.idempotency_key.as_deref() {
            Self::validate_idempotency_key_value(key)?;
        }
        if self.commit_properties.len() > Self::MAX_COMMIT_PROPERTIES {
            return Err(IrError::invalid_sql(format!(
                "Commit supports at most {} custom commit properties",
                Self::MAX_COMMIT_PROPERTIES
            )));
        }
        let mut total_bytes = 0usize;
        for (key, value) in &self.commit_properties {
            Self::validate_commit_property_entry(key, value)?;
            total_bytes = total_bytes.saturating_add(key.len() + value.len());
            if total_bytes > Self::MAX_COMMIT_PROPERTY_TOTAL_BYTES {
                return Err(IrError::invalid_sql(
                    "Custom commit properties exceed total byte limit",
                ));
            }
        }
        Ok(())
    }

    pub fn validate_iceberg_format_version(version: u64) -> Result<u8, IrError> {
        if version != 2 && version != 3 {
            return Err(IrError::invalid_sql(format!(
                "Unsupported Iceberg format_version '{version}'; expected 2 or 3"
            )));
        }
        Ok(version as u8)
    }

    pub fn validate_iceberg_data_format(raw: &str) -> Result<String, IrError> {
        IcebergDataFormat::from_str_name(raw).map(|fmt| fmt.as_str().to_owned())
    }

    pub fn parse_csv_write_options(
        options: &BTreeMap<String, String>,
    ) -> Result<CsvSinkOptions, IrError> {
        let mut csv = CsvSinkOptions::default();
        for (key, value) in options {
            match key.as_str() {
                "delimiter" => csv.delimiter = CsvSinkOptions::parse_delimiter(value)?,
                "quote" => csv.quote = CsvSinkOptions::parse_quote(value)?,
                "header" => csv.header = CsvSinkOptions::parse_header(value)?,
                other => {
                    return Err(IrError::invalid_sql(format!(
                        "Unsupported CSV format option '{other}'"
                    )));
                }
            }
        }
        csv.validate()?;
        Ok(csv)
    }

    pub fn validate_format_options(&self, format: &SinkFormat) -> Result<(), IrError> {
        self.validate_format_options_for_table(None, format)
    }

    pub fn validate_format_options_for_table(
        &self,
        table_name: Option<&str>,
        format: &SinkFormat,
    ) -> Result<(), IrError> {
        if self.page_rows.is_some()
            && !matches!(format, SinkFormat::Goose | SinkFormat::Iceberg)
            && format.custom_driver().is_none()
        {
            return Err(IrError::invalid_sql(
                "Option 'page_rows' is only supported for FORMAT GOOSE or ICEBERG",
            ));
        }
        if self.expected_version.is_checked() {
            self.validate_expected_version()?;
            if *format != SinkFormat::Iceberg {
                return Err(Self::unsupported_expected_version_error(table_name, format));
            }
        }
        if !self.commit_properties.is_empty() {
            self.validate_commit_properties()?;
            if *format != SinkFormat::Iceberg {
                return Err(match table_name.filter(|name| !name.is_empty()) {
                    Some(name) => IrError::invalid_sql(format!(
                        "Table '{name}' (format '{}') does not support commit.* summary properties",
                        format.as_str()
                    )),
                    None => IrError::invalid_sql(format!(
                        "Commit summary options ('commit.*' / 'summary.*') are not supported for format '{}'",
                        format.as_str()
                    )),
                });
            }
        } else if self.idempotency_key.is_some() {
            self.validate_commit_properties()?;
        }
        self.csv.validate()?;
        if let Some(opt_name) = self.csv.first_non_default_option_name()
            && *format != SinkFormat::Csv
        {
            return Err(IrError::invalid_sql(format!(
                "Option '{opt_name}' requires FORMAT CSV"
            )));
        }
        if self.iceberg_data_format.is_some() && *format != SinkFormat::Iceberg {
            return Err(IrError::invalid_sql(
                "Option 'write.format.default' requires FORMAT ICEBERG",
            ));
        }
        if self.format_options.is_empty() {
            return Ok(());
        }
        if format.custom_driver().is_none() {
            if self.format_options.contains_key(Self::WRITE_FORMAT_DEFAULT)
                && *format != SinkFormat::Iceberg
            {
                return Err(IrError::invalid_sql(
                    "Option 'write.format.default' requires FORMAT ICEBERG",
                ));
            }
            if let Some(key) = self
                .format_options
                .keys()
                .find(|k| matches!(k.as_str(), "delimiter" | "header" | "quote"))
                && *format != SinkFormat::Csv
            {
                return Err(IrError::invalid_sql(format!(
                    "Option '{key}' requires FORMAT CSV"
                )));
            }
            return Err(IrError::invalid_sql(
                "Format options require a custom sink format",
            ));
        }
        if self.format_options.len() > Self::MAX_FORMAT_OPTIONS {
            return Err(IrError::invalid_sql(format!(
                "Custom sink supports at most {} format options",
                Self::MAX_FORMAT_OPTIONS
            )));
        }
        let mut total_bytes = 0usize;
        for (key, value) in &self.format_options {
            if key.is_empty() || key.len() > Self::MAX_FORMAT_OPTION_KEY_BYTES {
                return Err(IrError::invalid_sql(
                    "Invalid custom sink format option key length",
                ));
            }
            if value.len() > Self::MAX_FORMAT_OPTION_VALUE_BYTES {
                return Err(IrError::invalid_sql(
                    "Custom sink format option value exceeds size limit",
                ));
            }
            total_bytes = total_bytes.saturating_add(key.len() + value.len());
            if total_bytes > Self::MAX_FORMAT_OPTION_TOTAL_BYTES {
                return Err(IrError::invalid_sql(
                    "Custom sink format options exceed total byte limit",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct SinkSpec {
    pub target_path: String,
    pub table_name: Option<String>,
    pub format: SinkFormat,
    pub write_mode: SinkWriteMode,
    pub partition_by: Vec<String>,
    pub options: SinkOptions,
}

impl SinkSpec {
    pub fn memory_location(table_name: &str) -> String {
        format!("memory://{table_name}")
    }

    pub fn new(
        target_path: impl Into<String>,
        format: SinkFormat,
        write_mode: SinkWriteMode,
    ) -> Self {
        Self {
            target_path: target_path.into(),
            table_name: None,
            format,
            write_mode,
            partition_by: Vec::new(),
            options: SinkOptions::default(),
        }
    }

    /// Returns `true` for a built-in sink that needs one writer for its output file.
    /// The sink runtime resolves this property for registered custom formats.
    pub fn is_single_file_target(&self) -> bool {
        let clean = self
            .target_path
            .trim()
            .split(['?', '#'])
            .next()
            .unwrap_or("")
            .trim_end_matches('/');
        let file_name = clean.rsplit(['/', '\\']).next().unwrap_or(clean);
        let Some((stem, ext)) = file_name.rsplit_once('.') else {
            return false;
        };
        if stem.is_empty() {
            return false;
        }
        let inner_ext = if matches!(self.format, SinkFormat::Csv | SinkFormat::Jsonl)
            && (ext.eq_ignore_ascii_case("gz") || ext.eq_ignore_ascii_case("zst"))
        {
            match stem.rsplit_once('.') {
                Some((inner_stem, inner)) if !inner_stem.is_empty() => inner,
                _ => return false,
            }
        } else {
            ext
        };
        match self.format {
            SinkFormat::Parquet => {
                inner_ext.eq_ignore_ascii_case("parquet")
                    || inner_ext.eq_ignore_ascii_case("parq")
                    || inner_ext.eq_ignore_ascii_case("pq")
            }
            SinkFormat::Jsonl => {
                inner_ext.eq_ignore_ascii_case("jsonl") || inner_ext.eq_ignore_ascii_case("ndjson")
            }
            SinkFormat::Csv => inner_ext.eq_ignore_ascii_case("csv"),
            SinkFormat::Goose => inner_ext.eq_ignore_ascii_case("goose"),
            SinkFormat::Iceberg | SinkFormat::Memory | SinkFormat::Custom(_) => false,
        }
    }

    /// Standard 1-row summary schema emitted by a top-level sink statement.
    pub fn output_schema() -> Schema {
        Schema::new(vec![
            Field::new("rows_written", DataType::Int64, false),
            Field::new("files_written", DataType::Int64, false),
            Field::new("bytes_written", DataType::Int64, false),
            Field::new("target", DataType::Utf8, false),
        ])
    }
}
