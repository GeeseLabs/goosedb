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
use std::collections::HashSet;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;

use goose_common::error::IrError;
use goose_types::ColumnId;
use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;
use goose_value::ScalarValue;

use crate::expr::Expr;

#[derive(
    Debug, Clone, PartialEq, Eq, Hash, Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum SinkFormat {
    #[default]
    Parquet,
    Iceberg,
    Jsonl,
    Csv,
    Goose,
    Memory,
    Custom(Arc<str>),
}

impl SinkFormat {
    pub fn as_str(&self) -> &str {
        match self {
            SinkFormat::Parquet => "parquet",
            SinkFormat::Iceberg => "iceberg",
            SinkFormat::Jsonl => "jsonl",
            SinkFormat::Csv => "csv",
            SinkFormat::Goose => "goose",
            SinkFormat::Memory => "memory",
            SinkFormat::Custom(driver) => driver,
        }
    }

    pub fn custom_driver(&self) -> Option<&str> {
        match self {
            Self::Custom(driver) => Some(driver),
            _ => None,
        }
    }

    pub fn from_str_name(s: &str) -> Result<Self, IrError> {
        let name = s.trim().to_ascii_lowercase();
        Self::builtin_name(&name).ok_or_else(|| IrError::invalid_sql(format!(
            "Unsupported sink format '{name}'; expected 'parquet', 'iceberg', 'jsonl', 'csv', or 'goose'"
        )))
    }

    pub fn from_str_or_custom(s: &str) -> Result<Self, IrError> {
        let name = s.trim().to_ascii_lowercase();
        if let Some(format) = Self::builtin_name(&name) {
            return Ok(format);
        }
        if name.is_empty()
            || name.len() > 64
            || matches!(name.as_str(), "tsv" | "range" | "generate_series")
            || !name.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
            })
        {
            return Err(IrError::invalid_sql(
                "Invalid or reserved sink format driver name",
            ));
        }
        Ok(Self::Custom(Arc::from(name)))
    }

    pub fn infer_from_path(target_path: &str) -> Option<Self> {
        let clean = target_path
            .trim()
            .trim_end_matches('/')
            .split(['?', '#'])
            .next()
            .unwrap_or("");
        let file_name = clean.rsplit(['/', '\\']).next().unwrap_or(clean);
        let (_, ext) = file_name.rsplit_once('.')?;
        if ext.eq_ignore_ascii_case("parquet") || ext.eq_ignore_ascii_case("pq") {
            Some(Self::Parquet)
        } else if ext.eq_ignore_ascii_case("jsonl") || ext.eq_ignore_ascii_case("ndjson") {
            Some(Self::Jsonl)
        } else if ext.eq_ignore_ascii_case("goose") {
            Some(Self::Goose)
        } else if ext.eq_ignore_ascii_case("csv") {
            Some(Self::Csv)
        } else {
            None
        }
    }

    pub fn supports_column_options(&self) -> bool {
        !matches!(self, Self::Csv | Self::Jsonl | Self::Memory)
    }

    pub fn validate_persistent_target(
        &self,
        target: &str,
        has_partitions: bool,
    ) -> Result<(), IrError> {
        if *self == Self::Memory {
            return Err(IrError::invalid_sql(
                "Use CREATE TEMP TABLE for in-memory tables",
            ));
        }
        if *self == Self::Goose {
            if has_partitions {
                return Err(IrError::invalid_sql(
                    "PARTITIONED BY is unsupported for Goose tables",
                ));
            }
        } else if Self::infer_from_path(target) == Some(Self::Goose) {
            return Err(IrError::invalid_sql(
                "A .goose target requires FORMAT GOOSE. Specify a different LOCATION for other formats",
            ));
        }
        Ok(())
    }

    fn builtin_name(name: &str) -> Option<Self> {
        Some(match name {
            "parquet" => Self::Parquet,
            "iceberg" => Self::Iceberg,
            "jsonl" | "ndjson" | "json" => Self::Jsonl,
            "csv" => Self::Csv,
            "goose" => Self::Goose,
            "memory" => Self::Memory,
            _ => return None,
        })
    }
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Default,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub enum SinkWriteMode {
    #[default]
    Overwrite,
    Append,
    ErrorIfExists,
}

impl SinkWriteMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            SinkWriteMode::Overwrite => "overwrite",
            SinkWriteMode::Append => "append",
            SinkWriteMode::ErrorIfExists => "error_if_exists",
        }
    }

    pub fn from_str_name(s: &str) -> Result<Self, IrError> {
        match s.trim().to_ascii_lowercase().as_str() {
            "overwrite" | "replace" => Ok(SinkWriteMode::Overwrite),
            "append" => Ok(SinkWriteMode::Append),
            "error_if_exists" | "errorifexists" | "error" => Ok(SinkWriteMode::ErrorIfExists),
            other => Err(IrError::invalid_sql(format!(
                "Unsupported sink write mode '{other}'; expected 'overwrite', 'append', or 'error_if_exists'"
            ))),
        }
    }
}

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Default,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub enum ParquetEncoderProfile {
    FastQuery,
    #[default]
    Balanced,
    CompactArchive,
}

impl ParquetEncoderProfile {
    pub fn as_str(&self) -> &'static str {
        match self {
            ParquetEncoderProfile::FastQuery => "fast_query",
            ParquetEncoderProfile::Balanced => "balanced",
            ParquetEncoderProfile::CompactArchive => "compact_archive",
        }
    }

    pub fn from_str_name(s: &str) -> Result<Self, IrError> {
        match s.trim().to_ascii_lowercase().as_str() {
            "fast_query" | "fastquery" | "fast" => Ok(ParquetEncoderProfile::FastQuery),
            "balanced" | "default" => Ok(ParquetEncoderProfile::Balanced),
            "compact" | "compact_archive" | "compactarchive" | "archive" => {
                Ok(ParquetEncoderProfile::CompactArchive)
            }
            other => Err(IrError::invalid_sql(format!(
                "Unsupported encoder profile '{other}'; expected 'fast_query', 'balanced', or 'compact'"
            ))),
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Hash, Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct ColumnWriteOptions {
    pub encoding: Option<String>,
    pub compression: Option<String>,
}

/// Catalog backend responsible for publishing an [`IcebergCatalogWrite`].
#[derive(
    Debug,
    Clone,
    Copy,
    Default,
    PartialEq,
    Eq,
    Hash,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub enum IcebergCatalogKind {
    #[default]
    Directory,
    S3Cas,
}

/// Publication authority and immutable base selected by the SQL catalog at bind time.
#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct IcebergCatalogWrite {
    pub kind: IcebergCatalogKind,
    pub warehouse: String,
    pub namespace: Vec<String>,
    pub name: String,
    /// Current commit ID (or object ETag for S3-CAS) and metadata file. An absent base creates a
    /// new table.
    pub base: Option<(String, String)>,
}

/// Logical types that share their execution representation with another Iceberg type.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum IcebergTemporalType {
    Time,
    Timestamp,
    Timestamptz,
}

impl IcebergTemporalType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Time => "time",
            Self::Timestamp => "timestamp",
            Self::Timestamptz => "timestamptz",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "time" => Some(Self::Time),
            "timestamp" => Some(Self::Timestamp),
            "timestamptz" => Some(Self::Timestamptz),
            _ => None,
        }
    }
}

/// Identity of the writer of an Iceberg table mutation. Storage checks it against the
/// `goose.managed_by` property of the table before every commit or maintenance action.
#[derive(
    Debug, Clone, PartialEq, Eq, Hash, Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum WriteOriginWire {
    /// An unmanaged writer such as ad-hoc SQL. Rejected on managed tables.
    #[default]
    Adhoc,
    /// A managed writer identified by its component name. Allowed only on tables it owns.
    Managed(String),
    /// An explicit operator override for recovery. Allowed on every table.
    Override,
}

impl WriteOriginWire {
    pub fn is_adhoc(&self) -> bool {
        matches!(self, Self::Adhoc)
    }

    /// Writer name reported in ownership errors.
    pub fn label(&self) -> &str {
        match self {
            Self::Adhoc => "adhoc",
            Self::Managed(owner) => owner.as_str(),
            Self::Override => "override",
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Hash, Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct SinkSortField {
    pub name: String,
    pub asc: bool,
    pub nulls_first: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CsvSinkOptions {
    pub delimiter: u8,
    pub header: bool,
    pub quote: u8,
}

impl Default for CsvSinkOptions {
    fn default() -> Self {
        Self {
            delimiter: b',',
            header: true,
            quote: b'"',
        }
    }
}

#[derive(
    Debug, Clone, PartialEq, Eq, Hash, Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct SinkOptions {
    /// Identity sort keys for newly created Iceberg tables.
    pub sort_order: Vec<SinkSortField>,
    /// A named SQL table bound to an explicit LOCATION follows that path across writes.
    pub explicit_location: bool,
    pub iceberg_catalog: Option<Box<IcebergCatalogWrite>>,
    /// Complete spec for transformed or renamed fields. Plain identity partitions use
    /// partition_by.
    pub iceberg_partitions: Vec<crate::PartitionConfig>,
    /// Active spec inherited from an existing table, including an unpartitioned spec.
    pub iceberg_base_spec_id: Option<i32>,
    /// Identity of the table that supplied the inherited spec.
    pub iceberg_base_table_uuid: Option<Box<str>>,
    /// Explicit declarations and inherited types. An inferred timestamp has no entry.
    #[rkyv(with = crate::rkyv_ext::UniqueBTreeMap)]
    pub iceberg_temporal_columns: BTreeMap<String, IcebergTemporalType>,
    pub profile: ParquetEncoderProfile,
    pub target_row_group_bytes: Option<u64>,
    pub target_column_chunk_bytes: Option<u64>,
    pub max_file_size_bytes: Option<u64>,
    #[rkyv(with = rkyv::with::Map<crate::rkyv_ext::UsizeAsU64>)]
    pub row_group_rows: Option<usize>,
    #[rkyv(with = rkyv::with::Map<crate::rkyv_ext::UsizeAsU64>)]
    pub page_rows: Option<usize>,
    pub compression: Option<String>,
    #[rkyv(with = crate::rkyv_ext::UniqueBTreeMap)]
    pub column_options: BTreeMap<String, ColumnWriteOptions>,
    /// Table selected inside a Goose container by COPY. Catalog writes use SinkSpec::table_name.
    pub goose_table: Option<String>,
    /// Iceberg format version when `SinkFormat::Iceberg` (None defaults to v3; supports 2 or 3).
    pub format_version: Option<u8>,
    /// Optimistic concurrency precondition for Iceberg commits:
    /// - `None`: unchecked
    /// - `Some(None)`: require no current snapshot (new or empty table)
    /// - `Some(Some(id))`: require `current_snapshot_id == Some(id)`
    pub iceberg_expected_snapshot_id: Option<Option<i64>>,
    /// Custom key/value entries merged into the committed Iceberg `snapshot.summary`.
    #[rkyv(with = crate::rkyv_ext::UniqueBTreeMap)]
    pub iceberg_summary_properties: BTreeMap<String, String>,
    /// Driver-specific options for a registered custom format.
    #[rkyv(with = crate::rkyv_ext::UniqueBTreeMap)]
    pub format_options: BTreeMap<String, String>,
    /// Writer identity checked against the ownership of an existing Iceberg table.
    pub write_origin: WriteOriginWire,
    /// Iceberg property updates. A missing value removes the key on replacement.
    #[rkyv(with = crate::rkyv_ext::UniqueBTreeMap)]
    pub iceberg_table_properties: BTreeMap<String, Option<String>>,
}

impl SinkOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_profile(mut self, profile: ParquetEncoderProfile) -> Self {
        self.profile = profile;
        self
    }

    pub fn with_target_row_group_bytes(mut self, bytes: u64) -> Self {
        self.target_row_group_bytes = Some(bytes);
        self
    }

    pub fn with_target_column_chunk_bytes(mut self, bytes: u64) -> Self {
        self.target_column_chunk_bytes = Some(bytes);
        self
    }

    pub fn with_max_file_size_bytes(mut self, bytes: u64) -> Self {
        self.max_file_size_bytes = Some(bytes);
        self
    }

    pub fn with_row_group_rows(mut self, rows: usize) -> Self {
        self.row_group_rows = Some(rows);
        self
    }

    pub fn with_page_rows(mut self, rows: usize) -> Self {
        self.page_rows = Some(rows);
        self
    }

    pub fn with_column_encoding(
        mut self,
        column: impl Into<String>,
        encoding: impl Into<String>,
    ) -> Self {
        self.column_options
            .entry(column.into())
            .or_default()
            .encoding = Some(encoding.into());
        self
    }

    pub fn with_column_compression(
        mut self,
        column: impl Into<String>,
        compression: impl Into<String>,
    ) -> Self {
        self.column_options
            .entry(column.into())
            .or_default()
            .compression = Some(compression.into());
        self
    }

    pub fn with_compression(mut self, codec: impl Into<String>) -> Self {
        self.compression = Some(codec.into());
        self
    }

    pub fn with_format_version(mut self, version: u8) -> Self {
        self.format_version = Some(version);
        self
    }

    /// Requires the Iceberg table's current snapshot ID to match `expected` atomically at commit.
    pub fn with_iceberg_expected_snapshot_id(mut self, expected: Option<i64>) -> Self {
        self.iceberg_expected_snapshot_id = Some(expected);
        self
    }

    /// Adds a custom key/value property to the committed Iceberg `snapshot.summary`.
    pub fn with_iceberg_summary_property(
        mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.iceberg_summary_properties
            .insert(key.into(), value.into());
        self
    }

    /// Adds multiple custom key/value properties to the committed Iceberg `snapshot.summary`.
    pub fn with_iceberg_summary_properties(
        mut self,
        properties: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        self.iceberg_summary_properties.extend(properties);
        self
    }

    /// Identifies the writer for the Iceberg table ownership check.
    pub fn with_write_origin(mut self, origin: WriteOriginWire) -> Self {
        self.write_origin = origin;
        self
    }

    /// Adds a property applied when creating or replacing an Iceberg table.
    pub fn with_iceberg_table_property(
        mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.iceberg_table_properties
            .insert(key.into(), Some(value.into()));
        self
    }

    /// Adds properties applied when creating or replacing an Iceberg table.
    pub fn with_iceberg_table_properties(
        mut self,
        properties: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        self.iceberg_table_properties.extend(
            properties
                .into_iter()
                .map(|(key, value)| (key, Some(value))),
        );
        self
    }

    /// Effective Iceberg format version (defaults to 3 per Iceberg v3 priority).
    pub fn effective_iceberg_format_version(&self) -> u8 {
        self.format_version.unwrap_or(3)
    }

    pub const MAX_FORMAT_OPTIONS: usize = 128;
    pub const MAX_FORMAT_OPTION_KEY_BYTES: usize = 1024;
    pub const MAX_FORMAT_OPTION_VALUE_BYTES: usize = 64 * 1024;
    pub const MAX_FORMAT_OPTION_TOTAL_BYTES: usize = 1024 * 1024;
    pub const MAX_ICEBERG_SUMMARY_PROPERTIES: usize = 128;
    pub const MAX_ICEBERG_SUMMARY_KEY_BYTES: usize = 1024;
    pub const MAX_ICEBERG_SUMMARY_VALUE_BYTES: usize = 64 * 1024;
    pub const MAX_ICEBERG_SUMMARY_TOTAL_BYTES: usize = 256 * 1024;

    pub fn is_reserved_iceberg_summary_key(key: &str) -> bool {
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
        )
    }

    pub fn validate_iceberg_expected_snapshot_id(&self) -> Result<(), IrError> {
        if let Some(Some(id)) = self.iceberg_expected_snapshot_id
            && id < 0
        {
            return Err(IrError::invalid_sql(format!(
                "Option 'expected_snapshot_id' must be >= 0 or NULL, got {id}"
            )));
        }
        Ok(())
    }

    pub fn validate_iceberg_summary_entry(key: &str, value: &str) -> Result<(), IrError> {
        if key.is_empty()
            || key.trim() != key
            || key.len() > Self::MAX_ICEBERG_SUMMARY_KEY_BYTES
            || key.chars().any(char::is_control)
        {
            return Err(IrError::invalid_sql(format!(
                "Invalid Iceberg snapshot summary key '{key}'"
            )));
        }
        if Self::is_reserved_iceberg_summary_key(key) {
            return Err(IrError::invalid_sql(format!(
                "Cannot overwrite reserved Iceberg snapshot summary key '{key}'"
            )));
        }
        if value.is_empty() || value.len() > Self::MAX_ICEBERG_SUMMARY_VALUE_BYTES {
            return Err(IrError::invalid_sql(format!(
                "Invalid Iceberg snapshot summary value for key '{key}'"
            )));
        }
        Ok(())
    }

    pub fn validate_iceberg_summary_properties(&self) -> Result<(), IrError> {
        if self.iceberg_summary_properties.len() > Self::MAX_ICEBERG_SUMMARY_PROPERTIES {
            return Err(IrError::invalid_sql(format!(
                "Iceberg commit supports at most {} custom snapshot summary properties",
                Self::MAX_ICEBERG_SUMMARY_PROPERTIES
            )));
        }
        let mut total_bytes = 0usize;
        for (key, value) in &self.iceberg_summary_properties {
            Self::validate_iceberg_summary_entry(key, value)?;
            total_bytes = total_bytes.saturating_add(key.len() + value.len());
            if total_bytes > Self::MAX_ICEBERG_SUMMARY_TOTAL_BYTES {
                return Err(IrError::invalid_sql(
                    "Iceberg custom snapshot summary properties exceed total byte limit",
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
        let folded = raw.trim().to_ascii_lowercase();
        if folded != "parquet" && folded != "goose" {
            return Err(IrError::invalid_sql(format!(
                "Unsupported Iceberg write.format.default '{}'; expected 'parquet' or 'goose'",
                raw.trim()
            )));
        }
        Ok(folded)
    }

    pub fn parse_csv_write_options(
        options: &BTreeMap<String, String>,
    ) -> Result<CsvSinkOptions, IrError> {
        let mut csv = CsvSinkOptions::default();
        for (key, value) in options {
            match key.as_str() {
                "delimiter" => {
                    let normalized = match value.as_str() {
                        r"\t" => "\t",
                        r"\\" => "\\",
                        other => other,
                    };
                    let [byte] = normalized.as_bytes() else {
                        return Err(IrError::invalid_sql(
                            "Option 'delimiter' requires a single-byte string",
                        ));
                    };
                    if matches!(*byte, b'\n' | b'\r') {
                        return Err(IrError::invalid_sql(
                            "Option 'delimiter' cannot be a newline",
                        ));
                    }
                    csv.delimiter = *byte;
                }
                "quote" => {
                    let normalized = match value.as_str() {
                        r"\\" => "\\",
                        other => other,
                    };
                    let [byte] = normalized.as_bytes() else {
                        return Err(IrError::invalid_sql(
                            "Option 'quote' requires a single-byte string",
                        ));
                    };
                    if matches!(*byte, b'\n' | b'\r') {
                        return Err(IrError::invalid_sql("Option 'quote' cannot be a newline"));
                    }
                    csv.quote = *byte;
                }
                "header" => {
                    csv.header = match value.trim().to_ascii_lowercase().as_str() {
                        "true" | "1" => true,
                        "false" | "0" => false,
                        _ => {
                            return Err(IrError::invalid_sql(
                                "Option 'header' expects true or false",
                            ));
                        }
                    };
                }
                other => {
                    return Err(IrError::invalid_sql(format!(
                        "Unsupported CSV format option '{other}'"
                    )));
                }
            }
        }
        if csv.delimiter == csv.quote {
            return Err(IrError::invalid_sql(
                "CSV 'delimiter' and 'quote' cannot be the same byte",
            ));
        }
        Ok(csv)
    }

    pub fn validate_format_options(&self, format: &SinkFormat) -> Result<(), IrError> {
        if self.page_rows.is_some()
            && !matches!(format, SinkFormat::Goose | SinkFormat::Iceberg)
            && format.custom_driver().is_none()
        {
            return Err(IrError::invalid_sql(
                "Option 'page_rows' is only supported for FORMAT GOOSE or ICEBERG",
            ));
        }
        if self.iceberg_expected_snapshot_id.is_some() {
            if *format != SinkFormat::Iceberg {
                return Err(IrError::invalid_sql(
                    "Option 'expected_snapshot_id' requires FORMAT ICEBERG",
                ));
            }
            self.validate_iceberg_expected_snapshot_id()?;
        }
        if !self.iceberg_summary_properties.is_empty() {
            if *format != SinkFormat::Iceberg {
                return Err(IrError::invalid_sql(
                    "Iceberg snapshot summary options ('summary.*') require FORMAT ICEBERG",
                ));
            }
            self.validate_iceberg_summary_properties()?;
        }
        if self.format_options.is_empty() {
            return Ok(());
        }
        if *format == SinkFormat::Csv {
            Self::parse_csv_write_options(&self.format_options)?;
            return Ok(());
        }
        if *format == SinkFormat::Iceberg {
            for (key, value) in &self.format_options {
                if matches!(key.as_str(), "delimiter" | "header" | "quote") {
                    return Err(IrError::invalid_sql(format!(
                        "Option '{key}' requires FORMAT CSV"
                    )));
                }
                if key != "write.format.default" {
                    return Err(IrError::invalid_sql(format!(
                        "Unsupported Iceberg format option '{key}'"
                    )));
                }
                Self::validate_iceberg_data_format(value)?;
            }
            return Ok(());
        }
        if format.custom_driver().is_none() {
            if self.format_options.contains_key("write.format.default") {
                return Err(IrError::invalid_sql(
                    "Option 'write.format.default' requires FORMAT ICEBERG",
                ));
            }
            if let Some(key) = self
                .format_options
                .keys()
                .find(|k| matches!(k.as_str(), "delimiter" | "header" | "quote"))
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

    pub fn is_single_parquet_file(&self) -> bool {
        self.format == SinkFormat::Parquet
            && self
                .target_path
                .trim_end_matches('/')
                .rsplit('.')
                .next()
                .is_some_and(|e| e.eq_ignore_ascii_case("parquet"))
    }

    /// Returns `true` for a built-in sink that needs one writer for its output file.
    /// The sink runtime resolves this property for registered custom formats.
    pub fn is_single_file_target(&self) -> bool {
        let ext = self
            .target_path
            .trim_end_matches('/')
            .rsplit('.')
            .next()
            .unwrap_or("");
        match self.format {
            SinkFormat::Parquet => ext.eq_ignore_ascii_case("parquet"),
            SinkFormat::Jsonl => {
                ext.eq_ignore_ascii_case("jsonl") || ext.eq_ignore_ascii_case("ndjson")
            }
            SinkFormat::Csv => ext.eq_ignore_ascii_case("csv"),
            SinkFormat::Goose => ext.eq_ignore_ascii_case("goose"),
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

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub enum JoinType {
    /// Append an EXISTS result to each probe row.
    LeftMark,
    /// Last key pair is the membership comparison. Other keys restrict the correlated domain.
    LeftMarkIn,
    /// Append the first build column, requiring at most one qualifying build row per probe.
    Single,
    Full,
    Inner,
    Left,
    Right,
    Cross,
    LeftSemi,
    LeftAnti,
    /// Emit each right row that has at least one matching left row, once.
    /// The physical planner chooses it so a small preserved side is the hash build.
    RightSemi,
}

impl JoinType {
    /// Form the input-derived part of a join's output, preserving left-to-right
    /// order and applying null extension. Mark and scalar joins append their
    /// computed result to these columns separately.
    pub fn output_columns<T>(
        self,
        mut left: Vec<T>,
        right: impl IntoIterator<Item = T>,
        make_nullable: impl Fn(&mut T),
    ) -> Vec<T> {
        match self {
            Self::LeftSemi | Self::LeftAnti | Self::LeftMark | Self::LeftMarkIn | Self::Single => {
                return left;
            }
            Self::RightSemi => return right.into_iter().collect(),
            Self::Right | Self::Full => left.iter_mut().for_each(&make_nullable),
            Self::Left | Self::Inner | Self::Cross => {}
        }
        let start = left.len();
        left.extend(right);
        if matches!(self, Self::Left | Self::Full) {
            left[start..].iter_mut().for_each(make_nullable);
        }
        left
    }

    /// Columns consumed from each input, including join predicates and scalar subquery payloads.
    pub fn input_columns(
        self,
        (ls, rs): (&Schema, &Schema),
        on: &[(Expr, Expr)],
        filter: Option<&Expr>,
        times: Option<(&Expr, &Expr)>,
        required: &HashSet<ColumnId>,
    ) -> (HashSet<ColumnId>, HashSet<ColumnId>) {
        let mut join_req = required.clone();
        if self == JoinType::Single {
            let id = rs.field(0).column_id();
            if id.is_bound() {
                join_req.insert(id);
            }
        }
        for (l, r) in on.iter().map(|(l, r)| (l, r)).chain(times) {
            l.referenced_ids_in(ls, &mut join_req);
            r.referenced_ids_in(rs, &mut join_req);
        }
        if let Some(f) = filter {
            f.referenced_ids_in(&ls.merge(rs), &mut join_req);
        }
        let available = |schema: &Schema| {
            schema
                .fields
                .iter()
                .map(|f| f.column_id())
                .filter(|id| id.is_bound() && join_req.contains(id))
                .collect()
        };
        (available(ls), available(rs))
    }

    pub fn appends_subquery_value(self) -> bool {
        matches!(self, Self::LeftMark | Self::LeftMarkIn | Self::Single)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct SortExpr {
    pub expr: Expr,
    pub asc: bool,
    pub nulls_first: bool,
}

impl SortExpr {
    pub fn new(expr: Expr, asc: bool, nulls_first: bool) -> Self {
        Self {
            expr,
            asc,
            nulls_first,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum Partitioning {
    Single,
    RoundRobin(usize),
    Hash(Vec<Expr>, usize),
    Broadcast,
}

/// Whether an as-of join retains rows with no qualifying match.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum AsofJoinType {
    Inner,
    Left,
}

impl From<AsofJoinType> for JoinType {
    fn from(kind: AsofJoinType) -> Self {
        match kind {
            AsofJoinType::Inner => Self::Inner,
            AsofJoinType::Left => Self::Left,
        }
    }
}

/// The comparison between left and right times in an as-of join.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum AsofMatchOp {
    GtEq,
    Gt,
    LtEq,
    Lt,
}

impl AsofMatchOp {
    /// Backward joins match the greatest qualifying right time.
    pub fn is_backward(self) -> bool {
        matches!(self, Self::Gt | Self::GtEq)
    }

    pub fn matches(self, ordering: std::cmp::Ordering) -> bool {
        match self {
            Self::GtEq => ordering.is_ge(),
            Self::Gt => ordering.is_gt(),
            Self::LtEq => ordering.is_le(),
            Self::Lt => ordering.is_lt(),
        }
    }

    pub fn reverse(self) -> Self {
        match self {
            Self::GtEq => Self::LtEq,
            Self::Gt => Self::Lt,
            Self::LtEq => Self::GtEq,
            Self::Lt => Self::Gt,
        }
    }
}

/// Timestamp matching clause for an as-of join.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AsofJoinSpec {
    pub join_type: AsofJoinType,
    pub left_time: Expr,
    pub right_time: Expr,
    pub match_op: AsofMatchOp,
}

/// 3-valued `IN` membership equality `(left_expr = right_expr)` for a mark join.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MarkInSpec {
    pub left_expr: Expr,
    pub right_expr: Expr,
}

/// Logical join semantics: standard relational join, as-of timestamp join, or
/// 3-valued `IN` membership mark join.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum JoinKind {
    /// Standard relational join (`Inner`, `Left`, `Right`, `Full`, `Cross`,
    /// `Semi`/`Anti`/`LeftMark`/`Single`).
    Regular(JoinType),
    /// As-of join matching the single nearest qualifying right timestamp per left row.
    Asof(Box<AsofJoinSpec>),
    /// 3-valued `IN` membership mark join: `LogicalPlan::Join.condition` holds the 2-valued
    /// correlation/domain predicate while `MarkInSpec` holds the 3-valued membership equality.
    MarkIn(Box<MarkInSpec>),
}

impl From<JoinType> for JoinKind {
    fn from(join_type: JoinType) -> Self {
        Self::Regular(join_type)
    }
}

impl JoinKind {
    pub fn asof(
        join_type: AsofJoinType,
        left_time: Expr,
        right_time: Expr,
        match_op: AsofMatchOp,
    ) -> Self {
        Self::Asof(Box::new(AsofJoinSpec {
            join_type,
            left_time,
            right_time,
            match_op,
        }))
    }

    pub fn mark_in(left_expr: Expr, right_expr: Expr) -> Self {
        Self::MarkIn(Box::new(MarkInSpec {
            left_expr,
            right_expr,
        }))
    }

    pub fn as_regular(&self) -> Option<JoinType> {
        match self {
            Self::Regular(join_type) => Some(*join_type),
            Self::Asof(_) | Self::MarkIn(_) => None,
        }
    }

    pub fn as_asof(&self) -> Option<&AsofJoinSpec> {
        match self {
            Self::Asof(spec) => Some(spec),
            Self::Regular(_) | Self::MarkIn(_) => None,
        }
    }

    pub fn as_mark_in(&self) -> Option<&MarkInSpec> {
        match self {
            Self::MarkIn(spec) => Some(spec),
            Self::Regular(_) | Self::Asof(_) => None,
        }
    }

    pub fn is_asof(&self) -> bool {
        matches!(self, Self::Asof(_))
    }

    pub fn is_mark_in(&self) -> bool {
        matches!(self, Self::MarkIn(_))
    }

    /// Relational join type for non-asof joins (`Regular` or `MarkIn` -> `LeftMarkIn`).
    pub fn non_asof_join_type(&self) -> Option<JoinType> {
        match self {
            Self::Regular(join_type) => Some(*join_type),
            Self::MarkIn(_) => Some(JoinType::LeftMarkIn),
            Self::Asof(_) => None,
        }
    }

    /// Relational join type governing output column layout and null-padding.
    pub fn schema_join_type(&self) -> JoinType {
        match self {
            Self::Regular(join_type) => *join_type,
            Self::Asof(spec) => spec.join_type.into(),
            Self::MarkIn(_) => JoinType::LeftMarkIn,
        }
    }

    pub fn time_exprs(&self) -> Option<(&Expr, &Expr)> {
        self.as_asof()
            .map(|spec| (&spec.left_time, &spec.right_time))
    }

    pub fn input_columns(
        &self,
        schemas: (&Schema, &Schema),
        condition: Option<&Expr>,
        required: &HashSet<ColumnId>,
    ) -> (HashSet<ColumnId>, HashSet<ColumnId>) {
        match self {
            Self::Regular(join_type) => {
                join_type.input_columns(schemas, &[], condition, None, required)
            }
            Self::Asof(spec) => JoinType::Inner.input_columns(
                schemas,
                &[],
                condition,
                Some((&spec.left_time, &spec.right_time)),
                required,
            ),
            Self::MarkIn(spec) => JoinType::LeftMarkIn.input_columns(
                schemas,
                &[],
                condition,
                Some((&spec.left_expr, &spec.right_expr)),
                required,
            ),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExprJoinSide {
    Left,
    Right,
    Both,
    Neither,
    Unresolved,
}

fn expr_join_side(
    expr: &Expr,
    left_index: &crate::properties::SchemaSlotIndex<'_>,
    right_index: &crate::properties::SchemaSlotIndex<'_>,
) -> ExprJoinSide {
    let mut saw_left = false;
    let mut saw_right = false;
    let mut unresolved = false;
    expr.any_expr(&mut |node| {
        match node {
            Expr::Column { .. } => {
                let in_left = left_index.unique_slot(node).is_some();
                let in_right = right_index.unique_slot(node).is_some();
                match (in_left, in_right) {
                    (true, false) => saw_left = true,
                    (false, true) => saw_right = true,
                    (true, true) => {
                        saw_left = true;
                        saw_right = true;
                    }
                    (false, false) => unresolved = true,
                }
            }
            Expr::OuterColumn { .. }
            | Expr::ScalarSubquery(_)
            | Expr::Exists { .. }
            | Expr::InSubquery { .. } => {
                unresolved = true;
            }
            _ => {}
        }
        unresolved
    });
    if unresolved {
        return ExprJoinSide::Unresolved;
    }
    match (saw_left, saw_right) {
        (true, false) => ExprJoinSide::Left,
        (false, true) => ExprJoinSide::Right,
        (true, true) => ExprJoinSide::Both,
        (false, false) => ExprJoinSide::Neither,
    }
}

/// Combine explicit equi-join pairs and an optional residual predicate into one
/// boolean join condition, placing equi-join equalities before residuals.
pub fn join_condition(on: Vec<(Expr, Expr)>, filter: Option<Expr>) -> Option<Expr> {
    let mut parts = Vec::with_capacity(on.len() + usize::from(filter.is_some()));
    for (l, r) in on {
        parts.push(l.eq(r));
    }
    if let Some(f) = filter {
        parts.extend(crate::split_conjunction(f));
    }
    crate::combine_conjunction(parts)
}

/// Partition a join condition into extractable equi-join key pairs `(left, right)`
/// and any remaining residual predicate, preserving evaluation order around
/// conjuncts where `is_safe` returns `false`.
pub fn split_join_condition_with(
    condition: Option<&Expr>,
    left_schema: &Schema,
    right_schema: &Schema,
    mut is_safe: impl FnMut(&Expr) -> bool,
) -> (Vec<(Expr, Expr)>, Option<Expr>) {
    let Some(cond) = condition else {
        return (Vec::new(), None);
    };
    let left_index = crate::properties::SchemaSlotIndex::new(left_schema);
    let right_index = crate::properties::SchemaSlotIndex::new(right_schema);
    let mut on = Vec::new();
    let mut residuals = Vec::new();
    let mut can_extract = true;
    for conjunct in crate::split_conjunction(cond.clone()) {
        can_extract &= is_safe(&conjunct);
        if can_extract
            && let Expr::BinaryExpr {
                left,
                op: crate::BinaryOp::Eq,
                right,
                ..
            } = &conjunct
        {
            match (
                expr_join_side(left, &left_index, &right_index),
                expr_join_side(right, &left_index, &right_index),
            ) {
                (ExprJoinSide::Left, ExprJoinSide::Right) => {
                    on.push(((**left).clone(), (**right).clone()));
                    continue;
                }
                (ExprJoinSide::Right, ExprJoinSide::Left) => {
                    on.push(((**right).clone(), (**left).clone()));
                    continue;
                }
                _ => {}
            }
        }
        residuals.push(conjunct);
    }
    (on, crate::combine_conjunction(residuals))
}

/// Partition a join condition using [`Expr::is_infallible`] as the prefix-safety guard.
pub fn split_join_condition(
    condition: Option<&Expr>,
    left_schema: &Schema,
    right_schema: &Schema,
) -> (Vec<(Expr, Expr)>, Option<Expr>) {
    split_join_condition_with(condition, left_schema, right_schema, Expr::is_infallible)
}

/// Advisory membership from a completed exchange. An exact set is indexed from a
/// word-aligned signed base; a Bloom set hashes every key into a power-of-two ring.
#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ScanKeySet {
    pub slot: usize,
    pub base: i64,
    pub max: i64,
    pub is_bloom: bool,
    pub words: Arc<Vec<u64>>,
}

/// Pure IR table scan specification independent of any storage or I/O runtime.
#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct TableScanSpec {
    pub table_name: String,
    pub schema: Schema,
    pub projection: Option<Vec<usize>>,
    pub filters: Vec<Expr>,
    /// At most one conjunctive membership per scan column slot.
    pub key_sets: Vec<ScanKeySet>,
    #[rkyv(with = rkyv::with::Map<crate::rkyv_ext::UsizeAsU64>)]
    pub limit: Option<usize>,
}

impl TableScanSpec {
    pub fn new(table_name: impl Into<String>, schema: Schema) -> Self {
        Self {
            table_name: table_name.into(),
            schema,
            projection: None,
            filters: Vec::new(),
            key_sets: Vec::new(),
            limit: None,
        }
    }

    pub fn projected_schema(&self) -> Schema {
        self.try_projected_schema()
            .unwrap_or_else(|_| Schema::new(Vec::new()))
    }

    pub fn try_projected_schema(&self) -> Result<Schema, IrError> {
        let mut schema = match &self.projection {
            Some(indices) => self.schema.project(indices)?,
            None => self.schema.clone(),
        };
        for field in &mut schema.fields {
            if field.qualifier.is_none() {
                field.qualifier = Some(self.table_name.clone());
            }
        }
        Ok(schema)
    }
}

/// Relational logical algebra node.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum SetOp {
    Intersect,
    Except,
}

/// A single CTE definition stored once in a plan-root [`LogicalPlan::WithCtes`] table.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CteDef {
    /// An explicit MATERIALIZED definition retains one shared evaluation.
    pub materialized: bool,
    pub id: u64,
    pub plan: LogicalPlan,
}

/// One grouping set inside [`LogicalPlan::Aggregate::grouping_sets`].
///
/// `keys` selects the active (non-nulled) 0-based indices into `group_exprs`
/// and `id` is the stable `Int64` value emitted in the trailing synthetic
/// grouping-set-id column at output index `group_exprs.len()`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct GroupingSet {
    pub id: i64,
    pub keys: Vec<usize>,
}

#[derive(Debug, Eq)]
pub enum LogicalPlan {
    Unnest {
        /// LEFT UNNEST join condition, evaluated on each expanded row.
        outer_on: Option<Expr>,
        input: Box<Self>,
        exprs: Vec<Expr>,
        /// Array element fields, optionally followed by an Int64 ordinality.
        fields: Vec<Field>,
    },
    Window {
        input: Box<Self>,
        window_exprs: Vec<crate::WindowExpr>,
        partition_limit: Option<usize>,
        schema: Schema,
    },
    /// Plan-root CTE table storing each shared definition once in topological order.
    WithCtes {
        ctes: Vec<CteDef>,
        body: Box<LogicalPlan>,
    },
    /// Leaf reference to a CTE defined by an enclosing [`LogicalPlan::WithCtes`].
    CteRef {
        id: u64,
        schema: Schema,
    },
    TableScan(TableScanSpec),
    Filter {
        input: Box<LogicalPlan>,
        predicate: Expr,
    },
    Project {
        input: Box<LogicalPlan>,
        exprs: Vec<Expr>,
        schema: Schema,
    },
    Aggregate {
        default_groups: Vec<Vec<ScalarValue>>,
        input: Box<LogicalPlan>,
        group_exprs: Vec<Expr>,
        /// Empty for ordinary `GROUP BY`. When non-empty, each grouping set picks a
        /// subset of `group_exprs` (nulling the rest) and appends a non-null `Int64`
        /// grouping-set-id column at schema index `group_exprs.len()`.
        grouping_sets: Vec<GroupingSet>,
        aggr_exprs: Vec<Expr>,
        schema: Schema,
    },
    Join {
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
        kind: JoinKind,
        condition: Option<Expr>,
        schema: Schema,
    },
    Sort {
        input: Box<LogicalPlan>,
        exprs: Vec<SortExpr>,
    },
    Limit {
        input: Box<LogicalPlan>,
        skip: usize,
        fetch: Option<usize>,
    },
    Union {
        inputs: Vec<LogicalPlan>,
        schema: Schema,
    },
    Values {
        schema: Schema,
        rows: Vec<Vec<ScalarValue>>,
    },
}

// Rewrites copy and compare entire subtrees. Grow the stack at each recursive
// edge and keep equality and hashing in the same field order as the plan.
macro_rules! impl_plan_traits {
    ($($variant:ident { $($field:ident),+ }),*) => {
        crate::expr::impl_node_clone! {
            LogicalPlan; TableScan; $($variant { $($field),+ }),*
        }

        impl PartialEq for LogicalPlan {
            #[stacksafe::stacksafe]
            fn eq(&self, other: &Self) -> bool {
                match self {
                    Self::TableScan(a) => matches!(other, Self::TableScan(b) if a == b),
                    $(Self::$variant { $($field),+ } => {
                        let left = ($($field,)+);
                        matches!(other, Self::$variant { $($field),+ } if left == ($($field,)+))
                    },)*
                }
            }
        }

        impl Hash for LogicalPlan {
            #[stacksafe::stacksafe]
            fn hash<H: Hasher>(&self, state: &mut H) {
                std::mem::discriminant(self).hash(state);
                match self {
                    Self::TableScan(scan) => scan.hash(state),
                    $(Self::$variant { $($field),+ } => { $($field.hash(state);)+ },)*
                }
            }
        }
    };
}

impl_plan_traits! {
    Unnest { outer_on, input, exprs, fields },
    Window { input, window_exprs, partition_limit, schema },
    WithCtes { ctes, body },
    CteRef { id, schema },
    Filter { input, predicate },
    Project { input, exprs, schema },
    Aggregate { default_groups, input, group_exprs, grouping_sets, aggr_exprs, schema },
    Join { left, right, kind, condition, schema },
    Sort { input, exprs },
    Limit { input, skip, fetch },
    Union { inputs, schema },
    Values { schema, rows }
}

impl Default for LogicalPlan {
    fn default() -> Self {
        Self::empty(Schema::empty())
    }
}

impl LogicalPlan {
    /// Constructs a zero-row relation with the given schema (`Values { rows: [], schema }`).
    pub fn empty(schema: Schema) -> Self {
        Self::Values {
            schema,
            rows: Vec::new(),
        }
    }

    /// Constructs a single zero-column row (`Values { rows: [[]], schema: [] }`), e.g. for
    /// `SELECT` queries without a `FROM` clause.
    pub fn one_row() -> Self {
        Self::Values {
            schema: Schema::empty(),
            rows: vec![Vec::new()],
        }
    }

    /// Returns true when this node is a statically zero-row `Values` relation.
    pub fn is_empty_values(&self) -> bool {
        matches!(self, Self::Values { rows, .. } if rows.is_empty())
    }

    /// Constructs a duplicate-eliminating plan over `input`.
    ///
    /// Non-empty schemas desugar to an identity-grouping `Aggregate` with no aggregate
    /// expressions. Zero-column schemas desugar to `Limit { skip: 0, fetch: Some(1) }` so
    /// an empty zero-column input still yields zero rows rather than a global aggregate's single
    /// row.
    pub fn distinct(input: Self) -> Self {
        let schema = input.schema();
        if schema.is_empty() {
            return Self::Limit {
                input: Box::new(input),
                skip: 0,
                fetch: Some(1),
            };
        }
        let group_exprs = schema
            .fields
            .iter()
            .map(|f| {
                crate::col_with_id(
                    f.column_id(),
                    f.qualifier.clone(),
                    f.name.clone(),
                    f.data_type.clone(),
                )
            })
            .collect();
        Self::Aggregate {
            input: Box::new(input),
            group_exprs,
            grouping_sets: Vec::new(),
            aggr_exprs: Vec::new(),
            default_groups: Vec::new(),
            schema,
        }
    }

    /// Returns `input` when this node is a pure identity-grouping `Aggregate` (`DISTINCT` over
    /// every input column in order with no aggregate expressions, grouping sets, or default
    /// groups).
    pub fn as_distinct_input(&self) -> Option<&Self> {
        let Self::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            schema,
        } = self
        else {
            return None;
        };
        if !aggr_exprs.is_empty()
            || !grouping_sets.is_empty()
            || !default_groups.is_empty()
            || group_exprs.is_empty()
        {
            return None;
        }
        let input_schema = input.schema_ref();
        if group_exprs.len() != input_schema.len() || schema.len() != input_schema.len() {
            return None;
        }
        let identity = group_exprs
            .iter()
            .zip(&schema.fields)
            .zip(&input_schema.fields)
            .enumerate()
            .all(|(i, ((expr, out_f), in_f))| {
                matches!(
                    expr,
                    Expr::Column { id, name, qualifier, .. }
                        if input_schema.resolve_column(*id, qualifier.as_deref(), name) == Some(i)
                ) && out_f == in_f
                    && out_f.qualifier == in_f.qualifier
            });
        identity.then_some(input.as_ref())
    }

    /// Returns true when this node is an identity-grouping `Aggregate` equivalent to `DISTINCT`.
    pub fn is_distinct_aggregate(&self) -> bool {
        self.as_distinct_input().is_some()
    }

    /// Replaces `self` with an empty placeholder relation and returns the previous value.
    pub fn take(&mut self) -> Self {
        std::mem::take(self)
    }
}

// Borrowed inspection, owned rewrites and iterative destruction must agree on
// the order of children and expression roots, including CTE definitions and ASOF times.
macro_rules! logical_inputs {
    ($children:ident, $expressions:ident, $iter:ident, $window:ident $(, $mutable:ident)?) => {
        pub fn $children<'a, E>(
            &'a $($mutable)? self,
            mut visit: impl FnMut(&'a $($mutable)? Self) -> Result<(), E>,
        ) -> Result<(), E> {
            match self {
                Self::WithCtes { ctes, body } => {
                    for cte in ctes { visit(&$($mutable)? cte.plan)?; }
                    visit(body)
                }
                Self::Join { left, right, .. } => {
                    visit(left)?;
                    visit(right)
                }
                Self::Union { inputs, .. } => inputs.$iter().try_for_each(visit),
                Self::Filter { input, .. }
                | Self::Unnest { input, .. } | Self::Window { input, .. }
                | Self::Project { input, .. } | Self::Aggregate { input, .. }
                | Self::Sort { input, .. } | Self::Limit { input, .. } => visit(input),
                Self::TableScan(_) | Self::CteRef { .. } | Self::Values { .. } => Ok(()),
            }
        }

        pub(crate) fn $expressions<E>(
            &$($mutable)? self,
            mut visit: impl FnMut(&$($mutable)? Expr) -> Result<(), E>,
        ) -> Result<(), E> {
            match self {
                Self::Unnest { exprs, outer_on, .. } => exprs.$iter().chain(outer_on).try_for_each(visit),
                Self::Window { window_exprs, .. } => window_exprs.$iter().flat_map(|w| w.$window()).try_for_each(visit),
                Self::TableScan(spec) => spec.filters.$iter().try_for_each(visit),
                Self::Filter { predicate, .. } => visit(predicate),
                Self::Project { exprs, .. } => exprs.$iter().try_for_each(visit),
                Self::Aggregate { group_exprs, aggr_exprs, .. } => group_exprs.$iter().chain(aggr_exprs).try_for_each(visit),
                Self::Join { kind, condition, .. } => {
                    match kind {
                        JoinKind::Regular(_) => {}
                        JoinKind::Asof(asof) => {
                            visit(&$($mutable)? asof.left_time)?;
                            visit(&$($mutable)? asof.right_time)?;
                        }
                        JoinKind::MarkIn(mark_in) => {
                            visit(&$($mutable)? mark_in.left_expr)?;
                            visit(&$($mutable)? mark_in.right_expr)?;
                        }
                    }
                    condition.$iter().try_for_each(visit)
                }
                Self::Sort { exprs, .. } =>
                    exprs.$iter().try_for_each(|key| visit(&$($mutable)? key.expr)),
                Self::WithCtes { .. } | Self::CteRef { .. } | Self::Limit { .. }
                | Self::Union { .. } | Self::Values { .. } => Ok(()),
            }
        }
    };
}

pub(crate) fn push_plan_drop_children(
    node: &mut LogicalPlan,
    stack: &mut crate::expr::DropWorklist,
) {
    let Ok(()) = node.try_for_each_child_mut(|child| {
        stack.push_plan(child.take());
        Ok::<_, std::convert::Infallible>(())
    });
    let Ok(()) = node.try_for_each_expression_mut(|expr| {
        stack.push_expr(expr.take());
        Ok::<_, std::convert::Infallible>(())
    });
}

impl LogicalPlan {
    pub(crate) fn is_leaf_for_drop(&self) -> bool {
        matches!(self, Self::Values { .. } | Self::CteRef { .. })
            || matches!(self, Self::TableScan(spec) if spec.filters.is_empty())
    }
}
impl Drop for LogicalPlan {
    fn drop(&mut self) {
        if self.is_leaf_for_drop() {
            return;
        }
        let mut stack = crate::expr::DropWorklist::default();
        push_plan_drop_children(self, &mut stack);
        stack.drain();
    }
}

/// Number of key output columns emitted by a [`LogicalPlan::Aggregate`]
/// (`group_exprs.len()` for ordinary `GROUP BY`, or `group_exprs.len() + 1`
/// including the trailing `Int64` grouping-set-id column when `grouping_sets` is non-empty).
pub fn agg_key_count(group_exprs_len: usize, grouping_sets: &[GroupingSet]) -> usize {
    group_exprs_len + usize::from(!grouping_sets.is_empty())
}

/// Validate [`LogicalPlan::Aggregate::grouping_sets`] against `group_exprs` and output `schema`.
pub fn validate_grouping_sets(
    grouping_sets: &[GroupingSet],
    group_exprs: &[Expr],
    output: &Schema,
) -> Result<(), IrError> {
    if grouping_sets.is_empty() {
        return Ok(());
    }
    if output.len() < group_exprs.len() + 1 {
        return Err(IrError::invalid_plan(
            "Aggregate with grouping sets is missing the grouping-set-id output field",
        ));
    }
    let id_field = output.field(group_exprs.len());
    if id_field.data_type != DataType::Int64 || id_field.nullable {
        return Err(IrError::invalid_plan(
            "Aggregate grouping-set-id field must be non-null Int64",
        ));
    }
    let mut seen_ids = std::collections::HashSet::with_capacity(grouping_sets.len());
    for set in grouping_sets {
        if !seen_ids.insert(set.id) {
            return Err(IrError::invalid_plan("Duplicate grouping set id"));
        }
        let mut seen_keys = std::collections::HashSet::with_capacity(set.keys.len());
        for &key in &set.keys {
            if key >= group_exprs.len() || !seen_keys.insert(key) {
                return Err(IrError::invalid_plan(
                    "Invalid or duplicate key index in grouping set",
                ));
            }
        }
    }
    for (idx, field) in output.fields.iter().take(group_exprs.len()).enumerate() {
        if grouping_sets.iter().any(|s| !s.keys.contains(&idx)) && !field.nullable {
            return Err(IrError::invalid_plan(
                "Rolled-up grouping key output field must be nullable",
            ));
        }
    }
    Ok(())
}

/// Check typed keys before synthesizing empty grouping-set results on a logical aggregate
/// (supporting both ordinary `GROUP BY` and extended `grouping_sets`).
pub fn validate_default_groups_with_sets(
    defaults: &[Vec<ScalarValue>],
    keys: &[Expr],
    grouping_sets: &[GroupingSet],
    input: &Schema,
    output: &Schema,
) -> Result<(), IrError> {
    validate_grouping_sets(grouping_sets, keys, output)?;
    if grouping_sets.is_empty() {
        return validate_default_groups(defaults, keys, input, output);
    }
    let types = keys
        .iter()
        .map(|k| k.data_type(input))
        .collect::<Result<Vec<_>, _>>()?;
    let key_count = keys.len() + 1;
    if output.len() < key_count
        || !output
            .fields
            .iter()
            .zip(&types)
            .all(|(field, dt)| field.data_type == *dt)
    {
        return Err(IrError::invalid_plan(
            "Grouping set key type differs from aggregate output schema",
        ));
    }
    if defaults.is_empty() {
        return Ok(());
    }
    let mut seen = std::collections::HashSet::new();
    for row in defaults {
        if row.len() != key_count
            || !row.iter().zip(&output.fields).all(|(value, field)| {
                value.data_type() == field.data_type && (!value.is_null() || field.nullable)
            })
        {
            return Err(IrError::invalid_plan(
                "Invalid default grouping key width or type",
            ));
        }
        if !seen.insert(row) {
            return Err(IrError::invalid_plan("Duplicate default grouping key"));
        }
    }
    Ok(())
}

/// Check typed keys before synthesizing empty grouping-set results.
pub fn validate_default_groups(
    defaults: &[Vec<ScalarValue>],
    keys: &[Expr],
    input: &Schema,
    output: &Schema,
) -> Result<(), IrError> {
    if defaults.is_empty() {
        return Ok(());
    }
    let types = keys
        .iter()
        .map(|k| k.data_type(input))
        .collect::<Result<Vec<_>, _>>()?;
    if output.len() < keys.len()
        || !output
            .fields
            .iter()
            .zip(&types)
            .all(|(field, dt)| field.data_type == *dt)
    {
        return Err(IrError::invalid_plan(
            "Default grouping key differs from aggregate output schema",
        ));
    }
    let mut seen = std::collections::HashSet::new();
    for row in defaults {
        if keys.is_empty()
            || row.len() != types.len()
            || !row.iter().zip(&output.fields).all(|(value, field)| {
                value.data_type() == field.data_type && (!value.is_null() || field.nullable)
            })
        {
            return Err(IrError::invalid_plan(
                "Invalid default grouping key width or type",
            ));
        }
        if !seen.insert(row) {
            return Err(IrError::invalid_plan("Duplicate default grouping key"));
        }
    }
    Ok(())
}
/// Infer each expanded field across every alternative, including rolled-up NULLs.
pub fn expand_schema(
    input: &Schema,
    projections: &[Vec<Expr>],
    names: &[String],
) -> Result<Schema, IrError> {
    let first = projections
        .first()
        .ok_or_else(|| IrError::invalid_plan("Expand needs at least one projection"))?;
    if projections.iter().any(|p| p.len() != names.len()) {
        return Err(IrError::invalid_plan("Expand projection widths differ"));
    }
    let mut fields = first
        .iter()
        .zip(names)
        .map(|(e, name)| Ok(Field::new(name, e.data_type(input)?, e.nullable(input))))
        .collect::<Result<Vec<_>, IrError>>()?;
    for set in &projections[1..] {
        for (expr, field) in set.iter().zip(&mut fields) {
            if expr.data_type(input)? != field.data_type {
                return Err(IrError::type_mismatch(format!(
                    "Expand type mismatch for {}",
                    field.name
                )));
            }
            field.nullable |= expr.nullable(input);
        }
    }
    Ok(Schema::new(fields))
}
pub const DEFAULT_UNNEST_FANOUT: f64 = 4.0;

/// Returns `true` when an `Unnest` node represents a `FLATTEN(v[, path])` table
/// expansion producing `(key VARCHAR, index BIGINT, value VARIANT)`.
pub fn is_flatten_unnest(exprs: &[Expr], fields: &[Field]) -> bool {
    exprs.len() == 1
        && fields.len() == 3
        && fields[0].data_type == DataType::Utf8
        && fields[1].data_type == DataType::Int64
        && fields[2].data_type == DataType::Variant
}

/// Validate the append-only schema and array types used by UNNEST and FLATTEN.
pub fn validate_unnest_fields(
    input: &Schema,
    exprs: &[Expr],
    fields: &[Field],
) -> Result<(), IrError> {
    validate_unnest(input, exprs, fields, None)
}

pub fn validate_unnest(
    input: &Schema,
    exprs: &[Expr],
    fields: &[Field],
    outer_on: Option<&Expr>,
) -> Result<(), IrError> {
    if let Some(on) = outer_on {
        let mut output = input.clone();
        output.fields.extend_from_slice(fields);
        if !matches!(on.data_type(&output)?, DataType::Boolean | DataType::Null) {
            return Err(IrError::type_mismatch(
                "UNNEST join condition requires BOOLEAN",
            ));
        }
    }
    let mut keys = input
        .fields
        .iter()
        .map(Field::column_id)
        .filter(|id| id.is_bound())
        .collect::<std::collections::HashSet<_>>();
    if is_flatten_unnest(exprs, fields) {
        if !matches!(
            exprs[0].data_type(input)?,
            DataType::Variant | DataType::Null
        ) {
            return Err(IrError::type_mismatch("FLATTEN expects a VARIANT input"));
        }
        for field in fields {
            let id = field.column_id();
            if !field.nullable || (id.is_bound() && !keys.insert(id)) {
                return Err(IrError::invalid_plan(
                    "Invalid or duplicate FLATTEN output field",
                ));
            }
        }
        return Ok(());
    }
    if exprs.is_empty() || !(exprs.len()..=exprs.len() + 1).contains(&fields.len()) {
        return Err(IrError::invalid_plan(
            "UNNEST requires one output per array expression",
        ));
    }
    for (expr, field) in exprs.iter().zip(fields) {
        if !matches!(expr.data_type(input)?, DataType::Variant | DataType::Null) {
            return Err(IrError::type_mismatch("UNNEST expects a VARIANT array"));
        }
        let id = field.column_id();
        if field.data_type != DataType::Variant
            || !field.nullable
            || (id.is_bound() && !keys.insert(id))
        {
            return Err(IrError::invalid_plan(
                "Invalid or duplicate UNNEST output field",
            ));
        }
    }
    if let Some(ordinal) = fields.get(exprs.len())
        && (ordinal.data_type != DataType::Int64
            || ordinal.nullable != outer_on.is_some()
            || (ordinal.column_id().is_bound() && !keys.insert(ordinal.column_id())))
    {
        return Err(IrError::invalid_plan(
            "Invalid or duplicate UNNEST ordinality field",
        ));
    }
    Ok(())
}

pub fn validate_expand_schema(
    input: &Schema,
    projections: &[Vec<Expr>],
    schema: &Schema,
) -> Result<(), IrError> {
    let names = schema
        .fields
        .iter()
        .map(|f| f.name.clone())
        .collect::<Vec<_>>();
    let inferred = expand_schema(input, projections, &names)?;
    if !inferred
        .fields
        .iter()
        .zip(&schema.fields)
        .all(|(i, f)| i.data_type == f.data_type && (!i.nullable || f.nullable))
    {
        return Err(IrError::invalid_plan(
            "Expand output type or nullability differs from projections",
        ));
    }
    Ok(())
}
impl LogicalPlan {
    /// Base tables referenced by this plan, including scans in expression subqueries.
    pub fn referenced_tables(&self) -> Vec<String> {
        #[stacksafe::stacksafe]
        fn collect(plan: &LogicalPlan, names: &mut std::collections::BTreeSet<String>) {
            if let LogicalPlan::TableScan(spec) = plan {
                names.insert(spec.table_name.clone());
            }
            plan.any_direct_expr(&mut |expr| {
                match expr {
                    Expr::ScalarSubquery(subquery)
                    | Expr::InSubquery { subquery, .. }
                    | Expr::Exists { subquery, .. } => collect(subquery, names),
                    _ => {}
                }
                false
            });
            for child in plan.children() {
                collect(child, names);
            }
        }
        let mut names = std::collections::BTreeSet::new();
        collect(self, &mut names);
        names.into_iter().collect()
    }

    /// Walk relational inputs in definition order. A CTE reference is a leaf,
    /// so a shared definition is visited once and independent scopes stay distinct.
    #[stacksafe::stacksafe]
    pub fn try_visit<'a, E>(
        &'a self,
        visit: &mut impl FnMut(&'a Self) -> Result<(), E>,
    ) -> Result<(), E> {
        visit(self)?;
        self.try_for_each_child(|input| input.try_visit(visit))
    }

    /// Visit expressions in this relational tree without entering nested expression subqueries.
    #[stacksafe::stacksafe]
    pub fn any_expr(&self, test: &mut impl FnMut(&Expr) -> bool) -> bool {
        self.any_direct_expr(test)
            || self
                .try_for_each_child(|p| if p.any_expr(test) { Err(()) } else { Ok(()) })
                .is_err()
    }

    /// Tests expression nodes attached to this operator without visiting child plans.
    pub fn any_direct_expr(&self, test: &mut impl FnMut(&Expr) -> bool) -> bool {
        self.try_for_each_expression(|expr| if expr.any_expr(test) { Err(()) } else { Ok(()) })
            .is_err()
    }

    /// Collect references to a given enclosing query, respecting nested lexical scopes.
    #[stacksafe::stacksafe]
    pub fn outer_references(&self, depth: usize, out: &mut std::collections::HashSet<String>) {
        self.any_expr(&mut |e| {
            match e {
                Expr::OuterColumn { name, depth: d, .. } if *d == depth => {
                    out.insert(name.clone());
                }
                Expr::ScalarSubquery(p)
                | Expr::Exists { subquery: p, .. }
                | Expr::InSubquery { subquery: p, .. } => p.outer_references(depth + 1, out),
                _ => {}
            }
            false
        });
    }

    /// Collect authoritative bound [`ColumnId`] references to a given enclosing query,
    /// resolving unbound outer references against `schema`.
    #[stacksafe::stacksafe]
    pub fn outer_reference_ids_in(
        &self,
        depth: usize,
        schema: &Schema,
        out: &mut std::collections::HashSet<ColumnId>,
    ) {
        self.any_expr(&mut |e| {
            match e {
                Expr::OuterColumn {
                    id,
                    qualifier,
                    name,
                    depth: d,
                    ..
                } if *d == depth => {
                    let resolved = schema
                        .resolve_column(*id, qualifier.as_deref(), name)
                        .map_or(*id, |idx| schema.field(idx).column_id());
                    if resolved.is_bound() {
                        out.insert(resolved);
                    }
                }
                Expr::ScalarSubquery(p)
                | Expr::Exists { subquery: p, .. }
                | Expr::InSubquery { subquery: p, .. } => {
                    p.outer_reference_ids_in(depth + 1, schema, out)
                }
                _ => {}
            }
            false
        });
    }

    /// Collect authoritative bound [`ColumnId`] references to a given enclosing query,
    /// respecting nested lexical scopes.
    #[stacksafe::stacksafe]
    pub fn outer_reference_ids(&self, depth: usize, out: &mut std::collections::HashSet<ColumnId>) {
        self.any_expr(&mut |e| {
            match e {
                Expr::OuterColumn { id, depth: d, .. } if *d == depth => {
                    if id.is_bound() {
                        out.insert(*id);
                    }
                }
                Expr::ScalarSubquery(p)
                | Expr::Exists { subquery: p, .. }
                | Expr::InSubquery { subquery: p, .. } => p.outer_reference_ids(depth + 1, out),
                _ => {}
            }
            false
        });
    }

    #[stacksafe::stacksafe]
    pub fn schema_ref(&self) -> std::borrow::Cow<'_, Schema> {
        use std::borrow::Cow;
        match self {
            LogicalPlan::WithCtes { body, .. } => body.schema_ref(),
            LogicalPlan::CteRef { schema, .. } => Cow::Borrowed(schema),
            LogicalPlan::TableScan(spec) => {
                if spec.projection.is_none()
                    && spec.schema.fields.iter().all(|f| f.qualifier.is_some())
                {
                    Cow::Borrowed(&spec.schema)
                } else {
                    Cow::Owned(spec.projected_schema())
                }
            }
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. } => input.schema_ref(),
            LogicalPlan::Unnest { input, fields, .. } => {
                let mut schema = input.schema();
                schema.fields.extend(fields.iter().cloned());
                Cow::Owned(schema)
            }
            LogicalPlan::Window { schema, .. }
            | LogicalPlan::Project { schema, .. }
            | LogicalPlan::Aggregate { schema, .. }
            | LogicalPlan::Join { schema, .. }
            | LogicalPlan::Union { schema, .. }
            | LogicalPlan::Values { schema, .. } => Cow::Borrowed(schema),
        }
    }

    pub fn schema(&self) -> Schema {
        self.schema_ref().into_owned()
    }

    logical_inputs!(
        try_for_each_child,
        try_for_each_expression,
        iter,
        expressions
    );
    logical_inputs!(
        try_for_each_child_mut,
        try_for_each_expression_mut,
        iter_mut,
        expressions_mut,
        mut
    );

    pub fn children(&self) -> Vec<&LogicalPlan> {
        let mut children = Vec::new();
        let Ok(()) = self.try_for_each_child(|input| {
            children.push(input);
            Ok::<_, std::convert::Infallible>(())
        });
        children
    }

    /// Rebuild just this node; replacement children may contain large subtrees.
    pub fn with_new_children(
        &self,
        mut children: Vec<LogicalPlan>,
    ) -> Result<LogicalPlan, IrError> {
        fn one(
            mut children: Vec<LogicalPlan>,
            message: &'static str,
        ) -> Result<Box<LogicalPlan>, IrError> {
            if children.len() != 1 {
                return Err(IrError::invalid_plan(message));
            }
            Ok(Box::new(children.pop().unwrap()))
        }
        // Clone operator metadata only. Cloning the input and then overwriting its
        // children would make canonicalization quadratic in the depth of a join tree.
        macro_rules! unary {
            ($kind:ident, $message:literal $(, $field:ident)*) => {
                Self::$kind { input: one(children, $message)?, $($field: $field.to_owned(),)* }
            }
        }
        macro_rules! binary {
            ($kind:ident $(, $field:ident)*) => {{
                let [left, right] = <[_; 2]>::try_from(children)
                    .map_err(|_| IrError::invalid_plan(concat!(stringify!($kind), " takes 2 children")))?;
                Self::$kind { left: Box::new(left), right: Box::new(right), $($field: $field.to_owned(),)* }
            }}
        }
        Ok(match self {
            Self::TableScan(_) | Self::CteRef { .. } | Self::Values { .. } => {
                if !children.is_empty() {
                    return Err(IrError::invalid_plan("Leaf node takes 0 children"));
                }
                self.clone()
            }
            Self::Filter { predicate, .. } => unary!(Filter, "Filter takes 1 child", predicate),
            Self::Project { exprs, schema, .. } => {
                unary!(Project, "Project takes 1 child", exprs, schema)
            }
            Self::Aggregate {
                group_exprs,
                grouping_sets,
                aggr_exprs,
                default_groups,
                schema,
                ..
            } => unary!(
                Aggregate,
                "Aggregate takes 1 child",
                group_exprs,
                grouping_sets,
                aggr_exprs,
                default_groups,
                schema
            ),
            Self::Join {
                kind,
                condition,
                schema,
                ..
            } => binary!(Join, kind, condition, schema),
            Self::Sort { exprs, .. } => unary!(Sort, "Sort takes 1 child", exprs),
            Self::Limit { skip, fetch, .. } => unary!(Limit, "Limit takes 1 child", skip, fetch),
            Self::Union { schema, .. } => Self::Union {
                inputs: children,
                schema: schema.clone(),
            },
            Self::Window {
                window_exprs,
                partition_limit,
                schema,
                ..
            } => unary!(
                Window,
                "Window takes one child",
                window_exprs,
                partition_limit,
                schema
            ),
            Self::Unnest {
                exprs,
                fields,
                outer_on,
                ..
            } => {
                let input = one(children, "Unnest requires one input")?;
                validate_unnest(&input.schema(), exprs, fields, outer_on.as_ref())?;
                Self::Unnest {
                    input,
                    exprs: exprs.clone(),
                    fields: fields.clone(),
                    outer_on: outer_on.clone(),
                }
            }
            Self::WithCtes { ctes, .. } => {
                if children.len() != ctes.len() + 1 {
                    return Err(IrError::invalid_plan(
                        "WithCtes requires one child per CTE plus body",
                    ));
                }
                let body = Box::new(children.pop().unwrap());
                Self::WithCtes {
                    body,
                    ctes: ctes
                        .iter()
                        .zip(children)
                        .map(|(def, plan)| CteDef {
                            materialized: def.materialized,
                            id: def.id,
                            plan,
                        })
                        .collect(),
                }
            }
        })
    }
}
