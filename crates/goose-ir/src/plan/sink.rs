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
use std::sync::Arc;

use goose_common::error::IrError;
use goose_types::DataType;
use goose_types::Field;
use goose_types::Schema;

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
            .split(['?', '#'])
            .next()
            .unwrap_or("")
            .trim_end_matches('/');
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
    Rest,
}

/// Publication authority and immutable base selected by the SQL catalog at bind time.
#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct IcebergCatalogWrite {
    pub kind: IcebergCatalogKind,
    pub warehouse: String,
    pub namespace: Vec<String>,
    pub name: String,
    /// Current commit ID (object ETag for S3-CAS, table UUID for REST) and metadata file. An
    /// absent base creates a new table.
    pub base: Option<(String, String)>,
}

/// Bound partition spec and table identity inherited from an existing Iceberg table.
#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct IcebergBaseSpec {
    /// Active spec inherited from an existing table, including an unpartitioned spec.
    pub spec_id: i32,
    /// Identity of the table that supplied the inherited spec.
    pub table_uuid: Box<str>,
}

/// Optimistic concurrency precondition checked against an Iceberg table's current snapshot.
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
pub enum IcebergSnapshotPrecondition {
    /// No snapshot precondition is checked.
    #[default]
    Unchecked,
    /// Require the table to have no current snapshot (new or empty table).
    RequireEmpty,
    /// Require `current_snapshot_id == Some(id)`.
    RequireSnapshot(i64),
}

impl IcebergSnapshotPrecondition {
    pub fn is_checked(self) -> bool {
        !matches!(self, Self::Unchecked)
    }

    pub const fn is_unchecked(&self) -> bool {
        matches!(self, Self::Unchecked)
    }

    pub fn expected_snapshot(self) -> Option<Option<i64>> {
        match self {
            Self::Unchecked => None,
            Self::RequireEmpty => Some(None),
            Self::RequireSnapshot(id) => Some(Some(id)),
        }
    }

    pub fn from_expected(expected: Option<i64>) -> Self {
        match expected {
            None => Self::RequireEmpty,
            Some(id) => Self::RequireSnapshot(id),
        }
    }
}

/// Logical types that share their execution representation with another Iceberg type.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum IcebergTemporalType {
    Time,
    Timestamp,
    Timestamptz,
    /// Nanosecond timestamps execute in microseconds.
    TimestampNs,
    TimestamptzNs,
}

impl IcebergTemporalType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Time => "time",
            Self::Timestamp => "timestamp",
            Self::Timestamptz => "timestamptz",
            Self::TimestampNs => "timestamp_ns",
            Self::TimestamptzNs => "timestamptz_ns",
        }
    }

    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "time" => Some(Self::Time),
            "timestamp" => Some(Self::Timestamp),
            "timestamptz" => Some(Self::Timestamptz),
            "timestamp_ns" => Some(Self::TimestampNs),
            "timestamptz_ns" => Some(Self::TimestamptzNs),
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
    /// Bound partition spec and table identity inherited from an existing Iceberg table.
    pub iceberg_base_spec: Option<IcebergBaseSpec>,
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
    /// Optimistic concurrency precondition for Iceberg commits.
    pub iceberg_expected_snapshot: IcebergSnapshotPrecondition,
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

    pub fn with_max_file_size_bytes(mut self, bytes: u64) -> Self {
        self.max_file_size_bytes = Some(bytes);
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

    /// Requires the Iceberg table's current snapshot to satisfy `precondition` atomically at
    /// commit.
    pub fn with_iceberg_expected_snapshot(
        mut self,
        precondition: IcebergSnapshotPrecondition,
    ) -> Self {
        self.iceberg_expected_snapshot = precondition;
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

    /// Sets the storage-level Iceberg snapshot idempotency token (`goose.idempotency_key`).
    ///
    /// Commits carrying a token that already exists in recent table snapshot history return the
    /// committed snapshot cleanly instead of double-appending.
    pub fn with_iceberg_idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.iceberg_summary_properties
            .insert(Self::ICEBERG_IDEMPOTENCY_KEY.to_owned(), key.into());
        self
    }

    /// Returns the optional storage-level Iceberg snapshot idempotency token, if configured.
    pub fn iceberg_idempotency_key(&self) -> Option<&str> {
        self.iceberg_summary_properties
            .get(Self::ICEBERG_IDEMPOTENCY_KEY)
            .map(String::as_str)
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
    /// Custom snapshot summary key recording a caller-supplied commit idempotency token.
    pub const ICEBERG_IDEMPOTENCY_KEY: &'static str = "goose.idempotency_key";
    pub const MAX_ICEBERG_IDEMPOTENCY_KEY_BYTES: usize = 1024;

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

    pub fn validate_iceberg_expected_snapshot(&self) -> Result<(), IrError> {
        if let IcebergSnapshotPrecondition::RequireSnapshot(id) = self.iceberg_expected_snapshot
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
        if key == Self::ICEBERG_IDEMPOTENCY_KEY
            && (value.trim() != value
                || value.len() > Self::MAX_ICEBERG_IDEMPOTENCY_KEY_BYTES
                || value.chars().any(char::is_control))
        {
            return Err(IrError::invalid_sql(format!(
                "Invalid Iceberg idempotency key value for '{key}'"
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
        if self.iceberg_expected_snapshot.is_checked() {
            if *format != SinkFormat::Iceberg {
                return Err(IrError::invalid_sql(
                    "Option 'expected_snapshot_id' requires FORMAT ICEBERG",
                ));
            }
            self.validate_iceberg_expected_snapshot()?;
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
