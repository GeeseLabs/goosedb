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

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use goose_common::error::IrError;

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
        if ext.eq_ignore_ascii_case("parquet")
            || ext.eq_ignore_ascii_case("parq")
            || ext.eq_ignore_ascii_case("pq")
        {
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
                    "PARTITION BY is unsupported for Goose tables",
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

/// Prior revision of an existing generic table entry in a CAS catalog (`_catalog/tables/`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct CasGenericCatalogBase {
    pub etag: String,
    pub table_uuid: String,
    pub format: String,
    #[rkyv(with = crate::rkyv_ext::UniqueBTreeMap)]
    pub properties: BTreeMap<String, String>,
}

/// Bound CAS catalog publication target for non-Iceberg generic format tables
/// (`_catalog/tables/<ns>/<table>.json`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct CasGenericCatalogWrite {
    pub warehouse: String,
    pub namespace: Vec<String>,
    pub name: String,
    pub base: Option<CasGenericCatalogBase>,
    /// `true` for `INSERT` / `INSERT OVERWRITE` against an existing generic table (enforces
    /// `goose.managed_by` ownership without rewriting the pointer); `false` for `CREATE` /
    /// `CREATE OR REPLACE` (publishes or CAS-replaces the pointer in `_catalog/tables/`).
    pub is_dml_write: bool,
}

/// Bound partition spec and table identity inherited from an existing Iceberg table.
#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct IcebergBaseSpec {
    /// Active spec inherited from an existing table, including an unpartitioned spec.
    pub spec_id: i32,
    /// Identity of the table that supplied the inherited spec.
    pub table_uuid: Box<str>,
}

/// Optimistic concurrency precondition checked against a table's current version at commit.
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
pub enum CommitPrecondition {
    /// No version precondition is checked.
    #[default]
    Unchecked,
    /// Require the table to have no current version (new or empty table).
    RequireEmpty,
    /// Require `current_version == Some(version)`.
    RequireVersion(i64),
}

impl CommitPrecondition {
    pub fn is_checked(self) -> bool {
        !matches!(self, Self::Unchecked)
    }

    pub const fn is_unchecked(&self) -> bool {
        matches!(self, Self::Unchecked)
    }

    pub fn expected_version(self) -> Option<Option<i64>> {
        match self {
            Self::Unchecked => None,
            Self::RequireEmpty => Some(None),
            Self::RequireVersion(id) => Some(Some(id)),
        }
    }

    pub fn from_expected(expected: Option<i64>) -> Self {
        match expected {
            None => Self::RequireEmpty,
            Some(id) => Self::RequireVersion(id),
        }
    }
}

/// Format-neutral commit governance attached to a mutating table write.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CommitGovernance {
    pub write_origin: WriteOriginWire,
    pub expected_version: CommitPrecondition,
    pub commit_properties: BTreeMap<String, String>,
    pub idempotency_key: Option<String>,
}

impl CommitGovernance {
    pub fn idempotency_key(&self) -> Option<&str> {
        self.idempotency_key.as_deref().or_else(|| {
            self.commit_properties
                .get(SinkOptions::IDEMPOTENCY_KEY)
                .map(String::as_str)
        })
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

/// Identity of the writer of a table mutation. Storage checks it against the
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

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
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

impl CsvSinkOptions {
    pub const fn is_default(&self) -> bool {
        self.delimiter == b',' && self.header && self.quote == b'"'
    }

    pub const fn first_non_default_option_name(&self) -> Option<&'static str> {
        if self.delimiter != b',' {
            Some("delimiter")
        } else if !self.header {
            Some("header")
        } else if self.quote != b'"' {
            Some("quote")
        } else {
            None
        }
    }

    pub fn parse_delimiter(raw: &str) -> Result<u8, IrError> {
        let normalized = match raw {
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
        Ok(*byte)
    }

    pub fn parse_quote(raw: &str) -> Result<u8, IrError> {
        let normalized = match raw {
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
        Ok(*byte)
    }

    pub fn parse_header(raw: &str) -> Result<bool, IrError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "true" | "1" => Ok(true),
            "false" | "0" => Ok(false),
            _ => Err(IrError::invalid_sql(
                "Option 'header' expects true or false",
            )),
        }
    }

    pub fn validate(&self) -> Result<(), IrError> {
        if matches!(self.delimiter, b'\n' | b'\r') {
            return Err(IrError::invalid_sql(
                "Option 'delimiter' cannot be a newline",
            ));
        }
        if matches!(self.quote, b'\n' | b'\r') {
            return Err(IrError::invalid_sql("Option 'quote' cannot be a newline"));
        }
        if self.delimiter == self.quote {
            return Err(IrError::invalid_sql(
                "CSV 'delimiter' and 'quote' cannot be the same byte",
            ));
        }
        Ok(())
    }
}

/// Data file format requested for Apache Iceberg writes (`write.format.default`).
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
pub enum IcebergDataFormat {
    #[default]
    Parquet,
    Goose,
}

impl IcebergDataFormat {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Goose => "goose",
        }
    }

    pub fn from_str_name(raw: &str) -> Result<Self, IrError> {
        let trimmed = raw.trim();
        if trimmed.eq_ignore_ascii_case("parquet") {
            Ok(Self::Parquet)
        } else if trimmed.eq_ignore_ascii_case("goose") {
            Ok(Self::Goose)
        } else {
            Err(IrError::invalid_sql(format!(
                "Unsupported Iceberg write.format.default '{trimmed}'; expected 'parquet' or 'goose'"
            )))
        }
    }
}

impl std::fmt::Display for IcebergDataFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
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
    pub cas_generic_catalog: Option<Box<CasGenericCatalogWrite>>,
    /// Complete spec for transformed or renamed fields. Plain identity partitions use
    /// partition_by.
    pub iceberg_partitions: Vec<crate::PartitionConfig>,
    /// Bound partition spec and table identity inherited from an existing Iceberg table.
    pub iceberg_base_spec: Option<Box<IcebergBaseSpec>>,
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
    pub goose_table: Option<Box<str>>,
    /// Iceberg format version when `SinkFormat::Iceberg` (None defaults to v3; supports 2 or 3).
    pub format_version: Option<u8>,
    /// Typed CSV writer settings (`delimiter`, `header`, `quote`) for `SinkFormat::Csv`.
    pub csv: CsvSinkOptions,
    /// Explicitly requested Iceberg data file format (`write.format.default`).
    pub iceberg_data_format: Option<IcebergDataFormat>,
    /// Optimistic concurrency precondition checked at commit.
    pub expected_version: CommitPrecondition,
    /// Custom key/value entries attached to a table commit (for example Iceberg
    /// `snapshot.summary`).
    #[rkyv(with = crate::rkyv_ext::UniqueBTreeMap)]
    pub commit_properties: BTreeMap<String, String>,
    /// Optional caller-supplied commit idempotency token (`goose.idempotency_key`).
    pub idempotency_key: Option<Box<str>>,
    /// Driver-specific options for a registered custom format.
    #[rkyv(with = crate::rkyv_ext::UniqueBTreeMap)]
    pub format_options: BTreeMap<String, String>,
    /// Writer identity checked against `goose.managed_by` ownership on existing or created tables.
    pub write_origin: WriteOriginWire,
    /// Catalog table property updates. A missing value removes the key on replacement.
    #[rkyv(with = crate::rkyv_ext::UniqueBTreeMap)]
    pub table_properties: BTreeMap<String, Option<String>>,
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

    pub fn with_csv_options(mut self, csv: CsvSinkOptions) -> Self {
        self.csv = csv;
        self
    }

    pub fn with_iceberg_data_format(mut self, format: IcebergDataFormat) -> Self {
        self.iceberg_data_format = Some(format);
        self
    }

    /// Moves any legacy `format_options["write.format.default"]` entry emitted by storage readers
    /// into [`Self::iceberg_data_format`] so `format_options` stays reserved for custom formats.
    pub fn normalize_iceberg_write_options(&mut self) -> Result<(), IrError> {
        if let Some(raw) = self.format_options.remove(Self::WRITE_FORMAT_DEFAULT) {
            let parsed = IcebergDataFormat::from_str_name(&raw)?;
            if self.iceberg_data_format.is_none() {
                self.iceberg_data_format = Some(parsed);
            }
        }
        Ok(())
    }

    /// Produces a view carrying `write.format.default` in `format_options` when
    /// [`Self::iceberg_data_format`] is set, for Iceberg table writer entry points that read the
    /// table property key.
    pub fn with_legacy_iceberg_format_option(&self) -> Cow<'_, Self> {
        let Some(format) = self.iceberg_data_format else {
            return Cow::Borrowed(self);
        };
        if self.format_options.contains_key(Self::WRITE_FORMAT_DEFAULT) {
            return Cow::Borrowed(self);
        }
        let mut cloned = self.clone();
        cloned.format_options.insert(
            Self::WRITE_FORMAT_DEFAULT.to_owned(),
            format.as_str().to_owned(),
        );
        Cow::Owned(cloned)
    }

    /// Requires the table's current version to satisfy `precondition` atomically at commit.
    pub fn with_expected_version(mut self, precondition: CommitPrecondition) -> Self {
        self.expected_version = precondition;
        self
    }

    /// Adds a custom key/value property to the commit metadata (such as Iceberg
    /// `snapshot.summary`).
    pub fn with_commit_property(
        mut self,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        let key = key.into();
        let value = value.into();
        if key == Self::IDEMPOTENCY_KEY {
            self.idempotency_key = Some(value.as_str().into());
        }
        self.commit_properties.insert(key, value);
        self
    }

    /// Sets the storage-level commit idempotency token (`goose.idempotency_key`).
    ///
    /// Commits carrying a token that already exists in recent table commit history return the
    /// committed version cleanly instead of double-appending.
    pub fn with_idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into().into_boxed_str());
        self
    }

    /// Returns the optional storage-level commit idempotency token, if configured.
    pub fn idempotency_key(&self) -> Option<&str> {
        self.idempotency_key.as_deref().or_else(|| {
            self.commit_properties
                .get(Self::IDEMPOTENCY_KEY)
                .map(String::as_str)
        })
    }

    /// Returns all commit properties including `goose.idempotency_key` when set.
    pub fn effective_commit_properties(&self) -> BTreeMap<String, String> {
        let mut out = self.commit_properties.clone();
        if let Some(key) = self.idempotency_key.as_deref() {
            out.entry(Self::IDEMPOTENCY_KEY.to_owned())
                .or_insert_with(|| key.to_owned());
        }
        out
    }

    /// Snapshots format-neutral commit governance settings carried by this sink.
    pub fn commit_governance(&self) -> CommitGovernance {
        CommitGovernance {
            write_origin: self.write_origin.clone(),
            expected_version: self.expected_version,
            commit_properties: self.commit_properties.clone(),
            idempotency_key: self.idempotency_key.as_deref().map(str::to_owned),
        }
    }

    /// Identifies the writer for the `goose.managed_by` table ownership check.
    pub fn with_write_origin(mut self, origin: WriteOriginWire) -> Self {
        self.write_origin = origin;
        self
    }

    /// Adds a property applied when creating or replacing a catalog table.
    pub fn with_table_property(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.table_properties.insert(key.into(), Some(value.into()));
        self
    }

    /// Adds properties applied when creating or replacing a catalog table.
    pub fn with_table_properties(
        mut self,
        properties: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        self.table_properties.extend(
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
}
