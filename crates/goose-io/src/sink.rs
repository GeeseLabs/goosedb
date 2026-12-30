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

mod catalog;
mod dataset;
mod driver;
mod hive;
pub(crate) mod lock;
pub(crate) mod memory;
mod outcome;
mod text;
mod wire;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

pub use dataset::discover_parquet_files;
pub use dataset::validate_sample_target;
pub use driver::DriverSinkWriter;
use goose_ir::Schema;
pub use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
pub use goose_ir::SinkWriteMode;
use goose_ir::plan::IcebergTemporalType;
use goose_vector::SinkCommitInfo;
pub(crate) use hive::parse_partition_string_to_scalar;
use hive::partition_columns;
use hive::staged_files_to_iceberg;
use lock::STAGING_DIR_PREFIX;
pub use lock::cleanup_staging_dir;
pub use lock::commit_custom_local_directory;
pub use lock::commit_custom_single_file;
use lock::delete_remote_objects;
use lock::dir_is_empty;
pub(crate) use lock::ensure_directories;
pub(crate) use lock::lock_sink_target;
pub use lock::new_run_id;
pub use lock::open_lock_file;
use lock::remote_single_file_staging_prefix;
pub use lock::staging_dir_for;
pub(crate) use lock::validate_relative_file;
pub(crate) use lock::validate_sink_run_id;
pub(crate) use lock::validate_staging_dir;
pub(crate) use lock::validate_staging_dir_location;
#[cfg(feature = "test-utils")]
pub(crate) use memory::GOOSE_STRIPE_ENCODE_COPIES;
#[cfg(feature = "test-utils")]
pub(crate) use memory::shared_iceberg_write_layout;
pub use outcome::CommitOutcome;
use serde::Deserialize;
use serde::Serialize;
pub use wire::SortFieldWire;
pub use wire::decode_driver_outcomes_json;
pub use wire::decode_sink_commit_summary_json;
pub use wire::encode_driver_outcomes_json;
pub use wire::encode_sink_commit_summary_json;

use crate::IoError;
use crate::TextCompression;
use crate::adaptive_encoder::AdaptiveEncoderConfig;
use crate::adaptive_encoder::ParquetEncodeReport;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::glob_hive::absolute_local_path;
use crate::goose_db::GooseWriteOptions;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::WRITE_FORMAT_DEFAULT;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::writer::DEFAULT_ICEBERG_FORMAT_VERSION;
use crate::iceberg::writer::IcebergTableWriter;
use crate::iceberg::writer::ParquetFooterStats;
use crate::iceberg::writer::resolve_iceberg_write_layout_location;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::redact_uri;

const DEFAULT_MAX_FILE_SIZE_BYTES: u64 = 128 * 1024 * 1024;

fn default_format_version() -> u8 {
    DEFAULT_ICEBERG_FORMAT_VERSION
}

mod optional_schema_serde {
    use goose_ir::Schema;

    use crate::stage_scan::WireSchema;

    pub(super) fn serialize<S: serde::Serializer>(
        value: &Option<Schema>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            None => serializer.serialize_none(),
            Some(schema) => serde::Serialize::serialize(&WireSchema::from(schema), serializer),
        }
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Schema>, D::Error> {
        <Option<WireSchema> as serde::Deserialize>::deserialize(deserializer)?
            .map(|wire| wire.into_ir().map_err(serde::de::Error::custom))
            .transpose()
    }
}

/// A local driver may borrow the publication lock only during its commit callback.
#[derive(Clone, Debug)]
pub struct SinkLockToken(std::sync::Weak<parking_lot::Mutex<lock::SinkTargetLock>>);

/// Configuration for sharded streaming writes and atomic commit.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SinkConfig {
    pub target_path: PathBuf,
    #[serde(default)]
    pub table_name: Option<String>,
    /// Directory aliases established by the coordinator for anonymous native COPY.
    #[serde(skip)]
    pub goose_aliases: Option<Arc<[String]>>,
    #[serde(with = "wire::sink_format_serde")]
    pub format: SinkFormat,
    #[serde(with = "wire::sink_write_mode_serde")]
    pub write_mode: SinkWriteMode,
    pub partition_by: Vec<String>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        with = "crate::iceberg::partition::serde_fields"
    )]
    pub iceberg_partitions: Vec<goose_ir::PartitionConfig>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "wire::base_spec"
    )]
    pub iceberg_base_spec: Option<goose_ir::IcebergBaseSpec>,
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        with = "wire::temporal_columns"
    )]
    pub iceberg_temporal_columns: BTreeMap<String, IcebergTemporalType>,
    #[serde(
        default,
        alias = "iceberg_expected_snapshot",
        skip_serializing_if = "goose_ir::CommitPrecondition::is_unchecked",
        with = "wire::expected_version"
    )]
    pub expected_version: goose_ir::CommitPrecondition,
    #[serde(
        default,
        alias = "iceberg_summary_properties",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub commit_properties: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    /// Writer identity checked against `goose.managed_by` ownership on existing or created tables.
    #[serde(
        default,
        skip_serializing_if = "goose_ir::WriteOriginWire::is_adhoc",
        with = "crate::governance::WriteOriginDef"
    )]
    pub write_origin: goose_ir::WriteOriginWire,
    /// Properties applied when creating or replacing a catalog table.
    #[serde(
        default,
        alias = "iceberg_table_properties",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub table_properties: BTreeMap<String, Option<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sort_order: Vec<SortFieldWire>,
    pub max_file_size_bytes: u64,
    pub encoder: AdaptiveEncoderConfig,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::goose_db::write::write_options_serde"
    )]
    pub goose_options: Option<GooseWriteOptions>,
    /// Whether the SQL statement bound an explicit `LOCATION` path that must stay in place.
    #[serde(default)]
    pub explicit_location: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "wire::iceberg_catalog_serde"
    )]
    pub iceberg_catalog: Option<goose_ir::plan::IcebergCatalogWrite>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "wire::cas_generic_catalog_serde"
    )]
    pub cas_generic_catalog: Option<goose_ir::CasGenericCatalogWrite>,
    /// Apache Iceberg table format version (default `3`, also supports `2`).
    #[serde(default = "default_format_version")]
    pub format_version: u8,
    /// Optional scoped storage credentials for remote object-storage sinks.
    #[serde(skip)]
    pub credentials: StorageCredentials,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub custom_options: BTreeMap<String, String>,
    /// Optional catalog-declared schema that locks column types during text append validation.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "optional_schema_serde"
    )]
    pub declared_schema: Option<Schema>,
    #[serde(skip)]
    pub format_registry: Option<Arc<crate::FormatRegistry>>,
    #[serde(skip)]
    pub publication_lock: Option<SinkLockToken>,
}

impl SinkConfig {
    pub fn new(target_path: impl Into<PathBuf>) -> Self {
        Self {
            target_path: target_path.into(),
            table_name: None,
            goose_aliases: None,
            format: SinkFormat::Parquet,
            write_mode: SinkWriteMode::Overwrite,
            partition_by: Vec::new(),
            iceberg_partitions: Vec::new(),
            iceberg_base_spec: None,
            iceberg_temporal_columns: BTreeMap::new(),
            expected_version: goose_ir::CommitPrecondition::Unchecked,
            commit_properties: BTreeMap::new(),
            idempotency_key: None,
            write_origin: goose_ir::WriteOriginWire::Adhoc,
            table_properties: BTreeMap::new(),
            sort_order: Vec::new(),
            max_file_size_bytes: DEFAULT_MAX_FILE_SIZE_BYTES,
            encoder: AdaptiveEncoderConfig::default(),
            goose_options: None,
            explicit_location: false,
            iceberg_catalog: None,
            cas_generic_catalog: None,
            format_version: DEFAULT_ICEBERG_FORMAT_VERSION,
            credentials: StorageCredentials::default(),
            custom_options: BTreeMap::new(),
            declared_schema: None,
            format_registry: None,
            publication_lock: None,
        }
    }

    pub fn custom_driver(&self) -> Option<&str> {
        self.format.custom_driver()
    }

    pub(super) fn iceberg_write_options(&self) -> goose_ir::SinkOptions {
        let mut options = self
            .encoder
            .to_sink_options()
            .with_format_version(self.format_version)
            .with_max_file_size_bytes(self.max_file_size_bytes);
        options.page_rows = self.goose_options.as_ref().and_then(|g| g.page_rows);
        options
            .iceberg_partitions
            .clone_from(&self.iceberg_partitions);
        options.iceberg_base_spec = self.iceberg_base_spec.clone().map(Box::new);
        options
            .iceberg_temporal_columns
            .clone_from(&self.iceberg_temporal_columns);
        options.expected_version = self.expected_version;
        options
            .commit_properties
            .clone_from(&self.commit_properties);
        options.idempotency_key = self.idempotency_key.as_deref().map(Into::into);
        options.sort_order = self.sort_order.iter().map(|k| k.0.clone()).collect();
        options.write_origin.clone_from(&self.write_origin);
        options.table_properties.clone_from(&self.table_properties);
        options.explicit_location = self.explicit_location;
        options.iceberg_catalog = self.iceberg_catalog.clone().map(Box::new);
        options.cas_generic_catalog = self.cas_generic_catalog.clone().map(Box::new);
        if let Some(value) = self.custom_options.get(WRITE_FORMAT_DEFAULT) {
            options
                .format_options
                .insert(WRITE_FORMAT_DEFAULT.to_owned(), value.clone());
        }
        options
    }

    /// Writes Apache Iceberg data files in `format` and records it as the table's
    /// `write.format.default`. Without this request a write follows the table's property,
    /// and a new table writes Parquet.
    pub fn with_iceberg_data_format(mut self, format: IcebergDataFormat) -> Self {
        self.custom_options.insert(
            WRITE_FORMAT_DEFAULT.to_owned(),
            format.property_value().to_owned(),
        );
        self
    }

    /// Requires the table's current version to satisfy `precondition` atomically at commit.
    pub fn with_expected_version(mut self, precondition: goose_ir::CommitPrecondition) -> Self {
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
        if key == crate::governance::IDEMPOTENCY_KEY {
            self.idempotency_key = Some(value.clone());
        }
        self.commit_properties.insert(key, value);
        self
    }

    /// Sets the storage-level commit idempotency token (`goose.idempotency_key`).
    pub fn with_idempotency_key(mut self, key: impl Into<String>) -> Self {
        self.idempotency_key = Some(key.into());
        self
    }

    /// The Iceberg data file format this write requested explicitly, if any.
    pub(super) fn requested_iceberg_data_format(
        &self,
    ) -> exn::Result<Option<IcebergDataFormat>, IoError> {
        if self.format != SinkFormat::Iceberg || self.is_custom() {
            return Ok(None);
        }
        self.custom_options
            .get(WRITE_FORMAT_DEFAULT)
            .map(|value| IcebergDataFormat::parse(value))
            .transpose()
    }

    pub(super) fn validate_write_options(&self, schema: &Schema) -> exn::Result<(), IoError> {
        let governance_opts = self.iceberg_write_options();
        governance_opts
            .validate_format_options_for_table(self.table_name.as_deref(), &self.format)
            .map_err(|e| IoError::invalid_sql(e.to_string()))?;
        match self.format {
            SinkFormat::Goose => self.goose_write_options().validate_for_schema(schema),
            SinkFormat::Iceberg => {
                match self.requested_iceberg_data_format()? {
                    Some(IcebergDataFormat::Goose) => {
                        self.goose_write_options().validate_for_schema(schema)
                    }
                    Some(IcebergDataFormat::Parquet) => self.encoder.validate_for_schema(schema),
                    None => {
                        let loc = self.target_location();
                        if !is_remote_uri(&loc) {
                            let effective =
                                crate::iceberg::writer::resolve_existing_iceberg_write_format(
                                    &loc,
                                    &self.credentials,
                                    self.iceberg_catalog.as_ref(),
                                )?
                                .unwrap_or(IcebergDataFormat::Parquet);
                            return match effective {
                                IcebergDataFormat::Goose => {
                                    self.goose_write_options().validate_for_schema(schema)
                                }
                                IcebergDataFormat::Parquet => {
                                    self.encoder.validate_for_schema(schema)
                                }
                            };
                        }
                        // For remote URIs, avoid network I/O when options are valid for Parquet or
                        // invalid for both formats (e.g. unknown column names before connecting).
                        match self.encoder.validate_for_schema(schema) {
                            Ok(()) => Ok(()),
                            Err(pq_err) => {
                                if self
                                    .goose_write_options()
                                    .validate_for_schema(schema)
                                    .is_err()
                                {
                                    return Err(pq_err);
                                }
                                let effective =
                                    crate::iceberg::writer::resolve_existing_iceberg_write_format(
                                        &loc,
                                        &self.credentials,
                                        self.iceberg_catalog.as_ref(),
                                    )?
                                    .unwrap_or(IcebergDataFormat::Parquet);
                                match effective {
                                    IcebergDataFormat::Goose => Ok(()),
                                    IcebergDataFormat::Parquet => Err(pq_err),
                                }
                            }
                        }
                    }
                }
            }
            SinkFormat::Parquet => self.encoder.validate_for_schema(schema),
            _ => Ok(()),
        }
    }

    pub(crate) fn goose_write_options(&self) -> GooseWriteOptions {
        self.goose_options.clone().unwrap_or_else(|| {
            let options = goose_ir::SinkOptions {
                // Native writers use their own default stripe and column chunk sizes.
                target_row_group_bytes: None,
                target_column_chunk_bytes: None,
                ..self.encoder.to_sink_options()
            };
            GooseWriteOptions::from_sink_options(&options)
        })
    }

    pub fn with_credentials(mut self, credentials: StorageCredentials) -> Self {
        self.credentials = credentials;
        self
    }

    pub fn with_custom_driver(mut self, driver: impl Into<String>) -> Self {
        let driver = driver.into().trim().to_ascii_lowercase();
        self.format = SinkFormat::Custom(Arc::from(driver));
        self
    }

    pub fn with_custom_options(mut self, options: BTreeMap<String, String>) -> Self {
        self.custom_options = options;
        self
    }

    pub fn with_format_registry(mut self, registry: Arc<crate::FormatRegistry>) -> Self {
        self.format_registry = Some(registry);
        self
    }

    fn is_custom(&self) -> bool {
        matches!(self.format, SinkFormat::Custom(_))
    }

    fn validate_dataset_target(&self, location: &str) -> exn::Result<(), IoError> {
        crate::location::validate_write_ancestors(
            location,
            &self.credentials,
            self.write_mode,
            self.is_single_file_target(),
        )
    }

    pub(super) fn check_target_write(&self, location: &str) -> exn::Result<(), IoError> {
        let remote = is_remote_uri(location);
        let policy = self.credentials.location_policy();
        if self.is_custom() || !remote {
            policy.check_write_path(location)?;
        }
        if !remote {
            policy.check_contained_write_path(&absolute_local_path(location)?)?;
        }
        Ok(())
    }

    fn lookup_custom_driver(&self) -> Option<Arc<dyn crate::FormatDriver>> {
        let name = self.format.custom_driver()?;
        match &self.format_registry {
            Some(registry) => registry.resolve(name),
            None => crate::IoGlobalContext::current()
                .format_registry()
                .get(name),
        }
    }

    pub(super) fn resolve_custom_driver(
        &self,
    ) -> exn::Result<Option<Arc<dyn crate::FormatDriver>>, IoError> {
        if !self.is_custom() {
            return Ok(None);
        }
        let driver = self
            .lookup_custom_driver()
            .ok_or_else(|| IoError::invalid_sql("Custom sink format driver is not registered"))?;
        if !crate::format_spi::legal_extension(driver.sink_file_extension()) {
            exn::bail!(IoError::invalid_sql("Invalid custom sink file extension"));
        }
        Ok(Some(driver))
    }

    pub fn target_location(&self) -> String {
        self.target_path.to_string_lossy().into_owned()
    }

    pub fn is_single_parquet_file(&self) -> bool {
        let loc = self.target_location();
        self.format == SinkFormat::Parquet
            && std::path::Path::new(loc.trim_end_matches('/'))
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| crate::dataset_layout::matches_dataset_extension(e, "parquet"))
    }

    pub fn is_single_file_target(&self) -> bool {
        let loc = self.target_location();
        if let Some(driver) = self.lookup_custom_driver() {
            return driver.is_single_file_sink_target(&loc);
        }
        let ext = std::path::Path::new(loc.trim_end_matches('/'))
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or("");
        match self.format {
            SinkFormat::Parquet => crate::dataset_layout::matches_dataset_extension(ext, "parquet"),
            SinkFormat::Jsonl | SinkFormat::Csv => self.text_file_compression().is_some(),
            SinkFormat::Goose => ext.eq_ignore_ascii_case("goose"),
            SinkFormat::Iceberg | SinkFormat::Memory | SinkFormat::Custom(_) => false,
        }
    }

    // Recognize the format and optional compression together. A directory
    // whose name happens to end in .gz must still produce ordinary parts.
    pub(super) fn text_file_compression(&self) -> Option<TextCompression> {
        let loc = self.target_path.to_string_lossy();
        let (stem, compression) = TextCompression::location(loc.trim_end_matches('/'));
        let ext = stem.rsplit('.').next()?;
        let matches = match self.format {
            SinkFormat::Jsonl => {
                ext.eq_ignore_ascii_case("jsonl") || ext.eq_ignore_ascii_case("ndjson")
            }
            SinkFormat::Csv => ext.eq_ignore_ascii_case("csv"),
            _ => false,
        };
        matches.then_some(compression)
    }

    pub(super) fn csv_write_options(&self) -> exn::Result<goose_ir::plan::CsvSinkOptions, IoError> {
        if self.format != SinkFormat::Csv || self.custom_options.is_empty() {
            return Ok(goose_ir::plan::CsvSinkOptions::default());
        }
        goose_ir::SinkOptions::parse_csv_write_options(&self.custom_options)
            .map_err(|e| IoError::invalid_sql(e.to_string()).into())
    }

    pub fn is_text_format(&self) -> bool {
        matches!(self.format, SinkFormat::Jsonl | SinkFormat::Csv)
    }

    pub(super) fn part_file_extension(&self) -> &'static str {
        match self.format {
            SinkFormat::Parquet | SinkFormat::Iceberg => "parquet",
            SinkFormat::Jsonl => match self.text_file_compression().unwrap_or_default() {
                TextCompression::Gzip => "jsonl.gz",
                TextCompression::Zstd => "jsonl.zst",
                TextCompression::None => "jsonl",
            },
            SinkFormat::Csv => match self.text_file_compression().unwrap_or_default() {
                TextCompression::Gzip => "csv.gz",
                TextCompression::Zstd => "csv.zst",
                TextCompression::None => "csv",
            },
            SinkFormat::Goose => "goose",
            SinkFormat::Memory => "memory",
            SinkFormat::Custom(_) => "data",
        }
    }
}

/// A single data file staged in a temporary run directory before atomic commit.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StagedDataFile {
    pub staged_path: PathBuf,
    pub relative_path: String,
    pub partition_values: Vec<(String, Option<String>)>,
    pub rows_written: u64,
    pub bytes_written: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encode_report: Option<ParquetEncodeReport>,
    /// Set when a remote worker has already uploaded this file directly to remote object storage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_uri: Option<String>,
    /// Precomputed Iceberg Parquet footer stats calculated on the worker before deleting its local
    /// temporary file, avoiding any Coordinator read from local `/tmp`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iceberg_footer_stats: Option<ParquetFooterStats>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_meta_json: Option<String>,
}

/// Output of one lock-free `DriverSinkWriter` shard.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DriverSinkOutcome {
    pub worker_id: usize,
    pub driver_id: usize,
    pub staging_dir: PathBuf,
    pub staged_files: Vec<StagedDataFile>,
    pub rows_written: u64,
    pub bytes_written: u64,
    pub encode_reports: Vec<ParquetEncodeReport>,
    /// Layout decision applied while staging append parts, re-verified under commit validation
    /// so a concurrent layout change fails closed instead of publishing mismatched files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staged_layout: Option<crate::dataset_layout::AppendSchemaDecision>,
}

/// Summary returned after `commit_sink` atomically publishes all staged files.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SinkCommitSummary {
    pub target_path: PathBuf,
    #[serde(with = "wire::sink_format_serde")]
    pub format: SinkFormat,
    #[serde(with = "wire::sink_write_mode_serde")]
    pub write_mode: SinkWriteMode,
    pub rows_written: u64,
    pub files_written: u64,
    pub bytes_written: u64,
    pub output_files: Vec<PathBuf>,
    pub snapshot_id: Option<i64>,
    pub format_version: Option<u8>,
    pub encode_reports: Vec<ParquetEncodeReport>,
}

// Resolve the staging sibling and the destination in the same session directory.
// Path validation in check_target_write reports resolution errors before any writes.
fn sink_target(location: &str) -> PathBuf {
    if !location.contains("://")
        && Path::new(location).is_relative()
        && let Ok(path) = absolute_local_path(location)
    {
        return path;
    }
    PathBuf::from(location)
}

pub fn staging_dir_for_location(location: &str, run_id: &str) -> PathBuf {
    staging_dir_for(&sink_target(location), run_id)
}

/// Converts a pure-IR [`SinkSpec`] into a [`SinkConfig`].
pub fn sink_spec_to_config(spec: &SinkSpec) -> SinkConfig {
    let mut cfg = SinkConfig::new(sink_target(&spec.target_path));
    cfg.expected_version = spec.options.expected_version;
    cfg.commit_properties
        .clone_from(&spec.options.commit_properties);
    cfg.idempotency_key = spec.options.idempotency_key.as_deref().map(str::to_owned);
    cfg.write_origin.clone_from(&spec.options.write_origin);
    cfg.table_properties
        .clone_from(&spec.options.table_properties);
    match &spec.format {
        SinkFormat::Iceberg => {
            cfg.iceberg_partitions
                .clone_from(&spec.options.iceberg_partitions);
            cfg.iceberg_base_spec = spec.options.iceberg_base_spec.as_deref().cloned();
            cfg.iceberg_temporal_columns
                .clone_from(&spec.options.iceberg_temporal_columns);
            cfg.custom_options.clone_from(&spec.options.format_options);
        }
        SinkFormat::Csv | SinkFormat::Custom(_) => {
            cfg.custom_options.clone_from(&spec.options.format_options);
        }
        SinkFormat::Parquet | SinkFormat::Jsonl | SinkFormat::Goose | SinkFormat::Memory => {}
    }
    cfg.format = spec.format.clone();
    cfg.write_mode = spec.write_mode;
    cfg.table_name = spec
        .options
        .goose_table
        .as_deref()
        .map(str::to_owned)
        .or_else(|| spec.table_name.clone());
    cfg.explicit_location = spec.options.explicit_location;
    cfg.iceberg_catalog = spec.options.iceberg_catalog.as_deref().cloned();
    cfg.cas_generic_catalog = spec.options.cas_generic_catalog.as_deref().cloned();
    cfg.partition_by = spec.partition_by.clone();
    if let Some(max_bytes) = spec.options.max_file_size_bytes {
        cfg.max_file_size_bytes = max_bytes;
    }
    cfg.format_version = spec.options.effective_iceberg_format_version();
    if matches!(cfg.format, SinkFormat::Goose | SinkFormat::Iceberg) {
        cfg.goose_options = Some(GooseWriteOptions::from_sink_options(&spec.options));
    }

    cfg.sort_order = spec
        .options
        .sort_order
        .iter()
        .cloned()
        .map(SortFieldWire)
        .collect();
    cfg.encoder = AdaptiveEncoderConfig::from_sink_options(&spec.options);
    cfg
}

fn reported_sink_path(path: &Path) -> String {
    let path = path.to_string_lossy();
    if is_remote_uri(&path) {
        crate::redact_uri(&path)
    } else {
        path.into_owned()
    }
}

impl SinkCommitSummary {
    pub fn custom_driver(&self) -> Option<&str> {
        self.format.custom_driver()
    }

    pub fn aggregated_encode_report(&self, wall_ms: f64) -> Option<ParquetEncodeReport> {
        let first = self.encode_reports.first()?;
        if self.encode_reports.len() == 1 {
            return Some(first.clone());
        }
        let mut total_rows = 0u64;
        let mut total_uncomp = 0u64;
        let mut total_bytes = 0u64;
        let mut sum_encode_ms = 0.0f64;
        for rep in &self.encode_reports {
            total_rows = total_rows.saturating_add(rep.rows_written);
            total_uncomp = total_uncomp.saturating_add(rep.uncompressed_estimate_bytes);
            total_bytes = total_bytes.saturating_add(rep.bytes_written);
            sum_encode_ms += rep.encode_time_ms;
        }
        let compression_ratio = if total_bytes > 0 {
            total_uncomp as f64 / total_bytes as f64
        } else {
            1.0
        };
        let effective_secs = (wall_ms / 1000.0)
            .max(sum_encode_ms / 1000.0 / self.encode_reports.len().max(1) as f64);
        let throughput_mb_s = if effective_secs > 0.0 {
            (total_uncomp as f64 / (1024.0 * 1024.0)) / effective_secs
        } else {
            first.throughput_mb_s
        };
        Some(ParquetEncodeReport {
            profile: first.profile,
            chosen_row_group_rows: first.chosen_row_group_rows,
            sample_rows_analyzed: first.sample_rows_analyzed,
            rows_written: total_rows,
            uncompressed_estimate_bytes: total_uncomp,
            bytes_written: total_bytes,
            compression_ratio,
            encode_time_ms: wall_ms.max(first.encode_time_ms),
            throughput_mb_s,
            columns: first.columns.clone(),
            column_profiles: first.column_profiles.clone(),
        })
    }

    fn redact_locations(mut self) -> Self {
        for path in std::iter::once(&mut self.target_path).chain(&mut self.output_files) {
            let value = path.to_string_lossy();
            if is_remote_uri(&value) {
                *path = PathBuf::from(crate::redact_uri(&value));
            }
        }
        self
    }

    /// Converts this summary into a serde-free [`SinkCommitInfo`] carrying `self` in `payload`.
    pub fn to_commit_info(&self) -> SinkCommitInfo {
        let detail_summary = self
            .encode_reports
            .first()
            .filter(|rep| !rep.columns.is_empty())
            .map(|rep| {
                let mut out = format!(
                    "Adaptive Encoder [profile={}, rg_rows={}, ratio={:.2}x, throughput={:.1} MB/s]:\n",
                    rep.profile.as_str(),
                    rep.chosen_row_group_rows,
                    rep.compression_ratio,
                    rep.throughput_mb_s
                );
                for col in &rep.columns {
                    out.push_str(&format!(
                        "  - {} ({}): enc={}, dict={}, codec={}, page={}B ({})\n",
                        col.column,
                        col.data_type,
                        col.encoding,
                        col.dictionary_enabled,
                        col.compression,
                        col.data_page_size_limit,
                        col.reason
                    ));
                }
                out
            });
        SinkCommitInfo {
            target_path: reported_sink_path(&self.target_path),
            format: self.format.clone(),
            write_mode: self.write_mode,
            rows_written: self.rows_written,
            files_written: self.files_written,
            bytes_written: self.bytes_written,
            output_files: self
                .output_files
                .iter()
                .map(|p| reported_sink_path(p))
                .collect(),
            snapshot_id: self.snapshot_id,
            format_version: self.format_version,
            detail_summary,
            payload: Some(Arc::new(self.clone().redact_locations())),
        }
    }

    /// Borrows the rich [`SinkCommitSummary`] attached to a [`SinkCommitInfo`], if present.
    pub fn from_commit_info_ref(info: &SinkCommitInfo) -> Option<&Self> {
        info.payload_as::<Self>()
    }

    /// Reconstructs a [`SinkCommitSummary`] from a [`SinkCommitInfo`].
    pub fn from_commit_info(info: &SinkCommitInfo) -> Self {
        if let Some(summary) = Self::from_commit_info_ref(info) {
            return summary.clone().redact_locations();
        }
        Self {
            target_path: PathBuf::from(&info.target_path),
            format: info.format.clone(),
            write_mode: info.write_mode,
            rows_written: info.rows_written,
            files_written: info.files_written,
            bytes_written: info.bytes_written,
            output_files: info.output_files.iter().map(PathBuf::from).collect(),
            snapshot_id: info.snapshot_id,
            format_version: info.format_version,
            encode_reports: Vec::new(),
        }
        .redact_locations()
    }
}

/// Pre-validates a remote object-storage sink on the coordinator before launching workers so
/// conflicts and schema mismatches fail fast before any worker uploads objects.
pub fn prepare_remote_sink(config: &SinkConfig, schema: &Schema) -> exn::Result<(), IoError> {
    let target_loc = config.target_location();
    config.check_target_write(&target_loc)?;
    if config.is_custom() {
        let driver = config
            .resolve_custom_driver()?
            .expect("custom sink driver checked");
        validate_partition_columns(config, schema)?;
        if config.is_single_file_target() && !config.partition_by.is_empty() {
            exn::bail!(IoError::invalid_sql(
                "Cannot partition a single-file custom sink"
            ));
        }
        config.validate_dataset_target(&target_loc)?;
        if is_remote_uri(&target_loc) {
            return driver.prepare_remote_sink(config, schema);
        }
        return Ok(());
    }
    config.validate_write_options(schema)?;
    validate_partition_columns(config, schema)?;
    config.validate_dataset_target(&target_loc)?;
    if config.is_single_file_target() && config.write_mode == SinkWriteMode::Append {
        let suffix = if config.format == SinkFormat::Parquet {
            "; use a directory target or Iceberg format"
        } else {
            "; use a directory target"
        };
        exn::bail!(IoError::data_corruption(format!(
            "Cannot APPEND to a single .{} file{suffix}",
            config.part_file_extension()
        )));
    }
    if let Some(cas) = &config.cas_generic_catalog {
        let catalog = crate::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
            &cas.warehouse,
            config.credentials.clone(),
        )?;
        catalog.preflight_generic_sink(cas, &config.table_properties, &config.write_origin)?;
        catalog.check_no_local_symlinks(&target_loc)?;
        if let Some(next) = config.versioned_target(&new_run_id()) {
            // The write goes to a new directory. Only catalog-owned current files will be removed.
            catalog.check_no_local_symlinks(&next)?;
            if let Some(current) = catalog.load_generic_table(&cas.namespace, &cas.name)? {
                let location = crate::StorageLocation::parse(&current.pointer.location)?;
                if crate::iceberg::s3_cas_catalog::pointer_has_managed_location(
                    &current.pointer.properties,
                ) && catalog::catalog_owned_location(cas, location.as_str()).is_some()
                {
                    catalog.check_no_local_symlinks(&current.pointer.location)?;
                    crate::validate_dataset_ancestors(location.as_str(), &config.credentials)?;
                    crate::location::DatasetInventory::validate(
                        location.as_str(),
                        &current.pointer.format,
                        &config.credentials,
                    )?;
                }
            }
            return Ok(());
        }
    }
    if !is_remote_uri(&target_loc) {
        return Ok(());
    }
    if config.is_single_file_target() && !config.partition_by.is_empty() {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Cannot use PARTITION BY with a single {} file target; use a directory path",
            config.part_file_extension()
        ))));
    }
    let trimmed = target_loc.trim_end_matches('/');
    let store = OpenDalObjectStore::from_uri(trimmed, config.credentials.clone())?;
    match config.format {
        SinkFormat::Parquet | SinkFormat::Goose | SinkFormat::Jsonl | SinkFormat::Csv => {
            dataset::prepare_remote(config, schema, &store, trimmed)?
        }
        SinkFormat::Iceberg => {
            let write_options = config.iceberg_write_options();
            if config.iceberg_catalog.is_none()
                && config.write_mode == SinkWriteMode::ErrorIfExists
                && let Some((_, _, existing_meta)) =
                    find_latest_metadata_location_in_store(&store, trimmed)?
                && !crate::iceberg::writer::preflight_idempotent_replay(
                    &existing_meta,
                    trimmed,
                    &write_options,
                )?
            {
                return Err(exn::Exn::new(IoError::cas_conflict(format!(
                    "Iceberg table already exists at '{}'",
                    redact_uri(trimmed)
                ))));
            }
            if config.expected_version.is_checked() {
                crate::iceberg::writer::preflight_expected_snapshot_id(
                    trimmed,
                    &store,
                    &write_options,
                    &config.credentials,
                )?;
            }
            if config.write_mode == SinkWriteMode::Append || config.iceberg_base_spec.is_some() {
                resolve_iceberg_write_layout_location(
                    trimmed,
                    schema,
                    config.write_mode,
                    &config.credentials,
                    config.requested_iceberg_data_format()?,
                    &write_options,
                )?;
            }
        }
        SinkFormat::Memory => exn::bail!(IoError::invalid_sql("Memory sink requires a session")),
        SinkFormat::Custom(_) => exn::bail!(IoError::internal("Missing custom sink driver")),
    }
    Ok(())
}

/// Best-effort cleanup of remote staged objects written by workers for an aborted or cancelled
/// sink run before commit.
pub fn cleanup_aborted_remote_sink(config: &SinkConfig, run_id: &str) {
    let target_loc = config.write_location(run_id);
    if !is_remote_uri(&target_loc)
        || validate_sink_run_id(run_id).is_err()
        || config
            .credentials
            .location_policy()
            .check_write_path(&target_loc)
            .is_err()
    {
        return;
    }
    if let Ok(Some(driver)) = config.resolve_custom_driver() {
        // Cleanup hooks are best-effort and may run while a driver panic unwinds.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            driver.cleanup_aborted_remote_sink(config, run_id);
        }));
    }
    sweep_uncommitted_remote_run_objects(config, run_id, &BTreeSet::new());
}

fn sweep_uncommitted_remote_run_objects(
    config: &SinkConfig,
    run_id: &str,
    committed_uris: &BTreeSet<String>,
) {
    let target_loc = config.write_location(run_id);
    if validate_sink_run_id(run_id).is_err()
        || config
            .credentials
            .location_policy()
            .check_write_path(&target_loc)
            .is_err()
    {
        return;
    }
    let Ok(target_loc) = crate::canonicalize_remote_uri(&target_loc) else {
        return;
    };
    let trimmed = target_loc.trim_end_matches('/');
    let part_prefix = format!("part-{run_id}-");
    let (scope, recursive, key_prefix, check_part_name) = match &config.format {
        SinkFormat::Memory => return,
        SinkFormat::Iceberg => {
            let prefix = child_uri(trimmed, &format!("data/staged-{run_id}"));
            if crate::IoGlobalContext::current().take_uncertain_uploads(&prefix) {
                return;
            }
            (prefix.clone(), true, format!("{prefix}/"), false)
        }
        _ if {
            let ctx = crate::IoGlobalContext::current();
            ctx.has_uncertain_uploads(&catalog::uncertain_run_marker(trimmed, run_id))
                || ctx.has_uncertain_uploads(trimmed)
        } =>
        {
            return;
        }
        _ if config.is_single_file_target() => {
            let Ok(prefix) = remote_single_file_staging_prefix(trimmed, run_id) else {
                return;
            };
            let (parent, _) = prefix
                .rsplit_once('/')
                .expect("staging prefix has a parent");
            (parent.to_owned(), false, prefix, true)
        }
        _ => (trimmed.to_owned(), true, format!("{trimmed}/"), true),
    };
    let Ok(store) = OpenDalObjectStore::from_uri(trimmed, config.credentials.clone()) else {
        return;
    };
    let st = store.clone();
    let scope_c = scope.clone();
    let Ok(entries) =
        crate::object_store::run_cleanup_io(
            async move { st.list_entries(&scope_c, recursive).await },
        )
    else {
        return;
    };
    let uncommitted: Vec<String> = entries
        .into_iter()
        .filter(|entry| {
            !entry.is_dir
                && entry.uri.strip_prefix(&key_prefix).is_some_and(|key| {
                    !check_part_name
                        || key
                            .rsplit('/')
                            .next()
                            .is_some_and(|name| matches_sink_run_part(name, &part_prefix))
                })
                && !committed_uris.contains(&entry.uri)
                && config
                    .credentials
                    .location_policy()
                    .check_write_path(&entry.uri)
                    .is_ok()
        })
        .map(|entry| entry.uri)
        .collect();
    let _ = delete_remote_objects(&store, &uncommitted, true);
}

fn matches_sink_run_part(name: &str, part_prefix: &str) -> bool {
    let Some(suffix) = name.strip_prefix(part_prefix) else {
        return false;
    };
    let digits = |value: &str| !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit());
    let Some((worker, rest)) = suffix
        .strip_prefix('w')
        .and_then(crate::dataset_layout::split_writer_shard)
    else {
        return false;
    };
    let Some((driver, file)) = rest.split_once('-') else {
        return false;
    };
    digits(worker)
        && digits(driver)
        && file
            .split_once('.')
            .is_some_and(|(sequence, _)| digits(sequence))
}

// =============================================================================
// Atomic Commit Engine (Parquet Single-File / Directory / Hive / Iceberg v2)
// =============================================================================

/// Atomically commits staged files from all driver shards to `config.target_path`.
///
/// Guarantees staging directories referenced by `outcomes` are cleaned up on both
/// success and error so no `.goose-tmp-*` directories leak on failure.
pub fn commit_sink(
    config: &SinkConfig,
    schema: &Schema,
    outcomes: Vec<DriverSinkOutcome>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let raw_location = config.target_location();
    let remote = is_remote_uri(&raw_location);
    let mut cleanup = SinkCommitCleanup {
        target_location: raw_location.clone(),
        remote,
        published_location: None,
        remote_abort: None,
        staging_dirs: BTreeSet::new(),
    };
    config.check_target_write(&raw_location)?;
    let target_loc = if remote {
        crate::canonicalize_remote_uri(&raw_location)?
    } else {
        raw_location
    };
    cleanup.target_location.clone_from(&target_loc);
    cleanup.staging_dirs = outcomes
        .iter()
        .map(|outcome| &outcome.staging_dir)
        .filter(|dir| validate_staging_dir_location(&target_loc, dir).is_ok())
        .cloned()
        .collect();
    let mut committed_uris = BTreeSet::new();
    if remote {
        committed_uris.extend(outcomes.iter().flat_map(|outcome| {
            outcome
                .staged_files
                .iter()
                .filter_map(|file| file.remote_uri.clone())
        }));
    }
    if !config.is_custom() {
        config.validate_write_options(schema)?;
    }
    let generic = match &config.cas_generic_catalog {
        Some(cas) => {
            let catalog = crate::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open(
                &cas.warehouse,
                config.credentials.clone(),
            )?;
            catalog.preflight_generic_sink(cas, &config.table_properties, &config.write_origin)?;
            Some((cas, catalog))
        }
        None => None,
    };
    if remote {
        cleanup.remote_abort = Some(config);
        config.validate_dataset_target(&target_loc)?;
        cleanup.remote_abort = None;
    }
    let summary = if let Some((cas, catalog)) = &generic {
        let sink = catalog::GenericCatalogSink {
            config,
            cas,
            catalog,
            schema,
            target: &target_loc,
            run_ids: cleanup
                .staging_dirs
                .iter()
                .filter_map(|dir| staging_run_id(dir).map(str::to_owned))
                .collect(),
        };
        match sink.commit(outcomes) {
            Ok(outcome) => {
                let summary = outcome.into_result()?;
                cleanup.published_location = summary.target_path.to_str().map(str::to_owned);
                summary
            }
            Err(error) => {
                if remote && !IoError::sink_output_published(&error) {
                    cleanup.remote_abort = Some(config);
                }
                return Err(error);
            }
        }
    } else if config.is_custom() {
        cleanup.remote_abort = remote.then_some(config);
        let summary = commit_custom(config, schema, &target_loc, outcomes)?;
        cleanup.remote_abort = None;
        summary
    } else if remote {
        commit_sink_remote(config, &target_loc, schema, outcomes)?
    } else {
        let mut local = config.clone();
        local.target_path = absolute_local_path(&target_loc)?;
        let _lock = lock::lock_dataset_target(&local, &outcomes)?;
        commit_sink_inner(&local, &target_loc, schema, outcomes)?
    };
    if remote {
        committed_uris.extend(
            summary
                .output_files
                .iter()
                .filter_map(|path| crate::canonicalize_remote_uri(path.to_str()?).ok()),
        );
        for dir in &cleanup.staging_dirs {
            if let Some(run_id) = staging_run_id(dir) {
                sweep_uncommitted_remote_run_objects(config, run_id, &committed_uris);
            }
        }
    }
    Ok(summary.redact_locations())
}

fn staging_run_id(dir: &Path) -> Option<&str> {
    dir.file_name()?.to_str()?.strip_prefix(STAGING_DIR_PREFIX)
}

struct SinkCommitCleanup<'a> {
    target_location: String,
    remote: bool,
    /// The new directory of a versioned overwrite.
    published_location: Option<String>,
    remote_abort: Option<&'a SinkConfig>,
    staging_dirs: BTreeSet<PathBuf>,
}

impl Drop for SinkCommitCleanup<'_> {
    fn drop(&mut self) {
        for location in std::iter::once(&self.target_location).chain(&self.published_location) {
            if !self.remote {
                crate::location::invalidate_local_snapshots(location);
            }
            crate::caching::invalidate_process_cache_version(location);
            crate::caching::invalidate_process_cache_version_prefix(location);
        }
        for dir in &self.staging_dirs {
            if !self.remote {
                cleanup_staging_dir(dir);
            }
            if let Some(config) = self.remote_abort
                && let Some(run_id) = staging_run_id(dir)
            {
                cleanup_aborted_remote_sink(config, run_id);
            }
        }
    }
}

fn commit_custom(
    config: &SinkConfig,
    schema: &Schema,
    target_location: &str,
    outcomes: Vec<DriverSinkOutcome>,
) -> exn::Result<SinkCommitSummary, IoError> {
    config
        .credentials
        .location_policy()
        .check_write_path(target_location)?;
    let driver = config
        .resolve_custom_driver()?
        .ok_or_else(|| IoError::internal("Missing custom sink driver"))?;
    validate_partition_columns(config, schema)?;
    let mut config = config.clone();
    let guard;
    if is_remote_uri(target_location) {
        config.target_path = PathBuf::from(target_location);
    } else {
        config.target_path = absolute_local_path(target_location)?;
        guard = Arc::new(parking_lot::Mutex::new(lock::lock_dataset_target(
            &config, &outcomes,
        )?));
        config.publication_lock = Some(SinkLockToken(Arc::downgrade(&guard)));
    }
    let files =
        collect_and_validate_staged_files(&config, target_location, target_location, outcomes)?;
    let mut summary = driver.commit_sink(&config, schema, files)?;
    summary.format = config.format;
    Ok(summary)
}

/// Checks that the parts belong to the run staged beside `target_location`. Remote parts must be
/// inside `write_location`, which differs from the target in a versioned overwrite.
fn collect_and_validate_staged_files(
    config: &SinkConfig,
    target_location: &str,
    write_location: &str,
    outcomes: Vec<DriverSinkOutcome>,
) -> exn::Result<Vec<StagedDataFile>, IoError> {
    let remote_target = is_remote_uri(target_location);
    let canonical_target;
    let target_location = if remote_target {
        canonical_target = crate::canonicalize_remote_uri(target_location)?;
        canonical_target.as_str()
    } else {
        target_location
    };
    let canonical_write;
    let write_location = if remote_target {
        canonical_write = crate::canonicalize_remote_uri(write_location)?;
        canonical_write.as_str()
    } else {
        write_location
    };
    let trimmed_target = write_location.trim_end_matches('/');
    let target_prefix = format!("{trimmed_target}/");
    let mut staged_files: Vec<StagedDataFile> = Vec::new();
    let mut seen_paths = BTreeSet::new();
    for outcome in outcomes {
        validate_staging_dir_location(target_location, &outcome.staging_dir)?;
        let staging_id = outcome
            .staging_dir
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_prefix(STAGING_DIR_PREFIX))
            .ok_or_else(|| IoError::invalid_sql("Invalid sink staging directory"))?;
        for sf in outcome.staged_files {
            let rel = Path::new(&sf.relative_path);
            validate_relative_file(rel)?;
            if sf.staged_path != outcome.staging_dir.join(rel)
                || !seen_paths.insert(sf.relative_path.clone())
            {
                return Err(exn::Exn::new(IoError::internal(
                    "Unexpected or duplicate staged sink file path",
                )));
            }
            if remote_target {
                let uri = sf.remote_uri.as_deref().ok_or_else(|| {
                    IoError::internal("Remote sink requires a remote staged object")
                })?;
                let belongs = if config.is_single_file_target() {
                    let staged = remote_single_file_staging_prefix(trimmed_target, staging_id)?;
                    uri.strip_prefix(&staged) == Some(sf.relative_path.as_str())
                        && rel.components().count() == 1
                } else {
                    uri == trimmed_target || uri.starts_with(&target_prefix)
                };
                if !belongs {
                    exn::bail!(IoError::internal(
                        "Remote staged sink URI does not belong to target location"
                    ));
                }
            } else {
                if sf.remote_uri.is_some() {
                    exn::bail!(IoError::invalid_sql(
                        "Local sink requires a local staged file"
                    ));
                }
                let source_root = outcome.staging_dir.canonicalize().map_err(|e| {
                    IoError::internal(format!("Could not resolve sink staging directory: {e}"))
                })?;
                let source = sf.staged_path.canonicalize().map_err(|e| {
                    IoError::internal(format!("Could not resolve staged sink file: {e}"))
                })?;
                if source != source_root.join(rel) || !source.is_file() {
                    return Err(exn::Exn::new(IoError::internal(
                        "Staged sink file must be a regular file in its staging directory",
                    )));
                }
            }
            staged_files.push(sf);
        }
    }
    staged_files.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
    Ok(staged_files)
}

fn validate_partition_columns(config: &SinkConfig, schema: &Schema) -> exn::Result<(), IoError> {
    for col_name in &config.partition_by {
        hive::partition_column(schema, col_name)?;
    }
    Ok(())
}

fn collect_staged_layouts(
    config: &SinkConfig,
    outcomes: &[DriverSinkOutcome],
) -> exn::Result<Vec<crate::dataset_layout::AppendSchemaDecision>, IoError> {
    let requires_staged_layout = !config.is_single_file_target()
        && config.write_mode == SinkWriteMode::Append
        && matches!(
            config.format,
            SinkFormat::Parquet | SinkFormat::Csv | SinkFormat::Jsonl
        );
    let mut staged_layouts = Vec::new();
    for outcome in outcomes {
        if outcome.staged_files.is_empty() {
            continue;
        }
        if let Some(layout) = &outcome.staged_layout {
            staged_layouts.push(layout.clone());
        } else if requires_staged_layout {
            exn::bail!(IoError::cas_conflict(
                "Missing staged layout metadata for directory append"
            ));
        }
    }
    Ok(staged_layouts)
}

/// Writes validated parts of a dataset into `target_location`.
fn publish_dataset(
    config: &SinkConfig,
    target_location: &str,
    schema: &Schema,
    staged_files: Vec<StagedDataFile>,
    rules: dataset::PublishRules<'_>,
) -> exn::Result<SinkCommitSummary, IoError> {
    if matches!(
        config.format,
        SinkFormat::Iceberg | SinkFormat::Memory | SinkFormat::Custom(_)
    ) {
        exn::bail!(IoError::internal(
            "A generic catalog table needs a dataset sink format"
        ));
    }
    if is_remote_uri(target_location) {
        dataset::commit_remote(config, target_location, schema, staged_files, rules)
    } else {
        dataset::commit_local(config, schema, staged_files, rules)
    }
}

fn commit_sink_remote(
    config: &SinkConfig,
    target_location: &str,
    schema: &Schema,
    outcomes: Vec<DriverSinkOutcome>,
) -> exn::Result<SinkCommitSummary, IoError> {
    validate_partition_columns(config, schema)?;
    let staged_layouts = collect_staged_layouts(config, &outcomes)?;
    let staged_files =
        collect_and_validate_staged_files(config, target_location, target_location, outcomes)?;
    match config.format {
        SinkFormat::Custom(_) => exn::bail!(IoError::internal("Missing custom sink driver")),
        SinkFormat::Memory => exn::bail!(IoError::invalid_sql("Memory sink requires a session")),
        SinkFormat::Iceberg => commit_iceberg_remote(config, target_location, schema, staged_files),
        SinkFormat::Parquet | SinkFormat::Goose | SinkFormat::Jsonl | SinkFormat::Csv => {
            dataset::commit_remote(
                config,
                target_location,
                schema,
                staged_files,
                dataset::PublishRules {
                    staged_layouts: &staged_layouts,
                    ..dataset::PublishRules::default()
                },
            )
        }
    }
}

fn commit_sink_inner(
    config: &SinkConfig,
    target_location: &str,
    schema: &Schema,
    outcomes: Vec<DriverSinkOutcome>,
) -> exn::Result<SinkCommitSummary, IoError> {
    validate_partition_columns(config, schema)?;
    let staged_layouts = collect_staged_layouts(config, &outcomes)?;
    let staged_files =
        collect_and_validate_staged_files(config, target_location, target_location, outcomes)?;

    match config.format {
        SinkFormat::Custom(_) => exn::bail!(IoError::internal("Missing custom sink driver")),
        SinkFormat::Memory => exn::bail!(IoError::invalid_sql("Memory sink requires a session")),
        SinkFormat::Iceberg => commit_iceberg(config, schema, staged_files),
        SinkFormat::Parquet | SinkFormat::Goose | SinkFormat::Jsonl | SinkFormat::Csv => {
            dataset::commit_local(
                config,
                schema,
                staged_files,
                dataset::PublishRules {
                    staged_layouts: &staged_layouts,
                    ..dataset::PublishRules::default()
                },
            )
        }
    }
}

fn commit_iceberg_remote(
    config: &SinkConfig,
    target_location: &str,
    schema: &Schema,
    staged_files: Vec<StagedDataFile>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let store = Arc::new(OpenDalObjectStore::from_uri(
        target_location,
        config.credentials.clone(),
    )?);
    let mut precommit_guard = RemoteCommitArtifacts::new(store);
    for sf in &staged_files {
        if let Some(uri) = &sf.remote_uri {
            precommit_guard.push(uri.clone());
        }
    }

    dataset::validate_iceberg_overwrite(config, &staged_files)?;
    let (ice_staged, encode_reports, rows_written, bytes_written) =
        staged_files_to_iceberg(&partition_columns(config, schema)?, staged_files, true)?;

    // Transfer rollback ownership of worker-uploaded files into `commit_parquet_files_location`.
    precommit_guard.disarm();
    let commit_res = IcebergTableWriter::commit_parquet_files_location_with_options(
        target_location,
        schema,
        &config.partition_by,
        &ice_staged,
        config.write_mode,
        &config.iceberg_write_options(),
        &config.credentials,
    )?;

    Ok(SinkCommitSummary {
        target_path: PathBuf::from(target_location.trim_end_matches('/')),
        format: SinkFormat::Iceberg,
        write_mode: config.write_mode,
        rows_written,
        files_written: commit_res.committed_files.len() as u64,
        bytes_written,
        output_files: commit_res.committed_files,
        snapshot_id: Some(commit_res.snapshot_id),
        format_version: Some(commit_res.format_version),
        encode_reports,
    })
}

fn commit_iceberg(
    config: &SinkConfig,
    schema: &Schema,
    staged_files: Vec<StagedDataFile>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let target = &config.target_path;

    if target.is_file() {
        return Err(exn::Exn::new(IoError::internal(format!(
            "Iceberg table target cannot be a file: {}",
            target.display()
        ))));
    }
    if config.iceberg_catalog.is_none()
        && config.write_mode == SinkWriteMode::ErrorIfExists
        && target.exists()
        && (target.join("metadata").exists() || !dir_is_empty(target)?)
    {
        let write_options = config.iceberg_write_options();
        let idempotent_replay =
            match crate::iceberg::writer::load_existing_metadata_version(target)? {
                Some((_, _, existing_meta)) => crate::iceberg::writer::preflight_idempotent_replay(
                    &existing_meta,
                    &crate::iceberg::metadata::path_to_file_uri(target)?,
                    &write_options,
                )?,
                None => false,
            };
        if !idempotent_replay {
            return Err(exn::Exn::new(IoError::cas_conflict(format!(
                "Iceberg table already exists at {}",
                target.display()
            ))));
        }
    }

    dataset::validate_iceberg_overwrite(config, &staged_files)?;
    let (ice_staged, encode_reports, rows_written, bytes_written) =
        staged_files_to_iceberg(&partition_columns(config, schema)?, staged_files, false)?;

    let commit_res = IcebergTableWriter::commit_parquet_files_locked(
        target,
        schema,
        &config.partition_by,
        &ice_staged,
        config.write_mode,
        &config.iceberg_write_options(),
        &config.credentials,
    )?;

    Ok(SinkCommitSummary {
        target_path: target.clone(),
        format: SinkFormat::Iceberg,
        write_mode: config.write_mode,
        rows_written,
        files_written: commit_res.committed_files.len() as u64,
        bytes_written,
        output_files: commit_res.committed_files,
        snapshot_id: Some(commit_res.snapshot_id),
        format_version: Some(commit_res.format_version),
        encode_reports,
    })
}
