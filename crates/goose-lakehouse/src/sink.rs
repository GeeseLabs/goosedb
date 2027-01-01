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
mod commit;
mod dataset;
mod driver;
mod hive;
pub(crate) mod lock;
pub(crate) mod memory;
mod outcome;
mod text;
mod wire;

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

pub use commit::cleanup_aborted_remote_sink;
pub use commit::cleanup_aborted_remote_sink_in;
use commit::collect_and_validate_staged_files;
use commit::collect_staged_layouts;
use commit::commit_custom;
pub use commit::commit_sink;
pub use commit::commit_sink_in;
pub use commit::prepare_remote_sink;
pub use commit::prepare_remote_sink_in;
use commit::publish_dataset;
use commit::sweep_uncommitted_remote_run_objects;
use commit::validate_partition_columns;
pub use dataset::discover_parquet_files;
pub use dataset::validate_sample_target;
pub use driver::DriverSinkWriter;
use goose_ir::Schema;
pub use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
pub use goose_ir::SinkWriteMode;
use goose_ir::plan::IcebergTemporalType;
use goose_vector::SinkCommitInfo;
pub use lock::cleanup_staging_dir;
pub use lock::commit_custom_local_directory;
pub use lock::commit_custom_single_file;
pub(crate) use lock::ensure_directories;
pub(crate) use lock::lock_sink_target;
pub use lock::new_run_id;
pub use lock::open_lock_file;
pub use lock::staging_dir_for;
pub(crate) use lock::validate_relative_file;
pub(crate) use lock::validate_sink_run_id;
pub(crate) use lock::validate_staging_dir;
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
pub(crate) use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::glob_hive::absolute_local_path;
use crate::goose_db::GooseWriteOptions;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::WRITE_FORMAT_DEFAULT;
use crate::iceberg::writer::DEFAULT_ICEBERG_FORMAT_VERSION;
use crate::iceberg::writer::ParquetFooterStats;
use crate::opendal_store::is_remote_uri;

const DEFAULT_MAX_FILE_SIZE_BYTES: u64 = 128 * 1024 * 1024;

fn default_format_version() -> u8 {
    DEFAULT_ICEBERG_FORMAT_VERSION
}

mod optional_schema_serde {
    use goose_ir::Schema;

    use crate::stage_scan::WireSchema;

    pub(crate) fn serialize<S: serde::Serializer>(
        value: &Option<Schema>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            None => serializer.serialize_none(),
            Some(schema) => serde::Serialize::serialize(&WireSchema::from(schema), serializer),
        }
    }

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Schema>, D::Error> {
        <Option<WireSchema> as serde::Deserialize>::deserialize(deserializer)?
            .map(|wire| wire.into_ir().map_err(serde::de::Error::custom))
            .transpose()
    }
}

/// A local driver may borrow the publication lock only during its commit callback.
#[derive(Clone, Debug)]
pub struct SinkLockToken(pub(crate) std::sync::Weak<parking_lot::Mutex<lock::SinkTargetLock>>);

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
    /// Typed CSV writer settings (`delimiter`, `header`, `quote`) for `SinkFormat::Csv`.
    #[serde(
        default,
        skip_serializing_if = "goose_ir::CsvSinkOptions::is_default",
        with = "wire::csv_sink_options_serde"
    )]
    pub csv: goose_ir::CsvSinkOptions,
    /// Explicitly requested Iceberg data file format (`write.format.default`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "wire::iceberg_data_format_serde"
    )]
    pub iceberg_data_format: Option<goose_ir::IcebergDataFormat>,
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
            csv: goose_ir::CsvSinkOptions::default(),
            iceberg_data_format: None,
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

    fn to_governance_sink_options(&self) -> goose_ir::SinkOptions {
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
        options.csv = self.csv;
        options.iceberg_data_format = self.iceberg_data_format;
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
        if self.is_custom() {
            options.format_options.clone_from(&self.custom_options);
        }
        options
    }

    pub(crate) fn iceberg_write_options(&self) -> goose_ir::SinkOptions {
        let mut options = self.to_governance_sink_options();
        if let Some(format) = self.iceberg_data_format {
            options
                .format_options
                .insert(WRITE_FORMAT_DEFAULT.to_owned(), format.as_str().to_owned());
        }
        options
    }

    /// Configures typed CSV writer settings (`delimiter`, `header`, `quote`).
    pub fn with_csv_options(mut self, csv: goose_ir::CsvSinkOptions) -> Self {
        self.csv = csv;
        self
    }

    /// Writes Apache Iceberg data files in `format` and records it as the table's
    /// `write.format.default`. Without this request a write follows the table's property,
    /// and a new table writes Parquet.
    pub fn with_iceberg_data_format(mut self, format: IcebergDataFormat) -> Self {
        self.iceberg_data_format = Some(match format {
            IcebergDataFormat::Parquet => goose_ir::IcebergDataFormat::Parquet,
            IcebergDataFormat::Goose => goose_ir::IcebergDataFormat::Goose,
        });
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
    pub(crate) fn requested_iceberg_data_format(
        &self,
    ) -> exn::Result<Option<IcebergDataFormat>, IoError> {
        if self.format != SinkFormat::Iceberg || self.is_custom() {
            return Ok(None);
        }
        Ok(self.iceberg_data_format.map(|format| match format {
            goose_ir::IcebergDataFormat::Parquet => IcebergDataFormat::Parquet,
            goose_ir::IcebergDataFormat::Goose => IcebergDataFormat::Goose,
        }))
    }

    pub(crate) fn validate_write_options(&self, schema: &Schema) -> exn::Result<(), IoError> {
        if !self.is_custom() && !self.custom_options.is_empty() {
            exn::bail!(IoError::invalid_sql(
                "Format options require a custom sink format"
            ));
        }
        let governance_opts = self.to_governance_sink_options();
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

    pub(crate) fn is_custom(&self) -> bool {
        matches!(self.format, SinkFormat::Custom(_))
    }

    pub(crate) fn validate_dataset_target(&self, location: &str) -> exn::Result<(), IoError> {
        crate::location::validate_write_ancestors(
            location,
            &self.credentials,
            self.write_mode,
            self.is_single_file_target(),
        )
    }

    pub(crate) fn check_target_write(&self, location: &str) -> exn::Result<(), IoError> {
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

    fn lookup_custom_driver_in(
        &self,
        lh: &crate::LakehouseGlobalContext,
    ) -> Option<Arc<dyn crate::FormatDriver>> {
        let name = self.format.custom_driver()?;
        match &self.format_registry {
            Some(registry) => registry.resolve(name),
            None => lh.format_registry().get(name),
        }
    }

    pub(crate) fn resolve_custom_driver(
        &self,
    ) -> exn::Result<Option<Arc<dyn crate::FormatDriver>>, IoError> {
        let lh = crate::LakehouseGlobalContext::of(&crate::object_store::default_host());
        self.resolve_custom_driver_in(&lh)
    }

    pub(crate) fn resolve_custom_driver_in(
        &self,
        lh: &crate::LakehouseGlobalContext,
    ) -> exn::Result<Option<Arc<dyn crate::FormatDriver>>, IoError> {
        if !self.is_custom() {
            return Ok(None);
        }
        let driver = self
            .lookup_custom_driver_in(lh)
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
        let lh = crate::LakehouseGlobalContext::of(&crate::object_store::default_host());
        self.is_single_file_target_in(&lh)
    }

    pub fn is_single_file_target_in(&self, lh: &crate::LakehouseGlobalContext) -> bool {
        let loc = self.target_location();
        if let Some(driver) = self.lookup_custom_driver_in(lh) {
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
    pub(crate) fn text_file_compression(&self) -> Option<TextCompression> {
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

    pub(crate) fn csv_write_options(&self) -> exn::Result<goose_ir::CsvSinkOptions, IoError> {
        if self.format != SinkFormat::Csv {
            return Ok(goose_ir::CsvSinkOptions::default());
        }
        self.csv
            .validate()
            .map_err(|e| IoError::invalid_sql(e.to_string()))?;
        Ok(self.csv)
    }

    pub fn is_text_format(&self) -> bool {
        matches!(self.format, SinkFormat::Jsonl | SinkFormat::Csv)
    }

    pub(crate) fn part_file_extension(&self) -> &'static str {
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
            cfg.iceberg_data_format = spec.options.iceberg_data_format;
        }
        SinkFormat::Csv => {
            cfg.csv = spec.options.csv;
        }
        SinkFormat::Custom(_) => {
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

    pub(crate) fn redact_locations(mut self) -> Self {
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
