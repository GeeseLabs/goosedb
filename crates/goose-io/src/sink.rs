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

mod hive;
pub(crate) mod lock;
pub use lock::commit_custom_local_directory;
pub use lock::commit_custom_single_file;
mod dataset;
pub use dataset::validate_sample_target;
mod parquet;
mod text;

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::fs::File;
use std::fs::OpenOptions;
use std::io::Cursor;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_ir::SinkFormat as IrSinkFormat;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode as IrSinkWriteMode;
use goose_ir::plan::IcebergTemporalType;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use goose_vector::SinkCommitInfo;
use goose_vector::SinkMemoryReservation;
use goose_vector::SinkMemoryReservations;
use hive::format_hive_relative_path;
use hive::partition_columns;
use hive::scalar_to_partition_string;
use hive::staged_files_to_iceberg;
use lock::STAGING_DIR_PREFIX;
pub use lock::cleanup_staging_dir;
use lock::delete_remote_objects;
use lock::dir_is_empty;
pub(crate) use lock::ensure_directories;
pub(crate) use lock::is_generated_run_id;
pub(crate) use lock::lock_sink_target;
pub use lock::new_run_id;
pub use lock::open_lock_file;
use lock::remote_single_file_staging_prefix;
pub use lock::staging_dir_for;
pub(crate) use lock::validate_relative_file;
pub use lock::validate_sink_run_id;
pub(crate) use lock::validate_staging_dir;
pub(crate) use lock::validate_staging_dir_location;
pub use parquet::discover_parquet_files;
use serde::Deserialize;
use serde::Serialize;
use text::TextPartWriter;
use text::empty_text_encode_report;

use crate::TextCompression;
use crate::adaptive_encoder::AdaptiveEncoderConfig;
use crate::adaptive_encoder::AdaptiveParquetWriter;
use crate::adaptive_encoder::ParquetEncodeReport;
use crate::adaptive_encoder::ParquetMemory;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::glob_hive::absolute_local_path;
use crate::goose_db::GooseFragment;
use crate::goose_db::GooseWriteOptions;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::WRITE_FORMAT_DEFAULT;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::stored_type::StoredType;
use crate::iceberg::stored_type::conform_batch;
use crate::iceberg::stored_type::transform_stored_value;
use crate::iceberg::writer::DEFAULT_ICEBERG_FORMAT_VERSION;
use crate::iceberg::writer::IcebergCommitMode;
use crate::iceberg::writer::IcebergTableWriter;
use crate::iceberg::writer::ParquetFooterStats;
use crate::iceberg::writer::resolve_iceberg_write_layout_location;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::redact_uri;

const DEFAULT_MAX_FILE_SIZE_BYTES: u64 = 128 * 1024 * 1024;

/// Output storage format for a sink write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum SinkFormat {
    #[default]
    Parquet,
    Iceberg,
    Jsonl,
    Csv,
    Goose,
    Memory,
    Custom,
}

/// Write conflict / commit mode for a sink write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum SinkWriteMode {
    #[default]
    Overwrite,
    Append,
    ErrorIfExists,
}

fn default_format_version() -> u8 {
    DEFAULT_ICEBERG_FORMAT_VERSION
}

#[derive(Serialize, Deserialize)]
#[serde(
    remote = "goose_ir::plan::IcebergCatalogKind",
    rename_all = "kebab-case"
)]
enum IcebergCatalogKindDef {
    Directory,
    #[serde(rename = "iceberg-s3", alias = "s3-cas", alias = "iceberg_s3")]
    S3Cas,
    #[serde(rename = "iceberg-rest")]
    Rest,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "goose_ir::plan::IcebergCatalogWrite")]
struct IcebergCatalogWriteFields {
    #[serde(default, with = "IcebergCatalogKindDef")]
    kind: goose_ir::plan::IcebergCatalogKind,
    warehouse: String,
    namespace: Vec<String>,
    name: String,
    base: Option<(String, String)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CatalogPublication(
    #[serde(with = "IcebergCatalogWriteFields")] pub goose_ir::plan::IcebergCatalogWrite,
);

mod temporal_columns {
    use std::collections::BTreeMap;

    use goose_ir::plan::IcebergTemporalType;
    use serde::Deserialize;
    use serde::Deserializer;
    use serde::Serializer;

    pub(super) fn serialize<S: Serializer>(
        columns: &BTreeMap<String, IcebergTemporalType>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_map(columns.iter().map(|(name, ty)| (name, ty.as_str())))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<BTreeMap<String, IcebergTemporalType>, D::Error> {
        BTreeMap::<String, String>::deserialize(deserializer)?
            .into_iter()
            .map(|(name, ty)| {
                let ty = IcebergTemporalType::parse(&ty)
                    .ok_or_else(|| serde::de::Error::custom("Invalid Iceberg temporal type"))?;
                Ok((name, ty))
            })
            .collect()
    }
}

mod base_spec {
    use goose_ir::IcebergBaseSpec;
    use serde::Deserialize;
    use serde::Deserializer;
    use serde::Serialize;
    use serde::Serializer;

    #[derive(Serialize, Deserialize)]
    struct Wire {
        spec_id: i32,
        table_uuid: Box<str>,
    }

    pub(super) fn serialize<S: Serializer>(
        value: &Option<IcebergBaseSpec>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            None => serializer.serialize_none(),
            Some(spec) => Wire {
                spec_id: spec.spec_id,
                table_uuid: spec.table_uuid.clone(),
            }
            .serialize(serializer),
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<IcebergBaseSpec>, D::Error> {
        Option::<Wire>::deserialize(deserializer).map(|opt| {
            opt.map(|wire| IcebergBaseSpec {
                spec_id: wire.spec_id,
                table_uuid: wire.table_uuid,
            })
        })
    }
}

mod expected_snapshot {
    use goose_ir::IcebergSnapshotPrecondition;
    use serde::Deserialize;
    use serde::Deserializer;
    use serde::Serialize;
    use serde::Serializer;

    #[derive(Serialize, Deserialize)]
    struct Wrapper {
        snapshot_id: Option<i64>,
    }

    pub(super) fn serialize<S: Serializer>(
        value: &IcebergSnapshotPrecondition,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value.expected_snapshot() {
            None => serializer.serialize_none(),
            Some(snapshot_id) => Wrapper { snapshot_id }.serialize(serializer),
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<IcebergSnapshotPrecondition, D::Error> {
        Option::<Wrapper>::deserialize(deserializer).map(|opt| {
            opt.map_or(IcebergSnapshotPrecondition::Unchecked, |wrapper| {
                IcebergSnapshotPrecondition::from_expected(wrapper.snapshot_id)
            })
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "goose_ir::SinkSortField")]
struct SortFieldDef {
    name: String,
    asc: bool,
    nulls_first: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SortFieldWire(#[serde(with = "SortFieldDef")] pub goose_ir::SinkSortField);

/// Configuration for sharded streaming writes and atomic commit.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SinkConfig {
    pub target_path: PathBuf,
    #[serde(default)]
    pub table_name: Option<String>,
    /// Directory aliases established by the coordinator for anonymous native COPY.
    #[serde(skip)]
    pub goose_aliases: Option<Arc<[String]>>,
    pub format: SinkFormat,
    pub write_mode: SinkWriteMode,
    pub partition_by: Vec<String>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        with = "crate::iceberg::partition::serde_fields"
    )]
    pub iceberg_partitions: Vec<goose_ir::PartitionConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none", with = "base_spec")]
    pub iceberg_base_spec: Option<goose_ir::IcebergBaseSpec>,
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        with = "temporal_columns"
    )]
    pub iceberg_temporal_columns: BTreeMap<String, IcebergTemporalType>,
    #[serde(
        default,
        skip_serializing_if = "goose_ir::IcebergSnapshotPrecondition::is_unchecked",
        with = "expected_snapshot"
    )]
    pub iceberg_expected_snapshot: goose_ir::IcebergSnapshotPrecondition,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub iceberg_summary_properties: BTreeMap<String, String>,
    /// Writer identity checked against the ownership of an existing Iceberg table.
    #[serde(
        default,
        skip_serializing_if = "goose_ir::WriteOriginWire::is_adhoc",
        with = "crate::iceberg::ownership::WriteOriginDef"
    )]
    pub write_origin: goose_ir::WriteOriginWire,
    /// Properties applied when creating or replacing an Iceberg table.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub iceberg_table_properties: BTreeMap<String, Option<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sort_order: Vec<SortFieldWire>,
    pub max_file_size_bytes: u64,
    pub encoder: AdaptiveEncoderConfig,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub goose_options: Option<GooseWriteOptions>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub iceberg_catalog: Option<CatalogPublication>,
    /// Apache Iceberg table format version (default `3`, also supports `2`).
    #[serde(default = "default_format_version")]
    pub format_version: u8,
    /// Optional scoped storage credentials for remote object-storage sinks.
    #[serde(skip)]
    pub credentials: StorageCredentials,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_driver: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub custom_options: BTreeMap<String, String>,
    #[serde(skip)]
    pub format_registry: Option<Arc<crate::FormatRegistry>>,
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
            iceberg_expected_snapshot: goose_ir::IcebergSnapshotPrecondition::Unchecked,
            iceberg_summary_properties: BTreeMap::new(),
            write_origin: goose_ir::WriteOriginWire::Adhoc,
            iceberg_table_properties: BTreeMap::new(),
            sort_order: Vec::new(),
            max_file_size_bytes: DEFAULT_MAX_FILE_SIZE_BYTES,
            encoder: AdaptiveEncoderConfig::default(),
            goose_options: None,
            iceberg_catalog: None,
            format_version: DEFAULT_ICEBERG_FORMAT_VERSION,
            credentials: StorageCredentials::default(),
            custom_driver: None,
            custom_options: BTreeMap::new(),
            format_registry: None,
        }
    }

    fn iceberg_write_options(&self) -> goose_ir::SinkOptions {
        let mut options = self
            .encoder
            .to_sink_options()
            .with_format_version(self.format_version)
            .with_max_file_size_bytes(self.max_file_size_bytes);
        options.page_rows = self.goose_options.as_ref().and_then(|g| g.page_rows);
        options
            .iceberg_partitions
            .clone_from(&self.iceberg_partitions);
        options
            .iceberg_base_spec
            .clone_from(&self.iceberg_base_spec);
        options
            .iceberg_temporal_columns
            .clone_from(&self.iceberg_temporal_columns);
        options.iceberg_expected_snapshot = self.iceberg_expected_snapshot;
        options
            .iceberg_summary_properties
            .clone_from(&self.iceberg_summary_properties);
        options.sort_order = self.sort_order.iter().map(|k| k.0.clone()).collect();
        options.write_origin.clone_from(&self.write_origin);
        options
            .iceberg_table_properties
            .clone_from(&self.iceberg_table_properties);
        options.iceberg_catalog = self
            .iceberg_catalog
            .as_ref()
            .map(|value| Box::new(value.0.clone()));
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

    /// Requires the Iceberg table's current snapshot to satisfy `precondition` atomically at
    /// commit.
    pub fn with_iceberg_expected_snapshot(
        mut self,
        precondition: goose_ir::IcebergSnapshotPrecondition,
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

    /// The Iceberg data file format this write requested explicitly, if any.
    fn requested_iceberg_data_format(&self) -> exn::Result<Option<IcebergDataFormat>, IoError> {
        if self.format != SinkFormat::Iceberg || self.is_custom() {
            return Ok(None);
        }
        self.custom_options
            .get(WRITE_FORMAT_DEFAULT)
            .map(|value| IcebergDataFormat::parse(value))
            .transpose()
    }

    fn validate_write_options(&self, schema: &Schema) -> exn::Result<(), IoError> {
        match self.format {
            SinkFormat::Goose => self.goose_write_options().validate_for_schema(schema),
            SinkFormat::Iceberg => {
                let ice_opts = self.iceberg_write_options();
                ice_opts
                    .validate_iceberg_expected_snapshot()
                    .map_err(|e| IoError::invalid_sql(e.to_string()))?;
                ice_opts
                    .validate_iceberg_summary_properties()
                    .map_err(|e| IoError::invalid_sql(e.to_string()))?;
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
                                    self.iceberg_catalog.as_ref().map(|v| &v.0),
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
                                        self.iceberg_catalog.as_ref().map(|v| &v.0),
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
        let driver = driver.into();
        self.custom_driver = Some(driver.trim().to_ascii_lowercase());
        self.format = SinkFormat::Custom;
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
        self.custom_driver.is_some() || self.format == SinkFormat::Custom
    }

    fn validate_dataset_target(&self, location: &str) -> exn::Result<(), IoError> {
        crate::location::dataset::validate_write_ancestors(
            location,
            &self.credentials,
            self.write_mode,
            self.is_single_file_target(),
        )
    }

    fn check_target_write(&self, location: &str) -> exn::Result<(), IoError> {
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
        let name = self.custom_driver.as_deref()?;
        match &self.format_registry {
            Some(registry) => registry.resolve(name),
            None => crate::IoGlobalContext::current()
                .format_registry()
                .get(name),
        }
    }

    fn resolve_custom_driver(&self) -> exn::Result<Option<Arc<dyn crate::FormatDriver>>, IoError> {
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
        self.custom_driver.is_none()
            && self.format == SinkFormat::Parquet
            && loc
                .trim_end_matches('/')
                .rsplit('.')
                .next()
                .is_some_and(|e| e.eq_ignore_ascii_case("parquet"))
    }

    pub fn is_single_file_target(&self) -> bool {
        let loc = self.target_location();
        if let Some(driver) = self.lookup_custom_driver() {
            return driver.is_single_file_sink_target(&loc);
        }
        let ext = loc.trim_end_matches('/').rsplit('.').next().unwrap_or("");
        match self.format {
            SinkFormat::Parquet => ext.eq_ignore_ascii_case("parquet"),
            SinkFormat::Jsonl | SinkFormat::Csv => self.text_file_compression().is_some(),
            SinkFormat::Goose => ext.eq_ignore_ascii_case("goose"),
            SinkFormat::Iceberg | SinkFormat::Memory | SinkFormat::Custom => false,
        }
    }

    // Recognize the format and optional compression together. A directory
    // whose name happens to end in .gz must still produce ordinary parts.
    fn text_file_compression(&self) -> Option<TextCompression> {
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
        self.custom_driver.is_none() && matches!(self.format, SinkFormat::Jsonl | SinkFormat::Csv)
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
            SinkFormat::Custom => "data",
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
    pub encode_report: ParquetEncodeReport,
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
}

/// Summary returned after `commit_sink` atomically publishes all staged files.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SinkCommitSummary {
    pub target_path: PathBuf,
    pub format: SinkFormat,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_driver: Option<String>,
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
    cfg.format = match &spec.format {
        IrSinkFormat::Parquet => SinkFormat::Parquet,
        IrSinkFormat::Iceberg => {
            cfg.iceberg_partitions
                .clone_from(&spec.options.iceberg_partitions);
            cfg.iceberg_base_spec
                .clone_from(&spec.options.iceberg_base_spec);
            cfg.iceberg_temporal_columns
                .clone_from(&spec.options.iceberg_temporal_columns);
            cfg.iceberg_expected_snapshot = spec.options.iceberg_expected_snapshot;
            cfg.iceberg_summary_properties
                .clone_from(&spec.options.iceberg_summary_properties);
            cfg.write_origin.clone_from(&spec.options.write_origin);
            cfg.iceberg_table_properties
                .clone_from(&spec.options.iceberg_table_properties);
            cfg.custom_options.clone_from(&spec.options.format_options);
            SinkFormat::Iceberg
        }
        IrSinkFormat::Jsonl => SinkFormat::Jsonl,
        IrSinkFormat::Csv => {
            cfg.custom_options.clone_from(&spec.options.format_options);
            SinkFormat::Csv
        }
        IrSinkFormat::Goose => SinkFormat::Goose,
        IrSinkFormat::Memory => SinkFormat::Memory,
        IrSinkFormat::Custom(driver) => {
            cfg.custom_driver = Some(driver.to_string());
            cfg.custom_options.clone_from(&spec.options.format_options);
            SinkFormat::Custom
        }
    };
    cfg.write_mode = match spec.write_mode {
        IrSinkWriteMode::Overwrite => SinkWriteMode::Overwrite,
        IrSinkWriteMode::Append => SinkWriteMode::Append,
        IrSinkWriteMode::ErrorIfExists => SinkWriteMode::ErrorIfExists,
    };
    cfg.table_name = spec
        .options
        .goose_table
        .clone()
        .or_else(|| spec.table_name.clone());
    cfg.iceberg_catalog = spec
        .options
        .iceberg_catalog
        .as_deref()
        .cloned()
        .map(CatalogPublication);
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

/// Encode report of a data file written without the adaptive Parquet encoder.
pub(crate) fn plain_encode_report(rows_written: u64, bytes_written: u64) -> ParquetEncodeReport {
    empty_text_encode_report(rows_written, bytes_written)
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
            format: match self.format {
                SinkFormat::Parquet => IrSinkFormat::Parquet,
                SinkFormat::Iceberg => IrSinkFormat::Iceberg,
                SinkFormat::Jsonl => IrSinkFormat::Jsonl,
                SinkFormat::Csv => IrSinkFormat::Csv,
                SinkFormat::Goose => IrSinkFormat::Goose,
                SinkFormat::Memory => IrSinkFormat::Memory,
                SinkFormat::Custom => self
                    .custom_driver
                    .as_deref()
                    .map_or(IrSinkFormat::Memory, |name| {
                        IrSinkFormat::Custom(Arc::from(name))
                    }),
            },
            write_mode: match self.write_mode {
                SinkWriteMode::Overwrite => IrSinkWriteMode::Overwrite,
                SinkWriteMode::Append => IrSinkWriteMode::Append,
                SinkWriteMode::ErrorIfExists => IrSinkWriteMode::ErrorIfExists,
            },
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
            format: match &info.format {
                IrSinkFormat::Parquet => SinkFormat::Parquet,
                IrSinkFormat::Iceberg => SinkFormat::Iceberg,
                IrSinkFormat::Jsonl => SinkFormat::Jsonl,
                IrSinkFormat::Csv => SinkFormat::Csv,
                IrSinkFormat::Goose => SinkFormat::Goose,
                IrSinkFormat::Memory => SinkFormat::Memory,
                IrSinkFormat::Custom(_) => SinkFormat::Custom,
            },
            custom_driver: info.format.custom_driver().map(str::to_owned),
            write_mode: match info.write_mode {
                IrSinkWriteMode::Overwrite => SinkWriteMode::Overwrite,
                IrSinkWriteMode::Append => SinkWriteMode::Append,
                IrSinkWriteMode::ErrorIfExists => SinkWriteMode::ErrorIfExists,
            },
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
            if config.iceberg_catalog.is_none()
                && config.write_mode == SinkWriteMode::ErrorIfExists
                && find_latest_metadata_location_in_store(&store, trimmed)?.is_some()
            {
                return Err(exn::Exn::new(IoError::cas_conflict(format!(
                    "Iceberg table already exists at '{}'",
                    redact_uri(trimmed)
                ))));
            }
            if config.iceberg_expected_snapshot.is_checked() {
                crate::iceberg::writer::preflight_expected_snapshot_id(
                    trimmed,
                    &store,
                    &config.iceberg_write_options(),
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
                    &config.iceberg_write_options(),
                )?;
            }
        }
        SinkFormat::Memory => exn::bail!(IoError::invalid_sql("Memory sink requires a session")),
        SinkFormat::Custom => exn::bail!(IoError::internal("Missing custom sink driver")),
    }
    Ok(())
}

/// Best-effort cleanup of remote staged objects written by workers for an aborted or cancelled
/// sink run before commit.
pub fn cleanup_aborted_remote_sink(config: &SinkConfig, run_id: &str) {
    let target_loc = config.target_location();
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
    let target_loc = config.target_location();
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
    let format = if config.is_custom() {
        SinkFormat::Custom
    } else {
        config.format
    };
    let part_prefix = format!("part-{run_id}-");
    let (scope, recursive, key_prefix, check_part_name) = match format {
        SinkFormat::Memory => return,
        SinkFormat::Iceberg => {
            let prefix = child_uri(trimmed, &format!("data/staged-{run_id}"));
            if crate::IoGlobalContext::current().take_uncertain_uploads(&prefix) {
                return;
            }
            (prefix.clone(), true, format!("{prefix}/"), false)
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
    let mut parts = suffix.splitn(3, '-');
    parts
        .next()
        .and_then(|value| value.strip_prefix('w'))
        .is_some_and(digits)
        && parts
            .next()
            .and_then(|value| value.strip_prefix('d'))
            .is_some_and(digits)
        && parts
            .next()
            .and_then(|value| value.split_once('.'))
            .is_some_and(|(sequence, _)| digits(sequence))
}

/// JSON wire encoder for `DriverSinkOutcome`s (for distributed workers without `serde_json`).
pub fn encode_driver_outcomes_json(
    outcomes: &[DriverSinkOutcome],
) -> exn::Result<Vec<u8>, IoError> {
    serde_json::to_vec(outcomes).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to encode DriverSinkOutcomes: {e}"
        )))
    })
}

/// JSON wire decoder for `DriverSinkOutcome`s.
pub fn decode_driver_outcomes_json(bytes: &[u8]) -> exn::Result<Vec<DriverSinkOutcome>, IoError> {
    serde_json::from_slice(bytes).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to decode DriverSinkOutcomes: {e}"
        )))
    })
}

/// JSON wire encoder for `SinkCommitSummary`.
pub fn encode_sink_commit_summary_json(
    summary: &SinkCommitSummary,
) -> exn::Result<Vec<u8>, IoError> {
    serde_json::to_vec(summary).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to encode SinkCommitSummary: {e}"
        )))
    })
}

/// JSON wire decoder for `SinkCommitSummary`.
pub fn decode_sink_commit_summary_json(bytes: &[u8]) -> exn::Result<SinkCommitSummary, IoError> {
    serde_json::from_slice(bytes).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to decode SinkCommitSummary: {e}"
        )))
    })
}

// =============================================================================
// Lock-Free Per-Driver Streaming Sink Writer
// =============================================================================

enum PartWriterInner {
    Parquet(Box<AdaptiveParquetWriter>),
    Text(TextPartWriter),
    GooseFile(GooseFragment<File>, PathBuf),
    GooseUpload(GooseFragment<crate::parquet_writer::Upload>),
    Custom(Box<dyn crate::FormatSinkWriter>),
}

/// Query-pool charge of one open part, released when the part is closed and uploaded.
enum PartMemory {
    Parquet(ParquetMemory),
    Goose(GooseMemory),
    Text(goose_vector::SinkMemoryReservation),
}

struct ActivePartWriter {
    last_use: u64,
    writer: PartWriterInner,
    memory: Option<PartMemory>,
    relative_path: String,
    partition_values: Vec<(String, Option<String>)>,
}

/// Copies of a stripe's rows alive while it is encoded: the buffered input slices, the
/// concatenated stripe, and its encoded pages.
pub(crate) const GOOSE_STRIPE_ENCODE_COPIES: usize = 3;

pub(crate) mod test_internal {
    use super::*;

    /// Bytes a `.goose` part's destination keeps in memory until the part is closed.
    pub trait RetainedOutput {
        fn retained_bytes(&self) -> usize;
    }

    impl RetainedOutput for File {
        fn retained_bytes(&self) -> usize {
            0
        }
    }

    impl RetainedOutput for crate::parquet_writer::Upload {
        fn retained_bytes(&self) -> usize {
            // open_upload reserves the multipart buffers separately.
            0
        }
    }

    impl RetainedOutput for Cursor<Vec<u8>> {
        fn retained_bytes(&self) -> usize {
            self.get_ref().capacity()
        }
    }

    /// Query-pool charge for one `.goose` part: its schema and column summaries, one catalog entry
    /// per flushed stripe, the rows buffered for the next stripe with the copies made while
    /// encoding them, and the encoded bytes of a part staged in memory for upload.
    pub struct GooseMemory {
        pub(super) resize: SinkMemoryReservation,
        pub fixed: usize,
        pub(super) stripe_footer: usize,
        pub(super) target_work: usize,
        pub(super) held: usize,
        /// Encoding grew the in-memory output past what the pool could still grant.
        pub(super) over_budget: bool,
    }

    /// What determines the Iceberg write layout the drivers of one sink run resolve.
    #[derive(PartialEq, Eq)]
    pub struct IcebergLayoutKey {
        pub run_id: String,
        pub target: String,
        pub write_mode: SinkWriteMode,
        pub requested: Option<IcebergDataFormat>,
        pub base_spec: Option<goose_ir::IcebergBaseSpec>,
        pub temporal_columns: BTreeMap<String, IcebergTemporalType>,
        pub schema: Schema,
    }
}
pub(crate) use test_internal::GooseMemory;
pub(crate) use test_internal::IcebergLayoutKey;
pub(crate) use test_internal::RetainedOutput;

impl GooseMemory {
    pub fn new(make: &SinkMemoryReservations, schema: &Schema) -> exn::Result<Self, IoError> {
        let mut resize = (make.create)();
        // Schema, column summaries with their distinct-count sketches, and footer workspace.
        let fixed = schema.fields.iter().fold(2 * 1024usize, |sum, f| {
            sum.saturating_add(2 * 1024)
                .saturating_add(f.name.len().saturating_mul(4))
        });
        resize(fixed)?;
        Ok(Self {
            resize,
            fixed,
            stripe_footer: 256usize.saturating_add(schema.len().saturating_mul(1024)),
            target_work: make.target_work_bytes,
            held: fixed,
            over_budget: false,
        })
    }

    /// Catalog entries and in-memory output, which grow with every flushed stripe.
    pub fn encoded<W: RetainedOutput>(&self, fragment: &GooseFragment<W>) -> usize {
        fragment
            .stripe_count()
            .saturating_mul(self.stripe_footer)
            .saturating_add(fragment.output().retained_bytes())
    }

    pub fn retained<W: RetainedOutput>(&self, fragment: &GooseFragment<W>) -> usize {
        self.fixed.saturating_add(self.encoded(fragment))
    }

    pub fn charge(&mut self, bytes: usize) -> exn::Result<(), IoError> {
        (self.resize)(bytes)?;
        self.held = bytes;
        Ok(())
    }

    /// Records the part's memory after encoding, which can grow in-memory output past its
    /// estimate. When the pool cannot cover the growth, a part that can roll asks to be
    /// closed and one that cannot fails.
    fn settle(&mut self, bytes: usize, allow_roll: bool) -> exn::Result<(), IoError> {
        match self.charge(bytes) {
            Err(error) if allow_roll && error.code == ErrorCode::MemoryLimitExceeded => {
                self.over_budget = true;
                Ok(())
            }
            other => other,
        }
    }

    /// Writes rows from the front of `batch` and returns how many it wrote. Under memory
    /// pressure it encodes the buffered stripe early, then asks `relieve` to release another
    /// part, then stops early so the caller rolls the part when `allow_roll`, and finally
    /// narrows the rows written at once before failing with the pool's error. With
    /// `allow_roll` it also stops once `should_roll` holds.
    pub fn write<W: Write + RetainedOutput>(
        &mut self,
        fragment: &mut GooseFragment<W>,
        batch: &RowVector,
        allow_roll: bool,
        relieve: &mut dyn FnMut() -> exn::Result<bool, IoError>,
    ) -> exn::Result<usize, IoError> {
        let mut offset = 0;
        let mut rows = batch.num_rows;
        while offset < batch.num_rows {
            rows = rows.min(batch.num_rows - offset);
            let pending = fragment.pending_bytes();
            let incoming = batch.decoded_bytes_in_range(offset..offset + rows);
            let work = pending
                .saturating_add(incoming)
                .saturating_mul(GOOSE_STRIPE_ENCODE_COPIES);
            if work > self.target_work {
                if pending > 0 {
                    self.flush(fragment, allow_roll)?;
                    if self.over_budget {
                        break;
                    }
                    continue;
                }
                if rows > 1 {
                    rows = rows.div_ceil(2);
                    continue;
                }
            }
            if let Err(error) = self.charge(self.retained(fragment).saturating_add(work)) {
                if error.code != ErrorCode::MemoryLimitExceeded {
                    return Err(error);
                }
                if pending > 0 {
                    self.flush(fragment, allow_roll)?;
                    if self.over_budget {
                        break;
                    }
                    continue;
                }
                if relieve()? {
                    continue;
                }
                if allow_roll && fragment.stripe_count() > 0 {
                    return Ok(offset);
                }
                if rows > 1 {
                    rows = rows.div_ceil(2);
                    continue;
                }
                let detail = IoError::new(
                    error.code,
                    format!(
                        "{} (Goose writer {} stripes, {} bytes retained, next row {} bytes)",
                        error.message,
                        fragment.stripe_count(),
                        self.retained(fragment),
                        work
                    ),
                );
                return Err(error.raise(detail));
            }
            if rows == batch.num_rows {
                fragment.write_batch(batch)?;
            } else {
                fragment.write_batch(&batch.slice(offset, rows))?;
            }
            // Keep room to encode the buffered stripe even if other operators consume the
            // remaining pool.
            let held = self.retained(fragment).saturating_add(
                fragment
                    .pending_bytes()
                    .saturating_mul(GOOSE_STRIPE_ENCODE_COPIES),
            );
            offset += rows;
            self.settle(held, allow_roll)?;
            if allow_roll && self.should_roll(fragment) {
                break;
            }
        }
        Ok(offset)
    }

    pub fn flush<W: Write + RetainedOutput>(
        &mut self,
        fragment: &mut GooseFragment<W>,
        allow_roll: bool,
    ) -> exn::Result<(), IoError> {
        fragment.flush_stripe()?;
        let retained = self.retained(fragment);
        self.settle(retained, allow_roll)
    }

    /// Close a directory shard before its catalog and in-memory output exceed the soft
    /// working target, or once they outgrow the pool.
    pub fn should_roll<W: RetainedOutput>(&self, fragment: &GooseFragment<W>) -> bool {
        self.over_budget
            || self.encoded(fragment) > self.target_work.max(self.stripe_footer.saturating_mul(4))
    }
}

/// Lock-free per-morsel-driver streaming sink writer.
///
/// Each driver writes into its own unique shard sequence under `staging_dir`, supporting
/// automatic file rolling at `config.max_file_size_bytes` and Hive `PARTITION BY` subdirs
/// while preserving partition columns inside the Parquet files for full stats/pruning.
pub struct DriverSinkWriter {
    pub(crate) io_wait: Option<goose_vector::source::SinkIoWait>,
    config: SinkConfig,
    schema: Schema,
    custom_driver: Option<Arc<dyn crate::FormatDriver>>,
    single_file_target: bool,
    iceberg_field_ids: Option<Vec<i32>>,
    iceberg_write_schema: Option<Arc<IcebergSchema>>,
    /// File format of the Iceberg data files this writer stages.
    iceberg_data_format: IcebergDataFormat,
    remote_store: Option<Arc<OpenDalObjectStore>>,
    remote_uploaded_uris: Vec<String>,
    memory_reservations: Option<goose_vector::SinkMemoryReservations>,
    cancelled: Option<Arc<AtomicBool>>,
    staging_dir: PathBuf,
    run_id: String,
    worker_id: usize,
    driver_id: usize,
    partitions: Vec<hive::PartitionColumn>,
    time_indices: Vec<usize>,
    /// Stored type of each Iceberg column, where it differs from the execution type.
    stored_types: Vec<Option<StoredType>>,
    last_use: u64,
    file_seq: usize,
    active_writers: HashMap<Vec<Option<String>>, ActivePartWriter>,
    completed_files: Vec<StagedDataFile>,
    total_rows: u64,
    total_bytes: u64,
}

/// Most Iceberg write layouts a process keeps for the drivers of running sinks.
const SHARED_ICEBERG_WRITE_LAYOUTS: usize = 64;

type IcebergWriteLayout = (Arc<IcebergSchema>, IcebergDataFormat);
type IcebergLayoutSlot = Arc<parking_lot::Mutex<Option<IcebergWriteLayout>>>;

/// Layouts resolved for recent sink runs, oldest first. Every driver of a run opens a writer,
/// and without sharing each one would list and read the table metadata again.
static ICEBERG_WRITE_LAYOUTS: parking_lot::Mutex<
    std::collections::VecDeque<(IcebergLayoutKey, IcebergLayoutSlot)>,
> = parking_lot::Mutex::new(std::collections::VecDeque::new());

/// Resolves the layout for `key` once per sink run. Concurrent drivers of the run wait for the
/// first resolution, and a failed one is retried by the next driver. A writer without a
/// shared run ID resolves its own layout.
pub(crate) fn shared_iceberg_write_layout(
    key: Option<IcebergLayoutKey>,
    resolve: impl FnOnce() -> exn::Result<IcebergWriteLayout, IoError>,
) -> exn::Result<IcebergWriteLayout, IoError> {
    let Some(key) = key.filter(|key| !key.run_id.is_empty()) else {
        return resolve();
    };
    let slot = {
        let mut layouts = ICEBERG_WRITE_LAYOUTS.lock();
        match layouts.iter().find(|(candidate, _)| *candidate == key) {
            Some((_, slot)) => Arc::clone(slot),
            None => {
                if layouts.len() >= SHARED_ICEBERG_WRITE_LAYOUTS {
                    layouts.pop_front();
                }
                let slot = IcebergLayoutSlot::default();
                layouts.push_back((key, Arc::clone(&slot)));
                slot
            }
        }
    };
    let mut layout = slot.lock();
    if let Some(layout) = layout.as_ref() {
        return Ok(layout.clone());
    }
    let resolved = resolve()?;
    *layout = Some(resolved.clone());
    Ok(resolved)
}

impl Drop for DriverSinkWriter {
    fn drop(&mut self) {
        if let Some(store) = &self.remote_store {
            let _ = delete_remote_objects(store, &self.remote_uploaded_uris, true);
        }
    }
}

impl DriverSinkWriter {
    pub fn new(
        config: SinkConfig,
        schema: Schema,
        staging_dir: impl AsRef<Path>,
        worker_id: usize,
        driver_id: usize,
    ) -> exn::Result<Self, IoError> {
        let target_loc = config.target_location();
        config.check_target_write(&target_loc)?;
        let custom_driver = config.resolve_custom_driver()?;
        if config.format == SinkFormat::Memory && custom_driver.is_none() {
            exn::bail!(IoError::invalid_sql("Memory sink requires a session"));
        }
        if custom_driver.is_none() {
            config.validate_write_options(&schema)?;
        }
        let partitions = partition_columns(&config, &schema)?;
        let single_file_target = custom_driver.as_ref().map_or_else(
            || config.is_single_file_target(),
            |driver| driver.is_single_file_sink_target(&target_loc),
        );
        if single_file_target && config.write_mode == SinkWriteMode::Append {
            let ext = custom_driver.as_ref().map_or_else(
                || config.part_file_extension(),
                |driver| driver.sink_file_extension(),
            );
            let suffix = if config.format == SinkFormat::Parquet {
                "; use a directory target or Iceberg format"
            } else {
                "; use a directory target"
            };
            exn::bail!(IoError::data_corruption(format!(
                "Cannot APPEND to a single .{ext} file{suffix}"
            )));
        }
        if single_file_target && !config.partition_by.is_empty() {
            let ext = custom_driver.as_ref().map_or_else(
                || config.part_file_extension(),
                |driver| driver.sink_file_extension(),
            );
            exn::bail!(IoError::data_corruption(format!(
                "Cannot use PARTITION BY with a single .{ext} file target; use a directory path"
            )));
        }

        let staging_dir = staging_dir.as_ref().to_path_buf();
        validate_staging_dir_location(&target_loc, &staging_dir)?;
        let shared_run_id = staging_dir
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_prefix(STAGING_DIR_PREFIX))
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string());
        let run_id = shared_run_id.clone().unwrap_or_else(new_run_id);

        let remote_store = if is_remote_uri(&target_loc) {
            Some(Arc::new(OpenDalObjectStore::from_uri(
                &target_loc,
                config.credentials.clone(),
            )?))
        } else {
            None
        };

        let (iceberg_write_schema, iceberg_data_format) =
            if config.format == SinkFormat::Iceberg && custom_driver.is_none() {
                let requested = config.requested_iceberg_data_format()?;
                let key = shared_run_id.map(|run_id| IcebergLayoutKey {
                    run_id,
                    target: target_loc.clone(),
                    write_mode: config.write_mode,
                    requested,
                    base_spec: config.iceberg_base_spec.clone(),
                    temporal_columns: config.iceberg_temporal_columns.clone(),
                    schema: schema.clone(),
                });
                let (resolved, format) = shared_iceberg_write_layout(key, || {
                    let (ice_schema, format) = resolve_iceberg_write_layout_location(
                        &target_loc,
                        &schema,
                        config.write_mode,
                        &config.credentials,
                        requested,
                        &config.iceberg_write_options(),
                    )?;
                    Ok((Arc::new(ice_schema), format))
                })?;
                (Some(resolved), format)
            } else {
                (None, IcebergDataFormat::Parquet)
            };
        if iceberg_data_format == IcebergDataFormat::Goose {
            config.goose_write_options().validate_for_schema(&schema)?;
        }
        let iceberg_field_ids = iceberg_write_schema
            .as_ref()
            .map(|ice| ice.fields.iter().map(|field| field.id).collect());
        let time_indices = iceberg_write_schema
            .iter()
            .flat_map(|ice| ice.fields.iter())
            .enumerate()
            .filter_map(|(idx, field)| (field.primitive_type() == Some("time")).then_some(idx))
            .collect();

        let stored_types = iceberg_write_schema
            .iter()
            .flat_map(|ice| ice.fields.iter())
            .map(|field| field.stored_type())
            .collect();

        Ok(Self {
            config,
            schema,
            custom_driver,
            single_file_target,
            iceberg_field_ids,
            iceberg_write_schema,
            iceberg_data_format,
            remote_store,
            remote_uploaded_uris: Vec::new(),
            io_wait: None,
            memory_reservations: None,
            cancelled: None,
            staging_dir,
            run_id,
            worker_id,
            driver_id,
            partitions,
            time_indices,
            stored_types,
            last_use: 0,
            file_seq: 0,
            active_writers: HashMap::new(),
            completed_files: Vec::new(),
            total_rows: 0,
            total_bytes: 0,
        })
    }

    pub(crate) fn set_memory_reservations(
        &mut self,
        reservations: goose_vector::SinkMemoryReservations,
    ) {
        self.memory_reservations = Some(reservations);
    }

    pub(crate) fn set_cancelled(&mut self, cancelled: Option<Arc<AtomicBool>>) {
        self.cancelled = cancelled;
    }

    fn check_cancelled(&self) -> exn::Result<(), IoError> {
        if QueryDeadline::current().remaining_ms() == Some(0) {
            exn::bail!(IoError::new(ErrorCode::Cancelled, "Query deadline expired"));
        }
        if self
            .cancelled
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            exn::bail!(IoError::new(ErrorCode::Cancelled, "Sink writer cancelled"));
        }
        Ok(())
    }

    /// Streams a `RowVector` (compacted or with an active selection vector) into staged file(s).
    pub fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        self.check_cancelled()?;
        let mut compact = batch.compact();
        if compact.num_rows == 0 {
            return Ok(());
        }

        if let Some(ice) = &self.iceberg_write_schema {
            compact = conform_batch(&ice.fields, &self.stored_types, compact)?;
        }
        for &idx in &self.time_indices {
            let column = compact.column(idx);
            for row in 0..compact.num_rows {
                if let goose_ir::ScalarValue::Int64(us) = column.get_scalar(row)
                    && !(0..crate::iceberg::partition::MICROS_PER_DAY).contains(&us)
                {
                    exn::bail!(IoError::invalid_sql(
                        "Iceberg TIME must be microseconds within one day"
                    ));
                }
            }
        }
        if self.partitions.is_empty() {
            self.write_to_partition(Vec::new(), &compact)?;
            return Ok(());
        }

        // Avoid a take for a single partition and compute each row's transforms only once.
        let first_key = self.extract_partition_key(&compact, 0)?;
        let mut groups: BTreeMap<Vec<Option<String>>, Vec<u32>> = BTreeMap::new();
        for row in 1..compact.num_rows {
            let key = self.extract_partition_key(&compact, row)?;
            if groups.is_empty() {
                if key == first_key {
                    continue;
                }
                groups.insert(first_key.clone(), (0..row as u32).collect());
            }
            groups.entry(key).or_default().push(row as u32);
        }
        if groups.is_empty() {
            return self.write_to_partition(first_key, &compact);
        }

        for (key, indices) in groups {
            let sub = compact.take(&indices);
            self.write_to_partition(key, &sub)?;
        }
        Ok(())
    }

    pub(crate) fn prepare_shared_batch(
        &mut self,
        batch: &RowVector,
    ) -> exn::Result<Option<goose_vector::SinkEncodeTask>, IoError> {
        if self.memory_reservations.is_some()
            || self.custom_driver.is_some()
            || !self.config.is_single_parquet_file()
        {
            self.write_batch(batch)?;
            return Ok(None);
        }
        let key = Vec::new();
        if !self.active_writers.contains_key(&key) {
            let part = self.open_part_writer(&key)?;
            self.active_writers.insert(key.clone(), part);
        }
        let PartWriterInner::Parquet(writer) = &mut self
            .active_writers
            .get_mut(&key)
            .expect("single-file writer initialized")
            .writer
        else {
            unreachable!("single Parquet target uses a Parquet writer");
        };
        writer.prepare_shared_batch_with_wait(batch, self.io_wait)
    }

    fn extract_partition_key(
        &self,
        batch: &RowVector,
        row: usize,
    ) -> exn::Result<Vec<Option<String>>, IoError> {
        self.partitions
            .iter()
            .map(|column| {
                let sv = batch.column(column.source).get_scalar(row);
                let stored = self.stored_types.get(column.source).copied().flatten();
                let value = transform_stored_value(stored, column.transform, sv)?;
                Ok(scalar_to_partition_string(&value))
            })
            .collect()
    }

    fn write_to_partition(
        &mut self,
        key: Vec<Option<String>>,
        batch: &RowVector,
    ) -> exn::Result<(), IoError> {
        let allow_roll = !self.single_file_target && self.config.max_file_size_bytes > 0;

        let input = batch;
        let mut offset = 0;
        while offset < input.num_rows {
            let tail;
            let batch = if offset == 0 {
                input
            } else {
                tail = input.slice(offset, input.num_rows - offset);
                &tail
            };
            // The part leaves the map while it writes so that memory pressure can close the
            // other open parts.
            let mut active = match self.active_writers.remove(&key) {
                Some(active) => active,
                None => self.open_part_writer(&key)?,
            };
            let (consumed, est_bytes, footer_pressure) = self.write_part(&mut active, batch)?;
            let should_roll = consumed < batch.num_rows
                || (!self.single_file_target && footer_pressure)
                || (allow_roll && est_bytes >= self.config.max_file_size_bytes);

            if should_roll {
                self.close_active_writer(active)?;
            } else {
                self.last_use += 1;
                active.last_use = self.last_use;
                self.active_writers.insert(key.clone(), active);
            }
            if consumed == batch.num_rows {
                return Ok(());
            }
            offset += consumed;
        }
        Ok(())
    }

    /// Writes rows from the front of `batch` into `active` and returns the rows written, the
    /// part's estimated size, and whether its retained memory asks for a roll.
    fn write_part(
        &mut self,
        active: &mut ActivePartWriter,
        batch: &RowVector,
    ) -> exn::Result<(usize, u64, bool), IoError> {
        let allow_roll = !self.single_file_target;
        let mut relieve = || self.relieve_memory_pressure();
        let mut consumed = batch.num_rows;
        let est_bytes = match (&mut active.writer, &mut active.memory) {
            (PartWriterInner::Parquet(w), Some(PartMemory::Parquet(memory))) => {
                consumed = memory.write(w, batch, allow_roll, &mut relieve)?;
                w.estimated_bytes_written()
            }
            (PartWriterInner::Parquet(w), _) => {
                w.write_batch(batch)?;
                w.estimated_bytes_written()
            }
            (PartWriterInner::GooseFile(w, _), Some(PartMemory::Goose(memory))) => {
                consumed = memory.write(w, batch, allow_roll, &mut relieve)?;
                w.estimated_bytes_written()
            }
            (PartWriterInner::GooseFile(w, _), _) => {
                w.write_batch(batch)?;
                w.estimated_bytes_written()
            }
            (PartWriterInner::GooseUpload(w), Some(PartMemory::Goose(memory))) => {
                consumed = memory.write(w, batch, allow_roll, &mut relieve)?;
                w.estimated_bytes_written()
            }
            (PartWriterInner::GooseUpload(w), _) => {
                w.write_batch(batch)?;
                w.estimated_bytes_written()
            }
            (PartWriterInner::Text(w), Some(PartMemory::Text(resize))) => {
                w.write_reserved(batch, resize, &mut relieve)?;
                w.estimated_bytes_written()
            }
            (PartWriterInner::Text(w), _) => {
                w.write_batch(batch)?;
                w.estimated_bytes_written()
            }
            (PartWriterInner::Custom(w), _) => {
                w.write_batch(batch)?;
                w.estimated_bytes_written()
            }
        };
        let footer_pressure = match (&active.memory, &active.writer) {
            (Some(PartMemory::Parquet(memory)), PartWriterInner::Parquet(w)) => {
                memory.should_roll(w)
            }
            (Some(PartMemory::Goose(memory)), PartWriterInner::GooseFile(w, _)) => {
                memory.should_roll(w)
            }
            (Some(PartMemory::Goose(memory)), PartWriterInner::GooseUpload(w)) => {
                memory.should_roll(w)
            }
            _ => false,
        };
        Ok((consumed, est_bytes, footer_pressure))
    }

    /// The currently written part is outside the map and cannot evict itself.
    fn relieve_memory_pressure(&mut self) -> exn::Result<bool, IoError> {
        let Some(key) = self
            .active_writers
            .iter()
            .min_by_key(|(_, part)| part.last_use)
            .map(|(key, _)| key.clone())
        else {
            return Ok(false);
        };
        let part = self.active_writers.remove(&key).expect("open part");
        self.close_active_writer(part)?;
        Ok(true)
    }

    fn with_eviction<T>(
        &mut self,
        mut reserve: impl FnMut(&goose_vector::SinkMemoryReservations) -> exn::Result<T, IoError>,
    ) -> exn::Result<Option<T>, IoError> {
        while let Some(make) = &self.memory_reservations {
            match reserve(make) {
                Err(err)
                    if err.code == ErrorCode::MemoryLimitExceeded
                        && self.relieve_memory_pressure()? =>
                {
                    continue;
                }
                result => return result.map(Some),
            }
        }
        Ok(None)
    }

    fn reserve_part_memory(&mut self) -> exn::Result<Option<PartMemory>, IoError> {
        if self.memory_reservations.is_none() || self.custom_driver.is_some() {
            return Ok(None);
        }
        let is_goose =
            self.config.format == SinkFormat::Goose || self.iceberg_goose_field_ids().is_some();
        let text = self
            .config
            .is_text_format()
            .then(|| self.config.text_file_compression().unwrap_or_default());
        let schema = self.schema.clone();
        self.with_eviction(|make| {
            if is_goose {
                return GooseMemory::new(make, &schema).map(PartMemory::Goose);
            }
            if let Some(compression) = text {
                let mut resize = (make.create)();
                resize(TextPartWriter::initial_bytes(&schema, compression))?;
                return Ok(PartMemory::Text(resize));
            }
            ParquetMemory::new(make, &schema).map(PartMemory::Parquet)
        })
    }

    fn open_part_writer(
        &mut self,
        key: &[Option<String>],
    ) -> exn::Result<ActivePartWriter, IoError> {
        // Bound file descriptors even when the query has no memory limit.
        const MAX_OPEN_PARTS: usize = 32;
        let max_parts = match (&self.remote_store, &self.memory_reservations) {
            (Some(_), Some(make)) => (make.target_work_bytes / crate::parquet_writer::UPLOAD_BYTES)
                .clamp(1, MAX_OPEN_PARTS),
            _ => MAX_OPEN_PARTS,
        };
        if self.active_writers.len() >= max_parts {
            self.relieve_memory_pressure()?;
        }
        let memory = self.reserve_part_memory()?;
        let seq = self.file_seq;
        self.file_seq += 1;

        let ext = match &self.custom_driver {
            Some(driver) => driver.sink_file_extension(),
            None if self.config.format == SinkFormat::Iceberg => {
                self.iceberg_data_format.extension()
            }
            None => self.config.part_file_extension(),
        };
        let filename = format!(
            "part-{}-w{}-d{}-{seq:05}.{ext}",
            self.run_id, self.worker_id, self.driver_id
        );
        let (relative_path, partition_values) = format_hive_relative_path(
            &self.partitions,
            key,
            filename,
            self.config.format == SinkFormat::Iceberg,
        );

        let mut writer = if let Some(driver) = &self.custom_driver {
            let path = if self.remote_store.is_some() {
                None
            } else {
                Some(self.prepare_local_part(Path::new(&relative_path))?)
            };
            let destination = path.as_deref().map_or(
                crate::FormatSinkDestination::Remote,
                crate::FormatSinkDestination::Local,
            );
            PartWriterInner::Custom(driver.create_sink_writer(
                &self.config,
                &self.schema,
                destination,
            )?)
        } else if self.remote_store.is_some() {
            let upload = self.open_upload(&relative_path)?;
            if self.config.format == SinkFormat::Goose {
                PartWriterInner::GooseUpload(GooseFragment::new(
                    upload,
                    &self.schema,
                    &self.config.goose_write_options(),
                )?)
            } else if let Some(ids) = self.iceberg_goose_field_ids() {
                PartWriterInner::GooseUpload(GooseFragment::new_with_field_ids(
                    upload,
                    &self.schema,
                    &self.config.goose_write_options(),
                    ids,
                )?)
            } else if self.config.is_text_format() {
                PartWriterInner::Text(TextPartWriter::new_remote(
                    upload,
                    &self.schema,
                    &self.config,
                )?)
            } else {
                PartWriterInner::Parquet(Box::new(AdaptiveParquetWriter::new_remote(
                    upload,
                    &self.schema,
                    self.config.encoder.clone(),
                    self.iceberg_field_ids.as_deref(),
                )?))
            }
        } else {
            let staged_path = self.prepare_local_part(Path::new(&relative_path))?;
            let iceberg_goose = self.iceberg_goose_field_ids();
            if self.config.format == SinkFormat::Goose || iceberg_goose.is_some() {
                let file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&staged_path)
                    .map_err(|e| {
                        IoError::transport(format!("Cannot create Goose fragment: {e}"))
                    })?;
                let options = self.config.goose_write_options();
                let fragment = match iceberg_goose {
                    Some(ids) => {
                        GooseFragment::new_with_field_ids(file, &self.schema, &options, ids)?
                    }
                    None => GooseFragment::new(file, &self.schema, &options)?,
                };
                PartWriterInner::GooseFile(fragment, staged_path)
            } else if self.config.is_text_format() {
                PartWriterInner::Text(TextPartWriter::new_file(
                    &staged_path,
                    &self.schema,
                    &self.config,
                )?)
            } else {
                PartWriterInner::Parquet(Box::new(AdaptiveParquetWriter::new_with_field_ids(
                    &staged_path,
                    &self.schema,
                    self.config.encoder.clone(),
                    self.iceberg_field_ids.as_deref(),
                )?))
            }
        };
        if let PartWriterInner::Parquet(parquet) = &mut writer {
            parquet.set_sort_order(&self.config.sort_order);
            if let Some(ice) = &self.iceberg_write_schema {
                parquet.set_iceberg_types(&ice.fields)?;
            }
        }
        Ok(ActivePartWriter {
            last_use: 0,
            writer,
            memory,
            relative_path,
            partition_values,
        })
    }

    /// Iceberg field IDs to embed when this writer stages `.goose` Iceberg data files.
    fn iceberg_goose_field_ids(&self) -> Option<&[i32]> {
        (self.iceberg_data_format == IcebergDataFormat::Goose)
            .then_some(self.iceberg_field_ids.as_deref())
            .flatten()
    }

    fn prepare_local_part(&self, relative: &Path) -> exn::Result<PathBuf, IoError> {
        if let Some(parent) = self
            .staging_dir
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent).map_err(|e| {
                IoError::internal(format!("Failed to create {}: {e}", parent.display()))
            })?;
        }
        ensure_directories(
            &self.staging_dir,
            relative.parent().unwrap_or(Path::new("")),
        )?;
        Ok(self.staging_dir.join(relative))
    }

    fn upload_destination(&self, relative_path: &str) -> exn::Result<(String, bool), IoError> {
        let target = crate::canonicalize_remote_uri(&self.config.target_location())?;
        let trimmed = target.trim_end_matches('/');
        let uri = if self.single_file_target {
            format!(
                "{}{relative_path}",
                remote_single_file_staging_prefix(trimmed, &self.run_id)?
            )
        } else if self.config.format == SinkFormat::Iceberg {
            child_uri(
                trimmed,
                &format!("data/staged-{}/{relative_path}", self.run_id),
            )
        } else {
            child_uri(trimmed, relative_path)
        };
        self.config
            .credentials
            .location_policy()
            .check_write_path(&uri)?;
        self.check_cancelled()?;
        let exclusive = self.custom_driver.is_some()
            || self.single_file_target
            || (self.config.format != SinkFormat::Iceberg
                && self.config.write_mode == SinkWriteMode::Append);
        Ok((uri, exclusive))
    }

    fn open_upload(
        &mut self,
        relative_path: &str,
    ) -> exn::Result<crate::parquet_writer::Upload, IoError> {
        let (uri, exclusive) = self.upload_destination(relative_path)?;
        let reservation = self.with_eviction(crate::parquet_writer::reserve_upload)?;
        crate::parquet_writer::ObjectWriter::open(
            self.remote_store.clone().expect("remote part"),
            uri,
            exclusive,
            self.cancelled.clone(),
            self.io_wait,
            reservation,
        )
    }

    fn upload_part(&mut self, relative_path: &str, data: Vec<u8>) -> exn::Result<String, IoError> {
        let (uri, exclusive) = self.upload_destination(relative_path)?;
        let store = self.remote_store.as_ref().expect("remote part");
        let st = Arc::clone(store);
        let uri_c = uri.clone();
        if exclusive {
            crate::run_io(async move { st.write_if_not_exists(&uri_c, data).await })?;
        } else {
            crate::run_io(async move { st.write_all(&uri_c, data).await })?;
        }
        self.remote_uploaded_uris.push(uri.clone());
        Ok(uri)
    }

    fn close_custom_part(
        &mut self,
        writer: Box<dyn crate::FormatSinkWriter>,
        relative_path: String,
        partition_values: Vec<(String, Option<String>)>,
    ) -> exn::Result<(), IoError> {
        let part = writer.finish()?;
        let staged_path = self.staging_dir.join(&relative_path);
        let (bytes_written, remote_uri) = match (&self.remote_store, part.remote_data) {
            (Some(_), Some(data)) => {
                let len = data.len() as u64;
                (len, Some(self.upload_part(&relative_path, data)?))
            }
            (None, None) => (part.bytes_written, None),
            _ => exn::bail!(IoError::internal(
                "Custom sink produced a part for the wrong destination"
            )),
        };
        self.total_rows += part.rows_written;
        self.total_bytes += bytes_written;
        self.completed_files.push(StagedDataFile {
            staged_path,
            relative_path,
            partition_values,
            rows_written: part.rows_written,
            bytes_written,
            encode_report: empty_text_encode_report(part.rows_written, bytes_written),
            remote_uri,
            iceberg_footer_stats: None,
            custom_meta_json: part.custom_meta_json,
        });
        Ok(())
    }

    fn close_active_writer(&mut self, active: ActivePartWriter) -> exn::Result<(), IoError> {
        self.check_cancelled()?;
        if let PartWriterInner::Custom(w) = active.writer {
            return self.close_custom_part(w, active.relative_path, active.partition_values);
        }
        let (
            rows_written,
            bytes_written,
            encode_report,
            logical_staged_path,
            remote_uri,
            iceberg_footer_stats,
        ) = if self.remote_store.is_some() {
            let (uri, data_len, rows_written, encode_report, stats) = match active.writer {
                PartWriterInner::Parquet(w) => {
                    let (uri, summary, metadata) = w.finish_remote()?;
                    self.remote_uploaded_uris.push(uri.clone());
                    let ice_stats = match &self.iceberg_write_schema {
                        Some(ice_schema) => Some(
                            crate::iceberg::writer::compute_parquet_footer_stats_from_metadata(
                                &metadata,
                                &self.schema,
                                ice_schema,
                            )?,
                        ),
                        None => None,
                    };
                    (
                        uri,
                        summary.bytes_written,
                        summary.rows_written,
                        summary.encode_report,
                        ice_stats,
                    )
                }
                PartWriterInner::Text(w) => {
                    let (uri, rows, bytes) = w.finish_remote()?;
                    self.remote_uploaded_uris.push(uri.clone());
                    (
                        uri,
                        bytes,
                        rows,
                        empty_text_encode_report(rows, bytes),
                        None,
                    )
                }
                PartWriterInner::GooseUpload(w) => {
                    let (mut upload, rows, bytes, columns) = w.finish_with_columns()?;
                    // Iceberg statistics come from the catalog summary just written, so the
                    // coordinator commits this file without reading it back.
                    let ice_stats = match &self.iceberg_write_schema {
                        Some(ice_schema) => Some(crate::iceberg::writer::goose_file_stats(
                            rows,
                            &self.schema,
                            &columns,
                            &self.schema,
                            ice_schema,
                        )?),
                        None => None,
                    };
                    let uri = crate::parquet_writer::ObjectWriter::complete(&mut upload)?;
                    self.remote_uploaded_uris.push(uri.clone());
                    (
                        uri,
                        bytes,
                        rows,
                        empty_text_encode_report(rows, bytes),
                        ice_stats,
                    )
                }
                PartWriterInner::Custom(_) => unreachable!("already closed custom part"),
                PartWriterInner::GooseFile(_, _) => {
                    exn::bail!(IoError::internal("Expected a remote Goose fragment"));
                }
            };

            (
                rows_written,
                data_len,
                encode_report,
                self.staging_dir.join(Path::new(&active.relative_path)),
                Some(uri),
                stats,
            )
        } else {
            match active.writer {
                PartWriterInner::Parquet(w) => {
                    let summary = w.finish()?;
                    let staged_path = summary.path.clone();
                    let bytes = summary.bytes_written;
                    (
                        summary.rows_written,
                        bytes,
                        summary.encode_report,
                        staged_path,
                        None,
                        None,
                    )
                }
                PartWriterInner::Text(w) => {
                    let (staged_path, rows, bytes) = w.finish_file()?;
                    (
                        rows,
                        bytes,
                        empty_text_encode_report(rows, bytes),
                        staged_path,
                        None,
                        None,
                    )
                }
                PartWriterInner::GooseFile(w, path) => {
                    let (_, rows, bytes) = w.finish()?;
                    (
                        rows,
                        bytes,
                        empty_text_encode_report(rows, bytes),
                        path,
                        None,
                        None,
                    )
                }
                PartWriterInner::Custom(_) => unreachable!("already closed custom part"),
                PartWriterInner::GooseUpload(_) => {
                    exn::bail!(IoError::internal("Expected a local Goose fragment"));
                }
            }
        };
        self.total_rows += rows_written;
        self.total_bytes += bytes_written;
        self.completed_files.push(StagedDataFile {
            staged_path: logical_staged_path,
            relative_path: active.relative_path,
            partition_values: active.partition_values,
            rows_written,
            bytes_written,
            encode_report,
            remote_uri,
            iceberg_footer_stats,
            custom_meta_json: None,
        });
        Ok(())
    }

    /// Finalizes all open partition writers and returns this driver's staged outcome.
    /// If 0 rows were written to this driver, returns 0 staged files.
    pub fn finish(mut self) -> exn::Result<DriverSinkOutcome, IoError> {
        self.check_cancelled()?;
        let mut keys: Vec<Vec<Option<String>>> = self.active_writers.keys().cloned().collect();
        keys.sort();
        for key in keys {
            if let Some(active) = self.active_writers.remove(&key) {
                self.close_active_writer(active)?;
            }
        }
        self.check_cancelled()?;
        // Ownership of remote staged objects transfers to the coordinator commit / abort handler.
        self.remote_uploaded_uris.clear();
        let encode_reports = self
            .completed_files
            .iter()
            .map(|f| f.encode_report.clone())
            .collect();

        Ok(DriverSinkOutcome {
            worker_id: self.worker_id,
            driver_id: self.driver_id,
            staging_dir: self.staging_dir.clone(),
            staged_files: std::mem::take(&mut self.completed_files),
            rows_written: self.total_rows,
            bytes_written: self.total_bytes,
            encode_reports,
        })
    }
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
    if remote {
        cleanup.remote_abort = Some(config);
        config.validate_dataset_target(&target_loc)?;
        cleanup.remote_abort = None;
    }
    let summary = if config.is_custom() {
        let mut custom = config.clone();
        custom.format = SinkFormat::Custom;
        cleanup.remote_abort = remote.then_some(config);
        let mut summary = commit_custom(&custom, schema, &target_loc, outcomes)?;
        summary.format = SinkFormat::Custom;
        summary.custom_driver.clone_from(&custom.custom_driver);
        cleanup.remote_abort = None;
        summary
    } else if remote {
        commit_sink_remote(config, &target_loc, schema, outcomes)?
    } else {
        let mut local = config.clone();
        local.target_path = absolute_local_path(&target_loc)?;
        let _lock = lock::lock_dataset_target(&local)?;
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
    remote_abort: Option<&'a SinkConfig>,
    staging_dirs: BTreeSet<PathBuf>,
}

impl Drop for SinkCommitCleanup<'_> {
    fn drop(&mut self) {
        if !self.remote {
            crate::location::invalidate_local_snapshots(&self.target_location);
        }
        crate::caching::invalidate_process_cache_version(&self.target_location);
        crate::caching::invalidate_process_cache_version_prefix(&self.target_location);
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
    let files = collect_and_validate_staged_files(config, target_location, outcomes)?;
    let mut config = config.clone();
    if is_remote_uri(target_location) {
        config.target_path = PathBuf::from(target_location);
        driver.commit_sink(&config, schema, files)
    } else {
        config.target_path = absolute_local_path(target_location)?;
        let _lock = lock::lock_dataset_target(&config)?;
        driver.commit_sink(&config, schema, files)
    }
}

fn collect_and_validate_staged_files(
    config: &SinkConfig,
    target_location: &str,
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
    let trimmed_target = target_location.trim_end_matches('/');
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

fn commit_sink_remote(
    config: &SinkConfig,
    target_location: &str,
    schema: &Schema,
    outcomes: Vec<DriverSinkOutcome>,
) -> exn::Result<SinkCommitSummary, IoError> {
    validate_partition_columns(config, schema)?;
    let staged_files = collect_and_validate_staged_files(config, target_location, outcomes)?;
    match config.format {
        SinkFormat::Custom => exn::bail!(IoError::internal("Missing custom sink driver")),
        SinkFormat::Memory => exn::bail!(IoError::invalid_sql("Memory sink requires a session")),
        SinkFormat::Iceberg => commit_iceberg_remote(config, target_location, schema, staged_files),
        SinkFormat::Parquet | SinkFormat::Goose | SinkFormat::Jsonl | SinkFormat::Csv => {
            dataset::commit_remote(config, target_location, schema, staged_files)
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
    let staged_files = collect_and_validate_staged_files(config, target_location, outcomes)?;

    match config.format {
        SinkFormat::Custom => exn::bail!(IoError::internal("Missing custom sink driver")),
        SinkFormat::Memory => exn::bail!(IoError::invalid_sql("Memory sink requires a session")),
        SinkFormat::Iceberg => commit_iceberg(config, schema, staged_files),
        SinkFormat::Parquet | SinkFormat::Goose | SinkFormat::Jsonl | SinkFormat::Csv => {
            dataset::commit_local(config, schema, staged_files)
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
        custom_driver: None,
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
        return Err(exn::Exn::new(IoError::cas_conflict(format!(
            "Iceberg table already exists at {}",
            target.display()
        ))));
    }

    let ice_mode = match config.write_mode {
        SinkWriteMode::Append => IcebergCommitMode::Append,
        SinkWriteMode::Overwrite | SinkWriteMode::ErrorIfExists => IcebergCommitMode::Overwrite,
    };
    dataset::validate_iceberg_overwrite(config, &staged_files)?;
    let (ice_staged, encode_reports, rows_written, bytes_written) =
        staged_files_to_iceberg(&partition_columns(config, schema)?, staged_files, false)?;

    let commit_res = IcebergTableWriter::commit_parquet_files_locked(
        target,
        schema,
        &config.partition_by,
        &ice_staged,
        ice_mode,
        config.write_mode == SinkWriteMode::ErrorIfExists,
        &config.iceberg_write_options(),
        &config.credentials,
    )?;

    Ok(SinkCommitSummary {
        target_path: target.clone(),
        format: SinkFormat::Iceberg,
        custom_driver: None,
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
