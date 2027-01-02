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

//! Native `.goose` single-table storage, Apache Iceberg v1–v3 catalogs/readers/writers/compaction,
//! atomic multi-driver dataset sink publication, `FormatDriver` SPI, `Goosefile` workspace/mount
//! governance, and worker storage provider wiring.

pub(crate) mod delete_mask;
#[cfg(feature = "test-utils")]
pub mod format_spi;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod format_spi;
mod global;
pub mod iceberg;
pub(crate) mod location;
pub(crate) mod open;
pub(crate) mod parquet_variant;
pub mod sink;
pub(crate) mod stage_scan;
pub mod storage_provider;
pub mod workspace;

#[cfg(feature = "test-utils")]
pub mod test_utils;

// Internal crate-relative aliases to `goose_io` core primitives so moved lakehouse/workspace
// modules stay minimal pure moves without re-exporting `goose-io`'s public surface.
pub use format_spi::FormatDriver;
pub use format_spi::FormatOpenContext;
pub use format_spi::FormatRegistry;
pub use format_spi::FormatSinkDestination;
pub use format_spi::FormatSinkPart;
pub use format_spi::FormatSinkWriter;
pub use format_spi::FormatStageContext;
pub use global::LakehouseGlobalContext;
pub(crate) use goose_io::AdaptiveEncoderConfig;
#[cfg(feature = "test-utils")]
pub(crate) use goose_io::AdaptiveParquetWriter;
pub(crate) use goose_io::BoxFuture;
pub(crate) use goose_io::CacheHint;
pub(crate) use goose_io::CachedChunkReader;
pub(crate) use goose_io::CachedObjectReader;
pub(crate) use goose_io::DiskSpillRuntime;
pub use goose_io::GooseColumnWriteOptions;
pub use goose_io::GooseFile;
pub use goose_io::GooseFileWriter;
pub use goose_io::GooseSortKey;
pub use goose_io::GooseTableSource;
pub use goose_io::GooseWriteOptions;
pub use goose_io::GooseWriteSummary;
pub(crate) use goose_io::HttpUrlPolicy;
pub(crate) use goose_io::IoError;
pub(crate) use goose_io::IoGlobalContext;
pub(crate) use goose_io::IoMorsel;
pub(crate) use goose_io::LocalPathPolicy;
pub(crate) use goose_io::LocationPolicy;
pub(crate) use goose_io::ObjectStore;
pub(crate) use goose_io::ObjectStoreScanOptions;
pub(crate) use goose_io::OpenDalObjectStore;
pub(crate) use goose_io::ParquetTableSource;
pub(crate) use goose_io::QuerySpillAccount;
pub(crate) use goose_io::RestErrorDetail;
#[cfg(feature = "test-utils")]
pub(crate) use goose_io::StreamingParquetWriter;
pub(crate) use goose_io::TableSource;
pub(crate) use goose_io::TextCompression;
pub(crate) use goose_io::TextFormat;
pub(crate) use goose_io::TextScanOptions;
pub(crate) use goose_io::WireGrantEntry;
pub(crate) use goose_io::absolute_local_path;
pub(crate) use goose_io::adaptive_encoder;
pub(crate) use goose_io::arrow_ffi;
pub(crate) use goose_io::auth;
pub(crate) use goose_io::aws_credentials;
pub(crate) use goose_io::caching;
pub(crate) use goose_io::canonicalize_remote_uri;
pub(crate) use goose_io::child_uri;
pub(crate) use goose_io::contains_glob;
pub(crate) use goose_io::credentials;
pub(crate) use goose_io::dataset_layout;
pub(crate) use goose_io::error_detail;
pub(crate) use goose_io::glob_hive;
pub use goose_io::goose_db;
pub use goose_io::goose_format;
pub(crate) use goose_io::http_client;
pub(crate) use goose_io::is_missing_bucket_or_container;
pub(crate) use goose_io::is_remote_uri;
pub(crate) use goose_io::is_stdin_location;
pub(crate) use goose_io::is_supported_data_extension;
pub(crate) use goose_io::local_access_error;
pub(crate) use goose_io::local_io;
pub(crate) use goose_io::local_path_from_location;
pub(crate) use goose_io::local_scan;
pub(crate) use goose_io::object_store;
pub(crate) use goose_io::open_store_for_location;
pub(crate) use goose_io::opendal_store;
pub(crate) use goose_io::parquet_decoder;
pub(crate) use goose_io::parquet_reader;
pub(crate) use goose_io::parquet_writer;
pub(crate) use goose_io::percent;
pub(crate) use goose_io::policy;
pub(crate) use goose_io::pread;
pub(crate) use goose_io::redact_uri;
pub(crate) use goose_io::redact_uri_in_text;
pub(crate) use goose_io::run_io;
pub(crate) use goose_io::shuffle_store;
pub(crate) use goose_io::source_partition_columns;
pub(crate) use goose_io::spill;
pub(crate) use goose_io::table_source;
pub(crate) use goose_io::text_source;
pub use goose_io::write_goose_file;
pub use iceberg::CompactionGroupOutcome;
pub use iceberg::CompactionGroupTask;
pub use iceberg::DEFAULT_COMPACT_MANIFEST_BYTES;
pub use iceberg::DEFAULT_COMPACT_TARGET_FILE_BYTES;
pub use iceberg::DataCompactionConfig;
pub use iceberg::DataCompactionReport;
pub use iceberg::ExpireSnapshotsReport;
pub use iceberg::IcebergCloneReport;
pub use iceberg::IcebergCloneRequest;
pub use iceberg::IcebergDiffTableSource;
pub use iceberg::IcebergMetadataTable;
pub use iceberg::IcebergRefKind;
pub use iceberg::IcebergSnapshot;
pub use iceberg::IcebergSnapshotSelector;
pub use iceberg::IcebergTableMetadata;
pub use iceberg::IcebergTableSource;
pub use iceberg::IcebergTableWriter;
pub use iceberg::OrphanFilesReport;
#[cfg(feature = "test-utils")]
pub use iceberg::ParquetWriterIcebergExt;
pub use iceberg::PartitionConfig;
pub use iceberg::PartitionTransform;
pub use iceberg::RewriteManifestsReport;
pub use iceberg::cleanup_aborted_remote_compaction;
pub use iceberg::clone_iceberg_table;
#[cfg(feature = "test-utils")]
pub use iceberg::commit_data_compaction;
pub use iceberg::commit_data_compaction_location;
pub use iceberg::decode_compaction_outcome_json;
#[cfg(feature = "test-utils")]
pub use iceberg::encode_compaction_task_json;
#[cfg(feature = "test-utils")]
pub use iceberg::execute_compaction_group;
pub use iceberg::execute_compaction_group_location;
pub use iceberg::expire_snapshots;
pub use iceberg::expire_snapshots_location;
#[cfg(feature = "test-utils")]
pub use iceberg::plan_data_compaction;
pub use iceberg::plan_data_compaction_location;
pub use iceberg::remote_compaction_staging_dir;
#[cfg(feature = "test-utils")]
pub use iceberg::remove_orphan_files;
pub use iceberg::remove_orphan_files_location;
#[cfg(feature = "test-utils")]
pub use iceberg::rewrite_manifests;
pub use iceberg::rewrite_manifests_location;
#[cfg(feature = "test-utils")]
pub use location::PurgeOutcome;
#[cfg(feature = "test-utils")]
pub use location::StorageLocation;
#[cfg(feature = "test-utils")]
pub use location::delete_location_directory;
pub use location::delete_location_files;
pub use location::hive_partition;
pub use location::is_dedicated_dir_location;
pub use location::is_parquet_dataset;
pub use location::is_parquet_layout;
pub use location::is_text_dataset;
pub use location::purge_dataset_directory;
#[cfg(feature = "test-utils")]
pub use location::purge_dataset_directory_with_outcome;
pub use location::same_storage_location;
pub use location::validate_dataset_ancestors;
pub use open::BuiltinFileFormat;
pub use open::looks_like_data_location_with_registry;
pub use open::open_any_location_for_host;
pub use open::open_any_location_with_registry;
#[cfg(feature = "test-utils")]
pub use open::open_cached_reader_with_secrets;
pub use open::open_cas_generic_table;
pub use open::open_with_format;
#[cfg(feature = "test-utils")]
pub use sink::CommitOutcome;
pub use sink::DriverSinkOutcome;
#[cfg(feature = "test-utils")]
pub use sink::DriverSinkWriter;
pub use sink::SinkCommitSummary;
pub use sink::SinkConfig;
pub use sink::SinkFormat;
pub use sink::SinkWriteMode;
pub use sink::cleanup_staging_dir;
pub use sink::commit_custom_local_directory;
pub use sink::commit_custom_single_file;
pub use sink::commit_sink;
#[cfg(feature = "test-utils")]
pub use sink::decode_driver_outcomes_json;
pub use sink::discover_parquet_files;
#[cfg(feature = "test-utils")]
pub use sink::encode_driver_outcomes_json;
pub use sink::new_run_id;
pub use sink::staging_dir_for;
#[cfg(feature = "test-utils")]
pub use sink::staging_dir_for_location;
pub use storage_provider::IoStorageProvider;
#[cfg(feature = "test-utils")]
pub use storage_provider::io_sink_runtime;
#[cfg(feature = "test-utils")]
pub use storage_provider::io_storage_provider;
pub use storage_provider::io_storage_provider_with_policy;
#[cfg(feature = "test-utils")]
pub use storage_provider::io_storage_provider_with_spill_dir;
pub(crate) use workspace::delegation;
pub use workspace::governance;
pub use workspace::mounts;
pub use workspace::secrets;
pub(crate) use workspace::sigv4;
