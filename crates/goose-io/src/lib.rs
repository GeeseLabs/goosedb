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

//! Format-agnostic storage and codec layer isolating Apache OpenDAL (`fs`, `s3`, `gcs`, `azblob`,
//! `http`), `cache2` sparse block caching, Parquet scans and writes, Apache Iceberg v2/v3,
//! streaming JSONL/CSV/TSV, `lz4_flex` operator spill, and the dependency-free `#[repr(C)]` Apache
//! Arrow C Data & Stream Interface.

use std::sync::Arc;

mod global;
pub use global::IoGlobalContext;
pub use global::IoRuntime;

pub mod caching;
pub mod grant;
pub mod policy;
pub use caching::CacheHint;
pub use caching::CacheSettings;
pub use caching::CacheStats;
pub use caching::CachingObjectStore;
pub use caching::wrap_with_process_cache;
pub use object_store::LocalFileStore;
pub(crate) mod adaptive_encoder;
mod arrow_batch;
pub mod arrow_ffi;
pub mod arrow_ipc;
pub mod auth;
pub(crate) mod avro_source;
pub mod aws_credentials;
mod cached_reader;
pub mod credentials;
pub mod dataset_layout;
mod decoded_cache;
mod delegation;
mod error_detail;
pub mod execution_log;
pub mod format_spi;
pub mod glob_hive;
pub mod goose_db;
pub mod governance;
pub mod http_client;
pub mod iceberg;
mod io_channel;
pub(crate) mod io_scheduler;
mod local_io;
mod local_scan;
mod location;
pub mod mounts;
pub mod object_store;
pub mod opendal_store;
pub use goose_parquet::decoder as parquet_decoder;
pub(crate) mod parquet_reader;
pub(crate) mod parquet_variant;
pub(crate) mod parquet_writer;
pub mod percent;
pub(crate) mod pread;
pub(crate) mod range_source;
pub mod secrets;
pub mod shuffle_store;
pub mod sink;
pub mod spill;
pub(crate) mod stage_scan;
pub mod storage_provider;
pub mod table_source;
pub(crate) mod text_source;
mod text_stream;
mod uring;
#[cfg(any(windows, feature = "test-utils"))]
mod windows_file;
pub mod workspace;

#[doc(hidden)]
#[cfg(feature = "test-utils")]
pub mod test_utils;

pub use adaptive_encoder::AdaptiveEncoderConfig;
pub use adaptive_encoder::AdaptiveParquetWriter;
pub use adaptive_encoder::ColumnEncodeDecision;
pub use adaptive_encoder::EncoderProfile;
pub use adaptive_encoder::ParquetEncodeReport;
pub use adaptive_encoder::parse_encoder_profile;
pub use adaptive_encoder::plan_parquet_encoding;
pub use adaptive_encoder::write_adaptive_parquet_file;
pub use arrow_ffi::ArrowArray;
pub use arrow_ffi::ArrowArrayStream;
pub use arrow_ffi::ArrowSchema;
pub use arrow_ffi::export_arrow_stream;
pub use arrow_ffi::import_arrow_stream;
pub use avro_source::AvroTableSource;
pub use bytes::Bytes;
pub use cached_reader::CachedChunkReader;
pub use cached_reader::CachedObjectReader;
pub use cached_reader::CachedObjectStream;
pub use cached_reader::ReadOptions;
pub use dataset_layout::DatasetEntryKind;
pub use dataset_layout::PartitionColumnEncoding;
pub use dataset_layout::PartitionLayoutSpec;
pub use error_detail::RestErrorDetail;
pub use error_detail::StorageErrorDetail;
pub use error_detail::error_detail;
pub use error_detail::is_missing_bucket_or_container;
pub use format_spi::FormatDriver;
pub use format_spi::FormatOpenContext;
pub use format_spi::FormatRegistry;
pub use format_spi::FormatSinkDestination;
pub use format_spi::FormatSinkPart;
pub use format_spi::FormatSinkWriter;
pub use format_spi::FormatStageContext;
pub use glob_hive::absolute_local_path;
pub use glob_hive::contains_glob;
pub use glob_hive::expand_locations_with_roots;
pub use glob_hive::is_supported_data_extension;
pub use glob_hive::is_text_data_extension;
pub use global::build_http_client;
pub use goose_db::GooseColumnWriteOptions;
pub use goose_db::GooseFile;
pub use goose_db::GooseFileWriter;
pub use goose_db::GooseSortKey;
pub use goose_db::GooseTableSource;
pub use goose_db::GooseWriteOptions;
pub use goose_db::GooseWriteSummary;
pub use goose_db::write_goose_file;
pub use goose_format;
pub use goose_sample::is_sample_uri;
pub use goose_vector::IoError;
pub use goose_vector::MemoryTableSource;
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
pub use iceberg::PartitionConfig;
pub use iceberg::PartitionTransform;
pub use iceberg::RewriteManifestsReport;
pub use iceberg::cleanup_aborted_remote_compaction;
pub use iceberg::clone_iceberg_table;
pub use iceberg::commit_data_compaction;
pub use iceberg::commit_data_compaction_location;
pub use iceberg::decode_compaction_outcome_json;
pub use iceberg::encode_compaction_task_json;
pub use iceberg::execute_compaction_group;
pub use iceberg::execute_compaction_group_location;
pub use iceberg::expire_snapshots;
pub use iceberg::expire_snapshots_location;
pub use iceberg::plan_data_compaction;
pub use iceberg::plan_data_compaction_location;
pub use iceberg::remote_compaction_staging_dir;
pub use iceberg::remove_orphan_files;
pub use iceberg::remove_orphan_files_location;
pub use iceberg::rewrite_manifests;
pub use iceberg::rewrite_manifests_location;
pub use io_channel::IoOneshotReceiver;
pub use io_channel::IoOneshotSender;
pub use io_channel::IoReceiver;
pub use io_channel::IoSender;
pub use io_channel::bounded_io_channel;
pub use io_channel::io_oneshot;
pub use location::PurgeOutcome;
pub use location::StorageLocation;
pub use location::delete_location_directory;
pub use location::delete_location_files;
pub use location::hive_partition;
pub use location::is_dedicated_dir_location;
pub use location::is_parquet_dataset;
pub use location::is_parquet_layout;
pub use location::is_text_dataset;
pub use location::purge_dataset_directory;
pub use location::purge_dataset_directory_with_outcome;
pub use location::same_storage_location;
pub use location::validate_dataset_ancestors;
pub use object_store::BoxFuture;
pub use object_store::ByteRange;
pub use object_store::CoalesceOptions;
pub use object_store::ObjectReadMetadata;
pub use object_store::ObjectStore;
pub use object_store::ObjectStoreMetrics;
pub use object_store::ObjectStoreMetricsSnapshot;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use object_store::SimulatedObjectStore;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use object_store::SimulatedObjectStoreConfig;
pub use object_store::io_runtime;
pub use object_store::run_io;
pub use opendal_store::OpenDalObjectStore;
pub use opendal_store::canonicalize_remote_uri;
pub use opendal_store::child_uri;
pub use opendal_store::expand_parquet_locations;
pub use opendal_store::is_remote_uri;
pub use opendal_store::local_path_from_location;
pub use opendal_store::open_store_for_location;
pub use opendal_store::redact_uri;
pub use opendal_store::redact_uri_in_text;
pub use parquet_decoder::EarlyPredicate;
pub use parquet_reader::ParquetTableSource;
pub use parquet_reader::metadata::load_parquet_metadata_from_store;
pub use parquet_reader::prefetch::ObjectStoreScanMode;
pub use parquet_reader::prefetch::ObjectStoreScanOptions;
pub use parquet_reader::read_parquet_schema;
pub use parquet_writer::StreamingParquetWriter;
pub use parquet_writer::write_parquet_file;
pub use parquet_writer::write_parquet_file_with_field_ids;
pub use policy::HttpUrlPolicy;
pub use policy::LocalPathPolicy;
pub use policy::LocationPolicy;
pub use pread::PreadFile;
pub use range_source::RangeTableSource;
pub use sink::CommitOutcome;
pub use sink::DriverSinkOutcome;
pub use sink::DriverSinkWriter;
pub use sink::SinkCommitSummary;
pub use sink::SinkConfig;
pub use sink::SinkFormat;
pub use sink::SinkWriteMode;
pub use sink::cleanup_staging_dir;
pub use sink::commit_custom_local_directory;
pub use sink::commit_custom_single_file;
pub use sink::commit_sink;
pub use sink::decode_driver_outcomes_json;
pub use sink::decode_sink_commit_summary_json;
pub use sink::discover_parquet_files;
pub use sink::encode_driver_outcomes_json;
pub use sink::encode_sink_commit_summary_json;
pub use sink::new_run_id;
pub use sink::staging_dir_for;
pub use sink::staging_dir_for_location;
pub use spill::DiskSpillRuntime;
pub use spill::governor::DeviceAccountingSnapshot;
pub use spill::governor::QuerySpillAccount;
pub use spill::governor::QuerySpillState;
pub use spill::governor::ReclaimOutcome;
pub use spill::governor::ShedOutcome;
pub use spill::governor::ShedVictim;
pub use spill::governor::SpillCapacityPolicy;
pub use spill::governor::SpillExtentReservation;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use spill::governor::SpillFaultHook;
pub use spill::governor::SpillGovernor;
pub use spill::governor::SpillPressureState;
pub use spill::governor::SpillSpaceReclaimer;
pub use spill::governor::SpillTier;
pub use spill::object::ObjectStoreSpillRuntime;
pub use spill::object::OpenDalSpillBackend;
pub use spill::object::RemoteSpillBackend;
pub use spill::object::RemoteSpillUpload;
pub use spill::object::SpillUploadPolicy;
pub use spill::object::SpillUploadStats;
pub use spill::tiered::TieredSpillFileReader;
pub use spill::tiered::TieredSpillFileWriter;
pub use spill::tiered::TieredSpillRuntime;
pub use spill::volume::OsVolumeProbe;
pub use spill::volume::SpillVolumeProbe;
pub use spill::volume::SpillVolumeSnapshot;
pub use stage_scan::encode_custom_stage_source;
pub use stage_scan::encode_custom_stage_source_with_options;
pub use storage_provider::IoStorageProvider;
pub use storage_provider::ensure_wire_chunk_compression;
pub use storage_provider::io_sink_runtime;
pub use storage_provider::io_storage_provider;
pub use storage_provider::io_storage_provider_with_policy;
pub use storage_provider::io_storage_provider_with_spill;
pub use storage_provider::io_storage_provider_with_spill_dir;
pub use table_source::CustomMorsel;
pub use table_source::IoMorsel;
pub use table_source::MemoryMorsel;
pub use table_source::ParquetMorsel;
pub use table_source::ScanPlanRequest;
pub use table_source::ScanPlanStats;
pub use table_source::SinkCommitInfo;
pub use table_source::SinkDriverWriter;
pub use table_source::SinkRuntime;
pub use table_source::TableSource;
pub use table_source::WireGrantEntry;
pub use table_source::WorkerStorageProvider;
pub use table_source::source_format_name;
pub use table_source::source_partition_columns;
pub use text_source::StdinBuffer;
pub use text_source::TextFormat;
pub use text_source::TextScanOptions;
pub use text_source::TextTableSource;
pub use text_source::is_stdin_location;
pub use text_stream::TextCompression;

/// Converts filesystem failures without exposing authentication state.
pub fn local_access_error(path: &std::path::Path, error: std::io::Error) -> IoError {
    if let Some(error) = error.get_ref().and_then(|e| e.downcast_ref::<IoError>()) {
        return error.clone();
    }
    let message = format!("Cannot access '{}': {error}", path.display());
    match error.kind() {
        std::io::ErrorKind::NotFound => IoError::table_not_found(message),
        std::io::ErrorKind::PermissionDenied => IoError::internal(message),
        std::io::ErrorKind::StorageFull => {
            IoError::new(goose_ir::ErrorCode::QuotaExceeded, message)
        }
        _ if is_disk_full_os_error(&error) => {
            IoError::new(goose_ir::ErrorCode::QuotaExceeded, message)
        }
        _ => IoError::transport(message),
    }
}

pub(crate) fn is_disk_full_os_error(error: &std::io::Error) -> bool {
    if error.kind() == std::io::ErrorKind::StorageFull {
        return true;
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        matches!(error.raw_os_error(), Some(libc::ENOSPC | libc::EDQUOT))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        false
    }
}

fn unique_folded_names<'a, T>(
    entries: impl Iterator<Item = (&'a str, T)>,
) -> std::collections::HashMap<String, Option<T>> {
    let mut folded = std::collections::HashMap::new();
    for (name, value) in entries {
        folded
            .entry(name.to_ascii_lowercase())
            .and_modify(|previous| *previous = None)
            .or_insert(Some(value));
    }
    folded
}

/// Recognizes path and URI syntax, including extensions registered by this session.
pub fn looks_like_data_location_with_registry(name: &str, registry: &FormatRegistry) -> bool {
    format_spi::FormatCandidates::new(registry).recognizes_extension(name)
        || name.starts_with("goose_scan://")
        || is_remote_uri(name)
        || name
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("file://"))
        || name == "-"
        || contains_glob(name)
        || name.contains('/')
        || std::path::Path::new(name).is_absolute()
        || goose_db::is_goose_location(name)
        || is_supported_data_extension(name)
        || name.to_ascii_lowercase().ends_with(".metadata.json")
}

/// Physical file formats accepted by a built-in scan. Open options are supplied
/// by the SQL binder or by explicit registration; neither path re-detects them.
#[derive(Clone, Copy)]
pub enum BuiltinFileFormat {
    Goose,
    Parquet,
    Avro,
    Text(Option<TextFormat>),
    Iceberg,
}

impl BuiltinFileFormat {
    pub fn named(name: &str) -> Option<Self> {
        match name {
            "goose" => Some(Self::Goose),
            "parquet" => Some(Self::Parquet),
            "avro" => Some(Self::Avro),
            "csv" => Some(Self::Text(Some(TextFormat::Csv))),
            "tsv" => Some(Self::Text(Some(TextFormat::Tsv))),
            "jsonl" | "ndjson" => Some(Self::Text(Some(TextFormat::Jsonl))),
            "iceberg" => Some(Self::Iceberg),
            _ => None,
        }
    }

    pub fn open(
        self,
        name: &str,
        location: &str,
        credentials: credentials::StorageCredentials,
        table: Option<&str>,
        snapshot: Option<i64>,
        options: TextScanOptions,
    ) -> exn::Result<std::sync::Arc<dyn TableSource>, IoError> {
        Ok(match self {
            Self::Goose => {
                if table.is_some() {
                    exn::bail!(IoError::invalid_sql(
                        "Single .goose files contain one table; TABLE option is unsupported"
                    ));
                }
                if !contains_glob(location) && goose_db::is_goose_location(location) {
                    Arc::new(GooseFile::open_location(location, credentials)?.open_table(name))
                } else {
                    let expanded = glob_hive::expand_with_listed_sizes(
                        &[location.to_owned()],
                        &credentials,
                        Some(goose_db::is_goose_location),
                        None,
                    )?;
                    let uris: Vec<String> = expanded.into_iter().map(|f| f.uri).collect();
                    Arc::new(GooseTableSource::open_locations(name, uris, credentials)?)
                }
            }
            Self::Parquet => {
                parquet_reader::ParquetListing::expand(&[location.to_owned()], &credentials)?
                    .open_shared(name, credentials, options.filename)?
            }
            Self::Avro => Arc::new(AvroTableSource::open_locations(
                name,
                vec![location.to_owned()],
                credentials,
                options.filename,
            )?),
            Self::Text(format) => Arc::new(TextTableSource::open_locations_with_options(
                name,
                vec![location.to_owned()],
                format,
                options,
                credentials,
            )?),
            Self::Iceberg => Arc::new(IcebergTableSource::open_location(
                name,
                location,
                snapshot,
                credentials,
            )?),
        })
    }
}

/// Opens a local or remote dataset using built-in formats and the host's registered drivers.
pub fn open_any_location(
    name: impl Into<String>,
    location: &str,
    credentials: credentials::StorageCredentials,
) -> exn::Result<std::sync::Arc<dyn TableSource>, IoError> {
    open_any_location_with_registry(
        name,
        location,
        credentials,
        IoGlobalContext::current().format_registry(),
    )
}

/// Opens a dataset with session registrations taking precedence over host registrations.
/// Built-in types remain authoritative for their file extensions and table directories.
pub fn open_any_location_with_registry(
    name: impl Into<String>,
    location: &str,
    credentials: credentials::StorageCredentials,
    registry: &FormatRegistry,
) -> exn::Result<std::sync::Arc<dyn TableSource>, IoError> {
    let trimmed = location.trim();
    credentials.location_policy().check_read_path(trimmed)?;
    ensure_wire_chunk_compression();
    let table_name = name.into();
    let clean = glob_hive::data_path(trimmed);

    let open = |format: BuiltinFileFormat| {
        format.open(
            &table_name,
            trimmed,
            credentials.clone(),
            None,
            None,
            TextScanOptions::default(),
        )
    };
    if goose_db::is_goose_location(trimmed) {
        return open(BuiltinFileFormat::Goose);
    }
    if glob_hive::is_parquet_extension(clean) {
        return open(BuiltinFileFormat::Parquet);
    }
    if glob_hive::is_avro_extension(clean) {
        return open(BuiltinFileFormat::Avro);
    }
    if is_text_data_extension(clean) || text_source::is_stdin_location(trimmed) {
        return open(BuiltinFileFormat::Text(None));
    }
    if clean.to_ascii_lowercase().ends_with(".metadata.json") {
        return open(BuiltinFileFormat::Iceberg);
    }

    let candidates = format_spi::FormatCandidates::new(registry);
    let non_glob = !contains_glob(trimmed);
    let is_dir = !candidates.is_empty()
        && (clean.ends_with('/')
            || (!is_remote_uri(trimmed)
                && non_glob
                && local_path_from_location(trimmed)?.is_dir()));
    let custom = (!is_dir && non_glob)
        .then(|| candidates.by_extension(trimmed))
        .flatten();
    if let Some(driver) = custom {
        return driver.open_table(&FormatOpenContext::new(
            &table_name,
            trimmed,
            &Default::default(),
            &credentials,
        ));
    }

    // Direct HTTP object stores do not support catalog directory listings.
    let http_magic_probe = non_glob
        && !is_dir
        && candidates.has_magic_probe()
        && opendal_store::uri::is_http_uri(clean);

    // Iceberg accepts explicit .json metadata as well as table directories.
    if non_glob && (!http_magic_probe || clean.to_ascii_lowercase().ends_with(".json")) {
        let is_iceberg = if is_remote_uri(trimmed) {
            let store = OpenDalObjectStore::from_uri(trimmed, credentials.clone())?;
            iceberg::metadata::find_latest_metadata_location_in_store(&store, trimmed)?.is_some()
        } else {
            iceberg::metadata::try_is_iceberg_table_dir(&local_path_from_location(trimmed)?)?
        };
        if is_iceberg {
            return open(BuiltinFileFormat::Iceberg);
        }
    }

    if !http_magic_probe {
        let mut listed_sizes = std::collections::HashMap::new();
        let BuiltinDirectoryFiles {
            text,
            parquet,
            avro,
            goose,
        } = builtin_directory_files(
            trimmed,
            &credentials,
            non_glob && !is_dir && candidates.has_magic_probe(),
            &mut listed_sizes,
        )?;
        if !parquet.is_empty() {
            return Ok(parquet_reader::ParquetListing {
                files: parquet,
                sizes: listed_sizes,
                has_glob_or_dir: true,
            }
            .open_shared(&table_name, credentials, false)?);
        }
        if !avro.is_empty() {
            return Ok(std::sync::Arc::new(AvroTableSource::open_expanded(
                table_name,
                avro,
                credentials,
            )?));
        }
        if !goose.is_empty() {
            let uris: Vec<String> = goose.into_iter().map(|f| f.uri).collect();
            return Ok(std::sync::Arc::new(GooseTableSource::open_locations(
                table_name,
                uris,
                credentials,
            )?));
        }
        if !text.is_empty() {
            return Ok(std::sync::Arc::new(TextTableSource::open_expanded(
                table_name,
                text,
                credentials,
                text_source::DEFAULT_TEXT_STRIPE_BYTES,
            )?));
        }
    }

    if !is_dir
        && non_glob
        && let Some(driver) = candidates.by_magic(trimmed, &credentials)?
    {
        return driver.open_table(&FormatOpenContext::new(
            &table_name,
            trimmed,
            &Default::default(),
            &credentials,
        ));
    }

    exn::bail!(IoError::table_not_found(format!(
        "No supported data files at '{}'",
        redact_uri(trimmed)
    )))
}

struct BuiltinDirectoryFiles {
    text: Vec<glob_hive::ExpandedFile>,
    parquet: Vec<glob_hive::ExpandedFile>,
    avro: Vec<glob_hive::ExpandedFile>,
    goose: Vec<glob_hive::ExpandedFile>,
}

fn builtin_directory_files(
    trimmed: &str,
    credentials: &credentials::StorageCredentials,
    allow_missing: bool,
    listed_sizes: &mut std::collections::HashMap<String, u64>,
) -> exn::Result<BuiltinDirectoryFiles, IoError> {
    let is_data =
        |path: &str| is_supported_data_extension(path) || goose_db::is_goose_location(path);
    // Plain directory or wildcard glob containing Parquet, Avro, Goose, or Text files (incl. Hive
    // k=v/)
    let files = match glob_hive::expand_with_listed_sizes(
        &[trimmed.to_owned()],
        credentials,
        Some(is_data),
        Some(listed_sizes),
    ) {
        Ok(files) => files,
        Err(error) if allow_missing && error.code == goose_ir::ErrorCode::TableNotFound => {
            Vec::new()
        }
        Err(error) => return Err(error),
    };
    let mut text = Vec::new();
    let mut parquet = Vec::new();
    let mut avro = Vec::new();
    let mut goose = Vec::new();
    for f in files {
        let in_metadata_dir = f.scan_root.as_ref().is_some_and(|root| {
            f.uri
                .strip_prefix(root.trim_end_matches('/'))
                .is_some_and(|relative| {
                    relative
                        .trim_start_matches('/')
                        .rsplit_once('/')
                        .is_some_and(|(dirs, _)| dirs.split('/').any(|dir| dir == "metadata"))
                })
        });
        if in_metadata_dir {
            continue;
        }
        if goose_db::is_goose_location(&f.uri) {
            goose.push(f);
        } else if is_text_data_extension(&f.uri) {
            text.push(f);
        } else if glob_hive::is_avro_extension(&f.uri) {
            avro.push(f);
        } else if is_supported_data_extension(&f.uri) {
            parquet.push(f);
        }
    }
    Ok(BuiltinDirectoryFiles {
        text,
        parquet,
        avro,
        goose,
    })
}

/// Opens a dataset in an explicitly named built-in or registered format.
pub fn open_with_format(
    name: impl Into<String>,
    location: &str,
    format: &str,
    options: &std::collections::BTreeMap<String, String>,
    credentials: credentials::StorageCredentials,
    registry: &FormatRegistry,
) -> exn::Result<std::sync::Arc<dyn TableSource>, IoError> {
    let location = location.trim();
    credentials.location_policy().check_read_path(location)?;
    if is_stdin_location(location) {
        exn::bail!(IoError::invalid_sql(
            "Explicit format opens do not accept stdin"
        ));
    }
    ensure_wire_chunk_compression();
    let name = name.into();
    let format = format.trim().to_ascii_lowercase();
    if let Some(driver) = registry.resolve(&format) {
        return driver.open_table(&FormatOpenContext::new(
            &name,
            location,
            options,
            &credentials,
        ));
    }
    if !options.is_empty() {
        exn::bail!(IoError::invalid_sql("Unsupported explicit format options"));
    }
    BuiltinFileFormat::named(&format)
        .ok_or_else(|| IoError::invalid_sql("Unknown format driver"))?
        .open(
            &name,
            location,
            credentials,
            None,
            None,
            TextScanOptions::default(),
        )
}

/// Converts any persisted [`iceberg::s3_cas_catalog::GenericColumnSpec`] list on a CAS
/// [`iceberg::s3_cas_catalog::GenericTablePointer`] into an authoritative [`goose_ir::Schema`].
pub fn generic_pointer_declared_schema(
    pointer: &iceberg::s3_cas_catalog::GenericTablePointer,
) -> exn::Result<Option<goose_ir::Schema>, IoError> {
    let Some(specs) = pointer.schema() else {
        return Ok(None);
    };
    let mut fields = Vec::with_capacity(specs.len());
    for spec in specs {
        let dt = TextScanOptions::parse_column_type(&spec.data_type).map_err(|_| {
            IoError::data_corruption(format!(
                "Unsupported column type '{}' for column '{}' in generic table pointer",
                spec.data_type, spec.name
            ))
        })?;
        fields.push(goose_ir::Field::new(&spec.name, dt, spec.nullable));
    }
    Ok(Some(goose_ir::Schema::new(fields)))
}

/// Opens a CAS generic table pointer, honoring any persisted [`goose_ir::Schema`] on text
/// formats (`jsonl`, `csv`, `tsv`) and any persisted partition column layout in
/// `pointer.properties`.
pub fn open_cas_generic_table(
    name: impl Into<String>,
    pointer: &iceberg::s3_cas_catalog::GenericTablePointer,
    options: &std::collections::BTreeMap<String, String>,
    credentials: credentials::StorageCredentials,
    registry: &FormatRegistry,
) -> exn::Result<std::sync::Arc<dyn TableSource>, IoError> {
    let cas_partitions = dataset_layout::decode_cas_partition_columns(&pointer.properties);
    if let Some(declared_schema) = generic_pointer_declared_schema(pointer)? {
        let fmt = pointer.format.trim().to_ascii_lowercase();
        if registry.resolve(&fmt).is_none()
            && options.is_empty()
            && let Some(BuiltinFileFormat::Text(forced_format)) = BuiltinFileFormat::named(&fmt)
        {
            let location = pointer.location.trim();
            credentials.location_policy().check_read_path(location)?;
            if is_stdin_location(location) {
                exn::bail!(IoError::invalid_sql(
                    "Explicit format opens do not accept stdin"
                ));
            }
            ensure_wire_chunk_compression();
            let mut source = TextTableSource::open_locations_with_schema(
                name,
                vec![location.to_owned()],
                forced_format,
                TextScanOptions::default(),
                declared_schema,
                credentials,
            )?;
            if !cas_partitions.is_empty() {
                source = source.with_declared_partition_columns(&cas_partitions);
            }
            return Ok(std::sync::Arc::new(source));
        }
    }
    let source = open_with_format(
        name,
        &pointer.location,
        &pointer.format,
        options,
        credentials,
        registry,
    )?;
    if !cas_partitions.is_empty() {
        if let Some(parquet) = source.as_any().downcast_ref::<ParquetTableSource>() {
            return Ok(std::sync::Arc::new(
                parquet.with_declared_partition_columns(&cas_partitions),
            ));
        }
        if let Some(text) = source.as_any().downcast_ref::<TextTableSource>() {
            return Ok(std::sync::Arc::new(
                text.clone_with_declared_partition_columns(&cas_partitions),
            ));
        }
    }
    Ok(source)
}
