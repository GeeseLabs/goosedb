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
//! `http`), `cache2` sparse block caching, Parquet scans and writes, streaming JSONL/CSV/TSV and
//! Avro readers, `lz4_flex` operator spill, and the dependency-free `#[repr(C)]` Apache Arrow C
//! Data & Stream Interface.

use std::time::UNIX_EPOCH;

mod global;
pub use global::IoGlobalContext;
pub use global::IoRuntime;

pub(crate) mod auth_core;
pub(crate) mod cache;
pub(crate) mod exchange_spill;
#[cfg(feature = "test-utils")]
pub mod format;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod format;
pub(crate) mod store;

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
pub use auth_core::auth;
pub use auth_core::aws_credentials;
pub use auth_core::credentials;
pub use auth_core::execution_log;
pub(crate) use auth_core::grant;
pub use auth_core::policy;
pub use avro_source::AvroTableSource;
pub use bytes::Bytes;
pub(crate) use cache::cached_reader;
pub use cache::caching;
pub(crate) use cache::decoded_cache;
pub use cached_reader::CachedChunkReader;
pub use cached_reader::CachedObjectReader;
pub use cached_reader::CachedObjectStream;
pub use cached_reader::ReadOptions;
pub use caching::CacheHint;
pub use caching::CacheSettings;
pub use caching::CacheStats;
pub use caching::CachingObjectStore;
pub use caching::wrap_with_process_cache;
pub use dataset_layout::DatasetEntryKind;
pub use dataset_layout::PartitionColumnEncoding;
pub use dataset_layout::PartitionLayoutSpec;
pub use error_detail::RestErrorDetail;
pub use error_detail::StorageErrorDetail;
pub use error_detail::error_detail;
pub use error_detail::is_missing_bucket_or_container;
pub use exchange_spill::shuffle_store;
pub use exchange_spill::spill;
pub use format::adaptive_encoder;
pub use format::arrow_batch;
pub use format::arrow_ffi;
pub use format::arrow_ipc;
pub(crate) use format::avro_source;
pub(crate) use format::coalesce;
pub use format::dataset_layout;
pub use format::glob_hive;
pub use format::goose_db;
pub use format::local_scan;
pub use format::nested_arrow;
pub use format::parquet_reader;
pub use format::parquet_variant;
pub use format::parquet_writer;
pub(crate) use format::range_source;
pub use format::scan_cursor;
pub use format::stage_scan;
pub use format::table_source;
pub use format::text_source;
pub(crate) use format::text_stream;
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
pub use goose_parquet::decoder as parquet_decoder;
pub use goose_sample::is_sample_uri;
pub use goose_vector::IoError;
pub use goose_vector::MemoryTableSource;
pub use io_channel::IoOneshotReceiver;
pub use io_channel::IoOneshotSender;
pub use io_channel::IoReceiver;
pub use io_channel::IoSender;
pub use io_channel::bounded_io_channel;
pub use io_channel::io_oneshot;
pub use object_store::BoxFuture;
pub use object_store::ByteRange;
pub use object_store::CoalesceOptions;
pub use object_store::LocalFileStore;
pub use object_store::ObjectReadMetadata;
pub use object_store::ObjectStore;
pub use object_store::ObjectStoreMetrics;
pub use object_store::ObjectStoreMetricsSnapshot;
#[cfg(feature = "test-utils")]
pub use object_store::SimulatedObjectStore;
#[cfg(feature = "test-utils")]
pub use object_store::SimulatedObjectStoreConfig;
pub use object_store::io_runtime;
pub use object_store::io_runtime_for;
pub use object_store::io_runtime_for_host;
pub use object_store::run_cleanup_io_on;
pub use object_store::run_io;
pub use object_store::run_io_for_host;
pub use object_store::run_io_on;
pub use opendal_store::OpenDalObjectStore;
pub use opendal_store::canonicalize_remote_uri;
pub use opendal_store::child_uri;
pub use opendal_store::expand_parquet_locations;
pub use opendal_store::is_remote_uri;
pub use opendal_store::local_path_from_location;
pub use opendal_store::open_store_for_location;
pub use opendal_store::open_store_for_location_for_host;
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
pub use store::error_detail;
pub use store::http_client;
pub(crate) use store::io_channel;
pub(crate) use store::io_scheduler;
pub use store::local_io;
pub use store::object_store;
pub use store::opendal_store;
pub use store::percent;
pub use store::pread;
pub(crate) use store::uring;
#[cfg(any(windows, feature = "test-utils"))]
pub(crate) use store::windows_file;
pub use table_source::CustomMorsel;
pub use table_source::IoMorsel;
pub use table_source::MemoryMorsel;
pub use table_source::ParquetMorsel;
pub use table_source::RowDeleteMask;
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

/// Returns whether `path` ends with the native `.goose` file extension.
pub fn has_native_extension(path: &str) -> bool {
    path.rsplit_once('.')
        .is_some_and(|(_, ext)| ext.eq_ignore_ascii_case("goose"))
}

/// Returns whether `location` refers to a native `.goose` file path or URI.
pub fn is_goose_location(location: &str) -> bool {
    has_native_extension(glob_hive::data_path(location))
}

/// Generates a random RFC 4122 version 4 UUID string using the OS cryptographic RNG.
pub fn new_table_uuid() -> String {
    let mut bytes = [0u8; 16];
    aws_lc_rs::rand::fill(&mut bytes).expect("OS cryptographic RNG unavailable");
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let high = u64::from_be_bytes(bytes[..8].try_into().expect("8 bytes"));
    let low = u64::from_be_bytes(bytes[8..].try_into().expect("8 bytes"));
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        high >> 32,
        (high >> 16) & 0xffff,
        high & 0xffff,
        low >> 48,
        low & 0xffff_ffff_ffff
    )
}

/// Generates a unique run ID for staging directories, spill prefixes, and append-safe shards.
pub fn new_run_id() -> String {
    new_run_id_for_host(&object_store::default_host())
}

/// Generates a unique run ID using `host`'s clock and monotonic sequence counter.
pub fn new_run_id_for_host(host: &goose_ir::GlobalContext) -> String {
    let seq = goose_ir::GlobalContext::next_opaque_id();
    let nanos = host
        .now_system_time()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    format!("{:x}-{:x}-{}", std::process::id(), nanos, seq)
}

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

pub fn is_disk_full_os_error(error: &std::io::Error) -> bool {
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

pub(crate) fn unique_folded_names<'a, T>(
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
