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

//! ObjectStore, OpenDAL, sink, spill, pread, and stage-scan test-utils hooks.

pub mod cached_reader {
    pub use crate::cached_reader::CachedChunkReader;
    pub use crate::cached_reader::CachedObjectReader;
    pub use crate::cached_reader::CachedObjectStream;
    pub use crate::cached_reader::ReadOptions;
    pub use crate::cached_reader::ScanBudgetMode;
}

pub mod io_channel {
    pub use crate::io_channel::IoReceiver;
    pub use crate::io_channel::IoSender;
    pub use crate::io_channel::PollAsyncSlot;
    pub use crate::io_channel::bounded_io_channel;
}

pub mod io_scheduler {
    pub use crate::io_scheduler::WeightedIoLimiter;
    pub use crate::io_scheduler::WeightedIoPermit;

    pub async fn acquire_wire(
        limiter: &std::sync::Arc<goose_vector::io_scheduler::WeightedIoLimiter>,
        slots: &std::sync::Arc<asyncband::semaphore::Semaphore>,
        tenant: &goose_ir::TenantTag,
        estimate: u64,
        inherited: Option<&crate::io_scheduler::AdmittedRead>,
        limits: &[Option<std::sync::Arc<goose_vector::ReadLimiter>>; 2],
    ) -> crate::io_scheduler::ObjectIoPermit {
        crate::io_scheduler::acquire_wire(limiter, slots, tenant, estimate, inherited, limits).await
    }

    pub trait ObjectIoPermitTestExt {
        fn transferred(&mut self, bytes: u64);
    }

    impl ObjectIoPermitTestExt for crate::io_scheduler::ObjectIoPermit {
        fn transferred(&mut self, bytes: u64) {
            self.transferred(bytes);
        }
    }
}

pub mod local_io {
    pub use crate::local_io::AdmittedFile;
    pub use crate::local_io::Device;
    pub use crate::local_io::read_dir;
    pub use crate::local_io::sibling_temp_path;
    pub use crate::local_io::sync_file;
    pub use crate::local_io::sync_parent_dir;
}

pub mod local_scan {
    pub use crate::local_scan::LocalUringDriver;
}

pub mod location {
    pub use crate::location::parquet_member;
}

pub mod object_store {
    pub use goose_parquet::metadata::PARQUET_FOOTER_PREFETCH_BYTES;

    pub use crate::object_store::sim::AsyncTokenBucket;
    pub use crate::object_store::span_internal::CoalescedSpan;
    pub use crate::object_store::test_internal::JoinAllResults;

    pub mod meta_pipeline {
        pub use crate::object_store::meta_pipeline::run_staged_interleaved_pipeline;
    }

    pub fn spawn_io<F>(future: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        crate::object_store::spawn_io(future)
    }

    pub fn plan_coalesced_spans(
        ranges: &[crate::object_store::ByteRange],
        opts: crate::object_store::CoalesceOptions,
    ) -> exn::Result<(Vec<CoalescedSpan>, u64, u64), crate::IoError> {
        crate::object_store::plan_coalesced_spans(ranges, opts)
    }

    pub fn split_span_stripes(
        span_start: u64,
        span_end: u64,
        stripe_size_bytes: usize,
    ) -> Vec<(u64, usize)> {
        crate::object_store::split_span_stripes(span_start, span_end, stripe_size_bytes)
    }

    pub async fn query_read<T>(
        budget: &goose_vector::ScanByteBudget,
        deadline: goose_vector::QueryDeadline,
        f: impl std::future::Future<Output = exn::Result<T, crate::IoError>>,
    ) -> exn::Result<T, crate::IoError> {
        crate::object_store::query_read(budget, deadline, f).await
    }

    pub fn load_parquet_metadata_and_tail_with_len(
        store: &std::sync::Arc<dyn crate::ObjectStore>,
        key: &str,
        footer_only: bool,
        listed_len: Option<u64>,
    ) -> exn::Result<
        (
            u64,
            std::sync::Arc<parquet::file::metadata::ParquetMetaData>,
            bytes::Bytes,
            bytes::Bytes,
        ),
        crate::IoError,
    > {
        crate::parquet_reader::metadata::load_parquet_metadata_and_tail_with_len(
            store,
            key,
            footer_only,
            listed_len,
        )
    }

    pub trait ObjectStoreMetricsTestExt {
        fn hedge_cooldown_until_ms_ref(&self) -> &std::sync::atomic::AtomicU64;
        fn record_timed_get(&self, bytes: usize, started: fastant::Instant);
    }

    impl ObjectStoreMetricsTestExt for crate::ObjectStoreMetrics {
        fn hedge_cooldown_until_ms_ref(&self) -> &std::sync::atomic::AtomicU64 {
            &self.hedge_cooldown_until_ms
        }
        fn record_timed_get(&self, bytes: usize, started: fastant::Instant) {
            self.record_timed_get(bytes, started);
        }
    }
}

pub mod opendal_store {
    pub use crate::opendal_store::map_opendal_error;

    pub fn service_detail(text: &str) -> String {
        crate::opendal_store::service_detail(text)
    }

    pub fn finish_version_hash(
        content_len: u64,
        etag: Option<&str>,
        version: Option<&str>,
        mtime: Option<&str>,
    ) -> Option<u64> {
        crate::opendal_store::finish_version_hash(content_len, etag, version, mtime)
    }

    pub fn gcs_config(
        bucket: &str,
        grant: Option<&crate::credentials::ScopedGrant>,
        policy: crate::HttpUrlPolicy,
    ) -> exn::Result<opendal::services::GcsConfig, crate::IoError> {
        crate::opendal_store::gcs_config(bucket, grant, policy)
    }

    pub trait OpenDalObjectStoreTestExt {
        fn credentials_ref(&self) -> &crate::credentials::StorageCredentials;
        fn metrics_ref(&self) -> &crate::ObjectStoreMetrics;
        fn http_direct_head<'a>(
            &'a self,
            url: &'a str,
        ) -> impl std::future::Future<Output = exn::Result<(u64, Option<u64>), crate::IoError>> + Send + 'a;
        fn write_if_match<'a>(
            &'a self,
            key: &'a str,
            etag: &'a str,
            data: Vec<u8>,
        ) -> impl std::future::Future<Output = exn::Result<(), crate::IoError>> + Send + 'a;
        fn read_if_match<'a>(
            &'a self,
            key: &'a str,
            etag: &'a str,
        ) -> impl std::future::Future<Output = exn::Result<bytes::Bytes, crate::IoError>> + Send + 'a;
        fn write_buffer<'a>(
            &'a self,
            key: &'a str,
            bytes: opendal::Buffer,
        ) -> impl std::future::Future<Output = exn::Result<(), crate::IoError>> + Send + 'a;
    }

    impl OpenDalObjectStoreTestExt for crate::opendal_store::OpenDalObjectStore {
        fn credentials_ref(&self) -> &crate::credentials::StorageCredentials {
            &self.credentials
        }
        fn metrics_ref(&self) -> &crate::ObjectStoreMetrics {
            &self.metrics
        }
        fn http_direct_head<'a>(
            &'a self,
            url: &'a str,
        ) -> impl std::future::Future<Output = exn::Result<(u64, Option<u64>), crate::IoError>> + Send + 'a
        {
            self.http_direct_head(url)
        }
        fn write_if_match<'a>(
            &'a self,
            key: &'a str,
            etag: &'a str,
            data: Vec<u8>,
        ) -> impl std::future::Future<Output = exn::Result<(), crate::IoError>> + Send + 'a
        {
            self.write_if_match(key, etag, data)
        }
        fn read_if_match<'a>(
            &'a self,
            key: &'a str,
            etag: &'a str,
        ) -> impl std::future::Future<Output = exn::Result<bytes::Bytes, crate::IoError>> + Send + 'a
        {
            self.read_if_match(key, etag)
        }
        fn write_buffer<'a>(
            &'a self,
            key: &'a str,
            bytes: opendal::Buffer,
        ) -> impl std::future::Future<Output = exn::Result<(), crate::IoError>> + Send + 'a
        {
            self.write_buffer(key, bytes)
        }
    }

    pub mod transport {
        pub use crate::opendal_store::transport::Interrupted;
        pub use crate::opendal_store::transport::deadline_expired;
        pub use crate::opendal_store::transport::retry_after;
        pub use crate::opendal_store::transport::write_failure;
    }

    pub mod uri {
        pub use crate::opendal_store::uri::ParsedLocation;
        pub use crate::opendal_store::uri::ParsedScheme;
        pub use crate::opendal_store::uri::parse_location;
        pub use crate::opendal_store::uri::split_fs_root_and_rel;
        pub use crate::opendal_store::uri::strip_windows_file_uri_leading_slash;
    }
}

pub mod pread {
    pub use crate::pread::test_internal::FdPool;
    pub use crate::pread::test_internal::FileIdentity;

    pub fn classify_pread_io_error(context: &str, err: std::io::Error) -> crate::IoError {
        crate::pread::classify_pread_io_error(context, err)
    }

    pub trait PreadFileTestExt: Sized {
        fn open_with_pool(
            path: &std::path::Path,
            pool: std::sync::Arc<parking_lot::Mutex<FdPool>>,
        ) -> exn::Result<Self, crate::IoError>;
        fn version(&self) -> exn::Result<(u64, u64), crate::IoError>;
        fn buffered_handle(&self) -> std::io::Result<std::sync::Arc<std::fs::File>>;
        #[cfg(target_os = "linux")]
        fn direct_file(
            &self,
        ) -> Result<std::sync::Arc<std::fs::File>, crate::pread::DirectOpenError>;
        #[cfg(target_os = "linux")]
        fn buffered_file(&self) -> std::io::Result<std::sync::Arc<std::fs::File>>;
        fn read_bytes_at(
            &self,
            start: u64,
            len: usize,
        ) -> exn::Result<bytes::Bytes, crate::IoError>;
        #[cfg(target_os = "linux")]
        fn file_id(&self) -> (u64, u64);
        #[cfg(target_os = "linux")]
        fn device(&self) -> &crate::local_io::Device;
    }

    impl PreadFileTestExt for crate::pread::PreadFile {
        fn open_with_pool(
            path: &std::path::Path,
            pool: std::sync::Arc<parking_lot::Mutex<FdPool>>,
        ) -> exn::Result<Self, crate::IoError> {
            Self::open_with_pool(path, pool)
        }
        fn version(&self) -> exn::Result<(u64, u64), crate::IoError> {
            self.version()
        }
        fn buffered_handle(&self) -> std::io::Result<std::sync::Arc<std::fs::File>> {
            self.buffered_handle()
        }
        #[cfg(target_os = "linux")]
        fn direct_file(
            &self,
        ) -> Result<std::sync::Arc<std::fs::File>, crate::pread::DirectOpenError> {
            self.direct_file()
        }
        #[cfg(target_os = "linux")]
        fn buffered_file(&self) -> std::io::Result<std::sync::Arc<std::fs::File>> {
            self.buffered_file()
        }
        fn read_bytes_at(
            &self,
            start: u64,
            len: usize,
        ) -> exn::Result<bytes::Bytes, crate::IoError> {
            self.read_bytes_at(start, len)
        }
        #[cfg(target_os = "linux")]
        fn file_id(&self) -> (u64, u64) {
            self.file_id()
        }
        #[cfg(target_os = "linux")]
        fn device(&self) -> &crate::local_io::Device {
            self.device()
        }
    }
}

pub mod range_source {
    pub use crate::range_source::RangeTableSource;
}

pub mod shuffle_store {
    pub use crate::shuffle_store::OpenDalShuffleStore;

    pub fn is_s3_express_uri(uri: &str) -> bool {
        crate::shuffle_store::is_s3_express_uri(uri)
    }

    pub trait OpenDalShuffleStoreTestExt: Sized {
        fn with_cancellation(
            self,
            cancelled: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
        ) -> Self;
        fn hedge_permit(&self, reads: u64) -> Option<asyncband::semaphore::SemaphorePermit<'_>>;
    }

    impl OpenDalShuffleStoreTestExt for crate::shuffle_store::OpenDalShuffleStore {
        fn with_cancellation(
            self,
            cancelled: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
        ) -> Self {
            self.with_cancellation(cancelled)
        }
        fn hedge_permit(&self, reads: u64) -> Option<asyncband::semaphore::SemaphorePermit<'_>> {
            self.hedge_permit(reads)
        }
    }
}

pub mod sink {
    pub const GOOSE_STRIPE_ENCODE_COPIES: usize = crate::sink::GOOSE_STRIPE_ENCODE_COPIES;
    pub use crate::sink::memory::GooseMemory;
    pub use crate::sink::memory::IcebergLayoutKey;
    pub use crate::sink::memory::RetainedOutput;

    pub mod lock {
        pub use crate::sink::lock::lock_sink_target;
    }

    pub fn shared_iceberg_write_layout(
        key: Option<IcebergLayoutKey>,
        resolve: impl FnOnce() -> exn::Result<
            (
                std::sync::Arc<crate::iceberg::metadata::IcebergSchema>,
                crate::iceberg::metadata::IcebergDataFormat,
            ),
            crate::IoError,
        >,
    ) -> exn::Result<
        (
            std::sync::Arc<crate::iceberg::metadata::IcebergSchema>,
            crate::iceberg::metadata::IcebergDataFormat,
        ),
        crate::IoError,
    > {
        crate::sink::shared_iceberg_write_layout(key, resolve)
    }

    pub trait SinkConfigTestExt {
        fn goose_write_options(&self) -> crate::goose_db::GooseWriteOptions;
    }

    impl SinkConfigTestExt for crate::sink::SinkConfig {
        fn goose_write_options(&self) -> crate::goose_db::GooseWriteOptions {
            self.goose_write_options()
        }
    }

    pub trait DriverSinkWriterTestExt {
        fn set_memory_reservations(&mut self, reservations: goose_vector::SinkMemoryReservations);
    }

    impl DriverSinkWriterTestExt for crate::sink::DriverSinkWriter {
        fn set_memory_reservations(&mut self, reservations: goose_vector::SinkMemoryReservations) {
            self.set_memory_reservations(reservations);
        }
    }
}

pub mod spill {
    pub const SPILL_DIR_PREFIX: &str = crate::spill::SPILL_DIR_PREFIX;
    pub use crate::spill::DiskSpillRuntime;
    pub use crate::spill::object::ObjectSpillFileWriter;
}

pub mod stage_scan {
    pub const CUSTOM_STAGE_SCAN: u8 = crate::stage_scan::CUSTOM_STAGE_SCAN;
    pub use crate::stage_scan::decode_stage_source;
    pub use crate::stage_scan::encode_custom_stage_source;
    pub use crate::stage_scan::encode_custom_stage_source_with_options;
    pub const STAGE_HEADER_LEN: usize = crate::stage_scan::STAGE_HEADER_LEN;
    pub use crate::stage_scan::test_internal::IcebergStageDataEntry;
    pub use crate::stage_scan::test_internal::IcebergStageScan;
    pub use crate::stage_scan::test_internal::IoStageScanPayload;
    pub use crate::stage_scan::test_internal::ParquetStageFile;
    pub use crate::stage_scan::test_internal::ParquetStageScan;
    pub use crate::stage_scan::test_internal::TextStageFile;
    pub use crate::stage_scan::test_internal::TextStageScan;
    pub use crate::stage_scan::test_internal::WireDataFileEntry;
    pub use crate::stage_scan::test_internal::WireDataType;
    pub use crate::stage_scan::test_internal::WireField;
    pub use crate::stage_scan::test_internal::WireScalar;
    pub use crate::stage_scan::test_internal::WireSchema;
    pub use crate::stage_scan::test_internal::WireTextFormat;
    pub use crate::stage_scan::test_internal::WireTrackedFile;

    pub fn encode_io_stage_scan(
        payload: &IoStageScanPayload,
        footer_blobs: &[bytes::Bytes],
        http: crate::HttpUrlPolicy,
    ) -> exn::Result<Vec<u8>, crate::IoError> {
        crate::stage_scan::encode_io_stage_scan(payload, footer_blobs, http)
    }

    pub fn decode_io_stage_scan(
        bytes: &[u8],
    ) -> exn::Result<(IoStageScanPayload, Vec<bytes::Bytes>, crate::HttpUrlPolicy), crate::IoError>
    {
        crate::stage_scan::decode_io_stage_scan(bytes)
    }

    pub mod custom {
        pub use crate::stage_scan::custom::CustomStageScan;
        pub use crate::stage_scan::custom::MAX_CUSTOM_LOCATION_LEN;
        pub use crate::stage_scan::custom::MAX_CUSTOM_OPTIONS;
        pub use crate::stage_scan::custom::MAX_CUSTOM_STAGE_BLOBS;
        pub use crate::stage_scan::custom::MAX_CUSTOM_STAGE_PAYLOAD_BYTES;
        pub use crate::stage_scan::custom::decode_custom_stage_scan;
        pub use crate::stage_scan::custom::put_bytes;
        pub use crate::stage_scan::custom::put_len;
    }
}

pub mod table_source {
    pub use crate::table_source::AdaptiveFilterFeedback;
    pub use crate::table_source::IoMorsel;
    pub use crate::table_source::ParquetMorsel;
    pub use crate::table_source::TableSource;
}

pub mod uring {
    pub use crate::uring::COALESCE_MAX_GAP_BYTES;
    pub use crate::uring::COALESCE_MAX_SPAN_BYTES;
    pub use crate::uring::CoalescedSpan;
    pub use crate::uring::ColumnRangeReq;
    pub use crate::uring::DIRECT_ALIGN;
    pub use crate::uring::DIRECT_MIN_FILE_BYTES;
    pub use crate::uring::LocalIoMode;
    pub use crate::uring::MAX_URING_CHUNK_BYTES;
    pub use crate::uring::PooledUring;
    pub use crate::uring::ScanStrategyCache;
    pub use crate::uring::UringBatchHandle;
    pub use crate::uring::coalesce_column_ranges;
    #[cfg(target_os = "linux")]
    pub use crate::uring::imp;
    #[cfg(target_os = "linux")]
    pub use crate::uring::is_permanent_uring_unavailable_errno;
    pub use crate::uring::local_read_budget;
    pub use crate::uring::uring_unavailable;
}

pub mod windows_file {
    pub use crate::windows_file::WindowsFileId;
    pub use crate::windows_file::fallback_identity_from_raw;
    pub use crate::windows_file::is_file_id_info_unsupported;
    #[cfg(windows)]
    pub use crate::windows_file::open_metadata_handle;
}
