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

//! Parquet, GooseDB, Arrow, Hive, and text-format test-utils hooks.

pub mod adaptive_encoder {
    pub use crate::adaptive_encoder::AdaptiveEncoderConfig;
    pub use crate::adaptive_encoder::AdaptiveParquetWriter;
    pub use crate::adaptive_encoder::ColumnEncodeDecision;
    pub use crate::adaptive_encoder::ColumnProfile;
    pub use crate::adaptive_encoder::EncoderProfile;
    pub use crate::adaptive_encoder::ParquetEncodePlan;
    pub use crate::adaptive_encoder::ParquetEncodeReport;
    pub use crate::adaptive_encoder::ParquetFileWriteSummary;
    pub use crate::adaptive_encoder::plan_parquet_encoding;
    pub use crate::adaptive_encoder::write_adaptive_parquet_file;
}

pub mod arrow_batch {
    pub use crate::arrow_batch::shared_values;
    pub use crate::arrow_batch::to_record_batch;
}

pub mod arrow_ffi {
    pub const ERRNO_EIO: std::ffi::c_int = crate::arrow_ffi::ERRNO_EIO;
    pub mod export {
        pub use crate::arrow_ffi::export::ArrayPrivateData;
        pub use crate::arrow_ffi::export::release_arrow_array;
        pub use crate::arrow_ffi::export::split_arrow_batch;
        pub use crate::arrow_ffi::export::stream_get_next;
    }
}

pub mod glob_hive {
    pub const HIVE_DEFAULT_PARTITION: &str = crate::glob_hive::HIVE_DEFAULT_PARTITION;

    pub fn contains_glob_for(location: &str, windows_paths: bool) -> bool {
        crate::glob_hive::contains_glob_for(location, windows_paths)
    }

    pub fn split_local_glob_root_for(pattern: &str, windows_paths: bool) -> (String, String) {
        crate::glob_hive::split_local_glob_root_for(pattern, windows_paths)
    }

    pub fn extract_relative_dir_segments_for<'a>(
        uri: &'a str,
        scan_root: Option<&str>,
        windows_paths: bool,
    ) -> Vec<&'a str> {
        crate::glob_hive::extract_relative_dir_segments_for(uri, scan_root, windows_paths)
    }
}

pub mod goose_db {
    pub use crate::goose_db::write::GooseFragment;

    pub mod codec {
        pub use crate::goose_db::codec::bitpack::encode_null_header;
        pub use crate::goose_db::codec::bitpack::encode_pfor_body;
        pub use crate::goose_db::codec::catalog::ColumnViewStatsExt;
        pub use crate::goose_db::codec::catalog::summarize_columns;
        pub use crate::goose_db::codec::decode::ColumnDecodeContext;
        pub use crate::goose_db::codec::decode::PageDecodeScratch;
        pub use crate::goose_db::codec::decode::PagePredicates;
        pub use crate::goose_db::codec::decode::decode_byte_stream_split;
        pub use crate::goose_db::codec::decode::decode_page;
        pub use crate::goose_db::codec::decode::decode_page_selected;
        pub use crate::goose_db::codec::decode::decode_sub_block_raw;
        pub use crate::goose_db::codec::decode::decode_sub_blocks;
        pub use crate::goose_db::codec::decode::eval_page_predicates;
        pub use crate::goose_db::codec::decode::precompute_dict_pred_mask;
        pub use crate::goose_db::codec::decode_bytes::SharedDict;
        pub use crate::goose_db::codec::decode_bytes::decode_dict_codes;
        pub use crate::goose_db::codec::decode_bytes::decode_dict_codes_selected;
        pub use crate::goose_db::codec::decode_bytes::decode_dict_vector;
        pub use crate::goose_db::codec::decode_bytes::decode_plain_bytes_owned;
        pub use crate::goose_db::codec::encode::PagedColumnWriteResult;
        pub use crate::goose_db::codec::encode::WriteColOpts;
        pub use crate::goose_db::codec::encode::write_paged_column_with_pgi as write_paged_column;
        pub use crate::goose_db::codec::encode_bytes::encode_plain_page;
        pub use crate::goose_db::codec::encode_bytes::write_bytes_column_with_pgi as write_bytes_column;
        pub use crate::goose_db::codec::encode_scalar::write_u64_column_with_pgi as write_u64_column;
        pub use crate::goose_db::codec::file::GooseFileView;
        pub use crate::goose_db::codec::file::GooseFileWriter;
        pub use crate::goose_db::codec::fsst::FsstPageRef;
        pub use crate::goose_db::codec::fsst::decode_utf8_fsst_selected_to_vector;
        pub use crate::goose_db::codec::fsst::decode_utf8_fsst_to_vector;
        pub use crate::goose_db::codec::fsst::eval_fsst_eq_page;
        pub use crate::goose_db::codec::fsst::eval_fsst_like_page;
        pub use crate::goose_db::codec::fsst::eval_fsst_prefix_page;
        pub use crate::goose_db::codec::fsst::literal_like_prefix;
        pub use crate::goose_db::codec::int_like::IntLikeKind;
        pub use crate::goose_db::codec::offsets::DecodedPageOffsetsExt;
        pub use crate::goose_db::codec::offsets::predicates_supported_by_offsets;
        pub use crate::goose_db::codec::pfor::decode_pfor_selected;
        pub use crate::goose_db::codec::pfor::decode_pfor_to_vector;
        pub use crate::goose_db::codec::pfor::eval_pfor_predicates;
        pub use crate::goose_db::codec::pfor::pfor_supports_predicate;
        pub use crate::goose_db::codec::pruning::page_pruned_by_predicates;
        pub use crate::goose_db::codec::schema::PagedColumnMetaExt;
        pub use crate::goose_db::codec::schema::goose_field_from_ir;
        pub use crate::goose_db::codec::schema::goose_schema_to_ir;
        pub use crate::goose_db::codec::skip_index::bloom_can_prune;
        pub use crate::goose_db::codec::skip_index::bloom_excludes;
        pub use crate::goose_db::codec::skip_index::build_flat_bloom;
        pub use crate::goose_db::codec::skip_index::build_page_dict_masks;
        pub use crate::goose_db::codec::skip_index::predicates_reject_nulls;
        pub use crate::goose_db::codec::stripe::EncodeThreads;
        pub use crate::goose_db::codec::stripe::column_type_compatible;
        pub use crate::goose_db::codec::stripe::write_stripe_with_pgi as write_stripe;
        pub use crate::goose_db::codec::stripe::write_stripe_with_threads_and_pgi as write_stripe_with_threads;
    }

    pub trait GooseFileTestExt {
        fn remote_tail_range(len: u64) -> (u64, usize);
    }

    impl GooseFileTestExt for crate::goose_db::GooseFile {
        fn remote_tail_range(len: u64) -> (u64, usize) {
            crate::goose_db::GooseFile::remote_tail_range(len)
        }
    }

    pub trait GooseTableSourceTestExt {
        fn load_shared_v2_col_metas(
            &self,
            shared: &crate::goose_db::scan::SharedStripeMeta,
            col_indices: &[usize],
            columns: &[goose_format::stripe::ColumnChunkMeta],
            schema: &goose_ir::Schema,
            prefetch_data: bool,
            prefetched: Option<&std::collections::HashMap<usize, crate::pread::ColumnChunkSlice>>,
        ) -> exn::Result<
            Vec<(usize, std::sync::Arc<crate::goose_db::scan::SharedColMeta>)>,
            crate::IoError,
        >;
        fn sorted_stripe_bounds(
            &self,
            orig_col: usize,
        ) -> Option<&crate::goose_db::scan::SortedStripeBounds>;
        fn total_stripes(&self) -> usize;
        fn stripe_at(
            &self,
            global_idx: usize,
        ) -> exn::Result<goose_format::catalog::StripeView<'_>, crate::IoError>;
        fn hub_planned_bytes(morsel: &goose_vector::IoMorsel) -> Option<u64>;
        fn morsel_filter_feedback(
            morsel: &goose_vector::IoMorsel,
        ) -> Option<std::sync::Arc<crate::table_source::AdaptiveFilterFeedback>>;
    }

    impl GooseTableSourceTestExt for crate::goose_db::GooseTableSource {
        fn load_shared_v2_col_metas(
            &self,
            shared: &crate::goose_db::scan::SharedStripeMeta,
            col_indices: &[usize],
            columns: &[goose_format::stripe::ColumnChunkMeta],
            schema: &goose_ir::Schema,
            prefetch_data: bool,
            prefetched: Option<&std::collections::HashMap<usize, crate::pread::ColumnChunkSlice>>,
        ) -> exn::Result<
            Vec<(usize, std::sync::Arc<crate::goose_db::scan::SharedColMeta>)>,
            crate::IoError,
        > {
            self.load_shared_v2_col_metas(
                shared,
                col_indices,
                columns,
                schema,
                prefetch_data,
                prefetched,
            )
        }
        fn sorted_stripe_bounds(
            &self,
            orig_col: usize,
        ) -> Option<&crate::goose_db::scan::SortedStripeBounds> {
            crate::goose_db::GooseTableSource::sorted_stripe_bounds(self, orig_col)
        }
        fn total_stripes(&self) -> usize {
            crate::goose_db::GooseTableSource::total_stripes(self)
        }
        fn stripe_at(
            &self,
            global_idx: usize,
        ) -> exn::Result<goose_format::catalog::StripeView<'_>, crate::IoError> {
            crate::goose_db::GooseTableSource::stripe_at(self, global_idx)
        }
        fn hub_planned_bytes(morsel: &goose_vector::IoMorsel) -> Option<u64> {
            Self::hub_planned_bytes(morsel)
        }
        fn morsel_filter_feedback(
            morsel: &goose_vector::IoMorsel,
        ) -> Option<std::sync::Arc<crate::table_source::AdaptiveFilterFeedback>> {
            Self::morsel_filter_feedback(morsel)
        }
    }

    pub trait ParquetMorselTestExt {
        fn projected_range_bytes(bytes: u64, total_rows: usize, start: usize, rows: usize) -> u64;
    }

    impl ParquetMorselTestExt for crate::ParquetMorsel {
        fn projected_range_bytes(bytes: u64, total_rows: usize, start: usize, rows: usize) -> u64 {
            Self::projected_range_bytes(bytes, total_rows, start, rows)
        }
    }

    pub mod scan {
        pub use crate::goose_db::scan::GooseMorsel;
        pub use crate::goose_db::scan::SharedColMeta;
        pub use crate::goose_db::scan::SharedStripeMeta;
        pub use crate::goose_db::scan::prefetch::check_coalesce_whole_col;
        pub use crate::goose_db::scan::prefetch::slice_coalesced_paged_col;
        pub use crate::goose_db::scan::with_goose_delete_positions;
        pub mod coalesce {
            pub use crate::goose_db::scan::coalesce::CoalescePolicy;
            pub use crate::goose_db::scan::coalesce::CoalescedReadPlan;
        }
        pub mod cursor {
            pub use crate::goose_db::scan::cursor::aggregate::WIDE_DECIMAL_RADIX;
        }
        pub mod packed_exec {
            pub use crate::goose_db::scan::tautology::stripe_always_true_by_predicates;
        }
        pub mod table_source {
            pub use crate::goose_db::scan::GooseMorsel;
            pub use crate::test_utils::formats::goose_db::GooseTableSourceTestExt;
            pub use crate::test_utils::formats::goose_db::ParquetMorselTestExt;
        }
    }
}

pub mod parquet_reader {
    use std::sync::Arc;

    pub use arrow_array;
    pub use arrow_buffer;
    pub use arrow_schema;
    pub use bytes;
    pub use goose_parquet;
    pub use goose_parquet::metadata::decode_parquet_footer_metadata;
    pub use goose_parquet::metadata::footer_length;
    pub use parquet;
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::ParquetMetaData;
    use parquet::file::properties::EnabledStatistics;
    use parquet::file::properties::WriterProperties;

    pub use crate::parquet_reader::ColumnEstimates;
    pub use crate::parquet_reader::LazyParquetFile;
    pub use crate::parquet_reader::metadata::extract_rg_stats;
    pub use crate::parquet_reader::metadata::load_parquet_metadata_from_store_with_len;
    pub use crate::parquet_reader::metadata::parquet_schema_from_metadata;

    /// Writes small pages and returns their index locations for targeted mutations.
    pub fn indexed_parquet(
        batch: &goose_vector::RowVector,
        page_rows: usize,
    ) -> (Vec<u8>, ParquetMetaData) {
        let schema = Arc::new(
            crate::parquet_writer::to_arrow_schema_with_field_ids(&batch.schema, None).unwrap(),
        );
        let batch = crate::arrow_batch::to_record_batch(&schema, batch).unwrap();
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(page_rows)
            .set_write_batch_size(page_rows)
            .set_dictionary_enabled(false)
            .build();
        let mut bytes = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut bytes, schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let metadata = writer.close().unwrap();
        (bytes, metadata)
    }

    pub fn with_delete_positions(
        morsel: &goose_vector::IoMorsel,
        positions: &[u64],
    ) -> goose_vector::IoMorsel {
        let (inner, pages) = crate::parquet_reader::indexed_morsel_parts(morsel).unwrap();
        let mut inner = inner.clone();
        inner.delete_positions = Some(std::sync::Arc::new(positions.iter().copied().collect()));
        crate::parquet_reader::indexed_morsel(inner, pages.cloned())
    }

    pub fn open_scan_cursor(
        morsel: &goose_vector::IoMorsel,
        prefetched: Option<std::collections::HashMap<usize, crate::pread::ColumnChunkSlice>>,
        ring: Option<std::sync::Arc<parking_lot::Mutex<crate::uring::PooledUring>>>,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn goose_vector::MorselBatchCursor>>, crate::IoError> {
        crate::parquet_reader::open_scan_cursor(
            morsel,
            prefetched,
            ring,
            batch_size,
            max_window_bytes,
        )
    }

    pub fn synthetic_parquet_table_source(
        cached: crate::parquet_reader::CachedParquetFile,
    ) -> crate::parquet_reader::ParquetTableSource {
        crate::parquet_reader::synthetic_parquet_table_source(cached)
    }

    pub trait CachedParquetFileTestExt {
        fn file_schema_ref(&self) -> &goose_ir::Schema;
        fn col_rg_stats_ref(
            &self,
        ) -> &std::sync::Arc<[std::sync::OnceLock<Vec<Option<goose_function::stats::ColumnStats>>>]>;
        fn index_cache_ref(&self) -> &page_index::PageIndexCache;
        fn tail_bytes_mut(&mut self) -> &mut Option<bytes::Bytes>;
        fn plan_pages(
            &self,
            rg_idx: usize,
            projection: &[usize],
            predicates: &[(usize, Vec<crate::parquet_decoder::EarlyPredicate>)],
            store: Option<&std::sync::Arc<dyn crate::ObjectStore>>,
            coalesce: crate::object_store::CoalesceOptions,
            probe: Option<&mut page_index::PageIndexProbeState>,
        ) -> exn::Result<Option<std::sync::Arc<page_index::PageScanPlan>>, crate::IoError>;
    }

    impl CachedParquetFileTestExt for crate::parquet_reader::CachedParquetFile {
        fn file_schema_ref(&self) -> &goose_ir::Schema {
            &self.file_schema
        }
        fn col_rg_stats_ref(
            &self,
        ) -> &std::sync::Arc<[std::sync::OnceLock<Vec<Option<goose_function::stats::ColumnStats>>>]>
        {
            &self.col_rg_stats
        }
        fn index_cache_ref(&self) -> &page_index::PageIndexCache {
            &self.index_cache
        }
        fn tail_bytes_mut(&mut self) -> &mut Option<bytes::Bytes> {
            &mut self.tail_bytes
        }
        fn plan_pages(
            &self,
            rg_idx: usize,
            projection: &[usize],
            predicates: &[(usize, Vec<crate::parquet_decoder::EarlyPredicate>)],
            store: Option<&std::sync::Arc<dyn crate::ObjectStore>>,
            coalesce: crate::object_store::CoalesceOptions,
            probe: Option<&mut page_index::PageIndexProbeState>,
        ) -> exn::Result<Option<std::sync::Arc<page_index::PageScanPlan>>, crate::IoError> {
            self.plan_pages(rg_idx, projection, predicates, store, coalesce, probe)
        }
    }

    pub trait ParquetTableSourceTestExt: Sized {
        fn from_stage_scan(
            name: &str,
            scan: crate::stage_scan::ParquetStageScan,
            footer_blobs: &[bytes::Bytes],
            credentials: crate::credentials::StorageCredentials,
        ) -> exn::Result<std::sync::Arc<Self>, crate::IoError>;
        fn open_expanded(
            name: impl Into<String>,
            expanded: &[crate::glob_hive::ExpandedFile],
            listed_sizes: &std::collections::HashMap<String, u64>,
            store: Option<std::sync::Arc<dyn crate::ObjectStore>>,
            opts: crate::parquet_reader::prefetch::ObjectStoreScanOptions,
            credentials: crate::credentials::StorageCredentials,
            hive_partitioning: bool,
        ) -> exn::Result<Self, crate::IoError>;
        fn partition_tests(
            &self,
            filters: &[goose_ir::Expr],
            runtime: &[goose_vector::runtime_filter::RuntimeFilter],
        ) -> Vec<(usize, goose_parquet::filter::ColumnPredicate)>;
        fn lazy_files_ref(&self) -> &[LazyParquetFile];
        fn replace_with_lazy_files(&mut self, files: Vec<LazyParquetFile>);
        fn files_ref(&self) -> &[crate::parquet_reader::CachedParquetFile];
        fn files_mut(&mut self) -> &mut Vec<crate::parquet_reader::CachedParquetFile>;
        fn total_rows_ref(&self) -> goose_ir::stats::Estimate<u64>;
        fn object_store_ref(&self) -> Option<&std::sync::Arc<dyn crate::ObjectStore>>;
        fn object_store_mut(&mut self) -> &mut Option<std::sync::Arc<dyn crate::ObjectStore>>;
        fn object_store_opts_ref(&self)
        -> &crate::parquet_reader::prefetch::ObjectStoreScanOptions;
        fn object_store_opts_mut(
            &mut self,
        ) -> &mut crate::parquet_reader::prefetch::ObjectStoreScanOptions;
    }

    impl ParquetTableSourceTestExt for crate::parquet_reader::ParquetTableSource {
        fn from_stage_scan(
            name: &str,
            scan: crate::stage_scan::ParquetStageScan,
            footer_blobs: &[bytes::Bytes],
            credentials: crate::credentials::StorageCredentials,
        ) -> exn::Result<std::sync::Arc<Self>, crate::IoError> {
            Self::from_stage_scan(name, scan, footer_blobs, credentials)
        }
        fn open_expanded(
            name: impl Into<String>,
            expanded: &[crate::glob_hive::ExpandedFile],
            listed_sizes: &std::collections::HashMap<String, u64>,
            store: Option<std::sync::Arc<dyn crate::ObjectStore>>,
            opts: crate::parquet_reader::prefetch::ObjectStoreScanOptions,
            credentials: crate::credentials::StorageCredentials,
            hive_partitioning: bool,
        ) -> exn::Result<Self, crate::IoError> {
            Self::open_expanded(
                name,
                expanded,
                listed_sizes,
                store,
                opts,
                credentials,
                hive_partitioning,
            )
        }
        fn partition_tests(
            &self,
            filters: &[goose_ir::Expr],
            runtime: &[goose_vector::runtime_filter::RuntimeFilter],
        ) -> Vec<(usize, goose_parquet::filter::ColumnPredicate)> {
            self.partition_tests(filters, runtime)
        }
        fn lazy_files_ref(&self) -> &[LazyParquetFile] {
            self.files.lazy_slice()
        }
        fn replace_with_lazy_files(&mut self, files: Vec<LazyParquetFile>) {
            self.files = crate::parquet_reader::ParquetFiles::Lazy(files);
        }
        fn files_ref(&self) -> &[crate::parquet_reader::CachedParquetFile] {
            self.files.eager_slice()
        }
        fn files_mut(&mut self) -> &mut Vec<crate::parquet_reader::CachedParquetFile> {
            self.files.eager_mut()
        }
        fn total_rows_ref(&self) -> goose_ir::stats::Estimate<u64> {
            self.total_rows
        }
        fn object_store_ref(&self) -> Option<&std::sync::Arc<dyn crate::ObjectStore>> {
            self.object_store.as_ref()
        }
        fn object_store_mut(&mut self) -> &mut Option<std::sync::Arc<dyn crate::ObjectStore>> {
            &mut self.object_store
        }
        fn object_store_opts_ref(
            &self,
        ) -> &crate::parquet_reader::prefetch::ObjectStoreScanOptions {
            &self.object_store_opts
        }
        fn object_store_opts_mut(
            &mut self,
        ) -> &mut crate::parquet_reader::prefetch::ObjectStoreScanOptions {
            &mut self.object_store_opts
        }
    }

    pub mod bloom {
        pub use goose_parquet::pruning::bloom::ADAPTIVE_BAILOUT_PROBES;

        pub use crate::parquet_reader::page_index::BloomProbeState;
        pub use crate::parquet_reader::page_index::bloom_excludes as excludes;
    }

    pub mod metadata {
        pub use crate::parquet_reader::metadata::ByteDomain;
        pub use crate::parquet_reader::metadata::ParquetFileInput;
        pub use crate::parquet_reader::metadata::build_cached_parquet_file;
        pub use crate::parquet_reader::metadata::load_remote_files;
        pub use crate::parquet_reader::metadata::load_single_parquet_file;
        pub use crate::parquet_reader::metadata::read_local_parquet_metadata_with_prefetch;
    }

    pub mod morsel {
        pub use crate::parquet_reader::morsel::dictionary_first_range;
        pub use crate::parquet_reader::morsel::plan_local_morsel_prefetch;
    }

    pub mod page_index {
        pub use crate::parquet_reader::page_index::PageIndexCache;
        pub use crate::parquet_reader::page_index::PageIndexProbeState;
        pub use crate::parquet_reader::page_index::PageScanPlan;
    }
}

pub mod parquet_variant {
    pub use crate::parquet_variant::test_internal::ArrowScanCache;
    pub mod iceberg_evolution {
        pub use crate::iceberg::reader::variant_evolution::Child;
        pub use crate::iceberg::reader::variant_evolution::Layout;
    }
}

pub mod prefetch {
    pub use crate::parquet_reader::prefetch::MorselPrefetchHub;
    pub use crate::parquet_reader::prefetch::ObjectStoreScanMode;
    pub use crate::parquet_reader::prefetch::ObjectStoreScanOptions;
    pub use crate::parquet_reader::prefetch::PrefetchMorselTicket;
    pub use crate::parquet_reader::prefetch::RgPrefetchPlan;
    pub use crate::parquet_reader::prefetch::global_io_semaphore;
    pub use crate::parquet_reader::prefetch::test_internal::MorselPrefetchHubInner;
    pub use crate::parquet_reader::prefetch::test_internal::SpeculativePlan;

    pub trait MorselPrefetchHubTestExt {
        fn inner_ref(&self) -> &std::sync::Arc<MorselPrefetchHubInner>;
        fn max_prefetch_bytes(&self) -> usize;
        fn new_deferred(
            store: std::sync::Arc<dyn crate::ObjectStore>,
            opts: ObjectStoreScanOptions,
            plans: Vec<RgPrefetchPlan>,
        ) -> std::sync::Arc<Self>;
        fn with_global_io_sem(
            store: std::sync::Arc<dyn crate::ObjectStore>,
            opts: ObjectStoreScanOptions,
            plans: Vec<RgPrefetchPlan>,
            global_io_sem: std::sync::Arc<asyncband::semaphore::Semaphore>,
        ) -> std::sync::Arc<Self>;
        fn arm(&self);
        fn plan_speculation(
            &self,
            order: Vec<usize>,
            skip: std::collections::HashMap<usize, goose_vector::SplitSkipCheck>,
        );
    }

    impl MorselPrefetchHubTestExt for MorselPrefetchHub {
        fn inner_ref(&self) -> &std::sync::Arc<MorselPrefetchHubInner> {
            &self.inner
        }
        fn max_prefetch_bytes(&self) -> usize {
            self.inner.opts.max_prefetch_bytes
        }
        fn new_deferred(
            store: std::sync::Arc<dyn crate::ObjectStore>,
            opts: ObjectStoreScanOptions,
            plans: Vec<RgPrefetchPlan>,
        ) -> std::sync::Arc<Self> {
            Self::new_deferred(store, opts, plans)
        }
        fn with_global_io_sem(
            store: std::sync::Arc<dyn crate::ObjectStore>,
            opts: ObjectStoreScanOptions,
            plans: Vec<RgPrefetchPlan>,
            global_io_sem: std::sync::Arc<asyncband::semaphore::Semaphore>,
        ) -> std::sync::Arc<Self> {
            Self::with_global_io_sem(store, opts, plans, global_io_sem)
        }
        fn arm(&self) {
            self.arm();
        }
        fn plan_speculation(
            &self,
            order: Vec<usize>,
            skip: std::collections::HashMap<usize, goose_vector::SplitSkipCheck>,
        ) {
            self.plan_speculation(order, skip);
        }
    }

    pub type PrefetchedColumnSlices =
        Option<std::sync::Arc<std::collections::HashMap<usize, crate::pread::ColumnChunkSlice>>>;

    pub trait PrefetchMorselTicketTestExt {
        fn hub_ref(&self) -> &std::sync::Arc<MorselPrefetchHub>;
        fn arm(&self);
        fn plan_speculation(
            &self,
            order: Vec<usize>,
            skip: std::collections::HashMap<usize, goose_vector::SplitSkipCheck>,
        );
        fn planned_bytes(&self) -> u64;
        fn waiting_for_io(&self) -> bool;
        fn poll_chunks(
            &self,
        ) -> exn::Result<crate::io_channel::PollAsyncSlot<PrefetchedColumnSlices>, crate::IoError>;
        fn try_get_chunks(&self) -> exn::Result<PrefetchedColumnSlices, crate::IoError>;
    }

    impl PrefetchMorselTicketTestExt for PrefetchMorselTicket {
        fn hub_ref(&self) -> &std::sync::Arc<MorselPrefetchHub> {
            &self.hub
        }
        fn arm(&self) {
            self.arm();
        }
        fn plan_speculation(
            &self,
            order: Vec<usize>,
            skip: std::collections::HashMap<usize, goose_vector::SplitSkipCheck>,
        ) {
            self.plan_speculation(order, skip);
        }
        fn planned_bytes(&self) -> u64 {
            self.planned_bytes()
        }
        fn waiting_for_io(&self) -> bool {
            self.waiting_for_io()
        }
        fn poll_chunks(
            &self,
        ) -> exn::Result<crate::io_channel::PollAsyncSlot<PrefetchedColumnSlices>, crate::IoError>
        {
            self.poll_chunks()
        }
        fn try_get_chunks(&self) -> exn::Result<PrefetchedColumnSlices, crate::IoError> {
            self.try_get_chunks()
        }
    }
}

pub mod text_source {
    pub use crate::text_source::DEFAULT_TEXT_STRIPE_BYTES;
    pub use crate::text_source::StdinBuffer;
    pub use crate::text_source::TextFormat;
    pub use crate::text_source::TextMorsel;
    pub use crate::text_source::TextScanOptions;
    pub use crate::text_source::TextTableSource;
    pub use crate::text_source::is_stdin_location;
    pub const SCHEMA_INFER_MAX_RECORDS: usize = crate::text_source::SCHEMA_INFER_MAX_RECORDS;
    pub use crate::text_source::csv::CsvStripeScanner;

    pub fn capture_input(
        reader: impl std::io::Read,
        limit: usize,
    ) -> exn::Result<std::sync::Arc<[u8]>, crate::IoError> {
        crate::text_source::capture_input(reader, limit)
    }

    pub fn open_text_file(
        key: &str,
        store: Option<&std::sync::Arc<dyn crate::ObjectStore>>,
        len: u64,
    ) -> exn::Result<Box<dyn std::io::Read + Send>, crate::IoError> {
        crate::text_source::open_text_file(key, store, len)
    }

    pub fn read_byte_range(
        key: &str,
        store: Option<&std::sync::Arc<dyn crate::ObjectStore>>,
        start: u64,
        len: usize,
    ) -> exn::Result<Vec<u8>, crate::IoError> {
        crate::text_source::read_byte_range(key, store, start, len)
    }

    pub trait TextTableSourceTestExt: Sized {
        fn open_input_bytes(
            name: impl Into<String>,
            bytes: std::sync::Arc<[u8]>,
            format: Option<crate::TextFormat>,
            options: crate::TextScanOptions,
        ) -> exn::Result<Self, crate::IoError>;
        fn open_reader(
            name: impl Into<String>,
            reader: impl std::io::Read,
            format: Option<crate::TextFormat>,
            options: crate::TextScanOptions,
        ) -> exn::Result<Self, crate::IoError>;
        fn with_stripe_bytes(self, stripe_bytes: u64) -> Self;
        fn options_ref(&self) -> &crate::TextScanOptions;
        fn stdin_ref(&self) -> Option<&std::sync::Arc<[u8]>>;
        fn stdin_mut(&mut self) -> &mut Option<std::sync::Arc<[u8]>>;
        fn stripe_bytes_ref(&self) -> u64;
        fn stripe_bytes_mut(&mut self) -> &mut u64;
        fn files_len(&self) -> usize;
        fn first_file_key(&self) -> &str;
        fn set_first_file_key(&mut self, key: String);
        fn store_ref(&self) -> Option<&std::sync::Arc<dyn crate::ObjectStore>>;
        fn store_mut(&mut self) -> &mut Option<std::sync::Arc<dyn crate::ObjectStore>>;
    }

    impl TextTableSourceTestExt for crate::text_source::TextTableSource {
        fn open_input_bytes(
            name: impl Into<String>,
            bytes: std::sync::Arc<[u8]>,
            format: Option<crate::TextFormat>,
            options: crate::TextScanOptions,
        ) -> exn::Result<Self, crate::IoError> {
            Self::open_input_bytes(name, bytes, format, options)
        }
        fn open_reader(
            name: impl Into<String>,
            reader: impl std::io::Read,
            format: Option<crate::TextFormat>,
            options: crate::TextScanOptions,
        ) -> exn::Result<Self, crate::IoError> {
            Self::open_reader(name, reader, format, options)
        }
        fn with_stripe_bytes(self, stripe_bytes: u64) -> Self {
            self.with_stripe_bytes(stripe_bytes)
        }
        fn options_ref(&self) -> &crate::TextScanOptions {
            &self.options
        }
        fn stdin_ref(&self) -> Option<&std::sync::Arc<[u8]>> {
            self.stdin.as_ref()
        }
        fn stdin_mut(&mut self) -> &mut Option<std::sync::Arc<[u8]>> {
            &mut self.stdin
        }
        fn stripe_bytes_ref(&self) -> u64 {
            self.stripe_bytes
        }
        fn stripe_bytes_mut(&mut self) -> &mut u64 {
            &mut self.stripe_bytes
        }
        fn files_len(&self) -> usize {
            crate::text_source::TextTableSource::files_len(self)
        }
        fn first_file_key(&self) -> &str {
            crate::text_source::TextTableSource::first_file_key(self)
        }
        fn set_first_file_key(&mut self, key: String) {
            crate::text_source::TextTableSource::set_first_file_key(self, key);
        }
        fn store_ref(&self) -> Option<&std::sync::Arc<dyn crate::ObjectStore>> {
            self.store.as_ref()
        }
        fn store_mut(&mut self) -> &mut Option<std::sync::Arc<dyn crate::ObjectStore>> {
            &mut self.store
        }
    }

    pub mod column {
        pub use crate::text_source::column::Column;
    }

    pub mod infer {
        pub use crate::text_source::infer::csv_value_fits;
        pub use crate::text_source::infer::csv_word;
        pub use crate::text_source::infer::json_word;
        pub use crate::text_source::infer::parse_iso_timestamp_micros;
    }

    pub mod jsonl {
        pub use crate::text_source::jsonl::Cell;
        pub use crate::text_source::jsonl::Projection;
    }
}

pub mod text_stream {
    pub use crate::text_stream::text_read_error;
}

pub mod dirty_parquet {
    use std::path::Path;
    use std::sync::Arc;

    use parquet::basic::Repetition;
    use parquet::basic::Type as PhysicalType;
    use parquet::column::writer::ColumnWriter;
    use parquet::data_type::ByteArray;
    use parquet::data_type::Int96;
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::types::Type;

    /// Writes a Parquet file containing an optional `id: INT64` column and an optional legacy
    /// `ts: INT96` timestamp column (`(id, Option<(julian_day, nanos_since_midnight)>)`),
    /// supporting pre-1970, epoch, post-1970, and NULL values.
    pub fn write_int96_timestamp_parquet_nullable(
        path: &Path,
        rows: &[(i64, Option<(i32, u64)>)],
    ) -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let id_col = Arc::new(
            Type::primitive_type_builder("id", PhysicalType::INT64)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .map_err(std::io::Error::other)?,
        );
        let ts_col = Arc::new(
            Type::primitive_type_builder("ts", PhysicalType::INT96)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .map_err(std::io::Error::other)?,
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![id_col, ts_col])
                .build()
                .map_err(std::io::Error::other)?,
        );
        let file = std::fs::File::create(path)?;
        let props = Arc::new(WriterProperties::builder().build());
        let mut writer =
            SerializedFileWriter::new(file, schema, props).map_err(std::io::Error::other)?;
        let mut rg = writer.next_row_group().map_err(std::io::Error::other)?;
        let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
        let def_levels: Vec<i16> = rows.iter().map(|(_, ts)| i16::from(ts.is_some())).collect();
        let int96s: Vec<Int96> = rows
            .iter()
            .filter_map(|(_, ts)| {
                ts.map(|(julian_day, nanos)| {
                    let lo = (nanos & 0xFFFF_FFFF) as u32;
                    let mid = (nanos >> 32) as u32;
                    Int96::from(vec![lo, mid, julian_day as u32])
                })
            })
            .collect();
        if let Some(mut col) = rg.next_column().map_err(std::io::Error::other)? {
            if let ColumnWriter::Int64ColumnWriter(w) = col.untyped() {
                w.write_batch(&ids, None, None)
                    .map_err(std::io::Error::other)?;
            }
            col.close().map_err(std::io::Error::other)?;
        }
        if let Some(mut col) = rg.next_column().map_err(std::io::Error::other)? {
            if let ColumnWriter::Int96ColumnWriter(w) = col.untyped() {
                w.write_batch(&int96s, Some(&def_levels), None)
                    .map_err(std::io::Error::other)?;
            }
            col.close().map_err(std::io::Error::other)?;
        }
        rg.close().map_err(std::io::Error::other)?;
        writer.close().map_err(std::io::Error::other)?;
        Ok(())
    }

    /// Writes a Parquet file with an all-null dictionary-encoded `tag: UTF8` column (0 dictionary
    /// entries, RLE_DICTIONARY data page) alongside `id: INT32` (`G25`).
    pub fn write_all_null_dict_parquet(path: &Path, ids: &[i32]) -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let id_col = Arc::new(
            Type::primitive_type_builder("id", PhysicalType::INT32)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .map_err(std::io::Error::other)?,
        );
        let tag_col = Arc::new(
            Type::primitive_type_builder("tag", PhysicalType::BYTE_ARRAY)
                .with_logical_type(Some(parquet::basic::LogicalType::String))
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .map_err(std::io::Error::other)?,
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![id_col, tag_col])
                .build()
                .map_err(std::io::Error::other)?,
        );
        let props = Arc::new(
            WriterProperties::builder()
                .set_dictionary_enabled(true)
                .build(),
        );
        let file = std::fs::File::create(path)?;
        let mut writer =
            SerializedFileWriter::new(file, schema, props).map_err(std::io::Error::other)?;
        let mut rg = writer.next_row_group().map_err(std::io::Error::other)?;
        let id_defs = vec![1i16; ids.len()];
        let tag_defs = vec![0i16; ids.len()];
        if let Some(mut col) = rg.next_column().map_err(std::io::Error::other)? {
            if let ColumnWriter::Int32ColumnWriter(w) = col.untyped() {
                w.write_batch(ids, Some(&id_defs), None)
                    .map_err(std::io::Error::other)?;
            }
            col.close().map_err(std::io::Error::other)?;
        }
        if let Some(mut col) = rg.next_column().map_err(std::io::Error::other)? {
            if let ColumnWriter::ByteArrayColumnWriter(w) = col.untyped() {
                w.write_batch(&[], Some(&tag_defs), None)
                    .map_err(std::io::Error::other)?;
            }
            col.close().map_err(std::io::Error::other)?;
        }
        rg.close().map_err(std::io::Error::other)?;
        writer.close().map_err(std::io::Error::other)?;
        Ok(())
    }

    /// Writes a Parquet file with `id: INT32` and two `UNKNOWN` logical-type null-only columns
    /// (`label`, `total`) backed by physical `INT32` with all definition levels = 0 (`G27`).
    pub fn write_unknown_null_logical_parquet(path: &Path, ids: &[i32]) -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let id_col = Arc::new(
            Type::primitive_type_builder("id", PhysicalType::INT32)
                .with_repetition(Repetition::OPTIONAL)
                .build()
                .map_err(std::io::Error::other)?,
        );
        let mk_null_col = |name: &str| {
            Arc::new(
                Type::primitive_type_builder(name, PhysicalType::INT32)
                    .with_logical_type(Some(parquet::basic::LogicalType::Unknown))
                    .with_repetition(Repetition::OPTIONAL)
                    .build()
                    .unwrap(),
            )
        };
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![id_col, mk_null_col("label"), mk_null_col("total")])
                .build()
                .map_err(std::io::Error::other)?,
        );
        let props = Arc::new(WriterProperties::builder().build());
        let file = std::fs::File::create(path)?;
        let mut writer =
            SerializedFileWriter::new(file, schema, props).map_err(std::io::Error::other)?;
        let mut rg = writer.next_row_group().map_err(std::io::Error::other)?;
        let id_defs = vec![1i16; ids.len()];
        let null_defs = vec![0i16; ids.len()];
        for idx in 0..3 {
            if let Some(mut col) = rg.next_column().map_err(std::io::Error::other)? {
                if let ColumnWriter::Int32ColumnWriter(w) = col.untyped() {
                    if idx == 0 {
                        w.write_batch(ids, Some(&id_defs), None)
                            .map_err(std::io::Error::other)?;
                    } else {
                        w.write_batch(&[], Some(&null_defs), None)
                            .map_err(std::io::Error::other)?;
                    }
                }
                col.close().map_err(std::io::Error::other)?;
            }
        }
        rg.close().map_err(std::io::Error::other)?;
        writer.close().map_err(std::io::Error::other)?;
        Ok(())
    }

    /// Writes a Parquet file containing an `id: INT64` column and a legacy `ts: INT96` timestamp
    /// column (`(id, julian_day, nanos_since_midnight)`).
    pub fn write_int96_timestamp_parquet(
        path: &Path,
        rows: &[(i64, i32, u64)],
    ) -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let id_col = Arc::new(
            Type::primitive_type_builder("id", PhysicalType::INT64)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .map_err(std::io::Error::other)?,
        );
        let ts_col = Arc::new(
            Type::primitive_type_builder("ts", PhysicalType::INT96)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .map_err(std::io::Error::other)?,
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![id_col, ts_col])
                .build()
                .map_err(std::io::Error::other)?,
        );
        let file = std::fs::File::create(path)?;
        let props = Arc::new(WriterProperties::builder().build());
        let mut writer =
            SerializedFileWriter::new(file, schema, props).map_err(std::io::Error::other)?;
        let mut rg = writer.next_row_group().map_err(std::io::Error::other)?;
        let ids: Vec<i64> = rows.iter().map(|(id, _, _)| *id).collect();
        let int96s: Vec<Int96> = rows
            .iter()
            .map(|&(_, julian_day, nanos)| {
                let lo = (nanos & 0xFFFF_FFFF) as u32;
                let mid = (nanos >> 32) as u32;
                Int96::from(vec![lo, mid, julian_day as u32])
            })
            .collect();
        if let Some(mut col) = rg.next_column().map_err(std::io::Error::other)? {
            match col.untyped() {
                ColumnWriter::Int64ColumnWriter(w) => {
                    w.write_batch(&ids, None, None)
                        .map_err(std::io::Error::other)?;
                }
                _ => unreachable!("id column is INT64"),
            }
            col.close().map_err(std::io::Error::other)?;
        }
        if let Some(mut col) = rg.next_column().map_err(std::io::Error::other)? {
            match col.untyped() {
                ColumnWriter::Int96ColumnWriter(w) => {
                    w.write_batch(&int96s, None, None)
                        .map_err(std::io::Error::other)?;
                }
                _ => unreachable!("ts column is INT96"),
            }
            col.close().map_err(std::io::Error::other)?;
        }
        rg.close().map_err(std::io::Error::other)?;
        writer.close().map_err(std::io::Error::other)?;
        Ok(())
    }

    /// Writes a Pandas-style Parquet file with `id: INT64`, `label: UTF8`, and
    /// `__index_level_0__: INT64`, plus footer `pandas` JSON key-value metadata.
    pub fn write_pandas_index_parquet(
        path: &Path,
        rows: &[(i64, &str, i64)],
    ) -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let id_col = Arc::new(
            Type::primitive_type_builder("id", PhysicalType::INT64)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .map_err(std::io::Error::other)?,
        );
        let label_col = Arc::new(
            Type::primitive_type_builder("label", PhysicalType::BYTE_ARRAY)
                .with_converted_type(parquet::basic::ConvertedType::UTF8)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .map_err(std::io::Error::other)?,
        );
        let idx_col = Arc::new(
            Type::primitive_type_builder("__index_level_0__", PhysicalType::INT64)
                .with_repetition(Repetition::REQUIRED)
                .build()
                .map_err(std::io::Error::other)?,
        );
        let schema = Arc::new(
            Type::group_type_builder("schema")
                .with_fields(vec![id_col, label_col, idx_col])
                .build()
                .map_err(std::io::Error::other)?,
        );
        let pandas_meta = r#"{"index_columns":["__index_level_0__"],"column_indexes":[{"name":null,"field_name":null,"pandas_type":"unicode","numpy_type":"object","metadata":{"encoding":"UTF-8"}}],"columns":[{"name":"id","field_name":"id","pandas_type":"int64","numpy_type":"int64","metadata":null},{"name":"label","field_name":"label","pandas_type":"unicode","numpy_type":"object","metadata":null},{"name":null,"field_name":"__index_level_0__","pandas_type":"int64","numpy_type":"int64","metadata":null}],"creator":{"library":"pyarrow","version":"16.1.0"},"pandas_version":"2.2.2"}"#;
        let props = Arc::new(
            WriterProperties::builder()
                .set_key_value_metadata(Some(vec![KeyValue::new(
                    "pandas".to_owned(),
                    Some(pandas_meta.to_owned()),
                )]))
                .build(),
        );
        let file = std::fs::File::create(path)?;
        let mut writer =
            SerializedFileWriter::new(file, schema, props).map_err(std::io::Error::other)?;
        let mut rg = writer.next_row_group().map_err(std::io::Error::other)?;
        let ids: Vec<i64> = rows.iter().map(|(id, _, _)| *id).collect();
        let labels: Vec<ByteArray> = rows
            .iter()
            .map(|(_, label, _)| ByteArray::from(*label))
            .collect();
        let idxs: Vec<i64> = rows.iter().map(|(_, _, idx)| *idx).collect();
        if let Some(mut col) = rg.next_column().map_err(std::io::Error::other)? {
            if let ColumnWriter::Int64ColumnWriter(w) = col.untyped() {
                w.write_batch(&ids, None, None)
                    .map_err(std::io::Error::other)?;
            }
            col.close().map_err(std::io::Error::other)?;
        }
        if let Some(mut col) = rg.next_column().map_err(std::io::Error::other)? {
            if let ColumnWriter::ByteArrayColumnWriter(w) = col.untyped() {
                w.write_batch(&labels, None, None)
                    .map_err(std::io::Error::other)?;
            }
            col.close().map_err(std::io::Error::other)?;
        }
        if let Some(mut col) = rg.next_column().map_err(std::io::Error::other)? {
            if let ColumnWriter::Int64ColumnWriter(w) = col.untyped() {
                w.write_batch(&idxs, None, None)
                    .map_err(std::io::Error::other)?;
            }
            col.close().map_err(std::io::Error::other)?;
        }
        rg.close().map_err(std::io::Error::other)?;
        writer.close().map_err(std::io::Error::other)?;
        Ok(())
    }
}
