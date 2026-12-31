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

//! Internal hooks re-exported exclusively under the `test-utils` feature for
//! lakehouse unit tests. Default production builds never compile this module.

pub mod iceberg;
pub mod sigv4;

pub mod delegation {
    pub use crate::delegation::secure_url;

    pub trait MountSpecTestExt {
        fn set_delegated_auth(&mut self, mode: Option<crate::mounts::AuthMode>);
        fn delegated_token<'a>(
            &'a self,
            identity: &'a crate::auth::CallerIdentity,
        ) -> impl std::future::Future<Output = exn::Result<String, crate::IoError>> + Send + 'a;
    }

    impl MountSpecTestExt for crate::mounts::MountSpec {
        fn set_delegated_auth(&mut self, mode: Option<crate::mounts::AuthMode>) {
            self.delegated_auth = mode;
        }
        fn delegated_token<'a>(
            &'a self,
            identity: &'a crate::auth::CallerIdentity,
        ) -> impl std::future::Future<Output = exn::Result<String, crate::IoError>> + Send + 'a
        {
            crate::mounts::MountSpec::delegated_token(self, identity)
        }
    }
}

pub mod secrets {
    pub trait SecretSpecTestExt {
        fn name_ref(&self) -> &str;
        fn option(&self, key: &str) -> Option<&str>;
        fn optional_aws_identity(
            &self,
        ) -> exn::Result<Option<crate::aws_credentials::AwsCredentials>, crate::IoError>;
        fn aws_workload_chain(&self) -> Option<&crate::aws_credentials::chain::Chain>;
    }

    impl SecretSpecTestExt for crate::secrets::SecretSpec {
        fn name_ref(&self) -> &str {
            &self.name
        }
        fn option(&self, key: &str) -> Option<&str> {
            self.option(key)
        }
        fn optional_aws_identity(
            &self,
        ) -> exn::Result<Option<crate::aws_credentials::AwsCredentials>, crate::IoError> {
            self.optional_aws_identity()
        }
        fn aws_workload_chain(&self) -> Option<&crate::aws_credentials::chain::Chain> {
            self.aws_workload_chain()
        }
    }
}

pub mod location {
    pub use crate::location::parquet_member;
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

pub mod stage_scan {
    pub use crate::stage_scan::CUSTOM_STAGE_SCAN;
    pub use crate::stage_scan::IcebergStageDataEntry;
    pub use crate::stage_scan::IcebergStageScan;
    pub use crate::stage_scan::IoStageScanPayload;
    pub use crate::stage_scan::ParquetStageFile;
    pub use crate::stage_scan::ParquetStageScan;
    pub use crate::stage_scan::STAGE_HEADER_LEN;
    pub use crate::stage_scan::TextStageFile;
    pub use crate::stage_scan::TextStageScan;
    pub use crate::stage_scan::WireDataFileEntry;
    pub use crate::stage_scan::WireField;
    pub use crate::stage_scan::WireScalar;
    pub use crate::stage_scan::WireSchema;
    pub use crate::stage_scan::WireTextFormat;
    pub use crate::stage_scan::WireTrackedFile;
    pub use crate::stage_scan::custom;
    pub use crate::stage_scan::decode_iceberg_stage_scan;
    pub use crate::stage_scan::decode_io_stage_scan;
    pub use crate::stage_scan::decode_stage_source;
    pub use crate::stage_scan::encode_custom_stage_source;
    pub use crate::stage_scan::encode_custom_stage_source_with_options;
    pub use crate::stage_scan::encode_io_stage_scan;
}

pub mod iceberg_evolution {
    pub use crate::iceberg::reader::variant_evolution::Child;
    pub use crate::iceberg::reader::variant_evolution::Layout;
}

pub mod parquet_variant {
    pub use crate::parquet_variant::ArrowScanCache;
}

pub mod goose_db {
    pub use crate::goose_db::write::GooseFragment;

    pub mod codec {
        pub use goose_format::fsst::literal_like_prefix;

        pub use crate::goose_db::codec::catalog::ColumnViewStatsExt;
        pub use crate::goose_db::codec::catalog::summarize_columns;
        pub use crate::goose_db::codec::decode::ColumnDecodeContext;
        pub use crate::goose_db::codec::decode::IntKind;
        pub use crate::goose_db::codec::decode::PageDecodeScratch;
        pub use crate::goose_db::codec::decode::decode_byte_stream_split;
        pub use crate::goose_db::codec::decode::decode_page;
        pub use crate::goose_db::codec::decode::decode_page_selected;
        pub use crate::goose_db::codec::decode::decode_pfor_selected;
        pub use crate::goose_db::codec::decode::decode_pfor_to_vector;
        pub use crate::goose_db::codec::decode::decode_sub_block_raw;
        pub use crate::goose_db::codec::decode::decode_sub_blocks;
        pub use crate::goose_db::codec::decode::decode_utf8_fsst_selected_to_vector;
        pub use crate::goose_db::codec::decode::decode_utf8_fsst_to_vector;
        pub use crate::goose_db::codec::decode::int_kind_from_data_type;
        pub use crate::goose_db::codec::decode::vector_from_int_kind_i64;
        pub use crate::goose_db::codec::decode_bytes::SharedDict;
        pub use crate::goose_db::codec::decode_bytes::decode_dict_codes;
        pub use crate::goose_db::codec::decode_bytes::decode_dict_codes_selected;
        pub use crate::goose_db::codec::decode_bytes::decode_dict_vector;
        pub use crate::goose_db::codec::decode_bytes::decode_plain_bytes_owned;
        pub use crate::goose_db::codec::encode::PagedColumnWriteResult;
        pub use crate::goose_db::codec::encode::WriteColOpts;
        pub use crate::goose_db::codec::encode::encode_null_header;
        pub use crate::goose_db::codec::encode::encode_pfor_body;
        pub use crate::goose_db::codec::encode::encode_plain_page;
        pub use crate::goose_db::codec::encode::write_bytes_column_with_pgi as write_bytes_column;
        pub use crate::goose_db::codec::encode::write_paged_column_with_pgi as write_paged_column;
        pub use crate::goose_db::codec::encode::write_u64_column_with_pgi as write_u64_column;
        pub use crate::goose_db::codec::file::GooseFileView;
        pub use crate::goose_db::codec::file::GooseFileWriter;
        pub use crate::goose_db::codec::offsets::DecodedPageOffsetsExt;
        pub use crate::goose_db::codec::offsets::predicates_supported_by_offsets;
        pub use crate::goose_db::codec::pruning::FsstPageRef;
        pub use crate::goose_db::codec::pruning::PagePredicates;
        pub use crate::goose_db::codec::pruning::eval_fsst_eq_page;
        pub use crate::goose_db::codec::pruning::eval_fsst_like_page;
        pub use crate::goose_db::codec::pruning::eval_fsst_prefix_page;
        pub use crate::goose_db::codec::pruning::eval_page_predicates;
        pub use crate::goose_db::codec::pruning::eval_pfor_predicates;
        pub use crate::goose_db::codec::pruning::page_pruned_by_predicates;
        pub use crate::goose_db::codec::pruning::pfor_supports_predicate;
        pub use crate::goose_db::codec::pruning::precompute_dict_pred_mask;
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
            pub use crate::test_utils::goose_db::GooseTableSourceTestExt;
        }
    }
}
