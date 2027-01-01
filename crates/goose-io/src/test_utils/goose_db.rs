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

pub use crate::goose_db::write::GooseFragment;

pub mod codec {
    pub use crate::goose_db::codec::decode::ColumnDecodeContext;
    pub use crate::goose_db::codec::decode::DecodedPageOffsetsExt;
    pub use crate::goose_db::codec::decode::IntKind;
    pub use crate::goose_db::codec::decode::PageDecodeScratch;
    pub use crate::goose_db::codec::decode::SharedDict;
    pub use crate::goose_db::codec::decode::decode_byte_stream_split;
    pub use crate::goose_db::codec::decode::decode_dict_codes;
    pub use crate::goose_db::codec::decode::decode_dict_codes_selected;
    pub use crate::goose_db::codec::decode::decode_dict_vector;
    pub use crate::goose_db::codec::decode::decode_dict_vector_with_fsst;
    pub use crate::goose_db::codec::decode::decode_page;
    pub use crate::goose_db::codec::decode::decode_page_selected;
    pub use crate::goose_db::codec::decode::decode_pfor_selected;
    pub use crate::goose_db::codec::decode::decode_pfor_to_vector;
    pub use crate::goose_db::codec::decode::decode_plain_bytes_owned;
    pub use crate::goose_db::codec::decode::decode_sub_blocks;
    pub use crate::goose_db::codec::decode::decode_utf8_fsst_selected_to_vector;
    pub use crate::goose_db::codec::decode::decode_utf8_fsst_to_vector;
    pub use crate::goose_db::codec::decode::int_kind_from_data_type;
    pub use crate::goose_db::codec::decode::vector_from_int_kind_i64;
    pub use crate::goose_db::codec::encode::GooseFileWriter;
    pub use crate::goose_db::codec::encode::PagedColumnWriteResult;
    pub use crate::goose_db::codec::encode::column_type_compatible;
    pub use crate::goose_db::codec::encode::write_paged_column_with_pgi as write_paged_column;
    pub use crate::goose_db::codec::encode::write_stripe_with_pgi as write_stripe;
    pub use crate::goose_db::codec::encode::write_stripe_with_threads_and_pgi as write_stripe_with_threads;
    pub use crate::goose_db::codec::predicates::FsstPageRef;
    pub use crate::goose_db::codec::predicates::PagePredicates;
    pub use crate::goose_db::codec::predicates::bloom_can_prune;
    pub use crate::goose_db::codec::predicates::bloom_excludes;
    pub use crate::goose_db::codec::predicates::build_flat_bloom;
    pub use crate::goose_db::codec::predicates::eval_fsst_eq_page;
    pub use crate::goose_db::codec::predicates::eval_fsst_like_page;
    pub use crate::goose_db::codec::predicates::eval_fsst_prefix_page;
    pub use crate::goose_db::codec::predicates::eval_page_predicates;
    pub use crate::goose_db::codec::predicates::eval_pfor_predicates;
    pub use crate::goose_db::codec::predicates::page_pruned_by_predicates;
    pub use crate::goose_db::codec::predicates::pfor_supports_predicate;
    pub use crate::goose_db::codec::predicates::precompute_dict_pred_mask;
    pub use crate::goose_db::codec::predicates::predicates_reject_nulls;
    pub use crate::goose_db::codec::predicates::predicates_supported_by_offsets;
    pub use crate::goose_db::codec::schema::GooseFileView;
    pub use crate::goose_db::codec::schema::PagedColumnMetaExt;
    pub use crate::goose_db::codec::schema::goose_field_from_ir;
    pub use crate::goose_db::codec::schema::goose_schema_to_ir;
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
        pub use crate::coalesce::CoalescePolicy;
        pub use crate::coalesce::CoalescedReadPlan;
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
