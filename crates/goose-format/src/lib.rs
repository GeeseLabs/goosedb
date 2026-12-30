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

//! Portable metadata and column encodings for native Goose files.

pub mod catalog;
mod encoding;
pub mod file;
pub mod fsst;
pub mod paged;
pub mod schema;
pub mod skip_index;
pub mod stripe;

use std::io;

pub use catalog::EncoderProfile;
pub use catalog::WriteOptions;
pub use goose_function::stats::ColumnStats;
pub use goose_vector::IoError;
pub use paged::FormatWireColumnCodec;
pub use paged::Lz4WireChunkCompression;
pub use paged::MAX_DECOMPRESSED_CHUNK_BYTES;
pub use paged::MAX_PFOR_PATCHED_ROWS;
pub use paged::bit_width_u64;
pub use paged::decode_wire_chunk;
pub use paged::encode_wire_chunk_compressed;
pub use paged::estimate_pfor_body_bytes;
pub use paged::finish_wire_chunk;
pub use paged::try_encode_wire_chunk_compressed;
pub use paged::zigzag_encode;

pub const MAGIC: &[u8; 8] = b"GOOSEDB1";

fn io_error(e: io::Error) -> IoError {
    match e.downcast::<IoError>() {
        Ok(cause) => cause,
        Err(e) => match e.kind() {
            io::ErrorKind::NotFound => IoError::table_not_found(format!("Goose file: {e}")),
            io::ErrorKind::PermissionDenied => IoError::auth_required(format!("Goose file: {e}")),
            _ => IoError::transport(format!("Goose file: {e}")),
        },
    }
}

#[cfg(feature = "test-utils")]
pub mod test_utils {
    use bytes::Bytes;
    use exn::Result;
    use goose_ir::DataType;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_vector::Bitmap;
    use goose_vector::FlatVector;
    use goose_vector::SelectivityVector;
    use goose_vector::Vector;

    pub use crate::encoding::CodecChoice;
    pub use crate::encoding::ColumnCodec;
    pub use crate::encoding::DEFAULT_ZSTD_LEVEL;
    pub use crate::encoding::EncodingChoice;
    pub use crate::file::footer_record::ArchivedGooseFileFooter;
    pub use crate::file::footer_record::GooseFileFooter;
    pub use crate::file::reseal_trailer_checksums;
    pub use crate::paged::test_utils::FL_BLOCK;
    pub use crate::paged::test_utils::FlCmp;
    pub use crate::paged::test_utils::FlPredicate;
    pub use crate::paged::test_utils::IntLikeKind;
    pub use crate::paged::test_utils::MAX_PAGE_SUB_BLOCK_BYTES;
    pub use crate::paged::test_utils::PAGE_INDEX_MAGIC;
    pub use crate::paged::test_utils::PAGE_INDEX_VERSION;
    pub use crate::paged::test_utils::PackedLanes;
    pub use crate::paged::test_utils::PagedColumnWriteResult;
    pub use crate::paged::test_utils::PforPage;
    pub use crate::paged::test_utils::WriteColOpts;
    pub use crate::paged::test_utils::bit_width_u64;
    pub use crate::paged::test_utils::compress_page;
    pub use crate::paged::test_utils::decode_alp_f32_selected;
    pub use crate::paged::test_utils::decode_alp_f32_to_buffer;
    pub use crate::paged::test_utils::decode_alp_f64_selected;
    pub use crate::paged::test_utils::decode_alp_f64_to_buffer;
    pub use crate::paged::test_utils::decode_byte_stream_split;
    pub use crate::paged::test_utils::decode_dict_codes;
    pub use crate::paged::test_utils::decode_dict_codes_selected;
    pub use crate::paged::test_utils::decode_fastlanes_1024;
    pub use crate::paged::test_utils::decode_pfor_selected;
    pub use crate::paged::test_utils::decode_pfor_to_vector;
    pub use crate::paged::test_utils::dict_pays_off;
    pub use crate::paged::test_utils::dict_prefix_too_distinct;
    pub use crate::paged::test_utils::encode_dict_sidecar;
    pub use crate::paged::test_utils::encode_null_header;
    pub use crate::paged::test_utils::encode_pfor_body;
    pub use crate::paged::test_utils::encode_plain_page;
    pub use crate::paged::test_utils::encode_utf8_plain_body;
    pub use crate::paged::test_utils::eval_fastlanes_1024_cmp_bitmap;
    pub use crate::paged::test_utils::eval_pfor_predicates;
    pub use crate::paged::test_utils::fastlanes_packed_len;
    pub use crate::paged::test_utils::low_bits_mask;
    pub use crate::paged::test_utils::pack_fastlanes_1024;
    pub use crate::paged::test_utils::pack_u64_lanes;
    pub use crate::paged::test_utils::pfor_supports_predicate;
    pub use crate::paged::test_utils::sample_page_ranges;
    pub use crate::paged::test_utils::spread_sample_too_distinct;
    pub use crate::paged::test_utils::try_encode_alp_f32_body;
    pub use crate::paged::test_utils::try_encode_alp_f64_body;
    pub use crate::paged::test_utils::unpack_fastlanes_1024_selected;
    pub use crate::paged::test_utils::unpack_u64_lanes;
    pub use crate::paged::test_utils::unpack_u64_selected;
    pub use crate::paged::test_utils::write_bytes_column;
    pub use crate::paged::test_utils::write_paged_column;
    pub use crate::paged::test_utils::write_u64_column;
    pub use crate::stripe::test_utils::EncodeThreads;
    pub use crate::stripe::test_utils::MAX_STRIPE_ROWS;
    pub use crate::stripe::test_utils::StripeMeta;
    pub use crate::stripe::test_utils::StripeOptions;
    pub use crate::stripe::test_utils::StripeSizing;
    pub use crate::stripe::test_utils::column_type_compatible;
    pub use crate::stripe::test_utils::write_stripe;
    pub use crate::stripe::test_utils::write_stripe_with_threads;

    pub const DATA_START: u64 = crate::file::DATA_START;
    pub const FOOTER_CODEC_LZ4: u8 = crate::file::FOOTER_CODEC_LZ4;
    pub const FOOTER_CODEC_NONE: u8 = crate::file::FOOTER_CODEC_NONE;
    pub const SUPPORTED_FILE_INCOMPAT_FEATURES: u64 = crate::file::SUPPORTED_FILE_INCOMPAT_FEATURES;
    pub const SUPPORTED_FILE_RO_COMPAT_FEATURES: u64 =
        crate::file::SUPPORTED_FILE_RO_COMPAT_FEATURES;
    pub const MAX_SCALAR_BYTES_LEN: usize = crate::schema::MAX_SCALAR_BYTES_LEN;
    pub const MAX_BLOOM_KEYS: usize = crate::skip_index::MAX_BLOOM_KEYS;
    pub const MAX_PAGE_DICT_MASK_CODES: usize = crate::skip_index::MAX_PAGE_DICT_MASK_CODES;

    #[derive(Clone, Copy)]
    pub struct FsstPageRef<'a> {
        pub body: &'a [u8],
        pub num_rows: usize,
        pub nulls: Option<&'a Bitmap>,
        pub initial_active: Option<&'a SelectivityVector>,
        pub fsst: &'a crate::fsst::FsstTable,
    }

    impl<'a> From<FsstPageRef<'a>> for crate::fsst::FsstPageRef<'a> {
        fn from(page: FsstPageRef<'a>) -> Self {
            Self {
                body: page.body,
                num_rows: page.num_rows,
                nulls: page.nulls,
                initial_active: page.initial_active,
                fsst: page.fsst,
            }
        }
    }

    pub fn decode_fsst(
        table: &crate::fsst::FsstTable,
        encoded: &[u8],
        dst: &mut Vec<u8>,
    ) -> Result<(usize, u64), crate::IoError> {
        table.decode_into_padded(encoded, dst, 0)
    }

    pub fn encode_utf8_fsst_rows<'a>(
        num_rows: usize,
        get_row: impl Fn(usize) -> Option<&'a [u8]>,
        fsst: &crate::fsst::FsstTable,
        out: &mut Vec<u8>,
    ) {
        crate::fsst::encode_utf8_fsst_rows(num_rows, get_row, fsst, out);
    }

    pub fn decode_utf8_fsst_to_vector(
        body: &[u8],
        num_rows: usize,
        nulls: Option<Bitmap>,
        fsst: &crate::fsst::FsstTable,
        tmp_u64: &mut Vec<u64>,
    ) -> Result<Vector, crate::IoError> {
        crate::fsst::decode_utf8_fsst_to_vector(body, num_rows, nulls, fsst, tmp_u64)
    }

    pub fn decode_utf8_fsst_selected_to_vector(
        body: &[u8],
        num_rows: usize,
        selected_nulls: Option<Bitmap>,
        active_rows: &[u32],
        fsst: &crate::fsst::FsstTable,
        tmp_u64: &mut Vec<u64>,
    ) -> Result<Vector, crate::IoError> {
        crate::fsst::decode_utf8_fsst_selected_to_vector(
            body,
            num_rows,
            selected_nulls,
            active_rows,
            fsst,
            tmp_u64,
        )
    }

    pub fn eval_fsst_like_page(
        page: FsstPageRef<'_>,
        pattern: &str,
        negated: bool,
        scratch: &mut crate::paged::PageDecodeScratch,
    ) -> Result<SelectivityVector, crate::IoError> {
        crate::fsst::eval_fsst_like_page(page.into(), pattern, negated, scratch)
    }

    pub fn eval_fsst_eq_page(
        page: FsstPageRef<'_>,
        target: &[u8],
        tmp_u64: &mut Vec<u64>,
    ) -> Result<SelectivityVector, crate::IoError> {
        crate::fsst::eval_fsst_eq_page(page.into(), target, tmp_u64)
    }

    pub fn eval_fsst_prefix_page(
        page: FsstPageRef<'_>,
        prefix: &[u8],
        tmp_u64: &mut Vec<u64>,
    ) -> Result<SelectivityVector, crate::IoError> {
        crate::fsst::eval_fsst_prefix_page(page.into(), prefix, tmp_u64)
    }

    pub fn encode_scalar_bound(
        val: &ScalarValue,
        is_upper: bool,
    ) -> Result<Vec<u8>, crate::IoError> {
        crate::schema::encode_scalar_bound(val, is_upper)
    }

    pub fn decode_scalar_bound(
        bytes: &[u8],
        is_upper: bool,
    ) -> Result<Option<ScalarValue>, crate::IoError> {
        crate::schema::decode_scalar_bound(bytes, is_upper)
    }

    pub fn build_page_dict_masks(
        codes: &[u32],
        nulls: Option<&Bitmap>,
        page_rows: usize,
        dict_len: usize,
    ) -> Option<Bytes> {
        crate::skip_index::build_page_dict_masks(codes, nulls, page_rows, dict_len)
    }

    pub fn build_flat_bloom(
        data_type: &DataType,
        flat: &FlatVector,
        nulls: Option<&Bitmap>,
    ) -> Option<Bytes> {
        crate::skip_index::build_flat_bloom(data_type, flat, nulls)
    }

    pub fn build_stripe_bloom(
        non_null: u64,
        hashes: impl ExactSizeIterator<Item = u64>,
    ) -> Option<Bytes> {
        crate::skip_index::build_stripe_bloom(non_null, hashes)
    }

    pub fn stripe_to_owned_meta(
        view: crate::catalog::StripeView<'_>,
        schema: &Schema,
    ) -> Result<crate::stripe::StripeMeta, crate::IoError> {
        view.to_owned_meta(schema)
    }
}
