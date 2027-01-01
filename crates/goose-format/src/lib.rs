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

//! Portable metadata, container framing, and column encodings for native `.goose` files
//! (`FILE_VERSION = 1`, magic `GOOSEDB1`).
//!
//! This crate intentionally maintains **zero internal `goose-*` dependencies** so the binary
//! container format, `rkyv` `FooterEnvelope::V1` framing, `PGI1` page indexes, `GOF1` split
//! offsets / nested child page spans, `goose.nested_tree.v1` column trees, and algebraic SIMD
//! page codecs (`PforFastLanes1024`, `AlpFloat`, `DictBitPack`, `DictRle`, `Fsst`,
//! `VariantShredded`) remain decoupled from engine IR, Arrow, and object-store I/O.
//!
//! For the complete byte-accurate wire specification—including `FileHeader` / `FileTrailer`
//! fail-closed validation order, `FooterEnvelope` evolution contract, `StripeBatch`, `PGI1`,
//! `GOF1`, `NullHeader`, sidecars (`DICT_ENTRIES_ZSTD`, `DICT_ENTRIES_FSST`, `FsstTable`),
//! all `PageEncoding` values (`0..=13`), and `FILE_INCOMPAT_NESTED_TYPES`—see
//! `docs/architecture/goose-format-spec.md` (and `docs/zh/architecture/goose-format-spec.md`).

pub mod catalog;
pub mod encoding;
pub mod file;
pub mod fsst;
pub mod length_stats;
pub mod nested_tree;
pub mod paged;
pub mod pruning;
pub mod schema;
pub mod skip_index;
pub mod stripe;

use std::fmt;
use std::io;

pub use catalog::EncoderProfile;
pub use catalog::WriteOptions;
pub use length_stats::LENGTH_RANGE_PAYLOAD_BYTES;
pub use length_stats::LENGTH_STATS_EXTENSION_KEY;
pub use length_stats::LengthRange;
pub use length_stats::MergedLengthStats;
pub use nested_tree::ChildPageSpans;
pub use nested_tree::NESTED_TREE_EXTENSION_KEY;
pub use nested_tree::NestedTree;
pub use nested_tree::OFFSETS_FLAG_CHILD_SPANS;

pub const MAGIC: &[u8; 8] = b"GOOSEDB1";

/// Machine-readable classification of errors returned by `goose-format`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FormatErrorKind {
    DataCorruption,
    InvalidInput,
    Overflow,
    NotFound,
    AccessDenied,
    Transport,
    Internal,
}

/// Self-contained error type for `.goose` format metadata, container, and codec operations.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FormatError {
    pub kind: FormatErrorKind,
    pub message: String,
}

impl FormatError {
    pub fn new(kind: FormatErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub fn data_corruption(message: impl Into<String>) -> Self {
        Self::new(FormatErrorKind::DataCorruption, message)
    }

    pub fn invalid_input(message: impl Into<String>) -> Self {
        Self::new(FormatErrorKind::InvalidInput, message)
    }

    pub fn overflow(message: impl Into<String>) -> Self {
        Self::new(FormatErrorKind::Overflow, message)
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(FormatErrorKind::NotFound, message)
    }

    pub fn access_denied(message: impl Into<String>) -> Self {
        Self::new(FormatErrorKind::AccessDenied, message)
    }

    pub fn transport(message: impl Into<String>) -> Self {
        Self::new(FormatErrorKind::Transport, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(FormatErrorKind::Internal, message)
    }
}

impl fmt::Display for FormatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for FormatError {}

fn io_error(e: io::Error) -> FormatError {
    match e.downcast::<FormatError>() {
        Ok(cause) => cause,
        Err(e) => match e.kind() {
            io::ErrorKind::NotFound => FormatError::not_found(format!("Goose file: {e}")),
            io::ErrorKind::PermissionDenied => {
                FormatError::access_denied(format!("Goose file: {e}"))
            }
            _ => FormatError::transport(format!("Goose file: {e}")),
        },
    }
}

#[cfg(feature = "test-utils")]
pub mod test_utils {
    use bytes::Bytes;
    use exn::Result;
    pub use rkyv;

    pub use crate::encoding::CodecChoice;
    pub use crate::encoding::ColumnCodec;
    pub use crate::encoding::DEFAULT_ZSTD_LEVEL;
    pub use crate::encoding::EncodingChoice;
    pub use crate::file::footer_record::ArchivedFooterEnvelope;
    pub use crate::file::footer_record::ArchivedGooseFileFooter;
    pub use crate::file::footer_record::FooterEnvelope;
    pub use crate::file::footer_record::GooseFileFooter;
    pub use crate::file::reseal_trailer_checksums;
    pub use crate::paged::FL_BLOCK;
    pub use crate::paged::FlCmp;
    pub use crate::paged::FlPredicate;
    pub use crate::paged::MAX_PAGE_SUB_BLOCK_BYTES;
    pub use crate::paged::PAGE_INDEX_MAGIC;
    pub use crate::paged::PAGE_INDEX_VERSION;
    pub use crate::paged::PackedLanes;
    pub use crate::paged::PforPage;
    pub use crate::paged::bit_width_u64;
    pub use crate::paged::compress_page;
    pub use crate::paged::decode_alp_f32_into;
    pub use crate::paged::decode_alp_f32_selected_into;
    pub use crate::paged::decode_alp_f64_into;
    pub use crate::paged::decode_alp_f64_selected_into;
    pub use crate::paged::decode_fastlanes_1024;
    pub use crate::paged::dict_pays_off;
    pub use crate::paged::dict_prefix_too_distinct;
    pub use crate::paged::encode_dict_sidecar;
    pub use crate::paged::encode_null_header_with;
    pub use crate::paged::encode_pfor_body;
    pub use crate::paged::encode_utf8_plain_body;
    pub use crate::paged::eval_fastlanes_1024_cmp_words;
    pub use crate::paged::fastlanes_packed_len;
    pub use crate::paged::low_bits_mask;
    pub use crate::paged::pack_fastlanes_1024;
    pub use crate::paged::pack_u64_lanes;
    pub use crate::paged::sample_page_ranges;
    pub use crate::paged::spread_sample_too_distinct;
    pub use crate::paged::try_encode_alp_f32_body;
    pub use crate::paged::try_encode_alp_f64_body;
    pub use crate::paged::unpack_fastlanes_1024_selected;
    pub use crate::paged::unpack_u64_lanes;
    pub use crate::paged::unpack_u64_selected;
    pub use crate::stripe::MAX_STRIPE_ROWS;
    pub use crate::stripe::StripeMeta;
    pub use crate::stripe::StripeOptions;
    pub use crate::stripe::StripeSizing;

    pub const DATA_START: u64 = crate::file::DATA_START;
    pub const FOOTER_CODEC_LZ4: u8 = crate::file::FOOTER_CODEC_LZ4;
    pub const FOOTER_CODEC_NONE: u8 = crate::file::FOOTER_CODEC_NONE;
    pub const SUPPORTED_FILE_INCOMPAT_FEATURES: u64 = crate::file::SUPPORTED_FILE_INCOMPAT_FEATURES;
    pub const SUPPORTED_FILE_RO_COMPAT_FEATURES: u64 =
        crate::file::SUPPORTED_FILE_RO_COMPAT_FEATURES;
    pub const MAX_SCALAR_BYTES_LEN: usize = crate::schema::MAX_SCALAR_BYTES_LEN;
    pub const MAX_BLOOM_KEYS: usize = crate::skip_index::MAX_BLOOM_KEYS;
    pub const MAX_PAGE_DICT_MASK_CODES: usize = crate::skip_index::MAX_PAGE_DICT_MASK_CODES;

    pub fn decode_fsst(
        table: &crate::fsst::FsstTable,
        encoded: &[u8],
        dst: &mut Vec<u8>,
    ) -> Result<(usize, u64), crate::FormatError> {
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

    pub fn encode_scalar_bound(
        val: &crate::schema::FormatScalar,
        is_upper: bool,
    ) -> Result<Vec<u8>, crate::FormatError> {
        crate::schema::encode_scalar_bound(val, is_upper)
    }

    pub fn decode_scalar_bound(
        bytes: &[u8],
        is_upper: bool,
    ) -> Result<Option<crate::schema::FormatScalar>, crate::FormatError> {
        crate::schema::decode_scalar_bound(bytes, is_upper)
    }

    pub fn build_stripe_bloom(
        non_null: u64,
        hashes: impl ExactSizeIterator<Item = u64>,
    ) -> Option<Bytes> {
        crate::skip_index::build_stripe_bloom(non_null, hashes)
    }

    pub fn stripe_to_owned_meta(
        view: crate::catalog::StripeView<'_>,
        schema: &crate::schema::GooseSchema,
    ) -> Result<crate::stripe::StripeMeta, crate::FormatError> {
        view.to_owned_meta(schema)
    }
}
