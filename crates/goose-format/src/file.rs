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

//! Pure self-describing single-table `.goose` columnar file format (`FILE_VERSION = 1`).
//!
//! A `.goose` file is strictly immutable once written and identical across local single-file
//! scans, directory workspaces, S3 part datasets, and Iceberg DataFiles:
//!
//! ```text
//! [0 .. 12)                        12-byte FileHeader (magic + version=1 + flags=0, never rewritten)
//! [12 .. pgi_offset)               Sequential immutable Stripes (paged column chunks + streams)
//! [pgi_offset .. footer_offset)    Contiguous PGI1 Page Index region (all columns/stripes)
//! [footer_offset .. EOF - 56)      rkyv FooterEnvelope::V1(GooseFileFooter) (optional LZ4 > 64 KiB)
//! [EOF - 56 .. EOF)                56-byte FileTrailer (offsets, lengths, CRCs, feature bits, magic)
//! ```

use std::collections::BTreeMap;
use std::io::Seek;
use std::io::Write;
use std::sync::Arc;

use bytes::Bytes;
use exn::Result;
use rkyv::rancor::Error;
use rkyv::util::AlignedVec;

use crate::FormatError;
use crate::MAGIC;
use crate::catalog::ASSIGNED_FIELD_IDS_KEY;
use crate::catalog::Extensions;
use crate::catalog::MAX_FIELDS;
use crate::catalog::MAX_STRIPES;
use crate::catalog::MergedColumnSummary;
use crate::catalog::OwnedTableEntry;
use crate::catalog::SortKey;
use crate::catalog::StripeView;
use crate::catalog::WriteOptions;
use crate::catalog::batch_skip_indexes_sorted;
use crate::catalog::decode_summaries;
use crate::catalog::encode_stripes;
use crate::catalog::invalid_archive;
use crate::catalog::validate_stripe_batch;
use crate::io_error;
use crate::length_stats::LENGTH_STATS_EXTENSION_KEY;
use crate::length_stats::LengthRange;
use crate::length_stats::MergedLengthStats;
use crate::length_stats::decode_length_stats_extension;
use crate::length_stats::encode_length_stats_extension;
use crate::nested_tree::NESTED_TREE_EXTENSION_KEY;
use crate::nested_tree::NestedTree;
use crate::nested_tree::decode_nested_tree_extension;
#[cfg(feature = "test-utils")]
use crate::paged::PageIndex;
#[cfg(feature = "test-utils")]
use crate::paged::PageLayout;
use crate::paged::write_block_span;
use crate::schema::GooseSchema;
use crate::stripe::BlockSpan;
use crate::stripe::StripeMeta;

/// Format version for pure self-describing single-table `.goose` files.
pub const FILE_VERSION: u16 = 1;
/// Fixed front header size in bytes (`magic[8] + version[2] + flags[2]`).
pub const FILE_HEADER_BYTES: usize = 12;
/// Fixed tail trailer size in bytes.
pub const FILE_TRAILER_BYTES: usize = 56;
/// Minimum valid `.goose` file length (`FILE_HEADER_BYTES + FILE_TRAILER_BYTES`).
pub const MIN_FILE_BYTES: u64 = (FILE_HEADER_BYTES + FILE_TRAILER_BYTES) as u64;
/// Byte offset where stripe payloads begin in a `.goose` file.
pub(crate) const DATA_START: u64 = FILE_HEADER_BYTES as u64;
/// Maximum uncompressed footer payload size (64 MiB anti-zip-bomb limit).
pub const MAX_FOOTER_BYTES: usize = 64 << 20;
/// Default tail read window for 1-GET remote and local open.
pub const DEFAULT_TAIL_READ_BYTES: u64 = 64 * 1024;
/// Footer codec tag: uncompressed `rkyv` archive.
pub(crate) const FOOTER_CODEC_NONE: u8 = 0;
/// Footer codec tag: raw LZ4 block of the `rkyv` archive.
pub(crate) const FOOTER_CODEC_LZ4: u8 = 1;
const FOOTER_INLINE_UNCOMPRESSED_MAX: usize = 64 * 1024;

/// Incompatible feature flag (`1 << 0`): file carries a nested `Struct`/`List`/`Map` pre-order
/// column tree (`goose.nested_tree.v1` footer extension and `GOF1` `OFFSETS_FLAG_CHILD_SPANS`).
/// Flat-table files keep `incompat_features == 0`.
pub const FILE_INCOMPAT_NESTED_TYPES: u64 = 1 << 0;
/// Incompatible feature bits understood by this reader.
pub(crate) const SUPPORTED_FILE_INCOMPAT_FEATURES: u64 = FILE_INCOMPAT_NESTED_TYPES;
/// Read-only-compatible feature bits understood by this writer.
pub(crate) const SUPPORTED_FILE_RO_COMPAT_FEATURES: u64 = 0;

/// Fixed 12-byte front header written once at offset 0 and never rewritten.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileHeader {
    pub version: u16,
    pub flags: u16,
}

impl FileHeader {
    pub const fn v1() -> Self {
        Self {
            version: FILE_VERSION,
            flags: 0,
        }
    }

    pub fn encode(self) -> [u8; FILE_HEADER_BYTES] {
        let mut out = [0u8; FILE_HEADER_BYTES];
        out[0..8].copy_from_slice(MAGIC);
        out[8..10].copy_from_slice(&self.version.to_le_bytes());
        out[10..12].copy_from_slice(&self.flags.to_le_bytes());
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
        let Some((header, _)) = bytes.split_first_chunk::<FILE_HEADER_BYTES>() else {
            exn::bail!(FormatError::data_corruption("Truncated Goose file header"));
        };
        if &header[0..8] != MAGIC {
            exn::bail!(FormatError::data_corruption("Invalid Goose file magic"));
        }
        let version = u16::from_le_bytes(header[8..10].try_into().unwrap());
        if version != FILE_VERSION {
            exn::bail!(FormatError::data_corruption(format!(
                "Unsupported Goose file version {version} (expected {FILE_VERSION})"
            )));
        }
        let flags = u16::from_le_bytes(header[10..12].try_into().unwrap());
        if flags != 0 {
            exn::bail!(FormatError::data_corruption(format!(
                "Unsupported Goose file header flags 0x{flags:04x}"
            )));
        }
        Ok(Self { version, flags })
    }
}

/// Fixed 56-byte tail trailer at `[file_len - 56 .. file_len]`.
///
/// Byte layout (all integers little-endian):
/// - `[0..8]`   `footer_offset: u64`
/// - `[8..12]`  `footer_comp_len: u32`
/// - `[12..16]` `footer_uncomp_len: u32`
/// - `[16..20]` `footer_crc32: u32`
/// - `[20]`     `footer_codec: u8` (`0` = None, `1` = LZ4)
/// - `[21]`     `reserved: u8` (`0`)
/// - `[22..24]` `version: u16` (`1`)
/// - `[24..32]` `incompat_features: u64`
/// - `[32..40]` `ro_compat_features: u64`
/// - `[40..44]` `reserved2: u32` (`0`)
/// - `[44..48]` `trailer_crc32: u32` (CRC32 over `[0..44]`)
/// - `[48..56]` `magic: [u8; 8]` (`b"GOOSEDB1"`)
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FileTrailer {
    pub footer_offset: u64,
    pub footer_comp_len: u32,
    pub footer_uncomp_len: u32,
    pub footer_crc32: u32,
    pub footer_codec: u8,
    pub version: u16,
    pub incompat_features: u64,
    pub ro_compat_features: u64,
}

impl FileTrailer {
    pub fn encode(self) -> [u8; FILE_TRAILER_BYTES] {
        let mut out = [0u8; FILE_TRAILER_BYTES];
        out[0..8].copy_from_slice(&self.footer_offset.to_le_bytes());
        out[8..12].copy_from_slice(&self.footer_comp_len.to_le_bytes());
        out[12..16].copy_from_slice(&self.footer_uncomp_len.to_le_bytes());
        out[16..20].copy_from_slice(&self.footer_crc32.to_le_bytes());
        out[20] = self.footer_codec;
        out[21] = 0;
        out[22..24].copy_from_slice(&self.version.to_le_bytes());
        out[24..32].copy_from_slice(&self.incompat_features.to_le_bytes());
        out[32..40].copy_from_slice(&self.ro_compat_features.to_le_bytes());
        out[40..44].copy_from_slice(&0u32.to_le_bytes());
        let crc = crc32fast::hash(&out[0..44]);
        out[44..48].copy_from_slice(&crc.to_le_bytes());
        out[48..56].copy_from_slice(MAGIC);
        out
    }

    /// Parses and validates the trailing 56 bytes of `tail` against `file_len` in strict
    /// fail-closed order:
    /// `file_len >= 68` -> `magic` -> `trailer_crc32` -> `version == 1` -> `reserved == 0` ->
    /// `incompat_features == 0` -> `footer_codec` -> `footer_offset` + `footer_comp_len` ->
    /// `footer_uncomp_len` cap.
    pub fn decode(tail: &[u8], file_len: u64) -> Result<Self, FormatError> {
        if file_len < MIN_FILE_BYTES || tail.len() < FILE_TRAILER_BYTES {
            exn::bail!(FormatError::data_corruption(
                "Goose file is too small to contain header and trailer"
            ));
        }
        let trailer = &tail[tail.len() - FILE_TRAILER_BYTES..];
        if &trailer[48..56] != MAGIC {
            exn::bail!(FormatError::data_corruption("Invalid Goose trailer magic"));
        }
        let stored_crc = u32::from_le_bytes(trailer[44..48].try_into().unwrap());
        let computed_crc = crc32fast::hash(&trailer[0..44]);
        if stored_crc != computed_crc {
            exn::bail!(FormatError::data_corruption(
                "Goose trailer checksum mismatch"
            ));
        }
        let version = u16::from_le_bytes(trailer[22..24].try_into().unwrap());
        if version != FILE_VERSION {
            exn::bail!(FormatError::data_corruption(format!(
                "Unsupported Goose file version {version} (expected {FILE_VERSION})"
            )));
        }
        let reserved = trailer[21];
        let reserved2 = u32::from_le_bytes(trailer[40..44].try_into().unwrap());
        if reserved != 0 || reserved2 != 0 {
            exn::bail!(FormatError::data_corruption(
                "Non-zero reserved bytes in Goose trailer"
            ));
        }
        let incompat_features = u64::from_le_bytes(trailer[24..32].try_into().unwrap());
        if incompat_features & !SUPPORTED_FILE_INCOMPAT_FEATURES != 0 {
            exn::bail!(FormatError::data_corruption(format!(
                "Unsupported Goose file incompatible feature flags 0x{incompat_features:016x}"
            )));
        }
        let ro_compat_features = u64::from_le_bytes(trailer[32..40].try_into().unwrap());
        let footer_codec = trailer[20];
        if !matches!(footer_codec, FOOTER_CODEC_NONE | FOOTER_CODEC_LZ4) {
            exn::bail!(FormatError::data_corruption(format!(
                "Unsupported Goose footer codec {footer_codec}"
            )));
        }
        let footer_offset = u64::from_le_bytes(trailer[0..8].try_into().unwrap());
        let footer_comp_len = u32::from_le_bytes(trailer[8..12].try_into().unwrap());
        let footer_uncomp_len = u32::from_le_bytes(trailer[12..16].try_into().unwrap());
        let footer_crc32 = u32::from_le_bytes(trailer[16..20].try_into().unwrap());

        let expected_footer_end = file_len - FILE_TRAILER_BYTES as u64;
        if footer_comp_len == 0
            || footer_offset < DATA_START
            || footer_offset.checked_add(u64::from(footer_comp_len)) != Some(expected_footer_end)
        {
            exn::bail!(FormatError::data_corruption("Invalid Goose footer bounds"));
        }
        if footer_uncomp_len == 0 || (footer_uncomp_len as usize) > MAX_FOOTER_BYTES {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose footer uncompressed length"
            ));
        }
        if footer_codec == FOOTER_CODEC_NONE && footer_comp_len != footer_uncomp_len {
            exn::bail!(FormatError::data_corruption(
                "Uncompressed Goose footer length mismatch"
            ));
        }
        if footer_codec == FOOTER_CODEC_LZ4
            && (footer_comp_len as usize)
                > lz4_flex::block::get_maximum_output_size(footer_uncomp_len as usize)
        {
            exn::bail!(FormatError::data_corruption(
                "Compressed Goose footer length exceeds LZ4 bound"
            ));
        }
        Ok(Self {
            footer_offset,
            footer_comp_len,
            footer_uncomp_len,
            footer_crc32,
            footer_codec,
            version,
            incompat_features,
            ro_compat_features,
        })
    }
}

/// Recomputes checksums on a mutated image. Keep the outer repair even when the footer
/// cannot describe the pages, so malformed archives still reach the reader.
#[cfg(feature = "test-utils")]
pub fn reseal_trailer_checksums(image: &[u8]) -> Option<Vec<u8>> {
    if (image.len() as u64) < MIN_FILE_BYTES {
        return None;
    }
    let mut out = image.to_vec();
    let t_start = out.len() - FILE_TRAILER_BYTES;
    let footer_offset = u64::from_le_bytes(out[t_start..t_start + 8].try_into().ok()?) as usize;
    let footer_comp_len =
        u32::from_le_bytes(out[t_start + 8..t_start + 12].try_into().ok()?) as usize;
    if footer_offset.checked_add(footer_comp_len) == Some(t_start) {
        let fcrc = crc32fast::hash(&out[footer_offset..t_start]);
        out[t_start + 16..t_start + 20].copy_from_slice(&fcrc.to_le_bytes());
    }
    let tcrc = crc32fast::hash(&out[t_start..t_start + 44]);
    out[t_start + 44..t_start + 48].copy_from_slice(&tcrc.to_le_bytes());
    if let Ok(view) = GooseFileView::open_bytes(&out) {
        reseal_pages(&mut out, &view).ok()?;
    }
    Some(out)
}

#[cfg(feature = "test-utils")]
fn reseal_pages(out: &mut Vec<u8>, view: &GooseFileView) -> Result<(), FormatError> {
    if view.validate_all_stripes().is_err() {
        return Ok(());
    }
    let mut footer =
        rkyv::deserialize::<GooseFileFooter, Error>(view.archived()).map_err(invalid_archive)?;
    let stripes = &mut footer.stripes;
    let mut changed = false;
    for (i, span) in stripes.paged_page_index.iter_mut().enumerate() {
        let start = span.offset as usize;
        let range = start..start + span.compressed_len as usize;
        let len = stripes.paged_data_len[i];
        if let Ok(mut index) =
            PageIndex::decode(&out[range.clone()], stripes.paged_page_count[i], len)
        {
            // Stripe validation bounds the chunk. PGI1 validation bounds each page within
            // the chunk and each sub-block relative to its own page.
            for page in &mut index.pages {
                let start = stripes.paged_data_offset[i] as usize + page.rel_offset as usize;
                let bytes = &out[start..start + page.compressed_len as usize];
                page.crc32 = crc32fast::hash(bytes);
                if let PageLayout::SubBlocks(blocks) = &mut page.layout {
                    for block in blocks {
                        let start = block.rel_offset as usize;
                        block.crc32 =
                            crc32fast::hash(&bytes[start..start + block.compressed_len as usize]);
                    }
                }
            }
            // Unknown extension records can make the re-encoded index shorter.
            let encoded = index.encode()?;
            if encoded.len() == range.len() {
                out[range.clone()].copy_from_slice(&encoded);
            }
        }
        let crc = crc32fast::hash(&out[range]);
        changed |= span.crc32 != crc;
        span.crc32 = crc;
    }
    for stream in &mut stripes.streams {
        let off = stream.span.offset as usize;
        let comp_len = stream.span.compressed_len as usize;
        if let Some(slice) = out.get(off..off + comp_len) {
            let crc = crc32fast::hash(slice);
            changed |= stream.span.crc32 != crc;
            stream.span.crc32 = crc;
        }
    }
    if changed {
        let (payload, footer_codec, footer_uncomp_len, footer_crc32) = footer.encode_payload()?;
        let trailer = FileTrailer {
            footer_comp_len: payload.len() as u32,
            footer_uncomp_len,
            footer_codec,
            footer_crc32,
            ..view.trailer
        };
        out.truncate(trailer.footer_offset as usize);
        out.extend_from_slice(&payload);
        out.extend_from_slice(&trailer.encode());
    }
    Ok(())
}

pub(crate) mod footer_record {
    use std::collections::BTreeMap;

    use crate::catalog::Extensions;
    use crate::catalog::SortKey;
    use crate::catalog::TableColumnSummary;
    use crate::catalog::WriteOptions;
    use crate::schema::GooseSchema;
    use crate::stripe::StripeBatch;

    /// Versioned zero-copy envelope wrapping the serialized `.goose` file footer.
    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    pub enum FooterEnvelope {
        V1(GooseFileFooter),
    }

    /// Self-contained single-table metadata serialized inside [`FooterEnvelope`] at
    /// `[footer_offset .. EOF - 56)`.
    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
    pub struct GooseFileFooter {
        pub schema: GooseSchema,
        pub total_rows: u64,
        pub total_storage_bytes: u64,
        pub stripes: StripeBatch,
        pub column_summaries: Vec<TableColumnSummary>,
        pub options: WriteOptions,
        #[rkyv(with = rkyv::with::AsVec)]
        pub metadata: BTreeMap<String, String>,
        pub sort_keys: Vec<SortKey>,
        pub extensions: Extensions,
    }
}

pub(crate) use footer_record::ArchivedFooterEnvelope;
pub(crate) use footer_record::ArchivedGooseFileFooter;
pub(crate) use footer_record::FooterEnvelope;
pub(crate) use footer_record::GooseFileFooter;

impl GooseFileFooter {
    /// Builds a footer using an explicit [`GooseSchema`] (preserving custom field IDs, extension
    /// types, and per-field metadata).
    pub fn from_owned_stripes_with_schema(
        schema: GooseSchema,
        stripes: &[StripeMeta],
        column_summaries: &[MergedColumnSummary],
        options: WriteOptions,
        metadata: BTreeMap<String, String>,
        sort_keys: Vec<SortKey>,
    ) -> Result<Self, FormatError> {
        Self::from_owned_stripes_with_schema_and_tree(
            schema,
            None,
            stripes,
            column_summaries,
            options,
            metadata,
            sort_keys,
        )
    }

    /// Builds a footer with an optional validated [`NestedTree`] (`goose.nested_tree.v1`).
    pub fn from_owned_stripes_with_schema_and_tree(
        schema: GooseSchema,
        nested_tree: Option<&NestedTree>,
        stripes: &[StripeMeta],
        column_summaries: &[MergedColumnSummary],
        options: WriteOptions,
        metadata: BTreeMap<String, String>,
        sort_keys: Vec<SortKey>,
    ) -> Result<Self, FormatError> {
        let total_rows = stripes
            .iter()
            .try_fold(0u64, |acc, s| acc.checked_add(s.num_rows))
            .ok_or_else(|| FormatError::overflow("Goose file row count overflow"))?;
        let total_storage_bytes = stripes
            .iter()
            .flat_map(|s| s.columns.iter())
            .fold(0u64, |acc, c| acc.saturating_add(c.storage_bytes()));
        let encoded_summaries = column_summaries
            .iter()
            .map(MergedColumnSummary::encode)
            .collect::<Result<Vec<_>, _>>()?;
        let encoded_stripes = encode_stripes(schema.fields.len(), stripes)?;
        let mut extensions = Vec::new();
        if let Some(bytes) = encode_length_stats_extension(&schema, stripes, column_summaries) {
            extensions.push((LENGTH_STATS_EXTENSION_KEY.to_owned(), bytes));
        }
        if let Some(tree) = nested_tree {
            extensions.push((NESTED_TREE_EXTENSION_KEY.to_owned(), tree.encode()));
        }
        Ok(Self {
            schema,
            total_rows,
            total_storage_bytes,
            stripes: encoded_stripes,
            column_summaries: encoded_summaries,
            options,
            metadata,
            sort_keys,
            extensions,
        })
    }

    /// Serializes the uncompressed `rkyv` [`FooterEnvelope::V1`] payload.
    pub fn encode_raw(self) -> Result<Vec<u8>, FormatError> {
        if self.stripes.stripe_ids.len() > MAX_STRIPES || self.schema.fields.len() > MAX_FIELDS {
            exn::bail!(FormatError::overflow("Goose footer count exceeds limit"));
        }
        let envelope = FooterEnvelope::V1(self);
        let raw = rkyv::to_bytes::<Error>(&envelope)
            .map_err(|e| FormatError::internal(format!("Cannot encode Goose footer: {e}")))?;
        if raw.is_empty() || raw.len() > MAX_FOOTER_BYTES {
            exn::bail!(FormatError::overflow("Goose footer exceeds 64 MiB"));
        }
        Ok(raw.into_vec())
    }

    /// Serializes and optionally LZ4-compresses the [`FooterEnvelope::V1`] payload.
    /// Returns `(encoded_bytes, codec, uncompressed_len, crc32)`.
    pub fn encode_payload(self) -> Result<(Vec<u8>, u8, u32, u32), FormatError> {
        let raw = self.encode_raw()?;
        let uncomp_len = u32::try_from(raw.len())
            .map_err(|_| FormatError::overflow("Goose footer length exceeds u32"))?;
        let (bytes, codec) = if raw.len() > FOOTER_INLINE_UNCOMPRESSED_MAX {
            let compressed = lz4_flex::block::compress(&raw);
            if compressed.len() < raw.len() {
                (compressed, FOOTER_CODEC_LZ4)
            } else {
                (raw, FOOTER_CODEC_NONE)
            }
        } else {
            (raw, FOOTER_CODEC_NONE)
        };
        let crc = crc32fast::hash(&bytes);
        Ok((bytes, codec, uncomp_len, crc))
    }
}

/// Validated zero-copy view over a single-table `.goose` file footer.
#[derive(Clone, Debug)]
pub struct GooseFileView {
    bytes: Arc<AlignedVec<16>>,
    pub trailer: FileTrailer,
    pub file_len: u64,
    pub schema: GooseSchema,
    pub total_rows: u64,
    pub total_storage_bytes: u64,
    pub total_stripes: usize,
    pub options: WriteOptions,
    pub metadata: BTreeMap<String, String>,
    pub sort_keys: Vec<SortKey>,
    pub column_summaries: Vec<MergedColumnSummary>,
    nested_tree: Option<NestedTree>,
    stripe_length_ranges: Vec<Option<Vec<LengthRange>>>,
    extensions: Extensions,
    ordered_skip_indexes: bool,
    /// Bounding `[start, end)` byte range of the file's `PGI1` page indexes (contiguous right
    /// before `footer_offset` on files written by `GooseFileWriter`).
    page_index_region: Option<(u64, u64)>,
    /// Optional slice of the initial tail read covering part or all of `page_index_region`
    /// (`(file_offset, raw_bytes)`), enabling 0-extra-I/O page-index hits on small/medium files.
    tail_page_indexes: Option<(u64, Bytes)>,
    /// Footer positions of the stripes this view exposes, or `None` for all of them.
    selected: Option<Arc<[u32]>>,
}

impl GooseFileView {
    /// Opens and validates a `.goose` file from an in-memory byte slice, checking both the
    /// front header and the tail trailer + footer.
    #[cfg(feature = "test-utils")]
    pub fn open_bytes(bytes: &[u8]) -> Result<Self, FormatError> {
        FileHeader::decode(bytes)?;
        let len = bytes.len() as u64;
        Self::open_from_tail(len, bytes, |offset, size| {
            let start = usize::try_from(offset)
                .map_err(|_| FormatError::data_corruption("Goose footer offset overflow"))?;
            let end = start
                .checked_add(size)
                .filter(|&e| e <= bytes.len())
                .ok_or_else(|| FormatError::data_corruption("Truncated Goose footer payload"))?;
            Ok(Bytes::copy_from_slice(&bytes[start..end]))
        })
    }

    /// Opens and validates a `.goose` file from its trailing bytes (`tail`, ending at
    /// `file_len`). When the footer lies entirely inside `tail`, `read_range` is never invoked
    /// (enabling 1-GET remote open).
    pub fn open_from_tail(
        file_len: u64,
        tail: &[u8],
        read_range: impl FnMut(u64, usize) -> Result<Bytes, FormatError>,
    ) -> Result<Self, FormatError> {
        Self::open_from_tail_with_reserve(file_len, tail, read_range, |_| Ok(()))
    }

    /// Opens and validates a `.goose` file from its trailing bytes while invoking `reserve`
    /// with the simultaneous compressed + decompressed footer byte budget before allocating.
    pub fn open_from_tail_with_reserve<G>(
        file_len: u64,
        tail: &[u8],
        mut read_range: impl FnMut(u64, usize) -> Result<Bytes, FormatError>,
        reserve: impl FnOnce(usize) -> Result<G, FormatError>,
    ) -> Result<Self, FormatError> {
        let trailer = FileTrailer::decode(tail, file_len)?;
        let comp_len = trailer.footer_comp_len as usize;
        let uncomp_len = trailer.footer_uncomp_len as usize;
        let tail_start = file_len
            .checked_sub(tail.len() as u64)
            .ok_or_else(|| FormatError::data_corruption("Goose tail exceeds file length"))?;
        if tail_start == 0 {
            FileHeader::decode(tail)?;
        }

        // FileTrailer has already bounded both lengths. Admit the simultaneous
        // input and aligned output before fetching or decompressing either.
        let fetched_len = if trailer.footer_offset < tail_start {
            comp_len
        } else {
            0
        };
        let _footer = reserve(fetched_len + uncomp_len)?;
        let fetched: Bytes;
        let payload: &[u8] = if trailer.footer_offset >= tail_start {
            let rel = (trailer.footer_offset - tail_start) as usize;
            let end = rel
                .checked_add(comp_len)
                .filter(|&e| e <= tail.len())
                .ok_or_else(|| FormatError::data_corruption("Truncated Goose footer in tail"))?;
            &tail[rel..end]
        } else {
            fetched = read_range(trailer.footer_offset, comp_len)?;
            if fetched.len() != comp_len {
                exn::bail!(FormatError::data_corruption("Short Goose footer read"));
            }
            &fetched
        };

        if crc32fast::hash(payload) != trailer.footer_crc32 {
            exn::bail!(FormatError::data_corruption(
                "Goose footer checksum mismatch"
            ));
        }

        let mut aligned = AlignedVec::<16>::with_capacity(uncomp_len);
        match trailer.footer_codec {
            FOOTER_CODEC_NONE => {
                aligned.extend_from_slice(payload);
            }
            FOOTER_CODEC_LZ4 => {
                aligned.resize(uncomp_len, 0);
                let n = lz4_flex::block::decompress_into(payload, &mut aligned).map_err(|e| {
                    FormatError::data_corruption(format!("Invalid LZ4 Goose footer: {e}"))
                })?;
                if n != uncomp_len {
                    exn::bail!(FormatError::data_corruption(
                        "LZ4 Goose footer uncompressed length mismatch"
                    ));
                }
            }
            other => {
                exn::bail!(FormatError::data_corruption(format!(
                    "Unsupported Goose footer codec {other}"
                )));
            }
        }

        let tail_prefix = if trailer.footer_offset > tail_start {
            let rel = (trailer.footer_offset - tail_start) as usize;
            tail.get(..rel).map(|slice| (tail_start, slice))
        } else {
            None
        };
        Self::from_aligned_footer(aligned, trailer, file_len, tail_prefix)
    }

    /// Reconstructs a validated [`GooseFileView`] from an uncompressed `rkyv` footer payload
    /// bounded by `data_end`.
    #[cfg(feature = "test-utils")]
    pub fn from_footer_bytes(bytes: &[u8], data_end: u64) -> Result<Self, FormatError> {
        if bytes.is_empty() || bytes.len() > MAX_FOOTER_BYTES {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose stage footer length"
            ));
        }
        if data_end < DATA_START {
            exn::bail!(FormatError::data_corruption(
                "Invalid Goose stage data bound"
            ));
        }
        let mut aligned = AlignedVec::<16>::with_capacity(bytes.len());
        aligned.extend_from_slice(bytes);
        let len_u32 = u32::try_from(bytes.len())
            .map_err(|_| FormatError::data_corruption("Goose stage footer length overflow"))?;
        let has_nested = rkyv::access::<ArchivedFooterEnvelope, Error>(&aligned)
            .ok()
            .is_some_and(|ArchivedFooterEnvelope::V1(f)| {
                f.extensions
                    .iter()
                    .any(|e| e.0.as_str() == NESTED_TREE_EXTENSION_KEY)
            });
        let trailer = FileTrailer {
            footer_offset: data_end,
            footer_comp_len: len_u32,
            footer_uncomp_len: len_u32,
            footer_crc32: crc32fast::hash(bytes),
            footer_codec: FOOTER_CODEC_NONE,
            version: FILE_VERSION,
            incompat_features: if has_nested {
                FILE_INCOMPAT_NESTED_TYPES
            } else {
                0
            },
            ro_compat_features: SUPPORTED_FILE_RO_COMPAT_FEATURES,
        };
        let file_len = data_end
            .checked_add(u64::from(len_u32))
            .and_then(|v| v.checked_add(FILE_TRAILER_BYTES as u64))
            .ok_or_else(|| FormatError::data_corruption("Goose stage file length overflow"))?;
        Self::from_aligned_footer(aligned, trailer, file_len, None)
    }

    fn from_aligned_footer(
        aligned: AlignedVec<16>,
        trailer: FileTrailer,
        file_len: u64,
        tail_prefix: Option<(u64, &[u8])>,
    ) -> Result<Self, FormatError> {
        let envelope =
            rkyv::access::<ArchivedFooterEnvelope, Error>(&aligned).map_err(invalid_archive)?;
        let ArchivedFooterEnvelope::V1(archived) = envelope;
        if archived.stripes.stripe_ids.len() > MAX_STRIPES
            || archived.schema.fields.len() > MAX_FIELDS
        {
            exn::bail!(FormatError::data_corruption(
                "Goose footer count exceeds limit"
            ));
        }

        let schema =
            rkyv::deserialize::<GooseSchema, Error>(&archived.schema).map_err(invalid_archive)?;
        schema.validate()?;
        let options =
            rkyv::deserialize::<WriteOptions, Error>(&archived.options).map_err(invalid_archive)?;
        let metadata = archived
            .metadata
            .iter()
            .map(|v| (v.key.to_string(), v.value.to_string()))
            .collect();
        let sort_keys = rkyv::deserialize::<Vec<SortKey>, Error>(&archived.sort_keys)
            .map_err(invalid_archive)?;
        let (total_stripes, stripe_rows) = validate_stripe_batch(&archived.stripes, schema.len())?;
        let total_rows = archived.total_rows.to_native();
        if stripe_rows != total_rows {
            exn::bail!(FormatError::data_corruption(format!(
                "Goose file claims {total_rows} rows but its stripes hold {stripe_rows}"
            )));
        }
        let extensions = rkyv::deserialize::<Extensions, Error>(&archived.extensions)
            .map_err(invalid_archive)?;
        let nested_tree = decode_nested_tree_extension(
            &extensions,
            &schema,
            (trailer.incompat_features & FILE_INCOMPAT_NESTED_TYPES) != 0,
        )?;
        let mut column_summaries = decode_summaries(
            &archived.column_summaries,
            &schema,
            total_rows,
            nested_tree.as_ref(),
        )?;
        let stripe_length_ranges = decode_length_stats_extension(
            &extensions,
            &schema,
            &archived.stripes,
            total_rows,
            nested_tree.as_ref(),
            &mut column_summaries,
        )?;
        let ordered_skip_indexes = batch_skip_indexes_sorted(&archived.stripes);
        let total_storage_bytes = archived.total_storage_bytes.to_native();
        let page_index_region = compute_page_index_region(&archived.stripes, trailer.footer_offset);
        let tail_page_indexes = page_index_region.zip(tail_prefix).and_then(
            |((pgi_start, pgi_end), (prefix_start, prefix_bytes))| {
                let prefix_end = prefix_start.checked_add(prefix_bytes.len() as u64)?;
                let ov_start = pgi_start.max(prefix_start);
                let ov_end = pgi_end.min(prefix_end);
                (ov_start < ov_end).then(|| {
                    let s = (ov_start - prefix_start) as usize;
                    let e = (ov_end - prefix_start) as usize;
                    (ov_start, Bytes::copy_from_slice(&prefix_bytes[s..e]))
                })
            },
        );

        Ok(Self {
            bytes: Arc::new(aligned),
            trailer,
            file_len,
            schema,
            total_rows,
            total_storage_bytes,
            total_stripes,
            options,
            metadata,
            sort_keys,
            column_summaries,
            nested_tree,
            stripe_length_ranges,
            extensions,
            ordered_skip_indexes,
            page_index_region,
            tail_page_indexes,
            selected: None,
        })
    }

    /// A view of only the stripes in `ranges`, which are ascending, disjoint, half-open ranges
    /// of stripe positions. It shares this view's footer buffer, and its row, byte and column
    /// totals cover the selected stripes.
    pub fn select_stripes(&self, ranges: &[(u32, u32)]) -> Result<Self, FormatError> {
        let mut selected = Vec::new();
        let mut next = 0u32;
        for &(start, end) in ranges {
            if start < next || start >= end || end as usize > self.total_stripes {
                exn::bail!(FormatError::data_corruption(
                    "Invalid Goose stripe selection"
                ));
            }
            selected.extend((start..end).map(|idx| self.footer_position(idx as usize) as u32));
            next = end;
        }
        let mut view = Self {
            bytes: Arc::clone(&self.bytes),
            trailer: self.trailer,
            file_len: self.file_len,
            schema: self.schema.clone(),
            total_rows: 0,
            total_storage_bytes: 0,
            total_stripes: selected.len(),
            options: self.options.clone(),
            metadata: self.metadata.clone(),
            sort_keys: self.sort_keys.clone(),
            column_summaries: vec![MergedColumnSummary::default(); self.schema.len()],
            nested_tree: self.nested_tree.clone(),
            stripe_length_ranges: self.stripe_length_ranges.clone(),
            extensions: self.extensions.clone(),
            ordered_skip_indexes: self.ordered_skip_indexes,
            page_index_region: self.page_index_region,
            tail_page_indexes: self.tail_page_indexes.clone(),
            selected: Some(selected.into()),
        };
        for idx in 0..view.total_stripes {
            let footer_pos = view.footer_position(idx);
            let mut stripe = view
                .stripe(idx)?
                .to_owned_meta_with_tree(&view.schema, view.nested_tree.as_ref())?;
            for (col_idx, column) in stripe.columns.iter_mut().enumerate() {
                column.length_range = self
                    .stripe_length_ranges
                    .get(col_idx)
                    .and_then(|v| v.as_ref())
                    .and_then(|v| v.get(footer_pos).copied());
            }
            view.total_rows = view.total_rows.saturating_add(stripe.num_rows);
            for (summary, column) in view.column_summaries.iter_mut().zip(&stripe.columns) {
                summary.record_stripe_col(column, stripe.num_rows, None);
                view.total_storage_bytes = view
                    .total_storage_bytes
                    .saturating_add(column.storage_bytes());
            }
        }
        if view.total_stripes == 0 {
            for (col_idx, summary) in view.column_summaries.iter_mut().enumerate() {
                summary.length_range = match self.column_summaries[col_idx].length_range {
                    MergedLengthStats::Known(r) => {
                        let mut empty = LengthRange::all_null(
                            self.schema.fields[col_idx].logical_type
                                == crate::schema::GooseLogicalType::Utf8,
                        );
                        empty.exact = r.exact;
                        MergedLengthStats::Known(empty)
                    }
                    _ => MergedLengthStats::Unknown,
                };
            }
        }
        Ok(view)
    }

    /// Whether this view exposes a subset of its file's stripes.
    pub fn is_stripe_selection(&self) -> bool {
        self.selected.is_some()
    }

    fn footer_position(&self, idx: usize) -> usize {
        match &self.selected {
            Some(selected) => selected.get(idx).map_or(usize::MAX, |&at| at as usize),
            None => idx,
        }
    }

    #[inline]
    pub fn footer_compressed_bytes(&self) -> u64 {
        u64::from(self.trailer.footer_comp_len)
    }

    #[inline]
    pub fn footer_uncompressed_bytes(&self) -> u64 {
        u64::from(self.trailer.footer_uncomp_len)
    }

    /// Total on-disk bytes occupied by `PGI1` per-page zone-map indexes across all stripes.
    pub fn page_index_bytes(&self) -> u64 {
        let mut total = 0u64;
        for s_idx in 0..self.total_stripes {
            if let Ok(sv) = self.stripe(s_idx) {
                for c_idx in 0..sv.num_columns() {
                    if let Ok(cv) = sv.column(c_idx) {
                        total = total.saturating_add(cv.page_index_bytes());
                    }
                }
            }
        }
        total
    }

    /// Bounding `[start, end)` byte range of all `PGI1` page indexes in this file (contiguous
    /// right before `footer_offset`).
    #[inline]
    pub fn page_index_region(&self) -> Option<(u64, u64)> {
        self.page_index_region
    }

    /// Returns verified `PGI1` bytes for `span` directly from the initial tail read buffer when
    /// the tail read already covered `span`, avoiding an extra storage round-trip.
    pub fn cached_page_index_bytes(&self, span: &BlockSpan) -> Result<Option<Bytes>, FormatError> {
        let Some((base, buf)) = &self.tail_page_indexes else {
            return Ok(None);
        };
        let end = span
            .offset
            .checked_add(u64::from(span.compressed_len))
            .ok_or_else(|| FormatError::data_corruption("Goose page index span overflow"))?;
        let buf_end = base.saturating_add(buf.len() as u64);
        if span.offset < *base || end > buf_end {
            return Ok(None);
        }
        let s = (span.offset - *base) as usize;
        let e = s + span.compressed_len as usize;
        let slice = buf.slice(s..e);
        span.verify(&slice)?;
        Ok(Some(slice))
    }

    /// Raw validated uncompressed `rkyv` footer buffer backing this view.
    pub fn raw_footer_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Validated zero-copy reference to the archived footer payload.
    #[cfg(feature = "test-utils")]
    pub fn archived_footer(&self) -> &ArchivedGooseFileFooter {
        self.archived()
    }

    fn archived(&self) -> &ArchivedGooseFileFooter {
        // SAFETY: `open_from_tail` validated this exact 16-byte-aligned buffer via `rkyv::access`
        // as `ArchivedFooterEnvelope` and stores it immutably inside `Arc<AlignedVec<16>>`.
        let ArchivedFooterEnvelope::V1(footer) =
            unsafe { rkyv::access_unchecked::<ArchivedFooterEnvelope>(&self.bytes) };
        footer
    }

    #[inline]
    pub fn num_stripes(&self) -> usize {
        self.total_stripes
    }

    pub fn stripe(&self, idx: usize) -> Result<StripeView<'_>, FormatError> {
        StripeView::new(
            &self.archived().stripes,
            self.footer_position(idx),
            DATA_START,
            self.trailer.footer_offset,
            self.ordered_skip_indexes,
        )
    }

    /// Validated pre-order nested column tree when `FILE_INCOMPAT_NESTED_TYPES` is set.
    #[inline]
    pub fn nested_tree(&self) -> Option<&NestedTree> {
        self.nested_tree.as_ref()
    }

    /// Validates every stripe's column dimensions, bounds (`[12 .. footer_offset)`),
    /// zone-map types, and physical-type compatibility against `schema`.
    pub fn validate_all_stripes(&self) -> Result<(), FormatError> {
        for idx in 0..self.total_stripes {
            self.stripe(idx)?
                .validate_for_schema_with_tree(&self.schema, self.nested_tree.as_ref())?;
        }
        Ok(())
    }

    /// Whether the writer assigned external field IDs (such as Apache Iceberg field IDs) in
    /// `self.schema.fields[i].id` rather than positional IDs.
    #[inline]
    pub fn has_assigned_field_ids(&self) -> bool {
        self.metadata
            .get(ASSIGNED_FIELD_IDS_KEY)
            .is_some_and(|v| v == "true")
    }

    /// Returns the persisted file-level length range for `col_idx` when present and valid.
    #[inline]
    pub fn column_length_range(&self, col_idx: usize) -> Option<LengthRange> {
        self.column_summaries
            .get(col_idx)
            .and_then(|s| s.length_range.known())
    }

    /// Returns the persisted stripe-level length range for `(stripe_idx, col_idx)` (in view
    /// coordinates, respecting `select_stripes`) when present.
    #[inline]
    pub fn stripe_length_range(&self, stripe_idx: usize, col_idx: usize) -> Option<LengthRange> {
        let footer_pos = self.footer_position(stripe_idx);
        self.stripe_length_ranges
            .get(col_idx)?
            .as_ref()?
            .get(footer_pos)
            .copied()
    }

    /// Returns the stored field ID of every column in schema order.
    pub fn field_ids(&self) -> Vec<u32> {
        self.schema.fields.iter().map(|f| f.id).collect()
    }

    /// Returns external assigned field IDs when present; see [`Self::has_assigned_field_ids`].
    pub fn assigned_field_ids(&self) -> Option<Vec<u32>> {
        self.has_assigned_field_ids().then(|| self.field_ids())
    }
}

fn compute_page_index_region(
    stripes: &crate::stripe::ArchivedStripeBatch,
    footer_offset: u64,
) -> Option<(u64, u64)> {
    let mut lo = u64::MAX;
    let mut hi = 0u64;
    for sp in stripes.paged_page_index.iter() {
        let off = sp.offset.to_native();
        let len = u64::from(sp.compressed_len.to_native());
        if off < DATA_START || len == 0 {
            return None;
        }
        let end = off.checked_add(len)?;
        if end > footer_offset {
            return None;
        }
        lo = lo.min(off);
        hi = hi.max(end);
    }
    (lo < hi).then_some((lo, hi))
}

/// Receipt returned when `GooseContainerWriter::finish` completes a single-table `.goose` file.
#[derive(Clone, Debug)]
pub struct GooseFileWriteReceipt {
    pub schema: GooseSchema,
    pub rows: u64,
    pub file_bytes: u64,
    pub footer_uncompressed_bytes: u64,
    pub footer_compressed_bytes: u64,
    pub column_summaries: Vec<MergedColumnSummary>,
}

/// The stripe encoder only queries the current position. Keep that offset for
/// append-only outputs, including short writes from multipart uploads.
pub struct CountingWriter<W> {
    inner: W,
    offset: u64,
}

impl<W> CountingWriter<W> {
    pub fn new(inner: W) -> Self {
        Self { inner, offset: 0 }
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }

    pub fn inner(&self) -> &W {
        &self.inner
    }

    pub fn into_inner(self) -> W {
        self.inner
    }
}

impl<W: Write> Write for CountingWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let written = self.inner.write(bytes)?;
        self.offset += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl<W> Seek for CountingWriter<W> {
    fn seek(&mut self, pos: std::io::SeekFrom) -> std::io::Result<u64> {
        match pos {
            std::io::SeekFrom::Current(0) => Ok(self.offset),
            _ => Err(std::io::ErrorKind::Unsupported.into()),
        }
    }
}

/// Pure sequential container writer for an immutable single-table `.goose` file.
///
/// Writes the 12-byte [`FileHeader`] at offset 0 on creation, tracks sequentially written stripes
/// and their deferred `PGI1` page indexes without seeking back to offset 0, flushes all `PGI1`
/// indexes contiguously right before the footer, and seals the file with `FooterEnvelope::V1`
/// plus the 56-byte [`FileTrailer`].
pub struct GooseContainerWriter<W> {
    out: CountingWriter<W>,
    table: OwnedTableEntry,
}

impl<W> GooseContainerWriter<W> {
    pub fn bytes_written(&self) -> u64 {
        self.out.offset
    }

    pub fn stripe_count(&self) -> usize {
        self.table.stripes.len()
    }

    pub fn schema(&self) -> &GooseSchema {
        &self.table.schema
    }

    pub fn output(&self) -> &W {
        &self.out.inner
    }

    pub fn parts_mut(&mut self) -> (&mut CountingWriter<W>, &mut OwnedTableEntry) {
        (&mut self.out, &mut self.table)
    }

    pub fn with_assigned_schema(mut self, schema: GooseSchema) -> Self {
        self.table.schema = schema;
        self.table
            .metadata
            .insert(ASSIGNED_FIELD_IDS_KEY.to_owned(), "true".to_owned());
        self
    }

    /// Attaches a validated pre-order [`NestedTree`] to a nested `.goose` file.
    pub fn with_nested_tree(mut self, tree: NestedTree) -> Result<Self, FormatError> {
        NestedTree::from_child_counts(tree.child_counts().to_vec(), &self.table.schema)?;
        self.table.nested_tree = Some(tree);
        Ok(self)
    }
}

impl<W: Seek + Write> GooseContainerWriter<W> {
    pub fn new(
        mut out: W,
        schema: GooseSchema,
        options: WriteOptions,
        sort_keys: Vec<SortKey>,
        metadata: BTreeMap<String, String>,
    ) -> Result<Self, FormatError> {
        if out.stream_position().map_err(io_error)? != 0 {
            exn::bail!(FormatError::internal(
                "GooseContainerWriter requires output positioned at offset 0"
            ));
        }
        if out.seek(std::io::SeekFrom::End(0)).map_err(io_error)? != 0 {
            exn::bail!(FormatError::internal(
                "GooseContainerWriter requires empty output"
            ));
        }
        Self::new_stream(out, schema, options, sort_keys, metadata)
    }
}

impl<W: Write> GooseContainerWriter<W> {
    /// Start a fresh stream. The first byte written must be byte zero of the object.
    pub fn new_stream(
        out: W,
        schema: GooseSchema,
        options: WriteOptions,
        sort_keys: Vec<SortKey>,
        metadata: BTreeMap<String, String>,
    ) -> Result<Self, FormatError> {
        schema.validate()?;
        let mut out = CountingWriter::new(out);
        let header = FileHeader::v1().encode();
        out.write_all(&header).map_err(io_error)?;
        let mut table = OwnedTableEntry::new(schema, options);
        table.sort_keys = sort_keys;
        table.metadata = metadata;
        Ok(Self { out, table })
    }

    /// Appends a pre-encoded stripe, its per-column HLL sketches, and deferred `PGI1` page indexes.
    pub fn push_stripe(
        &mut self,
        meta: StripeMeta,
        hlls: &[Option<crate::schema::TableHll>],
        page_indexes: Vec<Bytes>,
    ) -> Result<(), FormatError> {
        self.table.push_stripe(meta, hlls, page_indexes)
    }

    /// Flushes contiguous trailing `PGI1` page indexes, writes
    /// `FooterEnvelope::V1(GooseFileFooter)` and the 56-byte [`FileTrailer`], and returns the
    /// inner writer and write receipt.
    pub fn finish(mut self) -> Result<(W, GooseFileWriteReceipt), FormatError> {
        let num_cols = self.table.schema.fields.len();
        let num_stripes = self.table.stripes.len();
        for col_idx in 0..num_cols {
            for stripe_idx in 0..num_stripes {
                let bytes = &self.table.pending_page_indexes[stripe_idx][col_idx];
                let span = write_block_span(&mut self.out, bytes)?;
                self.table.stripes[stripe_idx].columns[col_idx]
                    .paged
                    .page_index = span;
            }
        }
        let footer_offset = self.out.offset;
        let column_summaries = self.table.column_summaries;
        let schema = self.table.schema;
        let nested_tree = self.table.nested_tree;
        let has_nested = schema.has_nested_types();
        if has_nested && nested_tree.is_none() {
            exn::bail!(FormatError::invalid_input(
                "Nested Goose schema requires a NestedTree before finishing"
            ));
        }
        let footer = GooseFileFooter::from_owned_stripes_with_schema_and_tree(
            schema.clone(),
            has_nested.then_some(nested_tree.as_ref()).flatten(),
            &self.table.stripes,
            &column_summaries,
            self.table.options,
            self.table.metadata,
            self.table.sort_keys,
        )?;
        let total_rows = footer.total_rows;
        let (payload, codec, uncomp_len, footer_crc32) = footer.encode_payload()?;
        let comp_len = u32::try_from(payload.len())
            .map_err(|_| FormatError::overflow("Goose footer compressed length exceeds u32"))?;
        self.out.write_all(&payload).map_err(io_error)?;
        let trailer = FileTrailer {
            footer_offset,
            footer_comp_len: comp_len,
            footer_uncomp_len: uncomp_len,
            footer_crc32,
            footer_codec: codec,
            version: FILE_VERSION,
            incompat_features: if has_nested {
                FILE_INCOMPAT_NESTED_TYPES
            } else {
                0
            },
            ro_compat_features: SUPPORTED_FILE_RO_COMPAT_FEATURES,
        };
        self.out.write_all(&trailer.encode()).map_err(io_error)?;
        self.out.flush().map_err(io_error)?;
        let file_bytes = self.out.offset;
        Ok((
            self.out.inner,
            GooseFileWriteReceipt {
                schema,
                rows: total_rows,
                file_bytes,
                footer_uncompressed_bytes: u64::from(uncomp_len),
                footer_compressed_bytes: u64::from(comp_len),
                column_summaries,
            },
        ))
    }
}
