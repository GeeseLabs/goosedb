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

//! Pure page sink, block-span writer, and sampling/codec helpers for `.goose` columns.

use std::borrow::Cow;
use std::io::Seek;
use std::io::Write;

use exn::Result;

use crate::FormatError;
use crate::encoding::CodecChoice;
use crate::encoding::ColumnCodec;
use crate::encoding::DEFAULT_ZSTD_LEVEL;
use crate::io_error;
use crate::paged::PageCodec;
use crate::paged::PageEncoding;
use crate::paged::PagedColumnMeta;
use crate::paged::bitpack::compress_page;
use crate::paged::index::PageEntry;
use crate::paged::index::PageIndex;
use crate::paged::index::PageLayout;
use crate::paged::index::PageMinMax;
use crate::schema::PhysicalType;
use crate::stripe::BlockSpan;

pub fn write_block_span(
    out: &mut (impl Seek + Write),
    bytes: &[u8],
) -> Result<BlockSpan, FormatError> {
    let offset = out.stream_position().map_err(io_error)?;
    let len = u32::try_from(bytes.len())
        .map_err(|_| FormatError::overflow("Goose metadata block exceeds 4 GiB"))?;
    let crc32 = crc32fast::hash(bytes);
    out.write_all(bytes).map_err(io_error)?;
    Ok(BlockSpan {
        offset,
        compressed_len: len,
        uncompressed_len: len,
        crc32,
    })
}

/// Uncompressed page payload plus per-page metadata handed to [`PageSink::push`] and
/// [`crate::paged::zstd_dict::ZstdDictPageCompressor::push_page`].
pub struct PagePayload<'a> {
    pub raw: &'a [u8],
    pub encoding: PageEncoding,
    pub num_rows: usize,
    pub null_count: u32,
    pub min_max: PageMinMax,
}

/// Appends the compressed, checksummed pages of one column chunk and builds its `PGI1` index.
pub struct PageSink {
    data_offset: u64,
    pages: Vec<PageEntry>,
    pub rel_offset: u32,
    total_uncompressed: u64,
    pub total_nulls: u64,
    pub zstd_level: i32,
    pub split_offsets: bool,
}

/// Byte layout of a finished paged column chunk (with deferred `PGI1` bytes written at file tail).
pub struct PageSinkSummary {
    data_offset: u64,
    data_len: u64,
    page_index: BlockSpan,
    pub page_index_bytes: Vec<u8>,
    page_count: u32,
    pub uncompressed_len: u64,
    pub null_count: u64,
}

pub struct StoredPage<'a> {
    pub bytes: Cow<'a, [u8]>,
    pub raw_len: usize,
    pub encoding: PageEncoding,
    pub codec: PageCodec,
}

impl PageSink {
    pub fn compress<'a>(
        &self,
        raw: &'a [u8],
        encoding: PageEncoding,
        codec: PageCodec,
    ) -> Result<StoredPage<'a>, FormatError> {
        if codec != PageCodec::None {
            let compressed = compress_page(raw, codec, self.zstd_level, None)?;
            if compressed.len() < raw.len() {
                return Ok(StoredPage {
                    bytes: Cow::Owned(compressed),
                    raw_len: raw.len(),
                    encoding,
                    codec,
                });
            }
        }
        Ok(StoredPage {
            bytes: Cow::Borrowed(raw),
            raw_len: raw.len(),
            encoding,
            codec: PageCodec::None,
        })
    }

    pub fn new(
        out: &mut impl Seek,
        num_rows: usize,
        page_rows: usize,
        zstd_level: i32,
    ) -> Result<Self, FormatError> {
        Ok(Self {
            data_offset: out.stream_position().map_err(io_error)?,
            pages: Vec::with_capacity(num_rows.div_ceil(page_rows.max(1))),
            rel_offset: 0,
            total_uncompressed: 0,
            total_nulls: 0,
            zstd_level,
            split_offsets: false,
        })
    }

    /// Compresses `payload.raw` with `codec`, keeping it uncompressed when compression does not
    /// shrink it, and appends it as one page.
    pub fn push(
        &mut self,
        out: &mut impl Write,
        payload: PagePayload<'_>,
        codec: PageCodec,
    ) -> Result<(), FormatError> {
        let page = self.compress(payload.raw, payload.encoding, codec)?;
        self.push_stored(
            out,
            page,
            payload.num_rows,
            payload.null_count,
            payload.min_max,
        )
    }

    pub fn push_stored(
        &mut self,
        out: &mut impl Write,
        page: StoredPage<'_>,
        num_rows: usize,
        null_count: u32,
        min_max: PageMinMax,
    ) -> Result<(), FormatError> {
        let StoredPage {
            bytes,
            raw_len,
            encoding,
            codec,
        } = page;
        let bytes = bytes.as_ref();
        out.write_all(bytes).map_err(io_error)?;
        self.record(PageEntry {
            rel_offset: self.rel_offset,
            compressed_len: page_len(bytes.len())?,
            uncompressed_len: page_len(raw_len)?,
            crc32: crc32fast::hash(bytes),
            num_rows: num_rows as u32,
            null_count,
            layout: PageLayout::Single { encoding, codec },
            min_max,
        })
    }

    /// Records an entry whose bytes the caller already wrote at `rel_offset`.
    pub fn record(&mut self, entry: PageEntry) -> Result<(), FormatError> {
        self.rel_offset = self
            .rel_offset
            .checked_add(entry.compressed_len)
            .ok_or_else(|| FormatError::overflow("Goose stripe column exceeds 4 GiB"))?;
        self.total_uncompressed += u64::from(entry.uncompressed_len);
        self.total_nulls += u64::from(entry.null_count);
        self.pages.push(entry);
        Ok(())
    }

    pub fn finish(self) -> Result<PageSinkSummary, FormatError> {
        let page_count = self.pages.len() as u32;
        let page_index_bytes = PageIndex {
            pages: self.pages,
            split_offsets: self.split_offsets,
        }
        .encode()?;
        let len = page_len(page_index_bytes.len())?;
        let page_index = BlockSpan {
            offset: 0,
            compressed_len: len,
            uncompressed_len: len,
            crc32: crc32fast::hash(&page_index_bytes),
        };
        Ok(PageSinkSummary {
            data_offset: self.data_offset,
            data_len: u64::from(self.rel_offset),
            page_index,
            page_index_bytes,
            page_count,
            uncompressed_len: self.total_uncompressed.max(1),
            null_count: self.total_nulls,
        })
    }
}

pub fn page_len(len: usize) -> Result<u32, FormatError> {
    u32::try_from(len).map_err(|_| FormatError::overflow("Goose page exceeds 4 GiB").into())
}

impl PageSinkSummary {
    pub fn meta(&self, physical_type: PhysicalType) -> PagedColumnMeta {
        PagedColumnMeta {
            data_offset: self.data_offset,
            data_len: self.data_len,
            page_index: self.page_index,
            dict: None,
            fsst: None,
            zstd_dict: None,
            offsets: None,
            page_count: self.page_count,
            physical_type,
        }
    }
}

pub fn sample_page_ranges(num_rows: usize, page_rows: usize) -> Vec<(usize, usize)> {
    let num_pages = num_rows.div_ceil(page_rows);
    if num_pages == 0 {
        return Vec::new();
    }
    let indices: Vec<usize> = if num_pages <= 4 {
        vec![0]
    } else {
        vec![0, num_pages / 2, num_pages - 1]
    };
    indices
        .into_iter()
        .map(|p| {
            let start = p * page_rows;
            (start, (num_rows - start).min(page_rows))
        })
        .collect()
}

pub fn codec_choice_to_page_codec(choice: CodecChoice, default_codec: PageCodec) -> PageCodec {
    match choice {
        CodecChoice::Auto => default_codec,
        CodecChoice::Explicit(ColumnCodec::Uncompressed) => PageCodec::None,
        CodecChoice::Explicit(ColumnCodec::Lz4) => PageCodec::Lz4,
        CodecChoice::Explicit(ColumnCodec::Snappy) => PageCodec::Snappy,
        CodecChoice::Explicit(ColumnCodec::Zstd { .. }) => PageCodec::Zstd,
    }
}

/// Zstd level for `PageCodec::Zstd` pages: the explicit `zstd(N)` level, else the default.
pub fn zstd_level(choice: CodecChoice) -> i32 {
    match choice {
        CodecChoice::Explicit(ColumnCodec::Zstd { level }) => level,
        _ => DEFAULT_ZSTD_LEVEL,
    }
}

/// Appends `ByteStreamSplit` lanes after the null header: byte `b` of row `r` is stored at
/// `b * rows + r`, so each of the `W` lanes holds one byte position of every row.
pub fn encode_byte_stream_split_body<const W: usize>(
    values: impl ExactSizeIterator<Item = [u8; W]>,
    out: &mut Vec<u8>,
) {
    let rows = values.len();
    let base = out.len();
    out.resize(base + rows * W, 0);
    let lanes = &mut out[base..];
    for (row, bytes) in values.enumerate() {
        for (lane, byte) in bytes.into_iter().enumerate() {
            lanes[lane * rows + row] = byte;
        }
    }
}
