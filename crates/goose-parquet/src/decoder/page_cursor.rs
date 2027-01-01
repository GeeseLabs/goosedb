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

use goose_ir::DataType;
use goose_vector::BinaryViewBuilder;
use goose_vector::IoError;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;
use parquet::basic::Compression;
use parquet::basic::Encoding;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::RowGroupMetaData;

use crate::ColumnChunkSlice;
use crate::decoder::PageSlice;
use crate::decoder::fixed_elem_size;
use crate::decoder::plain::ParsedDataPage;
use crate::decoder::plain::decode_plain_values;
use crate::decoder::plain::expand_plain_with_nulls;
use crate::decoder::plain::gather_plain_utf8;
use crate::decoder::rle_bitpack::decode_rle_bool_values;
use crate::decoder::sink::TypedSink;
use crate::decoder::thrift_scan::FastPageError;
use crate::decoder::thrift_scan::FastPageScanner;
use crate::decoder::thrift_scan::RawPage;
use crate::decoder::thrift_scan::RawPageKind;
use crate::decoder::thrift_scan::decompress_raw_page;
use crate::decoder::thrift_scan::parse_raw_data_page;

#[derive(Clone, Copy)]
pub enum DictBytes<'a> {
    Chunk(&'a [u8]),
    Scratch(usize),
}

impl<'a> DictBytes<'a> {
    #[inline(always)]
    pub(crate) fn as_slice<'b>(&'b self, scratch_dict_buf: &'b [u8]) -> &'b [u8]
    where
        'a: 'b,
    {
        match self {
            DictBytes::Chunk(s) => s,
            DictBytes::Scratch(len) => &scratch_dict_buf[..*len],
        }
    }
}

pub struct PendingDict<'a> {
    pub compressed: &'a [u8],
    pub uncompressed_size: usize,
    pub num_values: usize,
}

pub(crate) enum FilterDictState<'a> {
    None,
    /// Zero-copy fixed-width dictionary bytes
    /// (`Int32`/`Date32`/`Int64`/`TimestampMicros`/`Float32`/`Float64`) backed by either the
    /// chunk slice (uncompressed) or reusable `scratch.dict_buf` (compressed).
    RawFixed {
        buf: DictBytes<'a>,
        num_values: usize,
        /// `Some(pass_count)` when `scratch.dict_pass_words` has been populated; `None` when
        /// lazy active-only evaluation is active (`active_in.len() * 2 < num_values`).
        pass_count: Option<usize>,
    },
    Decoded {
        values: DictionaryValues<'a>,
        pass: SelectivityVector,
    },
}

pub enum DictionaryValues<'a> {
    Vector(Vector),
    Bytes {
        buf: DictBytes<'a>,
        offsets: Vec<u32>,
    },
    Omitted,
}

impl DictionaryValues<'_> {
    pub fn take(&self, ids: &[u32], dt: &DataType, scratch: &[u8]) -> exn::Result<Vector, IoError> {
        let DictionaryValues::Bytes { buf, offsets } = self else {
            return match self {
                Self::Vector(vector) => Ok(vector.take(ids)),
                _ => exn::bail!(IoError::internal("Missing Parquet dictionary payload")),
            };
        };
        let data = buf.as_slice(scratch);
        if *dt == DataType::Utf8
            && data.len().saturating_add(
                offsets
                    .len()
                    .saturating_mul(size_of::<goose_vector::StringView>()),
            ) <= ids
                .len()
                .saturating_mul(size_of::<goose_vector::StringView>() / 2)
        {
            if ids.iter().any(|&id| id as usize >= offsets.len()) {
                exn::bail!(IoError::data_corruption(
                    "Parquet dictionary ID out of range"
                ));
            }
            // Copy the small dictionary once. Repeated IDs copy only their views.
            let values = gather_plain_utf8(data, offsets.len(), None, 0..offsets.len())?;
            return Ok(values.take_shared(ids));
        }
        let bytes = |id: u32| -> exn::Result<&[u8], IoError> {
            let id = id as usize;
            let end = *offsets
                .get(id)
                .ok_or_else(|| IoError::data_corruption("Parquet dictionary ID out of range"))?
                as usize;
            let previous = id.checked_sub(1).map_or(0, |i| offsets[i] as usize);
            Ok(&data[previous + 4..end])
        };
        if *dt == DataType::Utf8 {
            let mut builder = StringViewBuilder::with_capacity(ids.len());
            for &id in ids {
                let text = std::str::from_utf8(bytes(id)?)
                    .map_err(|_| IoError::data_corruption("Invalid Parquet dictionary UTF-8"))?;
                builder.try_append_str(text).map_err(crate::from_vector)?;
            }
            Ok(Vector::Flat(builder.finish()))
        } else {
            let mut builder = BinaryViewBuilder::with_capacity(ids.len());
            for &id in ids {
                builder.try_append(bytes(id)?).map_err(crate::from_vector)?;
            }
            Ok(Vector::Flat(builder.finish()))
        }
    }
}

pub(crate) enum GatherDictState<'a> {
    None,
    RawFixed(DictBytes<'a>),
    RawDecimalInt {
        raw: DictBytes<'a>,
        is_i64: bool,
        precision: u8,
        scale: i8,
    },
    Decoded(DictionaryValues<'a>, usize),
}

pub(crate) fn load_column_chunk_slice<F>(
    col_meta: &ColumnChunkMetaData,
    load_chunk: F,
) -> exn::Result<ColumnChunkSlice, IoError>
where
    F: FnOnce(u64, usize) -> exn::Result<ColumnChunkSlice, IoError>,
{
    let (chunk_start, chunk_len) = col_meta.byte_range();
    let chunk_len = usize::try_from(chunk_len)
        .map_err(|_| IoError::data_corruption("Parquet column chunk exceeds addressable size"))?;
    load_chunk(chunk_start, chunk_len)
}

#[inline]
pub(crate) fn slice_page_active(
    active: &[u32],
    ov_start: usize,
    ov_end: usize,
    morsel_start: usize,
) -> &[u32] {
    let lo = (ov_start - morsel_start) as u32;
    let hi = (ov_end - morsel_start) as u32;
    &active[active.partition_point(|&r| r < lo)..active.partition_point(|&r| r < hi)]
}

pub struct DataPageWindow<'a> {
    pub raw: RawPage<'a>,
    pub page_rows: usize,
    pub page_row_base: usize,
    pub ov_start: usize,
    pub ov_end: usize,
    pub local_start: usize,
    pub local_end: usize,
    pub is_comp: bool,
    pub v2_prefix: usize,
    pub page_enc: Encoding,
    pub active: Option<&'a [u32]>,
}

impl<'a> DataPageWindow<'a> {
    /// Collapse an active slice that covers every row of this page overlap so callers can take
    /// their dense decoder fast path.
    #[inline]
    pub(crate) fn non_dense_active(&self, morsel_start: usize) -> Option<&'a [u32]> {
        let lo = (self.ov_start - morsel_start) as u32;
        let hi = (self.ov_end - morsel_start) as u32;
        self.active
            .filter(|rows| rows.len() != (hi - lo) as usize || !rows.iter().copied().eq(lo..hi))
    }

    #[inline]
    pub(crate) fn page_slice(
        &self,
        morsel_start: usize,
        active: Option<&'a [u32]>,
    ) -> PageSlice<'a> {
        PageSlice {
            morsel_start,
            page_row_base: self.page_row_base,
            local_start: self.local_start,
            local_end: self.local_end,
            ov_start: self.ov_start,
            ov_end: self.ov_end,
            active,
        }
    }

    /// Decompresses this page into `page_buf` (or borrows uncompressed chunk bytes directly) and
    /// slices its repetition/definition levels into a [`ParsedDataPage`].
    pub(crate) fn decompress_and_parse<'b>(
        &self,
        compression: Compression,
        max_def: i16,
        page_buf: &'b mut Vec<u8>,
    ) -> exn::Result<(&'b [u8], Option<ParsedDataPage<'b>>), IoError>
    where
        'a: 'b,
    {
        let page_bytes = decompress_raw_page(
            compression,
            self.raw.compressed,
            self.raw.uncompressed_size,
            self.is_comp,
            self.v2_prefix,
            page_buf,
        )?;
        let parsed = self.parse(page_bytes, max_def)?;
        Ok((page_bytes, parsed))
    }

    pub(crate) fn parse<'b>(
        &self,
        page_bytes: &'b [u8],
        max_def: i16,
    ) -> exn::Result<Option<ParsedDataPage<'b>>, IoError> {
        let Some(parsed) = parse_raw_data_page(&self.raw.kind, page_bytes, max_def)? else {
            return Ok(None);
        };
        if parsed.page_rows != self.page_rows {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Parquet data page row count disagrees with page header",
            )));
        }
        Ok(Some(parsed))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum DictMode {
    Skip,
    Defer,
    Eager,
}

pub enum PageStep<'a> {
    Done,
    Fallback,
    EagerDict(PendingDict<'a>),
    Data(DataPageWindow<'a>),
}

/// Shared column-chunk page cursor for both filter and payload-gather decoding.
/// Handles compression gating, OffsetIndex row alignment, deferred/eager dictionary
/// capture, page-overlap skipping, and one-shot active-row slicing per page.
pub struct ChunkPageCursor<'a> {
    scanner: FastPageScanner<'a>,
    indexed_rows: Option<std::slice::Iter<'a, std::ops::Range<usize>>>,
    compression: Compression,
    row_group_rows: usize,
    morsel_start: usize,
    target_start: usize,
    target_end: usize,
    page_row_base: usize,
    pending_dict: Option<PendingDict<'a>>,
    has_dict: bool,
    dict_mode: DictMode,
    active_rows: Option<&'a [u32]>,
}

impl<'a> ChunkPageCursor<'a> {
    pub fn new(
        chunk_slice: &'a ColumnChunkSlice,
        rg_meta: &RowGroupMetaData,
        col_meta: &ColumnChunkMetaData,
        morsel_start: usize,
        target: std::ops::Range<usize>,
        active_rows: Option<&'a [u32]>,
        dict_mode: DictMode,
    ) -> exn::Result<Option<Self>, IoError> {
        let compression = col_meta.compression();
        if !matches!(
            compression,
            Compression::UNCOMPRESSED
                | Compression::SNAPPY
                | Compression::LZ4_RAW
                | Compression::ZSTD(_)
        ) {
            return Ok(None);
        }
        let row_group_rows = usize::try_from(rg_meta.num_rows())
            .map_err(|_| IoError::data_corruption("Invalid Parquet row group size"))?;
        Ok(Some(Self {
            scanner: FastPageScanner::new(chunk_slice.data().as_ref()),
            indexed_rows: chunk_slice.indexed_rows().map(<[_]>::iter),
            compression,
            row_group_rows,
            morsel_start,
            target_start: target.start,
            target_end: target.end,
            page_row_base: 0,
            pending_dict: None,
            has_dict: false,
            dict_mode,
            active_rows,
        }))
    }

    #[inline]
    pub(crate) fn compression(&self) -> Compression {
        self.compression
    }

    #[inline]
    pub(crate) fn page_row_base(&self) -> usize {
        self.page_row_base
    }

    #[inline]
    pub(crate) fn has_indexed_rows(&self) -> bool {
        self.indexed_rows.is_some()
    }

    #[inline]
    pub fn take_pending_dict(&mut self) -> Option<PendingDict<'a>> {
        self.pending_dict.take()
    }

    pub fn next_step(&mut self) -> exn::Result<PageStep<'a>, IoError> {
        loop {
            if self.page_row_base >= self.target_end {
                return Ok(PageStep::Done);
            }
            let raw = match self.scanner.next_page() {
                Ok(Some(p)) => p,
                Ok(None) => return Ok(PageStep::Done),
                Err(FastPageError::Fallback) => return Ok(PageStep::Fallback),
                Err(FastPageError::Invalid(e)) => {
                    return Err(exn::Exn::new(IoError::data_corruption(e)));
                }
            };
            let (p_rows, is_comp, v2_prefix, page_enc) = match raw.kind {
                RawPageKind::Index => continue,
                RawPageKind::Dictionary { .. } if self.dict_mode == DictMode::Skip => continue,
                RawPageKind::Dictionary { num_values } => {
                    if self.has_dict {
                        return Err(exn::Exn::new(IoError::data_corruption(
                            "Multiple Parquet dictionary pages in one column chunk",
                        )));
                    }
                    self.has_dict = true;
                    let pd = PendingDict {
                        compressed: raw.compressed,
                        uncompressed_size: raw.uncompressed_size,
                        num_values,
                    };
                    if self.dict_mode == DictMode::Eager {
                        return Ok(PageStep::EagerDict(pd));
                    }
                    self.pending_dict = Some(pd);
                    continue;
                }
                RawPageKind::DataV1 {
                    num_values,
                    encoding,
                    ..
                } => (num_values, true, 0usize, encoding),
                RawPageKind::DataV2 {
                    num_values,
                    encoding,
                    def_levels_byte_len,
                    rep_levels_byte_len,
                    is_compressed,
                    ..
                } => (
                    num_values,
                    is_compressed,
                    def_levels_byte_len + rep_levels_byte_len,
                    encoding,
                ),
            };

            if let Some(pages) = &mut self.indexed_rows {
                let rows = pages
                    .next()
                    .filter(|rows| rows.len() == p_rows)
                    .ok_or_else(|| {
                        IoError::data_corruption("Parquet OffsetIndex row count mismatch")
                    })?;
                self.page_row_base = rows.start;
            }
            let page_row_base = self.page_row_base;
            let page_end = page_row_base
                .checked_add(p_rows)
                .filter(|&end| end <= self.row_group_rows)
                .ok_or_else(|| {
                    IoError::data_corruption("Parquet page rows exceed the row group size")
                })?;
            self.page_row_base = page_end;
            if page_end <= self.target_start {
                continue;
            }
            if page_row_base >= self.target_end {
                return Ok(PageStep::Done);
            }
            let ov_start = self.target_start.max(page_row_base);
            let ov_end = self.target_end.min(page_end);
            let active = self
                .active_rows
                .map(|rows| slice_page_active(rows, ov_start, ov_end, self.morsel_start));
            if active.is_some_and(<[u32]>::is_empty) {
                continue;
            }
            return Ok(PageStep::Data(DataPageWindow {
                raw,
                page_rows: p_rows,
                page_row_base,
                ov_start,
                ov_end,
                local_start: ov_start - page_row_base,
                local_end: ov_end - page_row_base,
                is_comp,
                v2_prefix,
                page_enc,
                active,
            }));
        }
    }
}

pub(crate) fn validate_raw_fixed_dict<'a>(
    compressed: &'a [u8],
    dict_slice: &[u8],
    num_values: usize,
    compression: Compression,
    dt: &DataType,
) -> exn::Result<DictBytes<'a>, IoError> {
    let need = num_values
        .checked_mul(fixed_elem_size(dt))
        .ok_or_else(|| IoError::data_corruption("Parquet dictionary size overflow"))?;
    if dict_slice.len() < need {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Truncated DictionaryPage buffer: {} < {need}",
            dict_slice.len()
        ))));
    }
    Ok(if compression == Compression::UNCOMPRESSED {
        DictBytes::Chunk(&compressed[..need])
    } else {
        DictBytes::Scratch(need)
    })
}

pub(crate) fn check_plain_fixed_len(
    values_buf: &[u8],
    non_null_count: usize,
    dt: &DataType,
) -> exn::Result<(), IoError> {
    let need = non_null_count
        .checked_mul(fixed_elem_size(dt))
        .ok_or_else(|| IoError::data_corruption("Parquet PLAIN size overflow"))?;
    if values_buf.len() < need {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Truncated PLAIN page buffer: {} < {need}",
            values_buf.len()
        ))));
    }
    Ok(())
}

pub(crate) fn decode_plain_or_rle_page(
    parsed: &ParsedDataPage<'_>,
    dt: &DataType,
    col_meta: &ColumnChunkMetaData,
) -> exn::Result<Vector, IoError> {
    if parsed.encoding != Encoding::RLE
        && let Some(encoding) = crate::schema::scalar_encoding(col_meta.column_descr())?
    {
        return crate::decoder::plain::decode_converted_page(
            encoding,
            parsed.values_buf,
            parsed.non_null_count,
            parsed.valid_bm.as_ref(),
            parsed.page_rows,
            dt,
        );
    }
    let dense = if parsed.encoding == Encoding::RLE {
        decode_rle_bool_values(parsed.values_buf, parsed.non_null_count)?
    } else {
        decode_plain_values(parsed.values_buf, parsed.non_null_count, dt, col_meta)?
    };
    match &parsed.valid_bm {
        None => Ok(dense),
        Some(bm) => expand_plain_with_nulls(&dense, bm, parsed.page_rows, dt),
    }
}

pub(crate) fn flush_typed_sink(
    typed_sink: &mut Option<TypedSink>,
    plain_pieces: &mut Vec<Vector>,
    dt: &DataType,
) {
    if let Some(sink) = typed_sink.take()
        && !sink.is_empty()
    {
        plain_pieces.push(sink.finish(None, dt));
    }
}

pub(crate) fn concat_pieces(
    mut pieces: Vec<Vector>,
    dt: &DataType,
) -> exn::Result<Vector, IoError> {
    if pieces.len() == 1 {
        Ok(pieces.pop().unwrap())
    } else {
        let refs: Vec<&Vector> = pieces.iter().collect();
        Vector::concat(dt, &refs).map_err(IoError::from_vector)
    }
}
