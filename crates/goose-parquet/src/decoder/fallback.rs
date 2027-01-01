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

use std::sync::Arc;

use goose_ir::DataType;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;
use parquet::basic::Encoding;
use parquet::basic::Type as PhysicalType;
use parquet::column::page::Page;
use parquet::column::page::PageMetadata;
use parquet::column::page::PageReader;
use parquet::column::reader::ColumnReader;
use parquet::column::reader::get_column_reader;
use parquet::data_type::ByteArray;
use parquet::data_type::FixedLenByteArray;
use parquet::data_type::Int96;
use parquet::errors::ParquetError;
use parquet::errors::Result as ParquetResult;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::reader::SerializedPageReader;
use parquet::schema::types::ColumnDescriptor;

use crate::ColumnChunkSlice;
use crate::decoder::MAX_NATIVE_PAGE_BYTES;
use crate::decoder::plain::next_plain_byte_array_range;
use crate::decoder::rle_bitpack::IdBlock;
use crate::decoder::rle_bitpack::visit_dict_range;
use crate::decoder::shared_reader_properties;
use crate::decoder::thrift_scan::FastPageError;
use crate::decoder::thrift_scan::FastPageScanner;
use crate::metadata::row_group_rows;
use crate::schema::ScalarEncoding;
use crate::schema::float16_to_f32;
use crate::schema::int96_to_micros;
use crate::schema::micros_vector;
use crate::schema::scalar_encoding;
use crate::schema::uuid_text;

/// Readers without a page callback admit the entire selected column chunk.
pub fn charge_column(group: &RowGroupMetaData, index: usize) -> exn::Result<(), IoError> {
    let bytes = usize::try_from(group.column(index).uncompressed_size())
        .map_err(|_| IoError::data_corruption("Invalid Parquet uncompressed column size"))?;
    goose_vector::ScanByteBudget::current().charge(bytes)?;
    Ok(())
}

/// Decodes a single Parquet leaf column slice `[start_row .. start_row + num_rows]` from a
/// `RowGroupReader` without touching any other columns in the file (safe for schema evolution
/// and Iceberg position/equality delete files containing extra or nested columns).
pub fn decode_rg_column_slice(
    rg_reader: &dyn parquet::file::reader::RowGroupReader,
    col_idx: usize,
    dt: &DataType,
    start_row: usize,
    num_rows: usize,
) -> exn::Result<Vector, IoError> {
    let reader = open_rg_column_reader(rg_reader, col_idx)?;
    let descr = rg_reader.metadata().column(col_idx).column_descr();
    decode_fallback_payload_column(reader, descr, dt, start_row, num_rows, None)
}

/// Validate each decoded page before the value decoder sees it, retaining
/// streaming reads for row groups with many delete keys.
pub fn open_rg_column_reader(
    group: &dyn parquet::file::reader::RowGroupReader,
    index: usize,
) -> exn::Result<ColumnReader, IoError> {
    charge_column(group.metadata(), index)?;
    let descr = group.metadata().column(index).column_descr_ptr();
    let inner = group
        .get_column_page_reader(index)
        .map_err(crate::parquet_error_to_io)?;
    Ok(CheckedPages::new(inner, descr, row_group_rows(group.metadata())?).into_column_reader())
}

struct CheckedPages {
    inner: Box<dyn PageReader>,
    descr: Arc<ColumnDescriptor>,
    rows: usize,
    checks: PageChecks,
    peeked: Option<Page>,
}

impl CheckedPages {
    fn new(inner: Box<dyn PageReader>, descr: Arc<ColumnDescriptor>, rows: usize) -> Self {
        Self {
            inner,
            descr,
            rows,
            checks: PageChecks::default(),
            peeked: None,
        }
    }

    fn into_column_reader(self) -> ColumnReader {
        let descr = Arc::clone(&self.descr);
        get_column_reader(descr, Box::new(self))
    }
}

impl Iterator for CheckedPages {
    type Item = ParquetResult<Page>;

    fn next(&mut self) -> Option<Self::Item> {
        self.get_next_page().transpose()
    }
}

impl PageReader for CheckedPages {
    fn get_next_page(&mut self) -> ParquetResult<Option<Page>> {
        if let Some(page) = self.peeked.take() {
            return Ok(Some(page));
        }
        let page = self.inner.get_next_page()?;
        if let Some(page) = &page {
            self.checks
                .check(page, &self.descr, self.rows)
                .map_err(|e| ParquetError::General(e.to_string()))?;
        }
        Ok(page)
    }

    fn peek_next_page(&mut self) -> ParquetResult<Option<PageMetadata>> {
        if self.peeked.is_none() {
            self.peeked = self.get_next_page()?;
        }
        Ok(self.peeked.as_ref().map(|page| match page {
            Page::DictionaryPage { .. } => PageMetadata {
                num_rows: None,
                num_levels: None,
                is_dict: true,
            },
            Page::DataPage { num_values, .. } => PageMetadata {
                num_rows: None,
                num_levels: Some(*num_values as usize),
                is_dict: false,
            },
            Page::DataPageV2 {
                num_values,
                num_rows,
                ..
            } => PageMetadata {
                num_rows: Some(*num_rows as usize),
                num_levels: Some(*num_values as usize),
                is_dict: false,
            },
        }))
    }

    fn skip_next_page(&mut self) -> ParquetResult<()> {
        self.get_next_page().map(|_| ())
    }
}

#[derive(Default)]
pub struct DecodeScratch {
    i32_vals: Vec<i32>,
    i64_vals: Vec<i64>,
    int96_vals: Vec<Int96>,
    f32_vals: Vec<f32>,
    f64_vals: Vec<f64>,
    bool_vals: Vec<bool>,
    byte_array_values: Vec<ByteArray>,
    fixed_len_byte_array_values: Vec<FixedLenByteArray>,
    def_levels: Vec<i16>,
}

pub fn decode_fallback_payload_column(
    mut reader: ColumnReader,
    descr: &ColumnDescriptor,
    dt: &DataType,
    start_row: usize,
    num_rows: usize,
    active: Option<&[u32]>,
) -> exn::Result<Vector, IoError> {
    if start_row > 0 {
        skip_column_records(&mut reader, start_row)?;
    }
    let mut scratch = DecodeScratch::default();
    let vec = decode_column_chunk(&mut reader, descr, dt, num_rows, &mut scratch)?;
    Ok(match active {
        Some(indices) => vec.take(indices),
        None => vec,
    })
}

pub(crate) fn validate_column_chunk<R: parquet::file::reader::ChunkReader>(
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    source: &R,
) -> exn::Result<(), IoError> {
    let column = rg_meta.column(col_idx);
    crate::metadata::validate_chunk_range(column, source.len())?;
    let rg_rows = row_group_rows(rg_meta)?;
    let (start, len) = column.byte_range();
    let len = usize::try_from(len).map_err(|_| IoError::overflow("Parquet column size"))?;
    let bytes = source
        .get_bytes(start, len)
        .map_err(crate::parquet_error_to_io)?;
    if bytes.len() != len {
        exn::bail!(IoError::data_corruption("Truncated Parquet column chunk"));
    }
    let slice = ColumnChunkSlice::from_bytes(bytes, start, source.len());
    validate_fallback_chunk(column, rg_rows, &slice)
}

/// Opens a streaming, page-validated [`ColumnReader`] directly over a random-access
/// [`parquet::file::reader::ChunkReader`] without materializing the entire compressed column
/// chunk in memory at once.
pub fn open_chunk_reader_column<R: parquet::file::reader::ChunkReader + 'static>(
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    reader: Arc<R>,
) -> exn::Result<ColumnReader, IoError> {
    charge_column(rg_meta, col_idx)?;
    let column = rg_meta.column(col_idx);
    let rg_rows = row_group_rows(rg_meta)?;
    let page_reader = SerializedPageReader::new_with_properties(
        reader,
        column,
        rg_rows,
        None,
        shared_reader_properties(),
    )
    .map_err(crate::parquet_error_to_io)?;
    Ok(
        CheckedPages::new(Box::new(page_reader), column.column_descr_ptr(), rg_rows)
            .into_column_reader(),
    )
}

pub fn open_slice_column_reader(
    rg_meta: &RowGroupMetaData,
    col_idx: usize,
    chunk: ColumnChunkSlice,
) -> exn::Result<ColumnReader, IoError> {
    let column = rg_meta.column(col_idx);
    let rg_rows = row_group_rows(rg_meta)?;
    validate_fallback_chunk(column, rg_rows, &chunk)?;
    let page_reader = SerializedPageReader::new_with_properties(
        Arc::new(chunk),
        column,
        rg_rows,
        None,
        shared_reader_properties(),
    )
    .map_err(crate::parquet_error_to_io)?;
    Ok(get_column_reader(
        column.column_descr_ptr(),
        Box::new(page_reader),
    ))
}

/// Check the page size limit before decompression. Headers outside the fast
/// scanner's subset still go through the full page reader below.
fn validate_fallback_chunk(
    column: &ColumnChunkMetaData,
    rg_rows: usize,
    chunk: &ColumnChunkSlice,
) -> exn::Result<(), IoError> {
    let mut scanner = FastPageScanner::new(chunk.data());
    loop {
        match scanner.next_page() {
            Ok(Some(page)) if page.uncompressed_size <= MAX_NATIVE_PAGE_BYTES => {}
            Ok(Some(_)) => exn::bail!(IoError::data_corruption(
                "Parquet fallback page exceeds the decoded size limit"
            )),
            Err(FastPageError::Invalid(msg)) => exn::bail!(IoError::data_corruption(msg)),
            Ok(None) | Err(FastPageError::Fallback) => {
                return validate_slice_pages(column, rg_rows, chunk);
            }
        }
    }
}

fn validate_slice_pages(
    column: &ColumnChunkMetaData,
    rg_rows: usize,
    chunk: &ColumnChunkSlice,
) -> exn::Result<(), IoError> {
    let pages = SerializedPageReader::new_with_properties(
        Arc::new(chunk.clone()),
        column,
        rg_rows,
        None,
        shared_reader_properties(),
    )
    .map_err(crate::parquet_error_to_io)?;
    let mut state = PageChecks::default();
    for page in pages {
        state.check(
            &page.map_err(crate::parquet_error_to_io)?,
            column.column_descr(),
            rg_rows,
        )?;
    }
    if column.column_descr().max_rep_level() == 0
        && chunk.indexed_rows().is_none()
        && state.values != rg_rows
    {
        exn::bail!(IoError::data_corruption(
            "Parquet page rows do not match the row group size"
        ));
    }
    Ok(())
}

#[derive(Default)]
struct PageChecks {
    dictionary: Option<usize>,
    values: usize,
}

fn invalid_page() -> IoError {
    IoError::data_corruption("Invalid Parquet page encoding, length or value count")
}

impl PageChecks {
    fn check(
        &mut self,
        page: &Page,
        descr: &ColumnDescriptor,
        rows: usize,
    ) -> exn::Result<(), IoError> {
        let count = page.num_values() as usize;
        let encoding = page.encoding();
        let mut data = page.buffer().as_ref();
        if data.len() > MAX_NATIVE_PAGE_BYTES {
            exn::bail!(invalid_page());
        }
        if page.is_dictionary_page() {
            if self.values != 0
                || self.dictionary.replace(count).is_some()
                || !matches!(encoding, Encoding::PLAIN | Encoding::PLAIN_DICTIONARY)
            {
                exn::bail!(invalid_page());
            }
            return validate_plain(descr, data, count);
        }
        self.values = self.values.checked_add(count).ok_or_else(invalid_page)?;
        if descr.max_rep_level() == 0 && self.values > rows {
            exn::bail!(invalid_page());
        }

        // Only fully defined values occupy space in the payload.
        let mut defined = count;
        for (rep, max) in [
            (true, descr.max_rep_level()),
            (false, descr.max_def_level()),
        ] {
            let width = (u16::BITS - (max as u16).leading_zeros()) as u8;
            let (len, packed) = match page {
                Page::DataPageV2 {
                    rep_levels_byte_len,
                    def_levels_byte_len,
                    ..
                } => (
                    (if rep {
                        *rep_levels_byte_len
                    } else {
                        *def_levels_byte_len
                    }) as usize,
                    false,
                ),
                Page::DataPage {
                    rep_level_encoding,
                    def_level_encoding,
                    ..
                } if max > 0 => {
                    match if rep {
                        *rep_level_encoding
                    } else {
                        *def_level_encoding
                    } {
                        Encoding::RLE => {
                            let (prefix, rest) =
                                data.split_first_chunk::<4>().ok_or_else(invalid_page)?;
                            data = rest;
                            (u32::from_le_bytes(*prefix) as usize, false)
                        }
                        #[expect(deprecated, reason = "Legacy level streams have no length prefix")]
                        Encoding::BIT_PACKED => ((count * width as usize).div_ceil(8), true),
                        _ => exn::bail!(invalid_page()),
                    }
                }
                _ => continue,
            };
            if max == 0 {
                if len != 0 {
                    exn::bail!(invalid_page());
                }
                continue;
            }
            let (levels, rest) = data.split_at_checked(len).ok_or_else(invalid_page)?;
            data = rest;
            let mut present = 0;
            let max = max as u32;
            if packed {
                for row in 0..count {
                    let start = row * width as usize;
                    let value = (0..width as usize).fold(0, |v, bit| {
                        let i = start + bit;
                        v | (u32::from((levels[i / 8] >> (i % 8)) & 1) << bit)
                    });
                    if value > max {
                        exn::bail!(invalid_page());
                    }
                    present += usize::from(value == max);
                }
            } else {
                visit_dict_range(levels, width, count, 0, count, max as usize + 1, |block| {
                    present += match block {
                        IdBlock::Repeated(v, n) => {
                            if v == max {
                                n
                            } else {
                                0
                            }
                        }
                        IdBlock::Values(values) => values.iter().filter(|&&v| v == max).count(),
                    };
                })?;
            }
            if !rep {
                defined = present;
            }
        }
        if let Page::DataPageV2 {
            num_nulls,
            num_rows,
            ..
        } = page
            && (*num_nulls as usize != count - defined
                || (descr.max_rep_level() == 0 && *num_rows as usize != count))
        {
            exn::bail!(invalid_page());
        }
        if !crate::decoder::packed::supported(encoding, descr.physical_type()) {
            exn::bail!(invalid_page());
        }
        match encoding {
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY => {
                let size = self.dictionary.ok_or_else(invalid_page)?;
                if defined != 0 {
                    let (&width, ids) = data.split_first().ok_or_else(invalid_page)?;
                    visit_dict_range(ids, width, defined, 0, defined, size, |_| {})?;
                }
                Ok(())
            }
            Encoding::PLAIN | Encoding::BYTE_STREAM_SPLIT => validate_plain(descr, data, defined),
            Encoding::DELTA_LENGTH_BYTE_ARRAY | Encoding::DELTA_BYTE_ARRAY => {
                validate_delta_byte_array_page(encoding, data, defined)
            }
            Encoding::DELTA_BINARY_PACKED => {
                if defined != 0 {
                    let bits = if descr.physical_type() == PhysicalType::INT32 {
                        32
                    } else {
                        64
                    };
                    let mut rem = data;
                    crate::decoder::packed::deltas(&mut rem, defined..=defined, bits, |_| Ok(()))?;
                }
                Ok(())
            }
            Encoding::RLE if descr.physical_type() != PhysicalType::BOOLEAN => {
                exn::bail!(invalid_page());
            }
            _ => Ok(()),
        }
    }
}

fn validate_plain(descr: &ColumnDescriptor, data: &[u8], count: usize) -> exn::Result<(), IoError> {
    let expected = match descr.physical_type() {
        PhysicalType::BYTE_ARRAY => {
            let mut pos = 0;
            for _ in 0..count {
                next_plain_byte_array_range(
                    data,
                    &mut pos,
                    "Missing byte array length",
                    "Truncated byte array",
                )?;
            }
            pos
        }
        PhysicalType::BOOLEAN => count.div_ceil(8),
        PhysicalType::INT32 | PhysicalType::FLOAT => count * 4,
        PhysicalType::INT64 | PhysicalType::DOUBLE => count * 8,
        PhysicalType::INT96 => count * 12,
        PhysicalType::FIXED_LEN_BYTE_ARRAY => {
            let width = usize::try_from(descr.type_length()).map_err(|_| invalid_page())?;
            if width == 0 {
                exn::bail!(invalid_page());
            }
            count.checked_mul(width).ok_or_else(invalid_page)?
        }
    };
    if data.len() != expected {
        exn::bail!(invalid_page());
    }
    Ok(())
}

fn scan_delta_bitpack_i32(
    buf: &[u8],
    max_values: usize,
    mut on_value: impl FnMut(i32) -> exn::Result<(), IoError>,
) -> exn::Result<usize, IoError> {
    let mut remaining = buf;
    crate::decoder::packed::deltas(&mut remaining, max_values..=max_values, 32, |v| {
        on_value(v as i32)
    })?;
    Ok(buf.len() - remaining.len())
}

fn validate_delta_byte_array_page(
    encoding: Encoding,
    values_buf: &[u8],
    max_values: usize,
) -> exn::Result<(), IoError> {
    match encoding {
        Encoding::DELTA_LENGTH_BYTE_ARRAY => {
            let mut total_bytes: usize = 0;
            let end = scan_delta_bitpack_i32(values_buf, max_values, |len| {
                let len = usize::try_from(len).map_err(|_| {
                    IoError::data_corruption("Negative length in DELTA_LENGTH_BYTE_ARRAY")
                })?;
                total_bytes = total_bytes
                    .checked_add(len)
                    .filter(|&sum| sum <= i32::MAX as usize)
                    .ok_or_else(|| {
                        IoError::data_corruption("Length overflow in DELTA_LENGTH_BYTE_ARRAY")
                    })?;
                Ok(())
            })?;
            if total_bytes != values_buf.len() - end {
                exn::bail!(IoError::data_corruption(
                    "Truncated payload in DELTA_LENGTH_BYTE_ARRAY page"
                ));
            }
        }
        Encoding::DELTA_BYTE_ARRAY => {
            let mut prefixes: Vec<usize> = Vec::new();
            let prefix_end = scan_delta_bitpack_i32(values_buf, max_values, |p| {
                let p = usize::try_from(p).map_err(|_| {
                    IoError::data_corruption("Negative prefix length in DELTA_BYTE_ARRAY")
                })?;
                prefixes.push(p);
                Ok(())
            })?;
            let suffix_buf = &values_buf[prefix_end..];
            let mut prev_len: usize = 0;
            let mut idx: usize = 0;
            let mut total_suffix_bytes: usize = 0;
            let suffix_end = scan_delta_bitpack_i32(suffix_buf, prefixes.len(), |s| {
                let s = usize::try_from(s).map_err(|_| {
                    IoError::data_corruption("Negative suffix length in DELTA_BYTE_ARRAY")
                })?;
                let prefix = *prefixes.get(idx).ok_or_else(|| {
                    IoError::data_corruption("Mismatched counts in DELTA_BYTE_ARRAY")
                })?;
                if prefix > prev_len {
                    exn::bail!(IoError::data_corruption(
                        "Prefix length exceeds previous value in DELTA_BYTE_ARRAY"
                    ));
                }
                prev_len = prefix.checked_add(s).ok_or_else(|| {
                    IoError::data_corruption("Value length overflow in DELTA_BYTE_ARRAY")
                })?;
                total_suffix_bytes = total_suffix_bytes
                    .checked_add(s)
                    .filter(|&sum| sum <= i32::MAX as usize)
                    .ok_or_else(|| {
                        IoError::data_corruption("Suffix length overflow in DELTA_BYTE_ARRAY")
                    })?;
                idx += 1;
                Ok(())
            })?;
            if idx != prefixes.len() || total_suffix_bytes != suffix_buf.len() - suffix_end {
                exn::bail!(IoError::data_corruption(
                    "Truncated payload in DELTA_BYTE_ARRAY page"
                ));
            }
        }
        _ => {}
    }
    Ok(())
}

pub fn skip_column_records(reader: &mut ColumnReader, count: usize) -> exn::Result<(), IoError> {
    let skipped = match reader {
        ColumnReader::BoolColumnReader(r) => r.skip_records(count),
        ColumnReader::Int32ColumnReader(r) => r.skip_records(count),
        ColumnReader::Int64ColumnReader(r) => r.skip_records(count),
        ColumnReader::Int96ColumnReader(r) => r.skip_records(count),
        ColumnReader::FloatColumnReader(r) => r.skip_records(count),
        ColumnReader::DoubleColumnReader(r) => r.skip_records(count),
        ColumnReader::ByteArrayColumnReader(r) => r.skip_records(count),
        ColumnReader::FixedLenByteArrayColumnReader(r) => r.skip_records(count),
    }
    .map_err(crate::parquet_error_to_io)?;
    if skipped != count {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Truncated Parquet column chunk: expected to skip {count} records, skipped {skipped}"
        ))));
    }
    Ok(())
}

fn decode_uuid_chunk(
    reader: &mut parquet::column::reader::ColumnReaderImpl<
        parquet::data_type::FixedLenByteArrayType,
    >,
    values: &mut Vec<parquet::data_type::FixedLenByteArray>,
    def_levels: &mut Vec<i16>,
    max_def: i16,
    chunk: usize,
) -> exn::Result<Vector, IoError> {
    let (rows, non_nulls) =
        read_exact_records(reader, values, def_levels, max_def, chunk, "converted")?;
    let has_nulls = non_nulls < rows;
    let bitmap_bytes = if has_nulls {
        rows.div_ceil(64).saturating_mul(8)
    } else {
        0
    };
    let mut guard = EvalScratchGuard::default();
    guard
        .try_reserve_total(
            rows.saturating_mul(std::mem::size_of::<StringView>())
                .saturating_add(non_nulls.saturating_mul(36))
                .saturating_add(bitmap_bytes),
        )
        .map_err(crate::from_vector)?;
    let mut views = MutableBuffer::<StringView>::with_capacity(rows);
    let mut payload = Vec::with_capacity(non_nulls.saturating_mul(36));
    let mut valid = has_nulls.then(|| MutableBitmap::with_capacity(rows));
    visit_records(values, def_levels, max_def, |value| {
        if let Some(valid) = &mut valid {
            valid.push(value.is_some());
        }
        let Some(value) = value else {
            views.push(StringView::default());
            return Ok(());
        };
        let uuid = uuid_text(value.data())?;
        let end = payload
            .len()
            .checked_add(uuid.len())
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| {
                IoError::data_corruption("Parquet UUID chunk exceeds 32-bit view offset")
            })?;
        let offset = end - uuid.len() as u32;
        payload.extend_from_slice(&uuid);
        views.push(StringView::new_out_of_line(&uuid, 0, offset));
        Ok(())
    })?;
    let buffers = if payload.is_empty() {
        Vec::new()
    } else {
        vec![payload.into()]
    };
    guard.transfer_to_scope();
    Ok(Vector::Flat(FlatVector::Utf8 {
        views: views.freeze(),
        buffers: Arc::new(buffers),
        nulls: valid.map(MutableBitmap::freeze),
        is_ascii: true,
    }))
}

fn decode_converted_scalar_chunk(
    reader: &mut ColumnReader,
    encoding: ScalarEncoding,
    dt: &DataType,
    max_def: i16,
    chunk: usize,
    scratch: &mut DecodeScratch,
) -> exn::Result<Vector, IoError> {
    encoding.check_target_type(dt)?;
    let def_levels = &mut scratch.def_levels;
    let micros = |values, nulls| micros_vector(dt, values, nulls);
    match (reader, encoding) {
        (ColumnReader::Int32ColumnReader(reader), ScalarEncoding::TimeMillis) => read_converted(
            reader,
            &mut scratch.i32_vals,
            def_levels,
            max_def,
            chunk,
            |value| encoding.micros(i64::from(*value)),
            micros,
        ),
        (
            ColumnReader::Int64ColumnReader(reader),
            ScalarEncoding::TimestampMillis
            | ScalarEncoding::TimestampNanos
            | ScalarEncoding::TimeMicros
            | ScalarEncoding::TimeNanos,
        ) => read_converted(
            reader,
            &mut scratch.i64_vals,
            def_levels,
            max_def,
            chunk,
            |value| encoding.micros(*value),
            micros,
        ),
        (ColumnReader::Int96ColumnReader(reader), ScalarEncoding::Int96) => read_converted(
            reader,
            &mut scratch.int96_vals,
            def_levels,
            max_def,
            chunk,
            |value| int96_to_micros(value.data()),
            micros,
        ),
        (ColumnReader::FixedLenByteArrayColumnReader(reader), ScalarEncoding::Float16) => {
            read_converted(
                reader,
                &mut scratch.fixed_len_byte_array_values,
                def_levels,
                max_def,
                chunk,
                |value| {
                    let lane = value.data().try_into().map_err(|_| {
                        IoError::data_corruption("Invalid converted Parquet scalar width")
                    })?;
                    Ok(float16_to_f32(u16::from_le_bytes(lane)))
                },
                |values, nulls| Ok(Vector::Flat(FlatVector::Float32 { values, nulls })),
            )
        }
        (ColumnReader::FixedLenByteArrayColumnReader(reader), ScalarEncoding::Uuid) => {
            decode_uuid_chunk(
                reader,
                &mut scratch.fixed_len_byte_array_values,
                def_levels,
                max_def,
                chunk,
            )
        }
        _ => exn::bail!(IoError::data_corruption(
            "Unexpected storage for converted Parquet scalar"
        )),
    }
}

fn decode_decimal_chunk(
    reader: &mut ColumnReader,
    spec: DecimalSpec,
    max_def: i16,
    chunk: usize,
    scratch: &mut DecodeScratch,
) -> exn::Result<Vector, IoError> {
    let def_levels = &mut scratch.def_levels;
    match reader {
        ColumnReader::Int32ColumnReader(r) => read_decimal_column(
            r,
            &mut scratch.i32_vals,
            def_levels,
            max_def,
            chunk,
            spec,
            |v| Ok(i128::from(*v)),
        ),
        ColumnReader::Int64ColumnReader(r) => read_decimal_column(
            r,
            &mut scratch.i64_vals,
            def_levels,
            max_def,
            chunk,
            spec,
            |v| Ok(i128::from(*v)),
        ),
        ColumnReader::ByteArrayColumnReader(r) => read_decimal_column(
            r,
            &mut scratch.byte_array_values,
            def_levels,
            max_def,
            chunk,
            spec,
            |v| goose_ir::decimal::from_be_bytes(v.data()),
        ),
        ColumnReader::FixedLenByteArrayColumnReader(r) => read_decimal_column(
            r,
            &mut scratch.fixed_len_byte_array_values,
            def_levels,
            max_def,
            chunk,
            spec,
            |v| goose_ir::decimal::from_be_bytes(v.data()),
        ),
        _ => Err(exn::Exn::new(IoError::data_corruption(
            "Unsupported Parquet decimal physical type",
        ))),
    }
}

fn decode_parquet_integer_chunk(
    reader: &mut ColumnReader,
    storage: DataType,
    dt: &DataType,
    max_def: i16,
    chunk: usize,
    scratch: &mut DecodeScratch,
) -> exn::Result<Vector, IoError> {
    let def_levels = &mut scratch.def_levels;
    let raw = match (reader, storage) {
        (ColumnReader::Int32ColumnReader(r), DataType::Int32) => read_prim_column(
            r,
            &mut scratch.i32_vals,
            def_levels,
            max_def,
            chunk,
            |values, nulls| FlatVector::Int32 { values, nulls },
        ),
        (ColumnReader::Int64ColumnReader(r), DataType::Int64) => read_prim_column(
            r,
            &mut scratch.i64_vals,
            def_levels,
            max_def,
            chunk,
            |values, nulls| FlatVector::Int64 { values, nulls },
        ),
        _ => exn::bail!(IoError::data_corruption(
            "Unexpected Parquet integer physical type"
        )),
    };
    crate::decoder::decode_parquet_integer(raw?, dt)
}

fn decode_bool_chunk(
    reader: &mut parquet::column::reader::ColumnReaderImpl<parquet::data_type::BoolType>,
    bool_vals: &mut Vec<bool>,
    def_levels: &mut Vec<i16>,
    max_def: i16,
    chunk: usize,
) -> exn::Result<Vector, IoError> {
    let (read, _) = read_exact_records(reader, bool_vals, def_levels, max_def, chunk, "bool")?;
    if max_def == 0 || bool_vals.len() == read {
        return Ok(Vector::Flat(FlatVector::Boolean {
            values: Bitmap::from_bools(bool_vals),
            nulls: None,
        }));
    }
    let mut out = MutableBitmap::with_capacity(read);
    let mut nulls = MutableBitmap::with_capacity(read);
    let mut has_null = false;
    let mut v_idx = 0usize;
    for &d in def_levels.iter() {
        let present = d == max_def;
        nulls.push(present);
        if present {
            out.push(bool_vals[v_idx]);
            v_idx += 1;
        } else {
            has_null = true;
            out.push(false);
        }
    }
    Ok(Vector::Flat(FlatVector::Boolean {
        values: out.freeze(),
        nulls: has_null.then(|| nulls.freeze()),
    }))
}

fn decode_json_variant_chunk(
    reader: &mut parquet::column::reader::ColumnReaderImpl<parquet::data_type::ByteArrayType>,
    byte_array_values: &mut Vec<ByteArray>,
    def_levels: &mut Vec<i16>,
    max_def: i16,
    chunk: usize,
) -> exn::Result<Vector, IoError> {
    let (read, _) = read_exact_records(
        reader,
        byte_array_values,
        def_levels,
        max_def,
        chunk,
        "variant",
    )?;
    let mut builder = goose_vector::VariantVectorBuilder::with_capacity(read);
    let mut vb = goose_ir::VariantBuilder::new();
    let push_json = |data: &[u8],
                     vb: &mut goose_ir::VariantBuilder,
                     builder: &mut goose_vector::VariantVectorBuilder|
     -> exn::Result<(), IoError> {
        let s = std::str::from_utf8(data).map_err(|e| {
            IoError::data_corruption(format!("Invalid UTF-8 in parquet variant: {e}"))
        })?;
        vb.clear();
        goose_ir::variant::parse_json_into(s, vb).map_err(|e| {
            IoError::data_corruption(format!("Invalid JSON in parquet variant: {e}"))
        })?;
        builder.try_append_builder(vb).map_err(crate::from_vector)?;
        Ok(())
    };
    if max_def == 0 || byte_array_values.len() == read {
        for byte_array in byte_array_values.iter() {
            push_json(byte_array.data(), &mut vb, &mut builder)?;
        }
    } else {
        let mut v_idx = 0usize;
        for &d in def_levels.iter() {
            if d == max_def {
                push_json(byte_array_values[v_idx].data(), &mut vb, &mut builder)?;
                v_idx += 1;
            } else {
                builder.append_null();
            }
        }
    }
    byte_array_values.clear();
    Ok(Vector::Flat(builder.finish()))
}

pub fn decode_column_chunk(
    reader: &mut ColumnReader,
    descr: &ColumnDescriptor,
    dt: &DataType,
    chunk: usize,
    scratch: &mut DecodeScratch,
) -> exn::Result<Vector, IoError> {
    let max_def = descr.max_def_level();
    scratch.def_levels.clear();

    if let Some(encoding) = scalar_encoding(descr)? {
        return decode_converted_scalar_chunk(reader, encoding, dt, max_def, chunk, scratch);
    }
    if *dt == DataType::Null {
        return Ok(Vector::new_null(DataType::Null, chunk));
    }
    if let DataType::Decimal(precision, scale) = *dt {
        let spec = DecimalSpec { precision, scale };
        return decode_decimal_chunk(reader, spec, max_def, chunk, scratch);
    }
    if let Some(storage) = crate::decoder::parquet_integer_storage(dt) {
        return decode_parquet_integer_chunk(reader, storage, dt, max_def, chunk, scratch);
    }

    let def_levels = &mut scratch.def_levels;
    match (reader, dt) {
        (ColumnReader::BoolColumnReader(r), DataType::Boolean) => {
            decode_bool_chunk(r, &mut scratch.bool_vals, def_levels, max_def, chunk)
        }
        (ColumnReader::Int32ColumnReader(r), DataType::Int32) => read_prim_column(
            r,
            &mut scratch.i32_vals,
            def_levels,
            max_def,
            chunk,
            |values, nulls| FlatVector::Int32 { values, nulls },
        ),
        (ColumnReader::Int32ColumnReader(r), DataType::Date32) => read_prim_column(
            r,
            &mut scratch.i32_vals,
            def_levels,
            max_def,
            chunk,
            |values, nulls| FlatVector::Date32 { values, nulls },
        ),
        (ColumnReader::Int64ColumnReader(r), DataType::Int64) => read_prim_column(
            r,
            &mut scratch.i64_vals,
            def_levels,
            max_def,
            chunk,
            |values, nulls| FlatVector::Int64 { values, nulls },
        ),
        (ColumnReader::Int64ColumnReader(r), DataType::TimestampMicros) => read_prim_column(
            r,
            &mut scratch.i64_vals,
            def_levels,
            max_def,
            chunk,
            |values, nulls| FlatVector::TimestampMicros { values, nulls },
        ),
        (ColumnReader::FloatColumnReader(r), DataType::Float32) => read_prim_column(
            r,
            &mut scratch.f32_vals,
            def_levels,
            max_def,
            chunk,
            |values, nulls| FlatVector::Float32 { values, nulls },
        ),
        (ColumnReader::DoubleColumnReader(r), DataType::Float64) => read_prim_column(
            r,
            &mut scratch.f64_vals,
            def_levels,
            max_def,
            chunk,
            |values, nulls| FlatVector::Float64 { values, nulls },
        ),
        (ColumnReader::ByteArrayColumnReader(r), DataType::Utf8 | DataType::Binary) => {
            read_and_build_bytes(
                r,
                &mut scratch.byte_array_values,
                ByteArray::data,
                *dt == DataType::Binary,
                def_levels,
                chunk,
                max_def,
            )
        }
        (ColumnReader::ByteArrayColumnReader(r), DataType::Variant) => decode_json_variant_chunk(
            r,
            &mut scratch.byte_array_values,
            def_levels,
            max_def,
            chunk,
        ),
        (ColumnReader::FixedLenByteArrayColumnReader(r), DataType::Utf8 | DataType::Binary) => {
            read_and_build_bytes(
                r,
                &mut scratch.fixed_len_byte_array_values,
                |flba| flba.data(),
                *dt == DataType::Binary,
                def_levels,
                chunk,
                max_def,
            )
        }
        (_, other_dt) => Err(exn::Exn::new(IoError::data_corruption(format!(
            "Parquet column reader mismatch for target DataType {other_dt:?}"
        )))),
    }
}

fn read_exact_records<T: parquet::data_type::DataType>(
    reader: &mut parquet::column::reader::ColumnReaderImpl<T>,
    vals: &mut Vec<T::T>,
    def_levels: &mut Vec<i16>,
    max_def: i16,
    chunk: usize,
    label: &str,
) -> exn::Result<(usize, usize), IoError> {
    vals.clear();
    let mut read = 0usize;
    let mut non_nulls = 0usize;
    while read < chunk {
        let (recs, values_read, _) = reader
            .read_records(
                chunk - read,
                (max_def > 0).then_some(&mut *def_levels),
                None,
                vals,
            )
            .map_err(crate::parquet_error_to_io)?;
        if recs == 0 {
            break;
        }
        read += recs;
        non_nulls += values_read;
    }
    if read != chunk {
        exn::bail!(IoError::data_corruption(format!(
            "Truncated Parquet {label} column chunk: expected {chunk} records, read {read}"
        )));
    }
    Ok((read, non_nulls))
}

fn read_prim_column<T: parquet::data_type::DataType>(
    reader: &mut parquet::column::reader::ColumnReaderImpl<T>,
    vals: &mut Vec<T::T>,
    def_levels: &mut Vec<i16>,
    max_def: i16,
    chunk: usize,
    build: fn(goose_vector::AlignedBuffer<T::T>, Option<Bitmap>) -> FlatVector,
) -> exn::Result<Vector, IoError>
where
    T::T: Copy + Default + Send + Sync + 'static,
{
    let target_cap = chunk.min(65_536);
    if vals.capacity() < target_cap {
        vals.reserve(target_cap - vals.len());
    }
    let (read, _) = read_exact_records(reader, vals, def_levels, max_def, chunk, "primitive")?;
    if max_def == 0 || vals.len() == read {
        return Ok(Vector::Flat(build(
            goose_vector::AlignedBuffer::from_slice(vals),
            None,
        )));
    }
    let mut out = MutableBuffer::<T::T>::with_capacity(read);
    let mut nulls = MutableBitmap::with_capacity(read);
    let mut has_null = false;
    let mut v_idx = 0usize;
    for &d in def_levels.iter() {
        let present = d == max_def;
        nulls.push(present);
        if present {
            out.push(vals[v_idx]);
            v_idx += 1;
        } else {
            has_null = true;
            out.push(Default::default());
        }
    }
    Ok(Vector::Flat(build(
        out.freeze(),
        has_null.then(|| nulls.freeze()),
    )))
}

#[derive(Clone, Copy)]
struct DecimalSpec {
    precision: u8,
    scale: i8,
}

fn read_decimal_column<T: parquet::data_type::DataType>(
    reader: &mut parquet::column::reader::ColumnReaderImpl<T>,
    values: &mut Vec<T::T>,
    def_levels: &mut Vec<i16>,
    max_def: i16,
    chunk: usize,
    spec: DecimalSpec,
    decode: impl Fn(&T::T) -> Result<i128, goose_ir::IrError>,
) -> exn::Result<Vector, IoError> {
    let DecimalSpec { precision, scale } = spec;
    let (rows, non_nulls) =
        read_exact_records(reader, values, def_levels, max_def, chunk, "decimal")?;
    let mut coeffs = MutableBuffer::with_capacity(rows);
    let mut valid = MutableBitmap::with_capacity(rows);
    let mut index = 0;
    let limit = 10u128.pow(u32::from(precision));
    let decode_checked = |raw: &T::T| -> exn::Result<i128, IoError> {
        let value = decode(raw).map_err(IoError::from)?;
        if value.unsigned_abs() >= limit {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Parquet decimal exceeds declared precision",
            )));
        }
        Ok(value)
    };
    if max_def == 0 || rows == non_nulls {
        for raw in values.iter().take(rows) {
            coeffs.push(decode_checked(raw)?);
        }
        return Ok(Vector::Flat(FlatVector::Decimal128 {
            values: coeffs.freeze(),
            precision,
            scale,
            nulls: None,
        }));
    }
    for &d in &def_levels[..rows] {
        let present = d == max_def;
        valid.push(present);
        if present {
            coeffs.push(decode_checked(&values[index])?);
            index += 1;
        } else {
            coeffs.push(0);
        }
    }
    Ok(Vector::Flat(FlatVector::Decimal128 {
        values: coeffs.freeze(),
        precision,
        scale,
        nulls: Some(valid.freeze()),
    }))
}

/// Visits each record, `None` for null, given its dense non-null values.
fn visit_records<T>(
    dense: &[T],
    def_levels: &[i16],
    max_def: i16,
    mut visit: impl FnMut(Option<&T>) -> exn::Result<(), IoError>,
) -> exn::Result<(), IoError> {
    if max_def == 0 {
        return dense.iter().try_for_each(|value| visit(Some(value)));
    }
    let mut dense = dense.iter();
    for &level in def_levels {
        if level == max_def {
            let value = dense
                .next()
                .ok_or_else(|| IoError::data_corruption("Missing Parquet scalar"))?;
            visit(Some(value))?;
        } else {
            visit(None)?;
        }
    }
    Ok(())
}

/// Reads one column chunk and converts each stored value straight into a typed lane.
fn read_converted<T: parquet::data_type::DataType, V: Copy + Default + Send + Sync + 'static>(
    reader: &mut parquet::column::reader::ColumnReaderImpl<T>,
    raw: &mut Vec<T::T>,
    def_levels: &mut Vec<i16>,
    max_def: i16,
    chunk: usize,
    convert: impl Fn(&T::T) -> exn::Result<V, IoError>,
    build: impl FnOnce(goose_vector::AlignedBuffer<V>, Option<Bitmap>) -> exn::Result<Vector, IoError>,
) -> exn::Result<Vector, IoError> {
    let (rows, _) = read_exact_records(reader, raw, def_levels, max_def, chunk, "converted")?;
    let value_bytes = rows.saturating_mul(std::mem::size_of::<V>());
    let mut guard = EvalScratchGuard::default();
    if raw.len() == rows {
        guard
            .try_reserve_total(value_bytes)
            .map_err(crate::from_vector)?;
        let mut values = MutableBuffer::with_capacity(rows);
        for value in raw.iter() {
            values.push(convert(value)?);
        }
        guard.transfer_to_scope();
        return build(values.freeze(), None);
    }
    let bitmap_bytes = rows.div_ceil(64).saturating_mul(8);
    guard
        .try_reserve_total(value_bytes.saturating_add(bitmap_bytes))
        .map_err(crate::from_vector)?;
    let mut values = MutableBuffer::with_capacity(rows);
    let mut valid = MutableBitmap::with_capacity(rows);
    visit_records(raw, def_levels, max_def, |value| {
        valid.push(value.is_some());
        values.push(value.map(&convert).transpose()?.unwrap_or_default());
        Ok(())
    })?;
    guard.transfer_to_scope();
    build(values.freeze(), Some(valid.freeze()))
}

/// Appends converted INT96 timestamps directly into caller-reserved buffers so selected-row
/// assembly neither allocates per-run vectors nor double-charges the evaluation memory scope.
pub(crate) fn append_int96_chunk(
    reader: &mut ColumnReader,
    descr: &ColumnDescriptor,
    chunk: usize,
    scratch: &mut DecodeScratch,
    out_values: &mut MutableBuffer<i64>,
    out_valid: &mut MutableBitmap,
) -> exn::Result<(), IoError> {
    let ColumnReader::Int96ColumnReader(reader) = reader else {
        exn::bail!(IoError::data_corruption(
            "Unexpected storage for converted Parquet scalar"
        ));
    };
    let max_def = descr.max_def_level();
    let def_levels = &mut scratch.def_levels;
    def_levels.clear();
    let raw = &mut scratch.int96_vals;
    let (rows, _) = read_exact_records(reader, raw, def_levels, max_def, chunk, "converted")?;
    if raw.len() == rows {
        for value in raw.iter() {
            out_valid.push(true);
            out_values.push(int96_to_micros(value.data())?);
        }
        return Ok(());
    }
    visit_records(raw, def_levels, max_def, |value| {
        out_valid.push(value.is_some());
        out_values.push(
            value
                .map(|v| int96_to_micros(v.data()))
                .transpose()?
                .unwrap_or_default(),
        );
        Ok(())
    })
}

fn read_and_build_bytes<T: parquet::data_type::DataType>(
    r: &mut parquet::column::reader::ColumnReaderImpl<T>,
    values: &mut Vec<T::T>,
    as_bytes: fn(&T::T) -> &[u8],
    binary: bool,
    def_levels: &mut Vec<i16>,
    chunk: usize,
    max_def: i16,
) -> exn::Result<Vector, IoError> {
    let (read, _) = read_exact_records(r, values, def_levels, max_def, chunk, "byte")?;
    if binary {
        let mut builder = goose_vector::BinaryViewBuilder::with_capacity(read);
        let mut dense = values.iter();
        for row in 0..read {
            if max_def > 0 && def_levels.get(row) != Some(&max_def) {
                builder.append_null();
            } else {
                let value = dense
                    .next()
                    .ok_or_else(|| IoError::data_corruption("Missing Parquet binary value"))?;
                builder
                    .try_append(as_bytes(value))
                    .map_err(crate::from_vector)?;
            }
        }
        values.clear();
        return Ok(Vector::Flat(builder.finish()));
    }
    let mut builder = StringViewBuilder::with_capacity(read);
    let append_bytes = |builder: &mut StringViewBuilder, raw: &[u8]| -> exn::Result<(), IoError> {
        let s = std::str::from_utf8(raw)
            .map_err(|e| IoError::data_corruption(format!("Invalid UTF-8 in parquet: {e}")))?;
        builder.try_append_str(s).map_err(crate::from_vector)?;
        Ok(())
    };
    if max_def == 0 || values.len() == read {
        for item in values.iter() {
            append_bytes(&mut builder, as_bytes(item))?;
        }
    } else {
        let mut v_idx = 0usize;
        for &d in def_levels.iter() {
            if d == max_def {
                append_bytes(&mut builder, as_bytes(&values[v_idx]))?;
                v_idx += 1;
            } else {
                builder.append_null();
            }
        }
    }
    values.clear();
    Ok(Vector::Flat(builder.finish()))
}
