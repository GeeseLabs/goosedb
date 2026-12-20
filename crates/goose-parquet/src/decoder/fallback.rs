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
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;
use parquet::basic::Encoding;
use parquet::column::page::Page;
use parquet::column::page::PageReader;
use parquet::column::reader::ColumnReader;
use parquet::column::reader::get_column_reader;
use parquet::data_type::ByteArray;
use parquet::data_type::FixedLenByteArray;
use parquet::data_type::Int96;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::reader::SerializedPageReader;
use parquet::schema::types::ColumnDescriptor;

use crate::ColumnChunkSlice;
use crate::decoder::MAX_NATIVE_PAGE_BYTES;
use crate::decoder::shared_reader_properties;
use crate::decoder::thrift_scan::FastPageError;
use crate::decoder::thrift_scan::FastPageScanner;
use crate::decoder::thrift_scan::RawPageKind;
use crate::decoder::thrift_scan::read_thrift_varint_u64;
use crate::metadata::row_group_rows;
use crate::schema::ScalarEncoding;
use crate::schema::int96_to_micros;
use crate::schema::scalar_encoding;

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
    charge_column(rg_reader.metadata(), col_idx)?;
    let descr = rg_reader.metadata().column(col_idx).column_descr();
    let reader = rg_reader
        .get_column_reader(col_idx)
        .map_err(crate::parquet_error_to_io)?;
    decode_fallback_payload_column(reader, descr, dt, start_row, num_rows, None)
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

/// Pre-validates raw Parquet pages before handing them to `parquet::column::reader::ColumnReader`,
/// enforcing the page decompression ceiling, dictionary-before-dictionary-page invariant, and
/// `DELTA_LENGTH_BYTE_ARRAY` / `DELTA_BYTE_ARRAY` bounds that upstream `ColumnReader` panics on.
fn validate_fallback_chunk(
    column: &ColumnChunkMetaData,
    rg_rows: usize,
    chunk: &ColumnChunkSlice,
) -> exn::Result<(), IoError> {
    let mut scanner = FastPageScanner::new(chunk.data());
    let max_rep = column.column_descr().max_rep_level();
    let mut has_dict = false;
    let mut has_delta_bytes = false;
    let mut total_values = 0usize;
    let mut scanned_all = false;
    loop {
        let page = match scanner.next_page() {
            Ok(Some(page)) => page,
            Ok(None) => {
                scanned_all = true;
                break;
            }
            Err(FastPageError::Invalid(msg)) => exn::bail!(IoError::data_corruption(msg)),
            Err(FastPageError::Fallback) => break,
        };
        if page.uncompressed_size > MAX_NATIVE_PAGE_BYTES {
            exn::bail!(IoError::data_corruption(
                "Parquet fallback page exceeds the decoded size limit"
            ));
        }
        match page.kind {
            RawPageKind::Dictionary { .. } => {
                has_dict = true;
            }
            RawPageKind::DataV1 {
                num_values,
                encoding,
                ..
            }
            | RawPageKind::DataV2 {
                num_values,
                encoding,
                ..
            } => {
                if max_rep == 0 {
                    total_values = total_values.checked_add(num_values).ok_or_else(|| {
                        IoError::data_corruption("Parquet page value count overflow")
                    })?;
                    if total_values > rg_rows {
                        exn::bail!(IoError::data_corruption(
                            "Parquet page rows exceed the row group size"
                        ));
                    }
                }
                if matches!(
                    encoding,
                    Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
                ) && !has_dict
                {
                    exn::bail!(IoError::data_corruption(
                        "Dictionary-encoded Parquet data page missing dictionary page"
                    ));
                }
                if matches!(
                    encoding,
                    Encoding::DELTA_LENGTH_BYTE_ARRAY | Encoding::DELTA_BYTE_ARRAY
                ) {
                    has_delta_bytes = true;
                }
            }
            RawPageKind::Index => {}
        }
    }
    if scanned_all && max_rep == 0 && chunk.indexed_rows().is_none() && total_values != rg_rows {
        exn::bail!(IoError::data_corruption(
            "Parquet page rows do not match the row group size"
        ));
    }
    if has_delta_bytes {
        let max_def = column.column_descr().max_def_level();
        let max_rep = column.column_descr().max_rep_level();
        let mut page_reader = SerializedPageReader::new_with_properties(
            Arc::new(chunk.clone()),
            column,
            rg_rows,
            None,
            shared_reader_properties(),
        )
        .map_err(crate::parquet_error_to_io)?;
        while let Some(page) = page_reader
            .get_next_page()
            .map_err(crate::parquet_error_to_io)?
        {
            match page {
                Page::DataPage {
                    buf,
                    num_values,
                    encoding,
                    ..
                } if matches!(
                    encoding,
                    Encoding::DELTA_LENGTH_BYTE_ARRAY | Encoding::DELTA_BYTE_ARRAY
                ) =>
                {
                    let raw = buf.as_ref();
                    let mut off = 0usize;
                    for has in [max_rep > 0, max_def > 0] {
                        if has {
                            if raw.len().saturating_sub(off) < 4 {
                                exn::bail!(IoError::data_corruption(
                                    "Truncated DataPageV1 level length"
                                ));
                            }
                            let len =
                                u32::from_le_bytes(raw[off..off + 4].try_into().unwrap()) as usize;
                            off += 4;
                            if len > raw.len() - off {
                                exn::bail!(IoError::data_corruption(
                                    "Truncated DataPageV1 level bytes"
                                ));
                            }
                            off += len;
                        }
                    }
                    validate_delta_byte_array_page(encoding, &raw[off..], num_values as usize)?;
                }
                Page::DataPageV2 {
                    buf,
                    num_values,
                    encoding,
                    def_levels_byte_len,
                    rep_levels_byte_len,
                    ..
                } if matches!(
                    encoding,
                    Encoding::DELTA_LENGTH_BYTE_ARRAY | Encoding::DELTA_BYTE_ARRAY
                ) =>
                {
                    let raw = buf.as_ref();
                    let prefix = (rep_levels_byte_len as usize)
                        .checked_add(def_levels_byte_len as usize)
                        .ok_or_else(|| {
                            IoError::data_corruption("DataPageV2 level length overflow")
                        })?;
                    if prefix > raw.len() {
                        exn::bail!(IoError::data_corruption("Truncated DataPageV2 levels"));
                    }
                    validate_delta_byte_array_page(encoding, &raw[prefix..], num_values as usize)?;
                }
                _ => {}
            }
        }
    }
    Ok(())
}

fn decode_zigzag_i64(v: u64) -> i64 {
    ((v >> 1) as i64) ^ -((v & 1) as i64)
}

fn scan_delta_bitpack_i32(
    buf: &[u8],
    max_values: usize,
    mut on_value: impl FnMut(i32) -> exn::Result<(), IoError>,
) -> exn::Result<usize, IoError> {
    let mut pos = 0usize;
    let read_u64 = |pos: &mut usize| -> exn::Result<u64, IoError> {
        read_thrift_varint_u64(buf, pos).map_err(|_| {
            exn::Exn::new(IoError::data_corruption(
                "Truncated or invalid DELTA_BINARY_PACKED header",
            ))
        })
    };
    let block_size = usize::try_from(read_u64(&mut pos)?)
        .map_err(|_| IoError::data_corruption("Invalid DELTA_BINARY_PACKED block_size"))?;
    let miniblocks = usize::try_from(read_u64(&mut pos)?)
        .map_err(|_| IoError::data_corruption("Invalid DELTA_BINARY_PACKED miniblocks"))?;
    let total_values = usize::try_from(read_u64(&mut pos)?)
        .map_err(|_| IoError::data_corruption("Invalid DELTA_BINARY_PACKED total_values"))?;
    let first_value = decode_zigzag_i64(read_u64(&mut pos)?);

    if block_size == 0
        || !block_size.is_multiple_of(128)
        || miniblocks == 0
        || !block_size.is_multiple_of(miniblocks)
        || total_values > max_values
    {
        exn::bail!(IoError::data_corruption(
            "Invalid DELTA_BINARY_PACKED block geometry or value count"
        ));
    }
    if total_values == 0 {
        return Ok(pos);
    }
    let mut current = i32::try_from(first_value).map_err(|_| {
        IoError::data_corruption("DELTA_BINARY_PACKED first_value out of i32 range")
    })?;
    on_value(current)?;
    let mut emitted = 1usize;
    let vals_per_mb = block_size / miniblocks;

    while emitted < total_values {
        let min_delta = decode_zigzag_i64(read_u64(&mut pos)?);
        let min_delta_i32 = min_delta as i32;
        if buf.len().saturating_sub(pos) < miniblocks {
            exn::bail!(IoError::data_corruption(
                "Truncated DELTA_BINARY_PACKED bit widths"
            ));
        }
        let bw_start = pos;
        pos += miniblocks;
        for mb in 0..miniblocks {
            if emitted >= total_values {
                break;
            }
            let bw = buf[bw_start + mb] as usize;
            if bw > 32 {
                exn::bail!(IoError::data_corruption(
                    "Invalid DELTA_BINARY_PACKED bit width"
                ));
            }
            let mb_bytes = vals_per_mb.saturating_mul(bw).div_ceil(8);
            if buf.len().saturating_sub(pos) < mb_bytes {
                exn::bail!(IoError::data_corruption(
                    "Truncated DELTA_BINARY_PACKED miniblock data"
                ));
            }
            let mb_slice = &buf[pos..pos + mb_bytes];
            let count = (total_values - emitted).min(vals_per_mb);
            if bw == 0 {
                for _ in 0..count {
                    current = current.wrapping_add(min_delta_i32);
                    on_value(current)?;
                }
            } else {
                let mask = if bw == 32 {
                    u64::from(u32::MAX)
                } else {
                    (1u64 << bw) - 1
                };
                let mut bit_pos = 0usize;
                for _ in 0..count {
                    let byte_idx = bit_pos / 8;
                    let bit_off = bit_pos % 8;
                    let mut raw = 0u64;
                    let take = (mb_slice.len().saturating_sub(byte_idx)).min(8);
                    for j in 0..take {
                        raw |= u64::from(mb_slice[byte_idx + j]) << (j * 8);
                    }
                    let delta = ((raw >> bit_off) & mask) as u32;
                    current = current
                        .wrapping_add(min_delta_i32)
                        .wrapping_add(delta as i32);
                    on_value(current)?;
                    bit_pos += bw;
                }
            }
            emitted += count;
            pos += mb_bytes;
        }
    }
    Ok(pos)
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
            if total_bytes > values_buf.len() - end {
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
            if idx != prefixes.len() || total_suffix_bytes > suffix_buf.len() - suffix_end {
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

pub fn decode_column_chunk(
    reader: &mut ColumnReader,
    descr: &ColumnDescriptor,
    dt: &DataType,
    chunk: usize,
    scratch: &mut DecodeScratch,
) -> exn::Result<Vector, IoError> {
    if *dt == DataType::Null {
        return Ok(Vector::new_null(DataType::Null, chunk));
    }
    let max_def = descr.max_def_level();
    let def_levels = &mut scratch.def_levels;
    def_levels.clear();

    if let Some(encoding) = scalar_encoding(descr)? {
        return match (reader, encoding) {
            (ColumnReader::Int32ColumnReader(reader), ScalarEncoding::TimeMillis) => {
                read_converted(
                    reader,
                    &mut scratch.i32_vals,
                    def_levels,
                    max_def,
                    chunk,
                    dt,
                    |value| encoding.decode_i64(i64::from(*value)),
                )
            }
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
                dt,
                |value| encoding.decode_i64(*value),
            ),
            (ColumnReader::Int96ColumnReader(reader), ScalarEncoding::Int96) => read_converted(
                reader,
                &mut scratch.int96_vals,
                def_levels,
                max_def,
                chunk,
                dt,
                |value| Ok(ScalarValue::TimestampMicros(int96_to_micros(value.data())?)),
            ),
            (
                ColumnReader::FixedLenByteArrayColumnReader(reader),
                ScalarEncoding::Uuid | ScalarEncoding::Float16,
            ) => read_converted(
                reader,
                &mut scratch.fixed_len_byte_array_values,
                def_levels,
                max_def,
                chunk,
                dt,
                |value| encoding.decode(value.data()),
            ),
            _ => exn::bail!(IoError::data_corruption(
                "Unexpected storage for converted Parquet scalar"
            )),
        };
    }

    if let DataType::Decimal(p, s) = *dt {
        return match reader {
            ColumnReader::Int32ColumnReader(r) => read_decimal_column(
                r,
                &mut scratch.i32_vals,
                def_levels,
                max_def,
                chunk,
                p,
                s,
                |v| Ok(i128::from(*v)),
            ),
            ColumnReader::Int64ColumnReader(r) => read_decimal_column(
                r,
                &mut scratch.i64_vals,
                def_levels,
                max_def,
                chunk,
                p,
                s,
                |v| Ok(i128::from(*v)),
            ),
            ColumnReader::ByteArrayColumnReader(r) => read_decimal_column(
                r,
                &mut scratch.byte_array_values,
                def_levels,
                max_def,
                chunk,
                p,
                s,
                |v| goose_ir::decimal::from_be_bytes(v.data()),
            ),
            ColumnReader::FixedLenByteArrayColumnReader(r) => read_decimal_column(
                r,
                &mut scratch.fixed_len_byte_array_values,
                def_levels,
                max_def,
                chunk,
                p,
                s,
                |v| goose_ir::decimal::from_be_bytes(v.data()),
            ),
            _ => Err(exn::Exn::new(IoError::data_corruption(
                "Unsupported Parquet decimal physical type",
            ))),
        };
    }
    if let Some(storage) = crate::decoder::parquet_integer_storage(dt) {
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
        return crate::decoder::decode_parquet_integer(raw?, dt);
    }
    match (reader, dt) {
        (ColumnReader::BoolColumnReader(r), DataType::Boolean) => {
            let bool_vals = &mut scratch.bool_vals;
            let (read, _) = read_exact_records(r, bool_vals, def_levels, max_def, chunk, "bool")?;
            if max_def == 0 || bool_vals.len() == read {
                Ok(Vector::Flat(FlatVector::Boolean {
                    values: Bitmap::from_bools(bool_vals),
                    nulls: None,
                    len: read,
                }))
            } else {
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
                    len: read,
                }))
            }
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
        (ColumnReader::ByteArrayColumnReader(r), DataType::Variant) => {
            let byte_array_values = &mut scratch.byte_array_values;
            let (read, _) =
                read_exact_records(r, byte_array_values, def_levels, max_def, chunk, "variant")?;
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

#[expect(
    clippy::too_many_arguments,
    reason = "Parquet fallback decimal reader accepts borrowed scratch buffers and decimal metadata"
)]
fn read_decimal_column<T: parquet::data_type::DataType>(
    reader: &mut parquet::column::reader::ColumnReaderImpl<T>,
    values: &mut Vec<T::T>,
    def_levels: &mut Vec<i16>,
    max_def: i16,
    chunk: usize,
    precision: u8,
    scale: i8,
    decode: impl Fn(&T::T) -> Result<i128, goose_ir::IrError>,
) -> exn::Result<Vector, IoError> {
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

fn read_converted<T: parquet::data_type::DataType>(
    reader: &mut parquet::column::reader::ColumnReaderImpl<T>,
    raw: &mut Vec<T::T>,
    def_levels: &mut Vec<i16>,
    max_def: i16,
    chunk: usize,
    dt: &DataType,
    decode: impl Fn(&T::T) -> exn::Result<ScalarValue, IoError>,
) -> exn::Result<Vector, IoError> {
    let (rows, _) = read_exact_records(reader, raw, def_levels, max_def, chunk, "converted")?;
    let values = if max_def == 0 || raw.len() == rows {
        raw.iter()
            .map(decode)
            .collect::<exn::Result<Vec<_>, IoError>>()?
    } else {
        let mut iter = raw.iter();
        let mut values = Vec::with_capacity(rows);
        for &level in def_levels.iter() {
            if level == max_def {
                let value = iter
                    .next()
                    .ok_or_else(|| IoError::data_corruption("Missing Parquet scalar"))?;
                values.push(decode(value)?);
            } else {
                values.push(ScalarValue::Null(dt.clone()));
            }
        }
        values
    };
    Vector::from_scalars(dt, &values).map_err(crate::from_vector)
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
