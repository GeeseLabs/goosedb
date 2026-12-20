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

use bytes::Bytes;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::IoError;
use parquet::basic::ColumnOrder;
use parquet::basic::LogicalType;
use parquet::basic::SortOrder;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::FileMetaData;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::statistics::Statistics;
use parquet::schema::types::ColumnDescriptor;

use crate::ColumnChunkSlice;
use crate::endpoints::FooterExactness;
use crate::schema::*;
use crate::stats::ColumnStats;

/// Bytes read from the end of a Parquet object to find its footer. Typical footers fit, so one
/// request returns the trailer and the whole `FileMetaData`.
pub const PARQUET_FOOTER_PREFETCH_BYTES: u64 = 64 * 1024;
/// The Parquet trailer: a little-endian 4-byte footer length followed by the `PAR1` magic.
pub const PARQUET_TRAILER_BYTES: u64 = 8;
/// The smallest valid Parquet object: the leading `PAR1` magic plus the trailer.
pub const PARQUET_MIN_FILE_BYTES: u64 = 4 + PARQUET_TRAILER_BYTES;
/// Hard ceiling on a Parquet footer size to prevent unbounded memory allocations on untrusted
/// files.
pub const MAX_PARQUET_FOOTER_BYTES: u64 = 128 * 1024 * 1024;
/// Maximum plausible rows in a single Parquet row group (Parquet page value counts are `i32`).
pub const MAX_ROW_GROUP_ROWS: usize = i32::MAX as usize;

/// Validate a tail containing the trailer and return the footer size including the trailer.
pub fn footer_length(
    tail: &[u8],
    file_len: u64,
    label: impl FnOnce() -> String,
) -> exn::Result<u64, IoError> {
    if file_len < PARQUET_MIN_FILE_BYTES || tail.len() < PARQUET_TRAILER_BYTES as usize {
        exn::bail!(IoError::data_corruption("Truncated Parquet trailer"));
    }
    if &tail[tail.len() - 4..] != b"PAR1" {
        exn::bail!(IoError::data_corruption(format!(
            "Invalid Parquet footer magic in {}",
            label(),
        )));
    }

    let footer_len = u32::from_le_bytes(
        tail[tail.len() - 8..tail.len() - 4]
            .try_into()
            .map_err(|_| IoError::data_corruption("Invalid Parquet footer length bytes"))?,
    ) as u64;
    if footer_len > MAX_PARQUET_FOOTER_BYTES {
        exn::bail!(IoError::data_corruption(format!(
            "Parquet footer length ({footer_len}) exceeds limit ({MAX_PARQUET_FOOTER_BYTES}) in {}",
            label(),
        )));
    }
    let total_footer_bytes = footer_len
        .checked_add(8)
        .ok_or_else(|| IoError::overflow("Parquet footer length overflow"))?;
    // The leading magic precedes the footer, so the footer and trailer end the remaining bytes.
    if total_footer_bytes > file_len - 4 {
        exn::bail!(IoError::data_corruption(format!(
            "Parquet footer length ({total_footer_bytes}) exceeds file size ({file_len}) in {}",
            label(),
        )));
    }
    Ok(total_footer_bytes)
}

/// Parse a prefetched footer in a reusable buffer. Read only the missing prefix
/// for large footers and leave unusual trailers to the general metadata reader.
pub fn read_with_scratch(
    reader: &impl parquet::file::reader::ChunkReader,
    label: impl std::fmt::Display,
    scratch: &mut Vec<u8>,
    prefetch_bytes: usize,
    read_exact: impl FnMut(u64, &mut [u8]) -> exn::Result<(), IoError>,
) -> exn::Result<ParquetMetaData, IoError> {
    read_footer(reader, label, scratch, prefetch_bytes, read_exact, None).map(|(meta, _)| meta)
}

/// [`read_with_scratch`], also returning the statistics exactness flags decoded from the
/// same footer bytes as the metadata. The flags are `None` when the general metadata
/// reader parsed the footer or the flags are malformed. `interrupt` is polled while the
/// flags are decoded, and its error is returned.
pub fn read_with_scratch_and_exactness(
    reader: &impl parquet::file::reader::ChunkReader,
    label: impl std::fmt::Display,
    scratch: &mut Vec<u8>,
    prefetch_bytes: usize,
    read_exact: impl FnMut(u64, &mut [u8]) -> exn::Result<(), IoError>,
    interrupt: &dyn Fn() -> exn::Result<(), IoError>,
) -> exn::Result<(ParquetMetaData, Option<FooterExactness>), IoError> {
    read_footer(
        reader,
        label,
        scratch,
        prefetch_bytes,
        read_exact,
        Some(interrupt),
    )
}

fn read_footer(
    reader: &impl parquet::file::reader::ChunkReader,
    label: impl std::fmt::Display,
    scratch: &mut Vec<u8>,
    prefetch_bytes: usize,
    mut read_exact: impl FnMut(u64, &mut [u8]) -> exn::Result<(), IoError>,
    exactness: Option<&dyn Fn() -> exn::Result<(), IoError>>,
) -> exn::Result<(ParquetMetaData, Option<FooterExactness>), IoError> {
    // Limit the retained allocation across files in a parallel scan.
    const MAX_REUSED_FOOTER_BYTES: u64 = 64 * 1024 * 1024;
    let file_size = reader.len();
    let map_err = |e: parquet::errors::ParquetError| {
        IoError::data_corruption(format!("Failed to read parquet metadata {label}: {e}"))
    };
    let trailer = PARQUET_TRAILER_BYTES as usize;
    if file_size >= PARQUET_TRAILER_BYTES {
        let tail_len = file_size.min(prefetch_bytes.max(trailer) as u64) as usize;
        scratch.resize(tail_len, 0);
        read_exact(file_size - tail_len as u64, scratch)?;
        if let Ok(total) = footer_length(scratch, file_size, || label.to_string())
            && total <= MAX_REUSED_FOOTER_BYTES + PARQUET_TRAILER_BYTES
        {
            let footer_len = total as usize - trailer;
            let already = tail_len - trailer;
            let start = already.saturating_sub(footer_len);
            if footer_len > already {
                let prefix = footer_len - already;
                scratch.resize(footer_len, 0);
                scratch.copy_within(0..already, prefix);
                read_exact(file_size - total, &mut scratch[..prefix])?;
            }
            let footer = &scratch[start..start + footer_len];
            let metadata = ParquetMetaDataReader::decode_metadata(footer).map_err(map_err)?;
            let exactness = match exactness {
                Some(interrupt) => FooterExactness::decode_interruptible(footer, interrupt)?,
                None => None,
            };
            return Ok((metadata, exactness));
        }
    }
    let metadata = ParquetMetaDataReader::new()
        .parse_and_finish(reader)
        .map_err(map_err)?;
    Ok((metadata, None))
}

pub fn decode_parquet_footer_metadata(
    footer: Bytes,
    start: u64,
    file_len: u64,
) -> parquet::errors::Result<ParquetMetaData> {
    let slice = ColumnChunkSlice::from_bytes(footer, start, file_len);
    ParquetMetaDataReader::new().parse_and_finish(&slice)
}

/// Column chunk offsets and sizes come from the untrusted footer, and readers
/// slice the file with them, so every chunk must lie inside the file.
pub fn validate_chunk_range(
    column: &ColumnChunkMetaData,
    file_size: u64,
) -> exn::Result<(), IoError> {
    let data_offset = u64::try_from(column.data_page_offset()).ok();
    let dict_offset = column
        .dictionary_page_offset()
        .map(|offset| u64::try_from(offset).ok());
    let (start, data) = match (data_offset, dict_offset) {
        (Some(data), None) => (data, data),
        (Some(data), Some(Some(dict))) if dict > 0 && dict < data => (dict, data),
        _ => {
            exn::bail!(IoError::data_corruption(format!(
                "Parquet column chunk '{}' has invalid page offsets",
                column.column_path()
            )));
        }
    };
    let end = u64::try_from(column.compressed_size())
        .ok()
        .and_then(|len| start.checked_add(len));
    if end.is_none_or(|end| data > end || end > file_size) {
        exn::bail!(IoError::data_corruption(format!(
            "Parquet column chunk '{}' lies outside the {file_size}-byte file",
            column.column_path()
        )));
    }
    Ok(())
}

pub(crate) fn is_column_order_compatible(order: ColumnOrder, descr: &ColumnDescriptor) -> bool {
    let is_float = matches!(
        descr.physical_type(),
        PhysicalType::FLOAT | PhysicalType::DOUBLE
    ) || matches!(descr.logical_type_ref(), Some(LogicalType::Float16));
    match order {
        ColumnOrder::INT96_TIMESTAMP_ORDER
        | ColumnOrder::UNKNOWN
        | ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::UNDEFINED) => false,
        ColumnOrder::UNDEFINED => matches!(
            (descr.physical_type(), descr.sort_order()),
            (PhysicalType::BOOLEAN, _)
                | (PhysicalType::INT32 | PhysicalType::INT64, SortOrder::SIGNED)
        ),
        ColumnOrder::IEEE_754_TOTAL_ORDER => is_float,
        ColumnOrder::TYPE_DEFINED_ORDER(SortOrder::SIGNED | SortOrder::TOTAL_ORDER) if is_float => {
            true
        }
        _ => {
            order
                == ColumnOrder::column_order_for_type(
                    descr.logical_type_ref(),
                    descr.converted_type(),
                    descr.physical_type(),
                )
        }
    }
}

pub fn rg_compressed_bytes(rg: &RowGroupMetaData, projection: Option<&[usize]>) -> u64 {
    match projection {
        Some(leaves) => compressed_leaf_bytes(rg, leaves.iter().copied()),
        None => compressed_leaf_bytes(rg, 0..rg.num_columns()),
    }
}

pub fn compressed_leaf_bytes(
    rg: &RowGroupMetaData,
    leaves: impl IntoIterator<Item = usize>,
) -> u64 {
    leaves
        .into_iter()
        .filter_map(|leaf| rg.columns().get(leaf))
        .map(|chunk| chunk.compressed_size().max(0) as u64)
        .fold(0, u64::saturating_add)
}

pub fn extract_rg_stats(rg: &RowGroupMetaData, schema: &Schema) -> Vec<Option<ColumnStats>> {
    schema
        .fields
        .iter()
        .enumerate()
        .map(|(col_idx, field)| extract_rg_col_stats(rg, col_idx, &field.data_type))
        .collect()
}

pub fn extract_rg_stats_with_metadata(
    rg: &RowGroupMetaData,
    file_meta: &FileMetaData,
    schema: &Schema,
) -> Vec<Option<ColumnStats>> {
    schema
        .fields
        .iter()
        .enumerate()
        .map(|(col_idx, field)| {
            extract_rg_col_stats_with_order(
                rg,
                col_idx,
                &field.data_type,
                Some(file_meta.column_order(col_idx)),
            )
        })
        .collect()
}

pub fn extract_rg_col_stats(
    rg: &RowGroupMetaData,
    file_col_idx: usize,
    dt: &DataType,
) -> Option<ColumnStats> {
    extract_rg_col_stats_with_order(rg, file_col_idx, dt, None)
}

pub fn extract_rg_col_stats_with_order(
    rg: &RowGroupMetaData,
    file_col_idx: usize,
    dt: &DataType,
    column_order: Option<ColumnOrder>,
) -> Option<ColumnStats> {
    if *dt == DataType::Variant {
        return None;
    }
    let col_meta = rg.columns().get(file_col_idx)?;
    let stats = col_meta.statistics()?;
    let order_ok =
        column_order.is_none_or(|order| is_column_order_compatible(order, col_meta.column_descr()));
    let (min, max) = if order_ok {
        let min = stats_bytes_to_scalar(stats, true, dt, col_meta.column_descr());
        let max = stats_bytes_to_scalar(stats, false, dt, col_meta.column_descr());
        if matches!((&min, &max), (Some(min), Some(max)) if min.sql_partial_cmp(max).is_some_and(|ord| ord.is_gt()))
        {
            return None;
        }
        (min, max)
    } else {
        (None, None)
    };
    let null_count = stats.null_count_opt();
    Some(ColumnStats {
        min,
        max,
        null_count,
        nan_count: stats.nan_count_opt(),
    })
}

pub(crate) fn stats_bytes_to_scalar(
    stats: &Statistics,
    is_min: bool,
    dt: &DataType,
    descr: &ColumnDescriptor,
) -> Option<ScalarValue> {
    if stats.is_min_max_deprecated()
        && !matches!(
            (descr.physical_type(), descr.sort_order()),
            (PhysicalType::BOOLEAN, _)
                | (PhysicalType::INT32 | PhysicalType::INT64, SortOrder::SIGNED)
        )
    {
        // Only physical booleans and signed integers have compatible legacy ordering.
        return None;
    }
    let bytes = if is_min {
        stats.min_bytes_opt()?
    } else {
        stats.max_bytes_opt()?
    };
    decode_statistic_bound(bytes, dt, descr)
}

pub(crate) fn decode_statistic_bound(
    bytes: &[u8],
    dt: &DataType,
    descr: &ColumnDescriptor,
) -> Option<ScalarValue> {
    if let Some(conversion) = scalar_encoding(descr).ok()? {
        // INT96 has no defined sort order.
        return match conversion {
            ScalarEncoding::Int96 => None,
            _ => conversion
                .decode(bytes)
                .ok()
                .filter(|v| !matches!(v, ScalarValue::Float32(f) if f.is_nan())),
        };
    }
    match dt {
        DataType::Decimal(p, s) => {
            let val = match descr.physical_type() {
                PhysicalType::INT32 => i128::from(i32::from_le_bytes(bytes.try_into().ok()?)),
                PhysicalType::INT64 => i128::from(i64::from_le_bytes(bytes.try_into().ok()?)),
                PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY => {
                    goose_ir::decimal::from_be_bytes(bytes).ok()?
                }
                _ => return None,
            };
            goose_ir::decimal::checked(val, *p, *s).ok()
        }
        DataType::Boolean if !bytes.is_empty() => Some(ScalarValue::Boolean(bytes[0] != 0)),
        DataType::Binary
            if descr.physical_type() != PhysicalType::FIXED_LEN_BYTE_ARRAY
                || usize::try_from(descr.type_length()).ok().filter(|&n| n > 0)
                    == Some(bytes.len()) =>
        {
            Some(ScalarValue::Binary(bytes.to_vec()))
        }
        DataType::Int8 | DataType::Int16 => {
            let n = i32::from_le_bytes(bytes.try_into().ok()?);
            ScalarValue::from_integer(i128::from(n), dt).ok()
        }
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => {
            let n = u32::from_le_bytes(bytes.try_into().ok()?);
            ScalarValue::from_integer(i128::from(n), dt).ok()
        }
        DataType::UInt64 => Some(ScalarValue::UInt64(u64::from_le_bytes(
            bytes.try_into().ok()?,
        ))),
        DataType::Int32 if bytes.len() >= 4 => Some(ScalarValue::Int32(i32::from_le_bytes(
            bytes[..4].try_into().ok()?,
        ))),
        DataType::Date32 if bytes.len() >= 4 => Some(ScalarValue::Date32(i32::from_le_bytes(
            bytes[..4].try_into().ok()?,
        ))),
        DataType::Int64 if bytes.len() >= 8 => Some(ScalarValue::Int64(i64::from_le_bytes(
            bytes[..8].try_into().ok()?,
        ))),
        DataType::TimestampMicros if bytes.len() >= 8 => Some(ScalarValue::TimestampMicros(
            i64::from_le_bytes(bytes[..8].try_into().ok()?),
        )),
        DataType::Float32 => {
            let value = f32::from_le_bytes(bytes.try_into().ok()?);
            (!value.is_nan()).then_some(ScalarValue::Float32(value))
        }
        DataType::Float64 => {
            let value = f64::from_le_bytes(bytes.try_into().ok()?);
            (!value.is_nan()).then_some(ScalarValue::Float64(value))
        }
        DataType::Utf8 => std::str::from_utf8(bytes)
            .ok()
            .map(|s| ScalarValue::Utf8(s.to_string())),
        _ => None,
    }
}

pub fn row_group_rows(meta: &RowGroupMetaData) -> exn::Result<usize, IoError> {
    let rows = usize::try_from(meta.num_rows())
        .map_err(|_| IoError::data_corruption("Invalid Parquet row group row count"))?;
    if rows > MAX_ROW_GROUP_ROWS {
        exn::bail!(IoError::data_corruption(format!(
            "Parquet row group row count ({rows}) exceeds limit ({MAX_ROW_GROUP_ROWS})"
        )));
    }
    for column in meta.columns() {
        if column.column_descr().max_rep_level() == 0 {
            let values = usize::try_from(column.num_values()).map_err(|_| {
                IoError::data_corruption("Invalid Parquet column chunk value count")
            })?;
            if values != rows {
                exn::bail!(IoError::data_corruption(format!(
                    "Parquet column chunk value count ({values}) does not match row group size ({rows})"
                )));
            }
        }
    }
    Ok(rows)
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod test_utils {
    use super::*;

    pub fn is_column_order_compatible(order: ColumnOrder, descr: &ColumnDescriptor) -> bool {
        super::is_column_order_compatible(order, descr)
    }

    pub fn stats_bytes_to_scalar(
        stats: &Statistics,
        is_min: bool,
        dt: &DataType,
        descr: &ColumnDescriptor,
    ) -> Option<ScalarValue> {
        super::stats_bytes_to_scalar(stats, is_min, dt, descr)
    }

    pub fn decode_statistic_bound(
        bytes: &[u8],
        dt: &DataType,
        descr: &ColumnDescriptor,
    ) -> Option<ScalarValue> {
        super::decode_statistic_bound(bytes, dt, descr)
    }
}
