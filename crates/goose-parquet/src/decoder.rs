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

#[macro_use]
mod rle_bitpack;
mod column_filter;
mod compiled_pred;
mod decimal;
mod dictionary_bytes;
pub mod fallback;
mod filter_dict;
mod filter_plain;
mod gather;
mod gather_kernels;
mod packed;
mod page_cursor;
mod plain;
mod sink;
pub(crate) mod thrift_scan;

mod internal_types {
    #[derive(Clone, Copy)]
    pub struct PageSlice<'a> {
        pub morsel_start: usize,
        pub page_row_base: usize,
        pub local_start: usize,
        pub local_end: usize,
        pub ov_start: usize,
        pub ov_end: usize,
        pub active: Option<&'a [u32]>,
    }

    impl PageSlice<'_> {
        #[inline(always)]
        pub(crate) fn base_morsel_row(self) -> u32 {
            (self.ov_start - self.morsel_start) as u32
        }

        #[inline(always)]
        pub(crate) fn end_morsel_row(self) -> u32 {
            (self.ov_end - self.morsel_start) as u32
        }

        #[inline(always)]
        pub(crate) fn physical_row(self, morsel_row: u32) -> usize {
            (self.morsel_start + morsel_row as usize) - self.page_row_base
        }
    }

    #[derive(Clone, Copy)]
    pub struct RleStream<'a> {
        pub data: &'a [u8],
        pub bit_width: u8,
        pub non_null_count: usize,
        pub dict_len: usize,
    }
}

#[cfg(feature = "test-utils")]
pub mod test_utils {
    pub const MAX_NATIVE_PAGE_BYTES: usize = crate::decoder::MAX_NATIVE_PAGE_BYTES;
    pub use crate::decoder::MorselWindow;
    pub use crate::decoder::column_filter::filter_column_morsel;
    pub use crate::decoder::gather::gather_payload_column;
    pub use crate::decoder::internal_types::PageSlice;
    pub use crate::decoder::internal_types::RleStream;
    pub use crate::decoder::rle_bitpack::decode_rle_hybrid_u32;

    pub mod compiled_pred {
        pub use crate::decoder::compiled_pred::CompiledFloat;
        pub use crate::decoder::compiled_pred::CompiledI32;
        pub use crate::decoder::compiled_pred::CompiledI64;
        pub use crate::decoder::compiled_pred::CompiledInt;
        pub use crate::decoder::compiled_pred::CompiledIntKey;
        pub use crate::decoder::compiled_pred::CompiledPreds;
        pub use crate::decoder::compiled_pred::FloatAtom;
        pub use crate::decoder::compiled_pred::IntAtom;
        pub use crate::decoder::compiled_pred::dict_word_is_set;
        pub use crate::decoder::compiled_pred::eval_compiled_on_raw_dict;
    }

    pub mod decimal {
        pub use crate::decoder::decimal::Coefficient;
        pub use crate::decoder::decimal::decode;
        pub use crate::decoder::decimal::dense_integer;
        pub use crate::decoder::decimal::gather_nullable_integer;
        pub use crate::decoder::decimal::gather_selected_integer;
        pub use crate::decoder::decimal::project_coefficients;
        pub use crate::decoder::decimal::widen_cached;
    }

    pub mod dictionary_bytes {
        pub use crate::decoder::dictionary_bytes::eval_plain_bytes;
        pub use crate::decoder::dictionary_bytes::payload_offsets;
    }

    pub mod filter {
        pub use crate::decoder::filter_dict::filter_rle_active_with;
        pub use crate::decoder::filter_dict::filter_rle_all_pass;
        pub use crate::decoder::filter_dict::filter_rle_dict_dense;
        pub use crate::decoder::filter_dict::filter_rle_nullable_with;
        pub use crate::decoder::filter_dict::restore_packed_positions;
        pub use crate::decoder::filter_plain::filter_plain_page_in_place;
    }

    pub mod gather {
        pub use crate::decoder::gather_kernels::RawDecimalDict;
        pub use crate::decoder::gather_kernels::gather_rle_raw_decimal_page;
        pub use crate::decoder::gather_kernels::gather_rle_raw_dict_dense;
        pub use crate::decoder::sink::DecimalSink;
    }

    pub mod page_cursor {
        pub use crate::decoder::page_cursor::ChunkPageCursor;
        pub use crate::decoder::page_cursor::DataPageWindow;
        pub use crate::decoder::page_cursor::DictBytes;
        pub use crate::decoder::page_cursor::DictMode;
        pub use crate::decoder::page_cursor::DictionaryValues;
        pub use crate::decoder::page_cursor::PageStep;
        pub use crate::decoder::page_cursor::PendingDict;
        pub use crate::decoder::page_cursor::decode_plain_or_rle_page;
    }

    pub mod rle_bitpack {
        pub use crate::decoder::plain::ParsedDataPage;
        pub use crate::decoder::plain::attach_nulls_if_any;
        pub use crate::decoder::plain::decode_plain_values;
        pub use crate::decoder::plain::dense_text_page;
        pub use crate::decoder::plain::expand_plain_with_nulls;
        pub use crate::decoder::plain::gather_plain_utf8;
        pub use crate::decoder::rle_bitpack::IdBlock;
        pub use crate::decoder::rle_bitpack::append_dense_dict_ids;
        pub use crate::decoder::rle_bitpack::check_dict_id;
        pub use crate::decoder::rle_bitpack::decode_def_levels_1;
        pub use crate::decoder::rle_bitpack::decode_dict_ids;
        pub use crate::decoder::rle_bitpack::decode_rle_bool_values;
        pub use crate::decoder::rle_bitpack::decode_rle_hybrid_u32;
        pub use crate::decoder::rle_bitpack::unpack8_const;
        pub use crate::decoder::rle_bitpack::unpack32_full;
        pub use crate::decoder::rle_bitpack::visit_dict_range;
        pub use crate::decoder::rle_bitpack::visit_rle_sparse;
    }

    pub mod sink {
        pub use crate::decoder::sink::BufferedSink;
        pub use crate::decoder::sink::DecimalSink;
        pub use crate::decoder::sink::FixedLe;
        pub use crate::decoder::sink::TypedSink;
    }

    pub mod thrift_scan {
        pub use crate::decoder::thrift_scan::FastPageError;
        pub use crate::decoder::thrift_scan::FastPageScanner;
        pub use crate::decoder::thrift_scan::RawPage;
        pub use crate::decoder::thrift_scan::RawPageKind;
        pub use crate::decoder::thrift_scan::crc32_ieee;
        pub use crate::decoder::thrift_scan::decompress_raw_page;
        pub use crate::decoder::thrift_scan::parse_raw_data_page;
        pub use crate::decoder::thrift_scan::read_snappy_len;
        pub use crate::decoder::thrift_scan::read_thrift_field_header;
        pub use crate::decoder::thrift_scan::read_thrift_i32;
        pub use crate::decoder::thrift_scan::skip_thrift_value;
        pub use crate::decoder::thrift_scan::snappy_decompress_into;
    }
}

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::OnceLock;

use bytes::Bytes;
pub use column_filter::FilterColumnOptions;
pub use column_filter::dictionary_may_match;
pub use column_filter::filter_column_morsel_with_loader;
pub use gather::DictionaryCache;
pub use gather::gather_payload_column_cached;
pub(crate) use gather::gather_payload_column_with_loader;
pub use goose_function::predicate::EarlyPredicate;
pub use goose_function::predicate::eval_early_predicates;
use goose_ir::DataType;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::MutableBuffer;
use goose_vector::Vector;
use internal_types::PageSlice;
use internal_types::RleStream;
pub use page_cursor::PendingDict;
use parquet::basic::Compression;
use parquet::basic::Encoding;
use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::file::properties::ReaderProperties;
use plain::attach_nulls_if_any;
use rle_bitpack::check_dict_id;
use sink::BufferedSink;
use sink::FixedLe;
use thrift_scan::FastPageScanner;
use thrift_scan::RawPageKind;

const MAX_NATIVE_PAGE_BYTES: usize = 256 * 1024 * 1024;

/// Row window and optional active-row selection passed to native Parquet column decoders.
#[derive(Clone, Copy)]
pub struct MorselWindow<'a> {
    pub start: usize,
    pub rows: usize,
    pub active: Option<&'a [u32]>,
}

pub enum CachedFilterCol {
    Dict {
        active_rows: Vec<u32>,
        dict_vec: Vector,
        dict_ids: Vec<u32>,
    },
    RawFixedDict {
        active_rows: Vec<u32>,
        raw_buf: Bytes,
        dict_ids: Vec<u32>,
    },
    Values {
        active_rows: Vec<u32>,
        vec: Vector,
    },
}

type FilteredColumn = Option<(Vec<u32>, Option<CachedFilterCol>)>;

/// Keep compact string and decimal dictionaries when their buffers fit in the
/// memory needed for the equivalent flat output.
fn take_dictionary(
    values: Vector,
    indices: impl std::ops::Deref<Target = [u32]> + Into<AlignedBuffer<u32>>,
    nulls: Option<Bitmap>,
) -> Vector {
    let flat_width = match &values {
        Vector::Flat(FlatVector::Utf8 { .. }) => size_of::<goose_vector::StringView>(),
        Vector::Flat(FlatVector::Decimal128 { .. }) => size_of::<i128>(),
        _ => 0,
    };
    if flat_width > 0
        && values.len() < indices.len()
        && let Vector::Flat(flat_vals) = &values
    {
        let mut bytes = indices.len().saturating_mul(size_of::<u32>());
        values.visit_allocations(&mut |_, size| bytes = bytes.saturating_add(size));
        if bytes <= indices.len().saturating_mul(flat_width) {
            return Vector::Dictionary(goose_vector::DictionaryVector {
                values: Arc::new(flat_vals.clone()),
                indices: indices.into(),
                nulls: nulls.filter(|bits| !bits.all_set()),
            });
        }
    }
    attach_nulls_if_any(values.take(&indices), nulls)
}

impl CachedFilterCol {
    /// Narrows cached filter-stage column values down to the final surviving `final_active` rows
    /// via sorted two-pointer merge, without re-reading Parquet data.
    pub fn narrow_to(self, final_active: &[u32], dt: &DataType) -> exn::Result<Vector, IoError> {
        if final_active.is_empty() {
            return Ok(Vector::new_null(dt.clone(), 0));
        }
        match self {
            CachedFilterCol::Dict {
                active_rows,
                dict_vec,
                dict_ids,
            } => {
                if dict_ids.len() != active_rows.len() {
                    return Err(exn::Exn::new(IoError::data_corruption(
                        "Cached Parquet dictionary IDs do not match row count",
                    )));
                }
                if active_rows == final_active {
                    for &id in &dict_ids {
                        check_dict_id(id, dict_vec.len())?;
                    }
                    return Ok(take_dictionary(dict_vec, dict_ids, None));
                }
                let mut gathered_ids = Vec::with_capacity(final_active.len());
                for_each_matched_active_row(&active_rows, final_active, |src_idx| {
                    let id = dict_ids[src_idx];
                    check_dict_id(id, dict_vec.len())?;
                    gathered_ids.push(id);
                    Ok(())
                })?;
                Ok(take_dictionary(dict_vec, gathered_ids, None))
            }
            CachedFilterCol::RawFixedDict {
                active_rows,
                raw_buf,
                dict_ids,
            } => narrow_raw_fixed_dict(&raw_buf, &active_rows, &dict_ids, final_active, dt),
            CachedFilterCol::Values { active_rows, vec } => {
                if vec.len() != active_rows.len() {
                    return Err(exn::Exn::new(IoError::data_corruption(
                        "Cached Parquet values do not match row count",
                    )));
                }
                if active_rows == final_active {
                    return Ok(vec);
                }
                // Direct fixed-width non-null gather avoids intermediate `positions: Vec<u32>` +
                // `take`.
                if let Some(fast) = narrow_flat_non_null(&vec, &active_rows, final_active, dt)? {
                    return Ok(fast);
                }
                let mut positions = Vec::with_capacity(final_active.len());
                for_each_matched_active_row(&active_rows, final_active, |src_idx| {
                    positions.push(src_idx as u32);
                    Ok(())
                })?;
                Ok(vec.take(&positions))
            }
        }
    }
}

fn for_each_matched_active_row(
    active_rows: &[u32],
    final_active: &[u32],
    mut on_match: impl FnMut(usize) -> exn::Result<(), IoError>,
) -> exn::Result<(), IoError> {
    let mut src_idx = 0usize;
    for &target in final_active {
        while src_idx < active_rows.len() && active_rows[src_idx] < target {
            src_idx += 1;
        }
        if active_rows.get(src_idx) != Some(&target) {
            return Err(exn::Exn::new(IoError::data_corruption(format!(
                "Row {target} is missing from cached Parquet values"
            ))));
        }
        on_match(src_idx)?;
        src_idx += 1;
    }
    Ok(())
}

fn narrow_flat_non_null(
    vec: &Vector,
    active_rows: &[u32],
    final_active: &[u32],
    dt: &DataType,
) -> exn::Result<Option<Vector>, IoError> {
    fn gather_slice<T: FixedLe>(
        src: &[T],
        active_rows: &[u32],
        final_active: &[u32],
        dt: &DataType,
    ) -> exn::Result<Vector, IoError> {
        let mut sink = BufferedSink::<T>::with_capacity(final_active.len());
        for_each_matched_active_row(active_rows, final_active, |src_idx| {
            sink.push(src[src_idx]);
            Ok(())
        })?;
        Ok(sink.finish(None, dt))
    }

    Ok(match vec {
        Vector::Flat(FlatVector::Int32 {
            values,
            nulls: None,
        })
        | Vector::Flat(FlatVector::Date32 {
            values,
            nulls: None,
        }) => Some(gather_slice(
            values.as_slice(),
            active_rows,
            final_active,
            dt,
        )?),
        Vector::Flat(FlatVector::Int64 {
            values,
            nulls: None,
        })
        | Vector::Flat(FlatVector::TimestampMicros {
            values,
            nulls: None,
        }) => Some(gather_slice(
            values.as_slice(),
            active_rows,
            final_active,
            dt,
        )?),
        Vector::Flat(FlatVector::Float32 {
            values,
            nulls: None,
        }) => Some(gather_slice(
            values.as_slice(),
            active_rows,
            final_active,
            dt,
        )?),
        Vector::Flat(FlatVector::Float64 {
            values,
            nulls: None,
        }) => Some(gather_slice(
            values.as_slice(),
            active_rows,
            final_active,
            dt,
        )?),
        _ => None,
    })
}

fn narrow_raw_fixed_dict(
    raw_buf: &[u8],
    active_rows: &[u32],
    dict_ids: &[u32],
    final_active: &[u32],
    dt: &DataType,
) -> exn::Result<Vector, IoError> {
    fn gather_typed<T: FixedLe>(
        raw_buf: &[u8],
        active_rows: &[u32],
        dict_ids: &[u32],
        final_active: &[u32],
        dt: &DataType,
    ) -> exn::Result<Vector, IoError> {
        if dict_ids.len() != active_rows.len() {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Cached Parquet dictionary IDs do not match row count",
            )));
        }
        let dict_len = raw_buf.len() / T::SIZE;
        let mut sink = BufferedSink::<T>::with_capacity(final_active.len());
        if active_rows == final_active {
            for &id in dict_ids {
                sink.push(T::read_at(raw_buf, check_dict_id(id, dict_len)?));
            }
        } else {
            for_each_matched_active_row(active_rows, final_active, |src_idx| {
                sink.push(T::read_at(
                    raw_buf,
                    check_dict_id(dict_ids[src_idx], dict_len)?,
                ));
                Ok(())
            })?;
        }
        Ok(sink.finish(None, dt))
    }

    match dt {
        DataType::Int32 | DataType::Date32 => {
            gather_typed::<i32>(raw_buf, active_rows, dict_ids, final_active, dt)
        }
        DataType::Int64 | DataType::TimestampMicros => {
            gather_typed::<i64>(raw_buf, active_rows, dict_ids, final_active, dt)
        }
        DataType::Float32 => gather_typed::<f32>(raw_buf, active_rows, dict_ids, final_active, dt),
        DataType::Float64 => gather_typed::<f64>(raw_buf, active_rows, dict_ids, final_active, dt),
        other => Err(exn::Exn::new(IoError::data_corruption(format!(
            "Unsupported RawFixedDict type {other:?}"
        )))),
    }
}

#[inline]
fn shared_reader_properties() -> Arc<ReaderProperties> {
    static PROPS: OnceLock<Arc<ReaderProperties>> = OnceLock::new();
    Arc::clone(PROPS.get_or_init(|| Arc::new(ReaderProperties::builder().build())))
}

// ============================================================================
// Thread-local reusable scratch buffers (eliminates per-morsel heap churn)
// ============================================================================

const MAX_SCRATCH_U32_CAP: usize = 512 * 1024;
const MAX_SCRATCH_U64_CAP: usize = 64 * 1024;
const MAX_SCRATCH_BYTE_CAP: usize = 16 * 1024 * 1024;

#[derive(Default)]
struct DecoderScratch {
    rle_buf: Vec<u32>,
    val_idx_scratch: Vec<u32>,
    dict_pass_words: Vec<u64>,
    /// Reusable high-water-mark initialized data-page decompression buffer
    /// (eliminates per-page large-heap malloc/free/__bzero contention across threads).
    page_buf: Vec<u8>,
    plain_buf: Vec<u8>,
    /// Reusable high-water-mark initialized dictionary-page decompression buffer.
    dict_buf: Vec<u8>,
}

thread_local! {
    static DECODER_SCRATCH: RefCell<Option<(DecoderScratch, goose_vector::RetainedBuffer)>> = const { RefCell::new(None) };
}

struct ScratchGuard(DecoderScratch, Option<goose_vector::ContainerMemory>);

impl ScratchGuard {
    fn acquire(memory: Option<goose_vector::ContainerMemory>) -> Self {
        let s = DECODER_SCRATCH.with(|cell| {
            if let Ok(mut b) = cell.try_borrow_mut() {
                b.take().map(|(scratch, _)| scratch).unwrap_or_default()
            } else {
                DecoderScratch::default()
            }
        });
        Self(s, memory)
    }
}

impl Drop for ScratchGuard {
    fn drop(&mut self) {
        let mut s = std::mem::take(&mut self.0);
        if s.rle_buf.capacity() > MAX_SCRATCH_U32_CAP {
            s.rle_buf = Vec::new();
        }
        if s.val_idx_scratch.capacity() > MAX_SCRATCH_U32_CAP {
            s.val_idx_scratch = Vec::new();
        }
        if s.dict_pass_words.capacity() > MAX_SCRATCH_U64_CAP {
            s.dict_pass_words = Vec::new();
        }
        if s.page_buf.capacity() > MAX_SCRATCH_BYTE_CAP {
            s.page_buf = Vec::new();
        }
        if s.plain_buf.capacity() > MAX_SCRATCH_BYTE_CAP {
            s.plain_buf = Vec::new();
        }
        if s.dict_buf.capacity() > MAX_SCRATCH_BYTE_CAP {
            s.dict_buf = Vec::new();
        }
        let _ = DECODER_SCRATCH.try_with(|cell| {
            if let Ok(mut b) = cell.try_borrow_mut() {
                let bytes = (s.rle_buf.capacity() + s.val_idx_scratch.capacity()) * 4
                    + s.dict_pass_words.capacity() * 8
                    + s.page_buf.capacity()
                    + s.plain_buf.capacity()
                    + s.dict_buf.capacity();
                if let Some(charge) =
                    goose_vector::ContainerMemory::try_retain_buffer(self.1.take(), bytes)
                {
                    *b = Some((s, charge));
                }
            }
        });
    }
}

// ============================================================================
// Column capabilities & bounded native decode helpers
// ============================================================================

#[inline]
pub fn supports_native_col(rg_meta: &RowGroupMetaData, col_idx: usize, dt: &DataType) -> bool {
    let col_meta = rg_meta.column(col_idx);
    if !matches!(
        col_meta.compression(),
        Compression::UNCOMPRESSED
            | Compression::SNAPPY
            | Compression::LZ4_RAW
            | Compression::ZSTD(_)
    ) {
        return false;
    }
    if !col_meta
        .encodings()
        .all(|enc| packed::supported(enc, col_meta.column_type()))
    {
        return false;
    }
    let descr = col_meta.column_descr();
    if descr.max_rep_level() != 0 || descr.max_def_level() > 1 {
        return false;
    }
    let Ok(mapped_dt) = crate::schema::map_parquet_type(descr) else {
        return false;
    };
    if mapped_dt != *dt {
        return false;
    }
    if matches!(crate::schema::scalar_encoding(descr), Ok(Some(_))) {
        return true;
    }
    matches!(
        (dt, descr.physical_type()),
        (
            DataType::Decimal(..),
            PhysicalType::INT32 | PhysicalType::INT64 | PhysicalType::FIXED_LEN_BYTE_ARRAY
        ) | (DataType::Boolean, PhysicalType::BOOLEAN)
            | (DataType::Int32 | DataType::Date32, PhysicalType::INT32)
            | (
                DataType::Int64 | DataType::TimestampMicros,
                PhysicalType::INT64
            )
            | (DataType::Float32, PhysicalType::FLOAT)
            | (DataType::Float64, PhysicalType::DOUBLE)
            | (
                DataType::Int8
                    | DataType::Int16
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32,
                PhysicalType::INT32
            )
            | (DataType::UInt64, PhysicalType::INT64)
            | (
                DataType::Binary,
                PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY
            )
            | (DataType::Utf8, PhysicalType::BYTE_ARRAY)
    )
}

fn parquet_integer_storage(dt: &DataType) -> Option<DataType> {
    match dt {
        DataType::Int8
        | DataType::Int16
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32 => Some(DataType::Int32),
        DataType::UInt64 => Some(DataType::Int64),
        _ => None,
    }
}

fn decode_parquet_integer(vector: Vector, dt: &DataType) -> exn::Result<Vector, IoError> {
    let flat = vector.try_to_flat().map_err(crate::from_vector)?;
    Ok(Vector::Flat(match (dt, flat) {
        (DataType::UInt32, FlatVector::Int32 { values, nulls }) => {
            let mut out = MutableBuffer::with_capacity(values.len());
            for &value in values.iter() {
                out.push(value as u32);
            }
            FlatVector::UInt32 {
                values: out.freeze(),
                nulls,
            }
        }
        (DataType::UInt64, FlatVector::Int64 { values, nulls }) => {
            let mut out = MutableBuffer::with_capacity(values.len());
            for &value in values.iter() {
                out.push(value as u64);
            }
            FlatVector::UInt64 {
                values: out.freeze(),
                nulls,
            }
        }
        (dt, flat @ FlatVector::Int32 { .. }) => {
            goose_function::cast_vector(&Vector::Flat(flat), dt)
                .map_err(|_| {
                    IoError::data_corruption("Parquet narrow integer exceeds its declared width")
                })?
                .try_to_flat()
                .map_err(crate::from_vector)?
        }
        _ => exn::bail!(IoError::data_corruption(
            "Unexpected Parquet integer storage vector"
        )),
    }))
}

#[inline]
fn fixed_elem_size(dt: &DataType) -> usize {
    match dt {
        DataType::Int32 | DataType::Date32 | DataType::Float32 => 4,
        DataType::Int64 | DataType::TimestampMicros | DataType::Float64 => 8,
        _ => 0,
    }
}

/// Inspect encoded page sizes and row counts before choosing a bounded native
/// gather. A long RLE run can expand to a page of u32 IDs or definition
/// levels even when the on-disk page is only a few bytes.
pub fn window_decode_bounds(
    bytes: &[u8],
    dt: &DataType,
    scratch_budget: usize,
) -> Option<(usize, usize)> {
    let mut pages = FastPageScanner::new(bytes);
    let mut dictionary = 0usize;
    let mut max_string = 0;
    while let Some(page) = pages.next_page().ok()? {
        let (count, encoding) = match page.kind {
            RawPageKind::Dictionary { num_values } => {
                dictionary = num_values
                    .checked_mul(dt.nominal_byte_width())?
                    .checked_add(page.uncompressed_size)?;
                if dictionary > scratch_budget {
                    return None;
                }
                if *dt == DataType::Utf8 {
                    max_string = page
                        .uncompressed_size
                        .checked_sub(num_values.checked_mul(4)?)?;
                }
                continue;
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
            } => (num_values, encoding),
            RawPageKind::Index => continue,
        };
        let encoded_dict = matches!(
            encoding,
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        );
        if *dt == DataType::Utf8 && (!encoded_dict || dictionary == 0) {
            return None;
        }
        // Definition levels and dictionary IDs are decoded into u32 buffers;
        // allow another byte per row for validity and word offsets.
        let mut width = 2 * size_of::<u32>() + 1;
        if !encoded_dict && !matches!(dt, DataType::Decimal(..)) {
            width += 2 * dt.nominal_byte_width();
        }
        let needed = count
            .checked_mul(width)?
            .checked_add(page.uncompressed_size)?
            .checked_add(dictionary)?;
        if needed > scratch_budget {
            return None;
        }
    }
    Some((dictionary, max_string))
}

#[inline]
pub fn is_all_dictionary_encoded(col_meta: &ColumnChunkMetaData) -> bool {
    if col_meta.dictionary_page_offset().is_none() {
        return false;
    }
    let is_dict = |encoding| {
        matches!(
            encoding,
            Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY
        )
    };
    if let Some(mask) = col_meta.page_encoding_stats_mask() {
        return mask.is_only(Encoding::RLE_DICTIONARY) || mask.is_only(Encoding::PLAIN_DICTIONARY);
    }
    let Some(stats) = col_meta.page_encoding_stats() else {
        return false;
    };
    let mut seen_data = false;
    for entry in stats {
        if matches!(
            entry.page_type,
            parquet::basic::PageType::DATA_PAGE | parquet::basic::PageType::DATA_PAGE_V2
        ) {
            if !is_dict(entry.encoding) {
                return false;
            }
            seen_data = true;
        }
    }
    seen_data
}
