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

use exn::Result;
use goose_format::fsst::FsstTable;
use goose_format::paged::DecodedPageOffsets;
use goose_format::paged::PAGE_ROWS;
use goose_format::paged::PageDecompressor;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageEntry;
use goose_format::paged::StripeDecomp;
use goose_format::paged::SubBlockEntry;
use goose_format::paged::low_bits_mask;
use goose_format::paged::read_packed_bits;
use goose_format::paged::read_varint_u32;
use goose_format::paged::unpack_bits_with;
use goose_format::paged::unpack_u64_lanes;
use goose_format::paged::unpack_u64_selected;
use goose_format::paged::zigzag_decode;
use goose_format::schema::PhysicalType;
use goose_format::schema::nanos_i128_to_micros;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::compile_early_predicates;
use goose_function::predicate::eval_compiled_early_predicates;
use goose_function::predicate::eval_early_predicates;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::VariantRef;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::ConstantVector;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::bitpack::bitmap_from_le_bytes;
use crate::goose_db::codec::bitpack::bitmap_from_validity_mask;
use crate::goose_db::codec::bitpack::decode_alp_f32_selected;
use crate::goose_db::codec::bitpack::decode_alp_f32_to_buffer;
use crate::goose_db::codec::bitpack::decode_alp_f64_selected;
use crate::goose_db::codec::bitpack::decode_alp_f64_to_buffer;
use crate::goose_db::codec::bitpack::decode_null_header;
use crate::goose_db::codec::bitpack::decode_null_header_selected;
use crate::goose_db::codec::decode_bytes::SharedDict;
use crate::goose_db::codec::decode_bytes::decode_dict_codes;
use crate::goose_db::codec::decode_bytes::decode_dict_codes_selected;
use crate::goose_db::codec::decode_bytes::decode_plain_bytes_owned;
use crate::goose_db::codec::decode_bytes::decode_plain_bytes_selected_to_vector;
use crate::goose_db::codec::decode_bytes::decode_plain_bytes_to_vector;
use crate::goose_db::codec::decode_bytes::decode_plain_variant_selected_to_vector;
use crate::goose_db::codec::decode_bytes::decode_plain_variant_to_vector;
use crate::goose_db::codec::decode_bytes::materialize_dict_vector;
use crate::goose_db::codec::decode_bytes::select_dict_codes;
use crate::goose_db::codec::error::FormatResultExt as _;
use crate::goose_db::codec::fsst::FsstPageRef;
use crate::goose_db::codec::fsst::decode_utf8_fsst_selected_to_vector;
use crate::goose_db::codec::fsst::decode_utf8_fsst_to_vector;
use crate::goose_db::codec::fsst::eval_fsst_eq_page;
use crate::goose_db::codec::fsst::eval_fsst_like_page;
use crate::goose_db::codec::fsst::eval_fsst_prefix_page;
use crate::goose_db::codec::fsst::literal_like_prefix;
use crate::goose_db::codec::int_like::IntLikeFill;
use crate::goose_db::codec::int_like::IntLikeKind;
use crate::goose_db::codec::offsets::DecodedPageOffsetsExt as _;
use crate::goose_db::codec::offsets::predicates_supported_by_offsets;
use crate::goose_db::codec::pfor::decode_pfor_selected;
use crate::goose_db::codec::pfor::decode_pfor_to_vector;
use crate::goose_db::codec::pfor::eval_pfor_predicates;
use crate::goose_db::codec::pfor::pfor_supports_predicate;
use crate::goose_db::codec::skip_index::predicates_reject_nulls;

pub(crate) fn check_packed_bytes(
    body_len: usize,
    header_len: usize,
    count: usize,
    bw: u8,
) -> Result<(), IoError> {
    let packed_bytes = count
        .checked_mul(usize::from(bw))
        .ok_or_else(|| IoError::data_corruption("Bit-packed bit count overflow"))?
        .div_ceil(8);
    let required = header_len
        .checked_add(packed_bytes)
        .ok_or_else(|| IoError::data_corruption("Bit-packed byte length overflow"))?;
    if body_len < required {
        exn::bail!(IoError::data_corruption(
            "Truncated bit-packed page payload"
        ));
    }
    Ok(())
}

/// Splits a `ForBitPack` body into `(min_v, bw, packed deltas)` after checking that the deltas
/// of `num_rows` rows are present.
pub(crate) fn for_bitpack_header(
    body: &[u8],
    num_rows: usize,
) -> Result<(i64, u8, &[u8]), IoError> {
    if body.len() < 9 {
        exn::bail!(IoError::data_corruption("Truncated FOR page header"));
    }
    let min_v = i64::from_le_bytes(body[0..8].try_into().unwrap());
    let bw = body[8];
    if bw > 64 {
        exn::bail!(IoError::data_corruption("Invalid FOR bit width"));
    }
    check_packed_bytes(body.len(), 9, num_rows, bw)?;
    Ok((min_v, bw, &body[9..]))
}

/// `ForBitPack` values `min_v + delta` of every row, or only of `rows`, decoded straight into
/// the output buffer.
pub(crate) struct ForBitPackValues<'a> {
    pub(crate) min_v: i64,
    pub(crate) bw: u8,
    pub(crate) packed: &'a [u8],
    pub(crate) rows: Option<&'a [u32]>,
}

impl IntLikeFill for ForBitPackValues<'_> {
    fn fill<T: Copy>(&self, out: &mut [T], conv: impl Fn(i64) -> T + Copy) -> Result<(), IoError> {
        let value = |d: u64| conv((self.min_v as u64).wrapping_add(d) as i64);
        match self.rows {
            None => unpack_bits_with(self.packed, out.len(), self.bw, |i, d| out[i] = value(d)),
            Some(rows) => {
                let mask = low_bits_mask(self.bw);
                let bw = usize::from(self.bw);
                for (slot, &row) in out.iter_mut().zip(rows) {
                    *slot = value(read_packed_bits(self.packed, row as usize * bw, mask));
                }
            }
        }
        Ok(())
    }
}

/// The integer family of a column, when its pages store `i64` values.
fn int_like_kind(field: &Field, physical_type: PhysicalType) -> Option<IntLikeKind> {
    match &field.data_type {
        DataType::Decimal(p, s) if physical_type == PhysicalType::Int64 => {
            Some(IntLikeKind::NarrowDecimal(*p, *s))
        }
        DataType::TimestampMicros if physical_type == PhysicalType::Int128 => None,
        dt => IntLikeKind::from_data_type(dt),
    }
}

fn decode_i64_for_to_vec(
    body: &[u8],
    num_rows: usize,
    tmp: &mut Vec<u64>,
    out: &mut Vec<i64>,
) -> Result<(), IoError> {
    let (min_v, bw, packed) = for_bitpack_header(body, num_rows)?;
    unpack_u64_lanes(packed, num_rows, bw, tmp);
    out.clear();
    out.extend(tmp.iter().map(|&d| (min_v as u64).wrapping_add(d) as i64));
    Ok(())
}

fn decode_i64_delta_to_vec(
    body: &[u8],
    num_rows: usize,
    tmp: &mut Vec<u64>,
    out: &mut Vec<i64>,
) -> Result<(), IoError> {
    out.clear();
    if num_rows == 0 {
        return Ok(());
    }
    if body.len() < 9 {
        exn::bail!(IoError::data_corruption("Truncated Delta page header"));
    }
    let first = i64::from_le_bytes(body[0..8].try_into().unwrap());
    let bw = body[8];
    if bw > 64 {
        exn::bail!(IoError::data_corruption("Invalid Delta bit width"));
    }
    check_packed_bytes(body.len(), 9, num_rows - 1, bw)?;
    unpack_u64_lanes(&body[9..], num_rows - 1, bw, tmp);
    out.reserve(num_rows);
    out.push(first);
    let mut cur = first;
    out.extend(tmp.iter().map(|&z| {
        cur = cur.wrapping_add(zigzag_decode(z));
        cur
    }));
    Ok(())
}

fn decode_i64_rle_to_vec(
    body: &[u8],
    num_rows: usize,
    tmp: &mut Vec<u64>,
    out: &mut Vec<i64>,
) -> Result<(), IoError> {
    out.clear();
    if body.len() < 4 {
        exn::bail!(IoError::data_corruption("Truncated RLE page header"));
    }
    let nruns = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
    if nruns == 0 {
        if num_rows != 0 {
            exn::bail!(IoError::data_corruption("Zero RLE runs for non-empty page"));
        }
        return Ok(());
    }
    if nruns > num_rows {
        exn::bail!(IoError::data_corruption(
            "RLE run count exceeds page row count"
        ));
    }
    if body.len() < 8 {
        exn::bail!(IoError::data_corruption("Truncated RLE value length"));
    }
    let vlen = u32::from_le_bytes(body[4..8].try_into().unwrap()) as usize;
    let vend = 8usize
        .checked_add(vlen)
        .filter(|&e| e <= body.len())
        .ok_or_else(|| IoError::data_corruption("Truncated RLE run values"))?;
    let mut run_vals = Vec::with_capacity(nruns);
    decode_i64_for_to_vec(&body[8..vend], nruns, tmp, &mut run_vals)?;
    out.reserve(num_rows);
    let mut pos = vend;
    for &v in &run_vals {
        let cnt = read_varint_u32(body, &mut pos).into_io()? as usize + 1;
        if out.len().saturating_add(cnt) > num_rows {
            exn::bail!(IoError::data_corruption("RLE run lengths exceed page rows"));
        }
        out.resize(out.len() + cnt, v);
    }
    if out.len() != num_rows {
        exn::bail!(IoError::data_corruption("RLE decoded row count mismatch"));
    }
    Ok(())
}

pub struct PageDecodeScratch {
    pub tmp_u64: Vec<u64>,
    pub tmp_i64: Vec<i64>,
    pub fsst_slab: Vec<u8>,
    pub fsst_spans: Vec<(usize, usize, usize)>,
}

impl Default for PageDecodeScratch {
    fn default() -> Self {
        Self::new()
    }
}

impl PageDecodeScratch {
    pub fn new() -> Self {
        Self {
            tmp_u64: Vec::with_capacity(PAGE_ROWS),
            tmp_i64: Vec::with_capacity(PAGE_ROWS),
            fsst_slab: Vec::new(),
            fsst_spans: Vec::with_capacity(PAGE_ROWS),
        }
    }
}

/// Column schema and stripe-level sidecars shared across every page decode of a column chunk.
#[derive(Clone, Copy)]
pub struct ColumnDecodeContext<'a> {
    pub field: &'a Field,
    pub physical_type: PhysicalType,
    /// Emit a narrow `Int64`-backed `Decimal` column as `Int64` coefficients instead of
    /// `Decimal128`.
    pub emit_narrow_i64: bool,
    pub dict: Option<&'a SharedDict>,
    pub fsst: Option<&'a FsstTable>,
    pub page_offsets: Option<&'a DecodedPageOffsets>,
}

impl ColumnDecodeContext<'_> {
    #[inline]
    fn is_narrow_decimal(&self) -> bool {
        matches!(self.field.data_type, DataType::Decimal(..))
            && self.physical_type == PhysicalType::Int64
    }
}

/// Per-page predicate evaluation inputs bundled for [`eval_page_predicates`].
#[derive(Clone, Copy)]
pub struct PagePredicates<'a> {
    pub preds: &'a [EarlyPredicate],
    pub dict_match_mask: Option<&'a [bool]>,
    pub initial_active: Option<&'a SelectivityVector>,
    pub need_output_vector: bool,
}

/// Decodes a single compressed sub-block from a `PageEncoding::SubBlocks` page.
pub fn decode_sub_block_raw(
    compressed: &[u8],
    sb: &SubBlockEntry,
    field: &Field,
    page_offsets: Option<(&DecodedPageOffsets, usize)>,
    decomp: &mut PageDecompressor,
    decomp_ctx: &mut StripeDecomp,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    if !matches!(
        field.data_type,
        DataType::Utf8 | DataType::Binary | DataType::Variant
    ) {
        exn::bail!(IoError::data_corruption(
            "SubBlocks page on non-bytes column"
        ));
    }
    if crc32fast::hash(compressed) != sb.crc32 {
        exn::bail!(IoError::data_corruption(
            "Goose sub-block checksum mismatch"
        ));
    }
    let raw = decomp
        .decompress_owned(
            compressed,
            sb.uncompressed_len as usize,
            sb.codec,
            decomp_ctx,
        )
        .into_io()?;
    if let Some((po, row_start)) = page_offsets {
        po.decode_sub_block_payload_owned(raw, row_start, sb.num_rows as usize)
    } else {
        decode_plain_bytes_owned(raw, sb.num_rows as usize, &field.data_type, scratch)
    }
}

/// Decodes a whole `PageEncoding::SubBlocks` page from its stored (compressed) bytes. Each
/// sub-block is decompressed with the column's decompressor, so a Zstd dictionary applies,
/// and with the caller's pooled [`StripeDecomp`] state.
pub fn decode_sub_blocks(
    raw: &[u8],
    entry: &PageEntry,
    field: &Field,
    page_offsets: Option<&DecodedPageOffsets>,
    decomp: &mut PageDecompressor,
    decomp_ctx: &mut StripeDecomp,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let sub_blocks = entry.sub_blocks();
    let mut parts = Vec::with_capacity(sub_blocks.len());
    let mut row_start = 0usize;
    for sb in sub_blocks {
        let start = sb.rel_offset as usize;
        let end = start
            .checked_add(sb.compressed_len as usize)
            .filter(|&e| e <= raw.len())
            .ok_or_else(|| IoError::data_corruption("Truncated Goose sub-block payload"))?;
        parts.push(decode_sub_block_raw(
            &raw[start..end],
            sb,
            field,
            page_offsets.map(|po| (po, row_start)),
            decomp,
            decomp_ctx,
            scratch,
        )?);
        row_start = row_start.saturating_add(sb.num_rows as usize);
    }
    if parts.len() == 1 {
        Ok(parts.pop().unwrap())
    } else {
        let refs: Vec<&Vector> = parts.iter().collect();
        Vector::concat(&field.data_type, &refs).map_err(IoError::from_vector)
    }
}

/// Gathers `W`-byte values from `ByteStreamSplit` lanes, either every row or only `active_rows`.
/// Each value is read directly from its lanes, so a selective decode costs O(1) per row.
fn gather_byte_stream_split<T: Copy + Default + Send + Sync + 'static, const W: usize>(
    lanes: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    decode: impl Fn([u8; W]) -> T,
) -> Result<MutableBuffer<T>, IoError> {
    if num_rows.checked_mul(W) != Some(lanes.len()) {
        exn::bail!(IoError::data_corruption(
            "Invalid Goose ByteStreamSplit page length"
        ));
    }
    let value = |row: usize| decode(std::array::from_fn(|lane| lanes[lane * num_rows + row]));
    let mut out = MutableBuffer::with_capacity(active_rows.map_or(num_rows, <[u32]>::len));
    match active_rows {
        Some(rows) => {
            for &row in rows {
                out.push(value(row as usize));
            }
        }
        None => {
            for row in 0..num_rows {
                out.push(value(row));
            }
        }
    }
    Ok(out)
}

/// Decodes a `ByteStreamSplit` page body. Lane width follows the on-disk element width: 4 bytes
/// for `Float32`, 8 bytes for `Int64`, `UInt64`, and `Float64` (including narrow integers, dates,
/// narrow timestamps, and `Decimal(p <= 18)`), and 16 bytes for `Int128` wide decimals and wide
/// timestamps.
pub fn decode_byte_stream_split(
    body: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    data_type: &DataType,
    int_kind: Option<IntLikeKind>,
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    if let Some(kind) = int_kind {
        let vals = gather_byte_stream_split(body, num_rows, active_rows, i64::from_le_bytes)?;
        return Ok(kind.vector_from_i64(&vals, nulls));
    }
    let flat = match data_type {
        DataType::UInt64 => FlatVector::UInt64 {
            values: gather_byte_stream_split(body, num_rows, active_rows, u64::from_le_bytes)?
                .freeze(),
            nulls,
        },
        DataType::Float64 => FlatVector::Float64 {
            values: gather_byte_stream_split(body, num_rows, active_rows, f64::from_le_bytes)?
                .freeze(),
            nulls,
        },
        DataType::Float32 => FlatVector::Float32 {
            values: gather_byte_stream_split(body, num_rows, active_rows, f32::from_le_bytes)?
                .freeze(),
            nulls,
        },
        DataType::Decimal(precision, scale) => FlatVector::Decimal128 {
            values: gather_byte_stream_split(body, num_rows, active_rows, i128::from_le_bytes)?
                .freeze(),
            precision: *precision,
            scale: *scale,
            nulls,
        },
        DataType::TimestampMicros => {
            let nanos = gather_byte_stream_split(body, num_rows, active_rows, i128::from_le_bytes)?;
            let mut values = MutableBuffer::<i64>::with_capacity(nanos.len());
            for (idx, &ns) in nanos.iter().enumerate() {
                if nulls.as_ref().is_none_or(|b| b.is_set(idx)) {
                    values.push(nanos_i128_to_micros(ns).into_io()?);
                } else {
                    values.push(0);
                }
            }
            FlatVector::TimestampMicros {
                values: values.freeze(),
                nulls,
            }
        }
        _ => exn::bail!(IoError::data_corruption(
            "ByteStreamSplit page on unsupported type"
        )),
    };
    Ok(Vector::Flat(flat))
}

fn const_or_flat_primitive<T: Copy + Default + Send + Sync + 'static>(
    val: T,
    out_rows: usize,
    nulls: Option<Bitmap>,
    scalar: impl FnOnce(T) -> ScalarValue,
    flat: impl FnOnce(goose_vector::AlignedBuffer<T>, Option<Bitmap>) -> FlatVector,
) -> Vector {
    if nulls.is_none() {
        Vector::Constant(ConstantVector::new(scalar(val), out_rows))
    } else {
        let mut b = MutableBuffer::<T>::with_capacity(out_rows);
        b.resize(out_rows, val);
        Vector::Flat(flat(b.freeze(), nulls))
    }
}

fn read_const_bytes<'a>(body: &'a [u8], label: &str) -> Result<&'a [u8], IoError> {
    if body.len() < 4 {
        exn::bail!(IoError::data_corruption(format!(
            "Truncated Constant {label} page"
        )));
    }
    let slen = u32::from_le_bytes(body[0..4].try_into().unwrap()) as usize;
    if 4usize.checked_add(slen).is_none_or(|end| end > body.len()) {
        exn::bail!(IoError::data_corruption(format!(
            "Truncated Constant {label} payload"
        )));
    }
    Ok(&body[4..4 + slen])
}

fn decode_constant_page(
    body: &[u8],
    out_rows: usize,
    data_type: &DataType,
    int_kind: Option<IntLikeKind>,
    nulls: Option<Bitmap>,
    tmp_i64: &mut Vec<i64>,
) -> Result<Vector, IoError> {
    if let Some(kind) = int_kind {
        let Some((chunk, _)) = body.split_first_chunk::<8>() else {
            exn::bail!(IoError::data_corruption("Truncated Constant int page"));
        };
        let v = i64::from_le_bytes(*chunk);
        if nulls.is_none() {
            return Ok(Vector::Constant(ConstantVector::new(
                kind.to_scalar(v),
                out_rows,
            )));
        }
        tmp_i64.clear();
        tmp_i64.resize(out_rows, v);
        return Ok(kind.vector_from_i64(tmp_i64, nulls));
    }
    match data_type {
        DataType::Decimal(p, s) => {
            let Some((chunk, _)) = body.split_first_chunk::<16>() else {
                exn::bail!(IoError::data_corruption("Truncated Constant Decimal page"));
            };
            let v = i128::from_le_bytes(*chunk);
            Ok(const_or_flat_primitive(
                v,
                out_rows,
                nulls,
                |v| ScalarValue::Decimal128(v, *p, *s),
                |values, nulls| FlatVector::Decimal128 {
                    values,
                    precision: *p,
                    scale: *s,
                    nulls,
                },
            ))
        }
        DataType::UInt64 => {
            let Some((chunk, _)) = body.split_first_chunk::<8>() else {
                exn::bail!(IoError::data_corruption("Truncated Constant UInt64 page"));
            };
            let v = u64::from_le_bytes(*chunk);
            Ok(const_or_flat_primitive(
                v,
                out_rows,
                nulls,
                ScalarValue::UInt64,
                |values, nulls| FlatVector::UInt64 { values, nulls },
            ))
        }
        DataType::TimestampMicros => {
            let Some((chunk, _)) = body.split_first_chunk::<16>() else {
                exn::bail!(IoError::data_corruption(
                    "Truncated Constant wide Timestamp page"
                ));
            };
            let v = nanos_i128_to_micros(i128::from_le_bytes(*chunk)).into_io()?;
            Ok(const_or_flat_primitive(
                v,
                out_rows,
                nulls,
                ScalarValue::TimestampMicros,
                |values, nulls| FlatVector::TimestampMicros { values, nulls },
            ))
        }
        DataType::Float32 => {
            let Some((chunk, _)) = body.split_first_chunk::<4>() else {
                exn::bail!(IoError::data_corruption("Truncated Constant Float32 page"));
            };
            let v = f32::from_bits(u32::from_le_bytes(*chunk));
            Ok(const_or_flat_primitive(
                v,
                out_rows,
                nulls,
                ScalarValue::Float32,
                |values, nulls| FlatVector::Float32 { values, nulls },
            ))
        }
        DataType::Float64 => {
            let Some((chunk, _)) = body.split_first_chunk::<8>() else {
                exn::bail!(IoError::data_corruption("Truncated Constant Float64 page"));
            };
            let v = f64::from_bits(u64::from_le_bytes(*chunk));
            Ok(const_or_flat_primitive(
                v,
                out_rows,
                nulls,
                ScalarValue::Float64,
                |values, nulls| FlatVector::Float64 { values, nulls },
            ))
        }
        DataType::Boolean => {
            let Some(&b) = body.first() else {
                exn::bail!(IoError::data_corruption("Truncated Constant Bool page"));
            };
            let v = b != 0;
            if nulls.is_none() {
                Ok(Vector::Constant(ConstantVector::new(
                    ScalarValue::Boolean(v),
                    out_rows,
                )))
            } else {
                let bm = if v {
                    Bitmap::new_all_set(out_rows)
                } else {
                    Bitmap::new_all_unset(out_rows)
                };
                Ok(Vector::Flat(FlatVector::Boolean { values: bm, nulls }))
            }
        }
        DataType::Utf8 => {
            let raw_bytes = read_const_bytes(body, "Utf8")?;
            let s = std::str::from_utf8(raw_bytes)
                .map_err(|_| IoError::data_corruption("Invalid UTF-8 in Constant page"))?;
            if let Some(bm) = &nulls {
                let mut b = StringViewBuilder::with_capacity(out_rows);
                for i in 0..out_rows {
                    if bm.is_set(i) {
                        b.try_append_str(s).map_err(IoError::from_vector)?;
                    } else {
                        b.append_null();
                    }
                }
                Ok(Vector::Flat(b.finish()))
            } else {
                Ok(Vector::Constant(ConstantVector::new(
                    ScalarValue::Utf8(s.to_owned()),
                    out_rows,
                )))
            }
        }
        DataType::Binary => {
            let bytes = read_const_bytes(body, "Binary")?;
            if let Some(bm) = &nulls {
                let mut b = BinaryViewBuilder::with_capacity(out_rows);
                for i in 0..out_rows {
                    if bm.is_set(i) {
                        b.try_append(bytes).map_err(IoError::from_vector)?;
                    } else {
                        b.append_null();
                    }
                }
                Ok(Vector::Flat(b.finish()))
            } else {
                Ok(Vector::Constant(ConstantVector::new(
                    ScalarValue::Binary(bytes.to_vec()),
                    out_rows,
                )))
            }
        }
        DataType::Variant => {
            let bytes = read_const_bytes(body, "Variant")?;
            let v = VariantRef::from_bytes(bytes)
                .map_err(|_| IoError::data_corruption("Invalid Variant in Constant page"))?;
            if let Some(bm) = &nulls {
                let mut b = VariantVectorBuilder::with_capacity_and_bytes(out_rows, 0);
                for i in 0..out_rows {
                    if bm.is_set(i) {
                        b.try_append_variant(v).map_err(IoError::from_vector)?;
                    } else {
                        b.append_null();
                    }
                }
                Ok(Vector::Flat(b.finish()))
            } else {
                Ok(Vector::Constant(ConstantVector::new(
                    ScalarValue::Variant(v.to_owned()),
                    out_rows,
                )))
            }
        }
        _ => exn::bail!(IoError::data_corruption("Unsupported Constant page type")),
    }
}

fn decode_plain_fixed<T: Copy + Default + Send + Sync + 'static, const W: usize>(
    body: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    err_msg: &str,
    decode: impl Fn([u8; W]) -> T,
) -> Result<goose_vector::AlignedBuffer<T>, IoError> {
    let needed = num_rows
        .checked_mul(W)
        .filter(|&n| n <= body.len())
        .ok_or_else(|| IoError::data_corruption(err_msg))?;
    let chunks = body[..needed].as_chunks::<W>().0;
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    let mut b = MutableBuffer::<T>::with_capacity(out_rows);
    b.resize(out_rows, T::default());
    match active_rows {
        None => {
            for (dst, chunk) in b.iter_mut().zip(chunks) {
                *dst = decode(*chunk);
            }
        }
        Some(rows) => {
            for (dst, &r) in b.iter_mut().zip(rows) {
                *dst = decode(chunks[r as usize]);
            }
        }
    }
    Ok(b.freeze())
}

fn decode_plain_page(
    body: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
    data_type: &DataType,
    int_kind: Option<IntLikeKind>,
    nulls: Option<Bitmap>,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    if let Some(kind) = int_kind {
        let needed = num_rows
            .checked_mul(8)
            .filter(|&n| n <= body.len())
            .ok_or_else(|| IoError::data_corruption("Truncated Plain int page"))?;
        let chunks = body[..needed].as_chunks::<8>().0;
        scratch.tmp_i64.clear();
        match active_rows {
            None => scratch
                .tmp_i64
                .extend(chunks.iter().map(|&c| i64::from_le_bytes(c))),
            Some(rows) => {
                scratch.tmp_i64.reserve(rows.len());
                for &r in rows {
                    scratch.tmp_i64.push(i64::from_le_bytes(chunks[r as usize]));
                }
            }
        }
        return Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls));
    }
    match data_type {
        DataType::Decimal(p, s) => Ok(Vector::Flat(FlatVector::Decimal128 {
            values: decode_plain_fixed::<i128, 16>(
                body,
                num_rows,
                active_rows,
                "Truncated Plain Decimal page",
                i128::from_le_bytes,
            )?,
            precision: *p,
            scale: *s,
            nulls,
        })),
        DataType::TimestampMicros => {
            let nanos = decode_plain_fixed::<i128, 16>(
                body,
                num_rows,
                active_rows,
                "Truncated Plain wide Timestamp page",
                i128::from_le_bytes,
            )?;
            let mut values = MutableBuffer::<i64>::with_capacity(nanos.len());
            for (idx, &ns) in nanos.as_slice().iter().enumerate() {
                if nulls.as_ref().is_none_or(|b| b.is_set(idx)) {
                    values.push(nanos_i128_to_micros(ns).into_io()?);
                } else {
                    values.push(0);
                }
            }
            Ok(Vector::Flat(FlatVector::TimestampMicros {
                values: values.freeze(),
                nulls,
            }))
        }
        DataType::Float32 => {
            let values = if active_rows.is_none() {
                let needed = num_rows
                    .checked_mul(4)
                    .filter(|&n| n <= body.len())
                    .ok_or_else(|| IoError::data_corruption("Truncated Plain Float32 page"))?;
                let mut b = MutableBuffer::<f32>::with_capacity(num_rows);
                b.extend_from_le_bytes(&body[..needed]);
                b.freeze()
            } else {
                decode_plain_fixed::<f32, 4>(
                    body,
                    num_rows,
                    active_rows,
                    "Truncated Plain Float32 page",
                    f32::from_le_bytes,
                )?
            };
            Ok(Vector::Flat(FlatVector::Float32 { values, nulls }))
        }
        DataType::Float64 => {
            let values = if active_rows.is_none() {
                let needed = num_rows
                    .checked_mul(8)
                    .filter(|&n| n <= body.len())
                    .ok_or_else(|| IoError::data_corruption("Truncated Plain Float64 page"))?;
                let mut b = MutableBuffer::<f64>::with_capacity(num_rows);
                b.extend_from_le_bytes(&body[..needed]);
                b.freeze()
            } else {
                decode_plain_fixed::<f64, 8>(
                    body,
                    num_rows,
                    active_rows,
                    "Truncated Plain Float64 page",
                    f64::from_le_bytes,
                )?
            };
            Ok(Vector::Flat(FlatVector::Float64 { values, nulls }))
        }
        DataType::UInt64 => Ok(Vector::Flat(FlatVector::UInt64 {
            values: decode_plain_fixed::<u64, 8>(
                body,
                num_rows,
                active_rows,
                "Truncated Plain UInt64 page",
                u64::from_le_bytes,
            )?,
            nulls,
        })),
        DataType::Boolean => {
            let nbytes = num_rows.div_ceil(8);
            if body.len() < nbytes {
                exn::bail!(IoError::data_corruption("Truncated Plain Bool page"));
            }
            let values = match active_rows {
                None => bitmap_from_le_bytes(&body[..nbytes], num_rows),
                Some(rows) => {
                    let mut bm = MutableBitmap::with_capacity(rows.len());
                    for &r in rows {
                        let idx = r as usize;
                        bm.push((body[idx >> 3] & (1u8 << (idx & 7))) != 0);
                    }
                    bm.freeze()
                }
            };
            Ok(Vector::Flat(FlatVector::Boolean { values, nulls }))
        }
        DataType::Utf8 | DataType::Binary => {
            let is_utf8 = *data_type == DataType::Utf8;
            match active_rows {
                None => decode_plain_bytes_to_vector(
                    body,
                    num_rows,
                    nulls,
                    is_utf8,
                    &mut scratch.tmp_u64,
                ),
                Some(rows) => decode_plain_bytes_selected_to_vector(
                    body,
                    num_rows,
                    nulls,
                    rows,
                    is_utf8,
                    &mut scratch.tmp_u64,
                ),
            }
        }
        DataType::Variant => match active_rows {
            None => decode_plain_variant_to_vector(body, num_rows, nulls, &mut scratch.tmp_u64),
            Some(rows) => decode_plain_variant_selected_to_vector(
                body,
                num_rows,
                nulls,
                rows,
                &mut scratch.tmp_u64,
            ),
        },
        _ => exn::bail!(IoError::data_corruption("Unsupported Plain page type")),
    }
}

#[inline]
fn decode_page_inner(
    raw: &[u8],
    entry: &PageEntry,
    ctx: ColumnDecodeContext<'_>,
    active_rows: Option<&[u32]>,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let encoding = entry.encoding();
    if encoding == PageEncoding::VariantShredded {
        return crate::goose_db::codec::variant::decode(
            raw,
            entry,
            ctx.field,
            active_rows,
            scratch,
        );
    }
    let num_rows = entry.num_rows as usize;
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    if let Some(page_offsets) = ctx.page_offsets {
        match encoding {
            PageEncoding::Plain
                if matches!(ctx.field.data_type, DataType::Utf8 | DataType::Binary) =>
            {
                return page_offsets.decode_plain_payload(raw, active_rows);
            }
            PageEncoding::Fsst => {
                if ctx.field.data_type != DataType::Utf8 {
                    exn::bail!(IoError::data_corruption("FSST page on non-Utf8 column"));
                }
                if page_offsets.all_null {
                    return Ok(Vector::new_null(DataType::Utf8, out_rows));
                }
                let tbl = ctx
                    .fsst
                    .ok_or_else(|| IoError::data_corruption("Missing FSST table for FSST page"))?;
                let nulls = match active_rows {
                    None => page_offsets.nulls.as_ref().map(bitmap_from_validity_mask),
                    Some(rows) => page_offsets.selected_nulls(rows),
                };
                return match active_rows {
                    None => {
                        decode_utf8_fsst_to_vector(raw, num_rows, nulls, tbl, &mut scratch.tmp_u64)
                    }
                    Some(rows) => decode_utf8_fsst_selected_to_vector(
                        raw,
                        num_rows,
                        nulls,
                        rows,
                        tbl,
                        &mut scratch.tmp_u64,
                    ),
                };
            }
            _ => {}
        }
    }
    let (nulls, body_start, all_null) = match active_rows {
        None => decode_null_header(raw, num_rows)?,
        Some(rows) => decode_null_header_selected(raw, num_rows, rows)?,
    };
    let int_kind = match int_like_kind(ctx.field, ctx.physical_type) {
        Some(IntLikeKind::NarrowDecimal(..)) if ctx.emit_narrow_i64 => Some(IntLikeKind::Int64),
        kind => kind,
    };
    if all_null {
        let narrow = matches!(int_kind, Some(IntLikeKind::Int64));
        let data_type = if narrow {
            &DataType::Int64
        } else {
            &ctx.field.data_type
        };
        return Ok(Vector::new_null(data_type.clone(), out_rows));
    }
    let body = &raw[body_start..];

    match encoding {
        PageEncoding::Constant => decode_constant_page(
            body,
            out_rows,
            &ctx.field.data_type,
            int_kind,
            nulls,
            &mut scratch.tmp_i64,
        ),
        PageEncoding::DictBitPack => {
            let dict_vec = ctx.dict.ok_or_else(|| {
                IoError::data_corruption("Missing dictionary for DictBitPack page")
            })?;
            let indices = match active_rows {
                None => decode_dict_codes(body, num_rows, dict_vec.len())?,
                Some(rows) => decode_dict_codes_selected(body, num_rows, dict_vec.len(), rows)?,
            };
            let narrow = matches!(int_kind, Some(IntLikeKind::Int64));
            Ok(materialize_dict_vector(dict_vec, indices, nulls, narrow))
        }
        PageEncoding::ForBitPack => {
            if ctx.field.data_type == DataType::UInt64 {
                if body.len() < 9 {
                    exn::bail!(IoError::data_corruption("Truncated UInt64 FOR page"));
                }
                let min_v = u64::from_le_bytes(body[0..8].try_into().unwrap());
                let bw = body[8];
                if bw > 64 {
                    exn::bail!(IoError::data_corruption("Invalid UInt64 FOR bit width"));
                }
                check_packed_bytes(body.len(), 9, num_rows, bw)?;
                match active_rows {
                    None => unpack_u64_lanes(&body[9..], num_rows, bw, &mut scratch.tmp_u64),
                    Some(rows) => unpack_u64_selected(&body[9..], rows, bw, &mut scratch.tmp_u64),
                }
                let mut b = MutableBuffer::<u64>::with_capacity(out_rows);
                b.resize(out_rows, 0);
                for (d, &delta) in b.iter_mut().zip(scratch.tmp_u64.iter()) {
                    *d = min_v.wrapping_add(delta);
                }
                return Ok(Vector::Flat(FlatVector::UInt64 {
                    values: b.freeze(),
                    nulls,
                }));
            }
            let kind = int_kind
                .ok_or_else(|| IoError::data_corruption("ForBitPack page on non-integer type"))?;
            let (min_v, bw, packed) = for_bitpack_header(body, num_rows)?;
            let values = ForBitPackValues {
                min_v,
                bw,
                packed,
                rows: active_rows,
            };
            kind.vector_from_fill(out_rows, nulls, &values)
        }
        PageEncoding::PforFastLanes1024 => {
            let kind = int_kind
                .ok_or_else(|| IoError::data_corruption("PFOR page on non-integer type"))?;
            match active_rows {
                None => decode_pfor_to_vector(body, num_rows, kind, nulls),
                Some(rows) => decode_pfor_selected(body, num_rows, rows, kind, nulls),
            }
        }
        PageEncoding::AlpFloat => match &ctx.field.data_type {
            DataType::Float32 => {
                let buf = match active_rows {
                    None => decode_alp_f32_to_buffer(body, num_rows)?,
                    Some(rows) => decode_alp_f32_selected(body, num_rows, rows)?,
                };
                Ok(Vector::Flat(FlatVector::Float32 {
                    values: buf.freeze(),
                    nulls,
                }))
            }
            DataType::Float64 => {
                let buf = match active_rows {
                    None => decode_alp_f64_to_buffer(body, num_rows)?,
                    Some(rows) => decode_alp_f64_selected(body, num_rows, rows)?,
                };
                Ok(Vector::Flat(FlatVector::Float64 {
                    values: buf.freeze(),
                    nulls,
                }))
            }
            _ => exn::bail!(IoError::data_corruption("AlpFloat page on non-float type")),
        },
        PageEncoding::DeltaBitPack => {
            let kind = int_kind
                .ok_or_else(|| IoError::data_corruption("DeltaBitPack page on non-integer type"))?;
            decode_i64_delta_to_vec(body, num_rows, &mut scratch.tmp_u64, &mut scratch.tmp_i64)?;
            Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls))
        }
        PageEncoding::Rle => {
            let kind =
                int_kind.ok_or_else(|| IoError::data_corruption("Rle page on non-integer type"))?;
            decode_i64_rle_to_vec(body, num_rows, &mut scratch.tmp_u64, &mut scratch.tmp_i64)?;
            Ok(kind.vector_from_i64(&scratch.tmp_i64, nulls))
        }
        PageEncoding::Fsst => {
            if ctx.field.data_type != DataType::Utf8 {
                exn::bail!(IoError::data_corruption("FSST page on non-Utf8 column"));
            }
            let tbl = ctx
                .fsst
                .ok_or_else(|| IoError::data_corruption("Missing FSST table for FSST page"))?;
            match active_rows {
                None => {
                    decode_utf8_fsst_to_vector(body, num_rows, nulls, tbl, &mut scratch.tmp_u64)
                }
                Some(rows) => decode_utf8_fsst_selected_to_vector(
                    body,
                    num_rows,
                    nulls,
                    rows,
                    tbl,
                    &mut scratch.tmp_u64,
                ),
            }
        }
        PageEncoding::Plain => decode_plain_page(
            body,
            num_rows,
            active_rows,
            &ctx.field.data_type,
            int_kind,
            nulls,
            scratch,
        ),
        PageEncoding::ByteStreamSplit => decode_byte_stream_split(
            body,
            num_rows,
            active_rows,
            &ctx.field.data_type,
            int_kind,
            nulls,
        ),
        PageEncoding::SubBlocks | PageEncoding::VariantShredded => {
            unreachable!("handled above")
        }
    }
}

pub fn decode_page(
    raw: &[u8],
    entry: &PageEntry,
    ctx: ColumnDecodeContext<'_>,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    if entry.encoding() == PageEncoding::SubBlocks {
        exn::bail!(IoError::internal(
            "SubBlocks pages decode through decode_sub_blocks with the column decompressor"
        ));
    }
    decode_page_inner(raw, entry, ctx, None, scratch)
}

/// Decodes ONLY the sorted row positions in `active_rows` from an uncompressed Goose page
/// directly into a dense `active_rows.len()`-row `goose_vector::Vector`.
///
/// For random-access encodings (`Constant`, `DictBitPack`, `ForBitPack`, `Plain` fixed-width/bool,
/// `Fsst`), skips unpacking and materializing filtered-out rows. Sequential encodings
/// (`DeltaBitPack`, `Rle`, `SubBlocks`, and plain variable-width) decode the page and
/// gather `active_rows`.
pub fn decode_page_selected(
    raw: &[u8],
    entry: &PageEntry,
    ctx: ColumnDecodeContext<'_>,
    active_rows: &[u32],
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    if matches!(
        entry.encoding(),
        PageEncoding::DeltaBitPack | PageEncoding::Rle | PageEncoding::SubBlocks
    ) {
        let full = decode_page(raw, entry, ctx, scratch)?;
        return Ok(full.take(active_rows));
    }
    decode_page_inner(raw, entry, ctx, Some(active_rows), scratch)
}

/// Evaluates [`EarlyPredicate`]s on a Goose page, using encoded-domain fast paths for FSST
/// (`Eq`, prefix `Like`, and slab-matched `Like`/`NotLike`) and DictBitPack (dictionary-level
/// bitmask cached per stripe, with sparse active-row unpacking) before falling back to selective
/// or full page decode. Returns `(selection, optional_decoded_vector)`.
pub fn eval_page_predicates(
    raw: &[u8],
    entry: &PageEntry,
    ctx: ColumnDecodeContext<'_>,
    eval: PagePredicates<'_>,
    scratch: &mut PageDecodeScratch,
) -> Result<(SelectivityVector, Option<Vector>), IoError> {
    // Filter with the decimal scale intact. Narrow only the projected output.
    if ctx.is_narrow_decimal() && ctx.emit_narrow_i64 {
        let logical = ColumnDecodeContext {
            emit_narrow_i64: false,
            ..ctx
        };
        let (sel, output) = eval_page_predicates(raw, entry, logical, eval, scratch)?;
        let output = output
            .map(|v| v.try_narrow_decimal_to_i64())
            .transpose()
            .map_err(IoError::from_vector)?;
        return Ok((sel, output));
    }
    let num_rows = entry.num_rows as usize;
    let encoding = entry.encoding();
    let PagePredicates {
        preds,
        dict_match_mask,
        initial_active,
        need_output_vector,
    } = eval;

    // Fast path 0: Offsets-only predicates (IS [NOT] NULL, = '', <> '', etc.) on split-stream
    // pages evaluate directly against `DecodedPageOffsets` without scanning payload bytes.
    if let Some(page_offsets) = ctx.page_offsets
        && predicates_supported_by_offsets(preds, &ctx.field.data_type)
        && let Some(sel) = page_offsets.eval_predicates(preds, &ctx.field.data_type, initial_active)
    {
        let vec = if need_output_vector && sel.active_count() > 0 {
            Some(decode_page(raw, entry, ctx, scratch)?)
        } else {
            None
        };
        return Ok((sel, vec));
    }

    // Fast path 1: FSST encoded-domain Eq, prefix LIKE, and zero-StringView slab LIKE/NOT LIKE.
    if encoding == PageEncoding::Fsst
        && ctx.field.data_type == DataType::Utf8
        && let Some(tbl) = ctx.fsst
    {
        let (nulls, body, all_null) = if let Some(po) = ctx.page_offsets {
            (
                po.nulls.as_ref().map(bitmap_from_validity_mask),
                raw,
                po.all_null,
            )
        } else {
            let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
            (nulls, &raw[body_start..], all_null)
        };
        if !all_null {
            let mut cur_sel: Option<SelectivityVector> = initial_active.cloned();
            let mut residual: Vec<&EarlyPredicate> = Vec::new();
            for pred in preds {
                let page = FsstPageRef {
                    body,
                    num_rows,
                    nulls: nulls.as_ref(),
                    initial_active: cur_sel.as_ref(),
                    fsst: tbl,
                };
                match pred {
                    EarlyPredicate::Cmp {
                        op: BinaryOp::Eq,
                        lit: ScalarValue::Utf8(target),
                    } => {
                        let next =
                            eval_fsst_eq_page(page, target.as_bytes(), &mut scratch.tmp_u64)?;
                        if next.active_count() == 0 {
                            return Ok((next, None));
                        }
                        cur_sel = Some(next);
                    }
                    EarlyPredicate::Like(pat) => {
                        if let Some(prefix) = literal_like_prefix(pat) {
                            let next = eval_fsst_prefix_page(page, prefix, &mut scratch.tmp_u64)?;
                            if next.active_count() == 0 {
                                return Ok((next, None));
                            }
                            cur_sel = Some(next);
                        } else if !need_output_vector {
                            let next = eval_fsst_like_page(page, pat, false, scratch)?;
                            if next.active_count() == 0 {
                                return Ok((next, None));
                            }
                            cur_sel = Some(next);
                        } else {
                            residual.push(pred);
                        }
                    }
                    EarlyPredicate::NotLike(pat) if !need_output_vector => {
                        let next = eval_fsst_like_page(page, pat, true, scratch)?;
                        if next.active_count() == 0 {
                            return Ok((next, None));
                        }
                        cur_sel = Some(next);
                    }
                    _ => residual.push(pred),
                }
            }
            if residual.is_empty() {
                let sel = cur_sel.unwrap_or_else(|| SelectivityVector::all(num_rows));
                let vec = if need_output_vector {
                    Some(decode_utf8_fsst_to_vector(
                        body,
                        num_rows,
                        nulls,
                        tbl,
                        &mut scratch.tmp_u64,
                    )?)
                } else {
                    None
                };
                return Ok((sel, vec));
            }
            let vec = decode_utf8_fsst_to_vector(body, num_rows, nulls, tbl, &mut scratch.tmp_u64)?;
            let residual = compile_early_predicates(residual, &vec.data_type());
            let sel = eval_compiled_early_predicates(&residual, &vec, cur_sel.as_ref())?;
            return Ok((sel, need_output_vector.then_some(vec)));
        }
    }

    // Fast path 2: DictBitPack pages select rows through the stripe dictionary's predicate mask,
    // a 64-row word at a time, and decode codes only when an output vector is needed.
    if encoding == PageEncoding::DictBitPack
        && let (Some(dict_vec), Some(mask)) = (ctx.dict, dict_match_mask)
    {
        let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
        if !all_null {
            let body = &raw[body_start..];
            let sel = select_dict_codes(
                body,
                num_rows,
                dict_vec.len(),
                mask,
                nulls.as_ref(),
                initial_active,
                &mut scratch.tmp_u64,
            )?;
            let vec = if need_output_vector && sel.active_count() > 0 {
                let indices = decode_dict_codes(body, num_rows, dict_vec.len())?;
                Some(materialize_dict_vector(dict_vec, indices, nulls, false))
            } else {
                None
            };
            return Ok((sel, vec));
        }
    }

    // Fast path 3: PFOR pages answer integer comparisons, `BETWEEN`, `IN` lists and NULL tests
    // on the packed lanes, patching only exception rows.
    if encoding == PageEncoding::PforFastLanes1024
        && let Some(kind) = int_like_kind(ctx.field, ctx.physical_type)
            .filter(|&kind| preds.iter().any(|p| pfor_supports_predicate(kind, p)))
    {
        let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
        if !all_null {
            return eval_pfor_predicates(
                &raw[body_start..],
                num_rows,
                kind,
                nulls,
                preds,
                initial_active,
                need_output_vector,
            );
        }
    }

    // Fast path 4: Unprojected sparse predicate evaluation — decode ONLY active rows.
    if !need_output_vector && let Some(active) = initial_active {
        let active_cnt = active.active_count();
        if active_cnt == 0 {
            return Ok((SelectivityVector::empty(num_rows), None));
        }
        if active_cnt.saturating_mul(4) < num_rows {
            let active_rows = active.to_indices();
            let dense_vec = decode_page_selected(raw, entry, ctx, &active_rows, scratch)?;
            let dense_sel = eval_early_predicates(preds, &dense_vec, None)?;
            let mut bits = MutableBitmap::new_all_unset(num_rows);
            for (slot, &row_idx) in active_rows.iter().enumerate() {
                if dense_sel.is_selected(slot) {
                    bits.set(row_idx as usize);
                }
            }
            return Ok((SelectivityVector::from_bitmap(bits.freeze()), None));
        }
    }

    // General path: decode page directly to Vector and run eval_early_predicates.
    let vec = decode_page(raw, entry, ctx, scratch)?;
    let sel = eval_early_predicates(preds, &vec, initial_active)?;
    let keep = need_output_vector && sel.active_count() > 0;
    Ok((sel, keep.then_some(vec)))
}

/// Pre-evaluates all non-null-sensitive predicates against a stripe's dictionary vector once,
/// returning `Some(mask)` when every predicate can be answered purely from non-null dictionary
/// entries.
///
/// Every predicate that contributes to the mask rejects NULL rows, so an all-false mask proves
/// that no row of a `DictBitPack` page can pass. `IS NULL` and the distinct comparisons
/// (`IS [NOT] DISTINCT FROM`), which can select NULL rows, disable the mask.
pub fn precompute_dict_pred_mask(
    dict_vec: &Vector,
    preds: &[EarlyPredicate],
) -> Result<Option<Vec<bool>>, IoError> {
    if !predicates_reject_nulls(preds) {
        return Ok(None);
    }
    let non_null_preds = compile_early_predicates(
        preds
            .iter()
            .filter(|p| !matches!(p, EarlyPredicate::IsNotNull)),
        &dict_vec.data_type(),
    );
    if non_null_preds.is_empty() {
        return Ok(Some(vec![true; dict_vec.len()]));
    }
    let sel = eval_compiled_early_predicates(&non_null_preds, dict_vec, None)?;
    Ok(Some(
        (0..dict_vec.len()).map(|i| sel.is_selected(i)).collect(),
    ))
}

/// Decodes `ByteLen` (`char_length = false`) or `CharLen` (`char_length = true`) directly from a
/// `DictBitPack` page using the stripe dictionary's cached `O(|D|)` length table without
/// materializing string values.
pub fn decode_dict_sub_column_page(
    raw: &[u8],
    entry: &PageEntry,
    dict: &SharedDict,
    char_length: bool,
    active_rows: Option<&[u32]>,
) -> Result<Vector, IoError> {
    let num_rows = entry.num_rows as usize;
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    let len_flat = dict
        .length_values(char_length)?
        .ok_or_else(|| IoError::type_mismatch("Sub-column length requires Utf8 or Binary dict"))?;
    let FlatVector::Int32 {
        values: dict_lens, ..
    } = len_flat.as_ref()
    else {
        unreachable!("SharedDict::length_values always produces Int32")
    };
    let (nulls, body_start, all_null) = match active_rows {
        None => decode_null_header(raw, num_rows)?,
        Some(rows) => decode_null_header_selected(raw, num_rows, rows)?,
    };
    if all_null {
        return Ok(Vector::new_null(DataType::Int32, out_rows));
    }
    let body = &raw[body_start..];
    let codes = match active_rows {
        None => decode_dict_codes(body, num_rows, dict.len())?,
        Some(rows) => decode_dict_codes_selected(body, num_rows, dict.len(), rows)?,
    };
    let lens = dict_lens.as_slice();
    let mut out = MutableBuffer::<i32>::with_capacity(codes.len());
    out.resize(codes.len(), 0);
    for (dst, &code) in out.as_mut_slice().iter_mut().zip(codes.as_slice()) {
        *dst = lens[code as usize];
    }
    Ok(Vector::Flat(FlatVector::Int32 {
        values: out.freeze(),
        nulls: nulls.filter(|bits| !bits.all_set()),
    }))
}

/// Evaluates `Int32` [`EarlyPredicate`]s targeting `ByteLen` or `CharLen` directly on a
/// `DictBitPack` page using the precomputed `O(|D|)` dictionary mask and 64-row code selection.
pub fn eval_dict_sub_column_predicates(
    raw: &[u8],
    entry: &PageEntry,
    dict: &SharedDict,
    char_length: bool,
    eval: PagePredicates<'_>,
    scratch: &mut PageDecodeScratch,
) -> Result<(SelectivityVector, Option<Vector>), IoError> {
    let num_rows = entry.num_rows as usize;
    let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
    if all_null {
        let vec = Vector::new_null(DataType::Int32, num_rows);
        let sel = eval_early_predicates(eval.preds, &vec, eval.initial_active)?;
        let keep = eval.need_output_vector && sel.active_count() > 0;
        return Ok((sel, keep.then_some(vec)));
    }
    if let Some(mask) = eval.dict_match_mask {
        let body = &raw[body_start..];
        if !eval.need_output_vector {
            let sel = select_dict_codes(
                body,
                num_rows,
                dict.len(),
                mask,
                nulls.as_ref(),
                eval.initial_active,
                &mut scratch.tmp_u64,
            )?;
            return Ok((sel, None));
        }
        // Unpack codes once and reuse them for both predicate selection and Int32 length gather.
        let codes = decode_dict_codes(body, num_rows, dict.len())?;
        let code_slice = codes.as_slice();
        let active_bits = eval.initial_active.and_then(SelectivityVector::bitmap);
        let words = num_rows.div_ceil(64);
        let mut sel_words = MutableBuffer::<u64>::with_capacity(words);
        sel_words.resize(words, 0);
        let mut active_count = 0usize;
        for (w, dst_word) in sel_words.as_mut_slice().iter_mut().enumerate() {
            let mut gate = active_bits.map_or(u64::MAX, |b| b.get_word(w))
                & nulls.as_ref().map_or(u64::MAX, |n| n.get_word(w));
            let base = w * 64;
            let rem = num_rows - base;
            if rem < 64 {
                gate &= (1u64 << rem) - 1;
            }
            let mut out_word = 0u64;
            while gate != 0 {
                let tz = gate.trailing_zeros() as usize;
                let code = code_slice[base + tz] as usize;
                if mask.get(code).copied().unwrap_or(false) {
                    out_word |= 1u64 << tz;
                }
                gate &= gate - 1;
            }
            *dst_word = out_word;
            active_count += out_word.count_ones() as usize;
        }
        let sel = if active_count == 0 {
            SelectivityVector::empty(num_rows)
        } else if active_count == num_rows {
            SelectivityVector::all(num_rows)
        } else {
            SelectivityVector::from_bitmap(Bitmap::from_raw_words(sel_words.freeze(), num_rows))
        };
        let vec = if active_count > 0 {
            let len_flat = dict.length_values(char_length)?.ok_or_else(|| {
                IoError::type_mismatch("Sub-column length requires Utf8 or Binary dict")
            })?;
            let FlatVector::Int32 {
                values: dict_lens, ..
            } = len_flat.as_ref()
            else {
                unreachable!("SharedDict::length_values always produces Int32")
            };
            let lens = dict_lens.as_slice();
            let mut out = MutableBuffer::<i32>::with_capacity(code_slice.len());
            out.resize(code_slice.len(), 0);
            for (dst, &code) in out.as_mut_slice().iter_mut().zip(code_slice) {
                *dst = lens[code as usize];
            }
            Some(Vector::Flat(FlatVector::Int32 {
                values: out.freeze(),
                nulls: nulls.filter(|bits| !bits.all_set()),
            }))
        } else {
            None
        };
        return Ok((sel, vec));
    }
    let vec = decode_dict_sub_column_page(raw, entry, dict, char_length, None)?;
    let sel = eval_early_predicates(eval.preds, &vec, eval.initial_active)?;
    let keep = eval.need_output_vector && sel.active_count() > 0;
    Ok((sel, keep.then_some(vec)))
}

/// Decodes a non-null `Boolean` `IsValid` vector directly from a standard page null-header
/// without unpacking or materializing page values.
pub fn decode_null_header_is_valid(
    raw: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
) -> Result<Vector, IoError> {
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    let (nulls, _, all_null) = match active_rows {
        None => decode_null_header(raw, num_rows)?,
        Some(rows) => decode_null_header_selected(raw, num_rows, rows)?,
    };
    if all_null {
        return Ok(Vector::Constant(ConstantVector::new(
            ScalarValue::Boolean(false),
            out_rows,
        )));
    }
    match nulls {
        None => Ok(Vector::Constant(ConstantVector::new(
            ScalarValue::Boolean(true),
            out_rows,
        ))),
        Some(bm) => Ok(Vector::Flat(FlatVector::Boolean {
            values: bm,
            nulls: None,
        })),
    }
}
