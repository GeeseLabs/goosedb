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

//! Zero-copy 64-byte-aligned columnar frame format (`GooseFrame`).
//!
//! Layout:
//! ```text
//! [Header: 64 bytes (32B fields + 32B zero padding)]
//! [Metadata: meta_len bytes + zero padding to 64B boundary]
//! [Body: body_len bytes, every non-empty buffer starts at offset % 64 == 0]
//! ```
//!
//! When mounted from an [`crate::buffer::AlignedSlab`] (e.g., directly after block decompression
//! or wire framing), all primitive buffers, bitmaps, `Variant` slices/arenas, `Dictionary`
//! indices, and out-of-line `Utf8` string payloads reference the shared slab with zero payload
//! copy and full 64-byte SIMD alignment (`as_ptr() as usize % 64 == 0`).
//!
//! Start reading in `encode` for frame sizing, dictionary compaction, and batch serialization,
//! or `mount` for zero-copy slab mounting and untrusted frame validation.

mod encode;
mod mount;

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;

use crate::buffer::CACHE_LINE_ALIGN;
use crate::error::VectorError;
use crate::source::WireColumnEncoding;
use crate::vector::VariantSlice;

pub const GOOSE_FRAME_MAGIC: [u8; 4] = *b"GSF1";
pub const GOOSE_FRAME_VERSION: u16 = 1;
pub const GOOSE_FRAME_HEADER_LEN: usize = 64;
/// Frame header flag bit 0: at least one column in this frame uses a [`WireColumnEncoding`]
/// (`tags 4..=7`).
pub const GOOSE_FRAME_FLAG_COLUMN_ENCODED: u16 = 1 << 0;

pub(crate) const MAX_FRAME_ROWS: usize = 4_194_304;
pub(crate) const MAX_FRAME_LOGICAL_BYTES: usize = crate::serialize::MAX_DECOMPRESSED_CHUNK_BYTES;

pub(crate) const COL_ENC_NULL: u8 = 0;
pub(crate) const COL_ENC_FLAT: u8 = 1;
pub(crate) const COL_ENC_CONSTANT: u8 = 2;
pub(crate) const COL_ENC_DICTIONARY: u8 = 3;
// Tags 4..=7 are `WireColumnEncoding::{ForBitPack, DeltaBitPack, PforFastLanes1024, Rle}`;
// tags 8..=15 are reserved for future lightweight column encodings.

/// Per-column encoding telemetry returned by [`GooseFrame::try_encode_batch_with_column_codecs`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ColEncodeReport {
    pub raw_bytes: usize,
    pub encoded_bytes: usize,
    pub used_encoding: Option<WireColumnEncoding>,
}

/// Summary returned by [`GooseFrame::try_encode_batch_with_column_codecs`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FrameEncodeOutcome {
    /// True when at least one column used a [`WireColumnEncoding`] (`tags 4..=7`).
    pub used_column_encoding: bool,
    /// Uncompressed value-buffer bytes across all columns that used a [`WireColumnEncoding`].
    pub decoded_column_bytes: usize,
    /// Wire body bytes contributed by columns that were NOT encoded with [`WireColumnEncoding`]
    /// (e.g. `Utf8`, `Binary`, `Variant`, `Float`, or flat fallback columns).
    pub unencoded_payload_bytes: usize,
}

impl FrameEncodeOutcome {
    /// Single-source decision for whether outer whole-chunk/spill LZ4 should be skipped after
    /// column encoding: skip when column encoding covered the primary payload (unencoded body
    /// bytes are below `min_unencoded_bytes` or below 25% of `payload_bytes`).
    #[inline]
    pub const fn skips_outer_lz4(self, payload_bytes: usize, min_unencoded_bytes: usize) -> bool {
        self.used_column_encoding
            && (self.unencoded_payload_bytes < min_unencoded_bytes
                || self.unencoded_payload_bytes.saturating_mul(4) < payload_bytes)
    }
}

#[cfg(not(target_endian = "little"))]
compile_error!("GooseFrame assumes a little-endian host");

/// Sealed marker for little-endian plain-old-data primitives with no padding bytes.
///
/// # Safety
/// Every bit pattern must be valid and the type must have no uninitialized padding bytes.
pub(crate) unsafe trait Pod: Copy + Default + Send + Sync + 'static {}

unsafe impl Pod for u8 {}
unsafe impl Pod for i8 {}
unsafe impl Pod for i16 {}
unsafe impl Pod for u16 {}
unsafe impl Pod for i32 {}
unsafe impl Pod for i64 {}
unsafe impl Pod for i128 {}
unsafe impl Pod for u32 {}
unsafe impl Pod for u64 {}
unsafe impl Pod for f32 {}
unsafe impl Pod for f64 {}
unsafe impl Pod for VariantSlice {}

#[inline]
pub(crate) fn align_up_64(n: usize) -> usize {
    (n + (CACHE_LINE_ALIGN - 1)) & !(CACHE_LINE_ALIGN - 1)
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct BufferDesc {
    pub(crate) offset: u64,
    pub(crate) byte_len: u64,
}

pub(crate) fn write_u8(buf: &mut Vec<u8>, v: u8) {
    buf.push(v);
}

pub(crate) fn write_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn write_u64(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
}

pub(crate) fn checked_u32(len: usize) -> exn::Result<u32, VectorError> {
    u32::try_from(len)
        .map_err(|_| VectorError::overflow("GooseFrame field length exceeds u32::MAX").into())
}

fn write_str(buf: &mut Vec<u8>, s: &str) -> exn::Result<(), VectorError> {
    write_u32(buf, checked_u32(s.len())?);
    buf.extend_from_slice(s.as_bytes());
    Ok(())
}

pub(crate) fn write_buf_desc(buf: &mut Vec<u8>, desc: BufferDesc) {
    write_u64(buf, desc.offset);
    write_u64(buf, desc.byte_len);
}

pub(crate) fn read_bytes<'a>(
    data: &'a [u8],
    pos: &mut usize,
    len: usize,
    eof: &'static str,
) -> exn::Result<&'a [u8], VectorError> {
    let bytes = data
        .get(*pos..)
        .and_then(|tail| tail.get(..len))
        .ok_or_else(|| VectorError::data_corruption(eof))?;
    *pos += len;
    Ok(bytes)
}

pub(crate) fn read_u8(data: &[u8], pos: &mut usize) -> exn::Result<u8, VectorError> {
    let bytes = read_bytes(data, pos, 1, "Unexpected EOF reading u8 in GooseFrame")?;
    Ok(u8::from_le_bytes(bytes.try_into().unwrap()))
}

pub(crate) fn read_u16(data: &[u8], pos: &mut usize) -> exn::Result<u16, VectorError> {
    let bytes = read_bytes(data, pos, 2, "Unexpected EOF reading u16 in GooseFrame")?;
    Ok(u16::from_le_bytes(bytes.try_into().unwrap()))
}

pub(crate) fn read_u32(data: &[u8], pos: &mut usize) -> exn::Result<u32, VectorError> {
    let bytes = read_bytes(data, pos, 4, "Unexpected EOF reading u32 in GooseFrame")?;
    Ok(u32::from_le_bytes(bytes.try_into().unwrap()))
}

pub(crate) fn read_u64(data: &[u8], pos: &mut usize) -> exn::Result<u64, VectorError> {
    let bytes = read_bytes(data, pos, 8, "Unexpected EOF reading u64 in GooseFrame")?;
    Ok(u64::from_le_bytes(bytes.try_into().unwrap()))
}

fn read_str(data: &[u8], pos: &mut usize) -> exn::Result<String, VectorError> {
    let len = read_u32(data, pos)? as usize;
    let bytes = read_bytes(data, pos, len, "Unexpected EOF reading bytes in GooseFrame")?;
    String::from_utf8(bytes.to_vec())
        .map_err(|e| VectorError::data_corruption(format!("Invalid UTF-8 in GooseFrame: {e}")))
        .map_err(Into::into)
}

pub(crate) fn read_buf_desc(data: &[u8], pos: &mut usize) -> exn::Result<BufferDesc, VectorError> {
    let offset = read_u64(data, pos)?;
    let byte_len = read_u64(data, pos)?;
    Ok(BufferDesc { offset, byte_len })
}

fn encode_datatype(buf: &mut Vec<u8>, dt: &DataType) {
    let tag = match dt {
        DataType::Boolean => 0,
        DataType::Int32 => 1,
        DataType::Int64 => 2,
        DataType::Float32 => 3,
        DataType::Float64 => 4,
        DataType::Utf8 => 5,
        DataType::Date32 => 6,
        DataType::TimestampMicros => 7,
        DataType::Null => 8,
        DataType::Decimal(p, s) => {
            buf.extend_from_slice(&[9, *p, *s as u8]);
            return;
        }
        DataType::Variant => 10,
        DataType::Int8 => 11,
        DataType::Int16 => 12,
        DataType::UInt8 => 13,
        DataType::UInt16 => 14,
        DataType::UInt32 => 15,
        DataType::UInt64 => 16,
        DataType::Binary => 17,
        _ => unreachable!("unsupported DataType: {dt:?}"),
    };
    write_u8(buf, tag);
}

fn decode_datatype(data: &[u8], pos: &mut usize) -> exn::Result<DataType, VectorError> {
    match read_u8(data, pos)? {
        0 => Ok(DataType::Boolean),
        1 => Ok(DataType::Int32),
        2 => Ok(DataType::Int64),
        3 => Ok(DataType::Float32),
        4 => Ok(DataType::Float64),
        5 => Ok(DataType::Utf8),
        6 => Ok(DataType::Date32),
        7 => Ok(DataType::TimestampMicros),
        8 => Ok(DataType::Null),
        9 => {
            goose_ir::decimal::decimal_type(read_u8(data, pos)?.into(), read_u8(data, pos)?.into())
                .map_err(|e| VectorError::data_corruption(e.to_string()).into())
        }
        10 => Ok(DataType::Variant),
        11 => Ok(DataType::Int8),
        12 => Ok(DataType::Int16),
        13 => Ok(DataType::UInt8),
        14 => Ok(DataType::UInt16),
        15 => Ok(DataType::UInt32),
        16 => Ok(DataType::UInt64),
        17 => Ok(DataType::Binary),
        t => exn::bail!(VectorError::data_corruption(format!(
            "Unknown DataType tag {t} in GooseFrame"
        ))),
    }
}

pub(crate) fn encode_schema(buf: &mut Vec<u8>, schema: &Schema) -> exn::Result<(), VectorError> {
    write_u32(buf, checked_u32(schema.len())?);
    for field in &schema.fields {
        write_str(buf, &field.name)?;
        encode_datatype(buf, &field.data_type);
        write_u8(buf, u8::from(field.nullable));
        match field.id.bound() {
            Some(id) => {
                write_u8(buf, 1);
                write_u32(buf, id.0);
            }
            None => write_u8(buf, 0),
        }
        match &field.qualifier {
            Some(q) => {
                write_u8(buf, 1);
                write_str(buf, q)?;
            }
            None => write_u8(buf, 0),
        }
    }
    Ok(())
}

pub(crate) fn decode_schema(data: &[u8], pos: &mut usize) -> exn::Result<Schema, VectorError> {
    let num_cols = read_u32(data, pos)? as usize;
    if num_cols > (data.len() - *pos) / 7 {
        exn::bail!(VectorError::data_corruption(
            "Invalid schema field count in GooseFrame"
        ));
    }
    let mut fields = Vec::with_capacity(num_cols);
    for _ in 0..num_cols {
        let name = read_str(data, pos)?;
        let data_type = decode_datatype(data, pos)?;
        let nullable = read_u8(data, pos)? != 0;
        let mut field = Field::new(name, data_type, nullable);
        if read_u8(data, pos)? != 0 {
            field = field.with_id(ColumnId(read_u32(data, pos)?));
        }
        if read_u8(data, pos)? != 0 {
            field = field.with_qualifier(read_str(data, pos)?);
        }
        fields.push(field);
    }
    Ok(Schema::new(fields))
}

pub(crate) fn numeric_elem_byte_width(dt: &DataType) -> Option<usize> {
    match dt {
        DataType::Int8 | DataType::UInt8 => Some(1),
        DataType::Int16 | DataType::UInt16 => Some(2),
        DataType::Int32 | DataType::UInt32 | DataType::Date32 => Some(4),
        DataType::Int64 | DataType::UInt64 | DataType::TimestampMicros => Some(8),
        DataType::Decimal(..) => Some(16),
        _ => None,
    }
}

/// Zero-copy 64-byte-aligned columnar frame encoder/decoder.
pub struct GooseFrame;
