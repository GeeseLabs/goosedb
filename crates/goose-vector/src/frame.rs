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
//! When mounted from an [`AlignedSlab`] (e.g., directly after `lz4_flex::block::decompress_into`
//! or wire framing), all primitive buffers, bitmaps, `Variant` slices/arenas, `Dictionary`
//! indices, and out-of-line `Utf8` string payloads reference the shared slab with zero payload
//! copy and full 64-byte SIMD alignment (`as_ptr() as usize % 64 == 0`).

use std::sync::Arc;

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::TableMap;

use crate::batch::RowVector;
use crate::bitmap::Bitmap;
use crate::buffer::AlignedBuffer;
use crate::buffer::AlignedSlab;
use crate::buffer::CACHE_LINE_ALIGN;
#[cfg(feature = "test-utils")]
use crate::buffer::MutableAlignedSlab;
use crate::buffer::MutableBuffer;
use crate::error::VectorError;
use crate::source::WireColumnEncoding;
use crate::vector::BinaryView;
use crate::vector::DecodedRow;
use crate::vector::DictionaryVector;
use crate::vector::FlatVector;
use crate::vector::StringBuffer;
use crate::vector::StringView;
use crate::vector::VariantSlice;
use crate::vector::Vector;

pub const GOOSE_FRAME_MAGIC: [u8; 4] = *b"GSF1";
pub const GOOSE_FRAME_VERSION: u16 = 1;
pub const GOOSE_FRAME_HEADER_LEN: usize = 64;
/// Frame header flag bit 0: at least one column in this frame uses a [`WireColumnEncoding`]
/// (`tags 4..=7`).
pub const GOOSE_FRAME_FLAG_COLUMN_ENCODED: u16 = 1 << 0;

const MAX_FRAME_ROWS: usize = 4_194_304;
const MAX_FRAME_LOGICAL_BYTES: usize = crate::serialize::MAX_DECOMPRESSED_CHUNK_BYTES;

const COL_ENC_NULL: u8 = 0;
const COL_ENC_FLAT: u8 = 1;
const COL_ENC_CONSTANT: u8 = 2;
const COL_ENC_DICTIONARY: u8 = 3;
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
unsafe trait Pod: Copy + Default + Send + Sync + 'static {}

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
fn align_up_64(n: usize) -> usize {
    (n + (CACHE_LINE_ALIGN - 1)) & !(CACHE_LINE_ALIGN - 1)
}

#[derive(Debug, Clone, Copy)]
struct BufferDesc {
    offset: u64,
    byte_len: u64,
}

fn write_u8(buf: &mut Vec<u8>, v: u8) {
    buf.push(v);
}

pub(super) fn write_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn write_u64(buf: &mut Vec<u8>, v: u64) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn checked_u32(len: usize) -> exn::Result<u32, VectorError> {
    u32::try_from(len)
        .map_err(|_| VectorError::overflow("GooseFrame field length exceeds u32::MAX").into())
}

fn write_str(buf: &mut Vec<u8>, s: &str) -> exn::Result<(), VectorError> {
    write_u32(buf, checked_u32(s.len())?);
    buf.extend_from_slice(s.as_bytes());
    Ok(())
}

fn write_buf_desc(buf: &mut Vec<u8>, desc: BufferDesc) {
    write_u64(buf, desc.offset);
    write_u64(buf, desc.byte_len);
}

pub(super) fn read_bytes<'a>(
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

fn read_u8(data: &[u8], pos: &mut usize) -> exn::Result<u8, VectorError> {
    let bytes = read_bytes(data, pos, 1, "Unexpected EOF reading u8 in GooseFrame")?;
    Ok(u8::from_le_bytes(bytes.try_into().unwrap()))
}

fn read_u16(data: &[u8], pos: &mut usize) -> exn::Result<u16, VectorError> {
    let bytes = read_bytes(data, pos, 2, "Unexpected EOF reading u16 in GooseFrame")?;
    Ok(u16::from_le_bytes(bytes.try_into().unwrap()))
}

pub(super) fn read_u32(data: &[u8], pos: &mut usize) -> exn::Result<u32, VectorError> {
    let bytes = read_bytes(data, pos, 4, "Unexpected EOF reading u32 in GooseFrame")?;
    Ok(u32::from_le_bytes(bytes.try_into().unwrap()))
}

pub(super) fn read_u64(data: &[u8], pos: &mut usize) -> exn::Result<u64, VectorError> {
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

fn read_buf_desc(data: &[u8], pos: &mut usize) -> exn::Result<BufferDesc, VectorError> {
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

fn encode_schema(buf: &mut Vec<u8>, schema: &Schema) -> exn::Result<(), VectorError> {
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

fn decode_schema(data: &[u8], pos: &mut usize) -> exn::Result<Schema, VectorError> {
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

#[derive(Default)]
struct BodyBuilder {
    bytes: Vec<u8>,
}

impl BodyBuilder {
    fn pad_to_64(&mut self) {
        let aligned = align_up_64(self.bytes.len());
        if aligned > self.bytes.len() {
            self.bytes.resize(aligned, 0);
        }
    }

    fn push_bytes(&mut self, raw: &[u8]) -> BufferDesc {
        if raw.is_empty() {
            return BufferDesc {
                offset: 0,
                byte_len: 0,
            };
        }
        self.pad_to_64();
        let offset = self.bytes.len() as u64;
        self.bytes.extend_from_slice(raw);
        BufferDesc {
            offset,
            byte_len: raw.len() as u64,
        }
    }

    fn push_pod_slice<T: Pod>(&mut self, slice: &[T]) -> BufferDesc {
        let byte_len = std::mem::size_of_val(slice);
        if byte_len == 0 {
            return BufferDesc {
                offset: 0,
                byte_len: 0,
            };
        }
        // SAFETY: `T: Pod` has no padding bytes and target is little-endian.
        let raw = unsafe { std::slice::from_raw_parts(slice.as_ptr().cast::<u8>(), byte_len) };
        self.push_bytes(raw)
    }

    fn push_bitmap(&mut self, bm: &Bitmap) -> BufferDesc {
        let words = bm.to_aligned_words();
        self.push_pod_slice(words.as_slice())
    }
}

// Null slots may contain stale views. Inspect only valid slots in both passes.
fn write_arena<'a, T>(
    meta: &mut Vec<u8>,
    body: &mut BodyBuilder,
    values: &'a [T],
    nulls: Option<&Bitmap>,
    kind: &str,
    len: impl Fn(&T) -> u32,
    bytes: impl Fn(&'a T) -> &'a [u8],
) -> exn::Result<(), VectorError> {
    let valid = |row| nulls.is_none_or(|bitmap| bitmap.is_set(row));
    let total = values
        .iter()
        .enumerate()
        .filter(|(row, _)| valid(*row))
        .try_fold(0u32, |total, (_, v)| total.checked_add(len(v)))
        .ok_or_else(|| {
            VectorError::overflow(format!("GooseFrame {kind} arena exceeds 32-bit size limit"))
        })?;
    let mut slices = Vec::with_capacity(values.len());
    let mut arena = Vec::with_capacity(total as usize);
    for (row, v) in values.iter().enumerate() {
        if valid(row) {
            slices.push(VariantSlice {
                offset: checked_u32(arena.len())?,
                len: len(v),
            });
            arena.extend_from_slice(bytes(v));
        } else {
            slices.push(VariantSlice::default());
        }
    }
    write_buf_desc(meta, body.push_pod_slice(&slices));
    write_buf_desc(meta, body.push_bytes(&arena));
    Ok(())
}

fn numeric_elem_byte_width(dt: &DataType) -> Option<usize> {
    match dt {
        DataType::Int8 | DataType::UInt8 => Some(1),
        DataType::Int16 | DataType::UInt16 => Some(2),
        DataType::Int32 | DataType::UInt32 | DataType::Date32 => Some(4),
        DataType::Int64 | DataType::UInt64 | DataType::TimestampMicros => Some(8),
        DataType::Decimal(..) => Some(16),
        _ => None,
    }
}

fn flat_numeric_raw_bytes(flat: &FlatVector) -> Option<usize> {
    let width = numeric_elem_byte_width(&flat.data_type())?;
    flat.len().checked_mul(width)
}

fn encode_nulls_meta_and_body(meta: &mut Vec<u8>, body: &mut BodyBuilder, nulls: Option<&Bitmap>) {
    match nulls {
        None => write_u8(meta, 0),
        Some(n) => {
            write_u8(meta, 1);
            let desc = body.push_bitmap(n);
            write_buf_desc(meta, desc);
        }
    }
}

fn encode_flat_meta_and_body(
    meta: &mut Vec<u8>,
    body: &mut BodyBuilder,
    flat: &FlatVector,
) -> exn::Result<(), VectorError> {
    encode_nulls_meta_and_body(meta, body, flat.nulls());
    crate::match_primitive_types!(|Kind, Prim|
        match flat {
            #(FlatVector::Kind { values, .. } => write_buf_desc(meta, body.push_pod_slice(values.as_slice())),)*
            FlatVector::Boolean { values, .. } => write_buf_desc(meta, body.push_bitmap(values)),
            FlatVector::Decimal128 { values, .. } => write_buf_desc(meta, body.push_pod_slice(values.as_slice())),
            FlatVector::Utf8 { views, buffers, nulls, .. } => write_arena(
                meta, body, views.as_slice(), nulls.as_ref(), "UTF-8", |v| v.len, |v| v.as_bytes(buffers),
            )?,
            FlatVector::Binary { views, buffers, nulls } => write_arena(
                meta, body, views.as_slice(), nulls.as_ref(), "Binary", |v| v.0.len, |v| v.0.as_bytes(buffers),
            )?,
            FlatVector::Variant { slices, arena, nulls } => write_arena(
                meta, body, slices.as_slice(), nulls.as_ref(), "Variant", |v| v.len, |v| v.as_bytes(arena.as_slice()),
            )?,
        }
    );
    Ok(())
}

/// The proved-ASCII prefix has no interior UTF-8 code-point boundaries to reject.
/// Validate the remainder starting at the first block containing a non-ASCII byte.
fn unicode_suffix(bytes: &[u8]) -> exn::Result<Option<(usize, &str)>, VectorError> {
    const BLOCK: usize = 4096;
    let Some(block) = bytes.chunks(BLOCK).position(|chunk| !chunk.is_ascii()) else {
        return Ok(None);
    };
    let prefix = block * BLOCK;
    let suffix = std::str::from_utf8(&bytes[prefix..]).map_err(|e| {
        VectorError::data_corruption(format!("Invalid UTF-8 slab in GooseFrame: {e}"))
    })?;
    Ok(Some((prefix, suffix)))
}

type MountedByteViews<V> = (AlignedBuffer<V>, Arc<Vec<StringBuffer>>, bool);

struct BodyMount<'a> {
    slab: &'a AlignedSlab,
    body_start: usize,
    body_len: usize,
    last_end: usize,
    validate_untrusted: bool,
    logical_bytes_left: usize,
    variant_bytes_left: usize,
    column_decode_budget: Option<&'a mut usize>,
}

impl<'a> BodyMount<'a> {
    fn charge_logical_bytes(&mut self, bytes: usize, rows: usize) -> exn::Result<(), VectorError> {
        if self.validate_untrusted {
            self.logical_bytes_left = self
                .logical_bytes_left
                .checked_sub(bytes.saturating_mul(rows))
                .ok_or_else(|| {
                    VectorError::data_corruption("GooseFrame exceeds logical byte limit")
                })?;
        }
        Ok(())
    }

    fn claim_region(
        &mut self,
        desc: BufferDesc,
        expected_bytes: Option<usize>,
    ) -> exn::Result<(usize, usize), VectorError> {
        let byte_len = usize::try_from(desc.byte_len)
            .map_err(|_| VectorError::data_corruption("GooseFrame buffer length overflow"))?;
        if let Some(exp) = expected_bytes
            && byte_len != exp
        {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame buffer byte_len {byte_len} != expected {exp}"
            )));
        }
        if byte_len == 0 {
            if desc.offset != 0 {
                exn::bail!(VectorError::data_corruption(
                    "GooseFrame empty buffer has non-zero offset"
                ));
            }
            return Ok((self.body_start, 0));
        }
        let offset = usize::try_from(desc.offset)
            .map_err(|_| VectorError::data_corruption("GooseFrame buffer offset overflow"))?;
        if offset % CACHE_LINE_ALIGN != 0 {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame buffer offset {offset} is not 64-byte aligned"
            )));
        }
        if offset < self.last_end {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame overlapping or out-of-order buffer offset {offset} < {}",
                self.last_end
            )));
        }
        let end = offset
            .checked_add(byte_len)
            .ok_or_else(|| VectorError::data_corruption("GooseFrame buffer end overflow"))?;
        if end > self.body_len {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame buffer [{offset}..{end}) exceeds body_len {}",
                self.body_len
            )));
        }
        self.last_end = end;
        Ok((self.body_start + offset, byte_len))
    }

    fn mount_pod<T: Pod>(
        &mut self,
        desc: BufferDesc,
        expected_len: usize,
    ) -> exn::Result<AlignedBuffer<T>, VectorError> {
        let exp_bytes = expected_len
            .checked_mul(std::mem::size_of::<T>())
            .ok_or_else(|| VectorError::data_corruption("GooseFrame element size overflow"))?;
        let (abs_offset, byte_len) = self.claim_region(desc, Some(exp_bytes))?;
        if byte_len == 0 {
            return Ok(AlignedBuffer::empty());
        }
        // SAFETY: `T: Pod` accepts every bit pattern, `abs_offset % 64 == 0`, and
        // `[abs_offset..abs_offset + byte_len)` is bounds-checked inside `self.slab`.
        Ok(unsafe {
            AlignedBuffer::<T>::from_shared_slab_internal(self.slab, abs_offset, expected_len)
        })
    }

    fn mount_bitmap(
        &mut self,
        desc: BufferDesc,
        bit_len: usize,
    ) -> exn::Result<Bitmap, VectorError> {
        let num_words = bit_len.div_ceil(64);
        let words = self.mount_pod::<u64>(desc, num_words)?;
        Ok(Bitmap::from_raw_words(words, bit_len))
    }

    fn mount_byte_views<V: From<StringView> + Copy + Default + Send + Sync + 'static>(
        &mut self,
        meta: &[u8],
        pos: &mut usize,
        validate_utf8: bool,
        num_rows: usize,
        payload_repetitions: usize,
        nulls: Option<&Bitmap>,
    ) -> exn::Result<MountedByteViews<V>, VectorError> {
        let slices_desc = read_buf_desc(meta, pos)?;
        let data_desc = read_buf_desc(meta, pos)?;
        let slices = self.mount_pod::<VariantSlice>(slices_desc, num_rows)?;
        let (data_abs_offset, data_byte_len) = self.claim_region(data_desc, None)?;
        let data_bytes = &self.slab.as_slice()[data_abs_offset..data_abs_offset + data_byte_len];
        let utf8 = if validate_utf8 {
            unicode_suffix(data_bytes)?
        } else {
            None
        };
        let mut views = MutableBuffer::<V>::with_capacity(num_rows);
        let mut external = false;
        for (i, sl) in slices.as_slice().iter().enumerate() {
            if nulls.is_some_and(|n| !n.is_set(i)) {
                views.push(V::default());
                continue;
            }
            let start = sl.offset as usize;
            let len = sl.len as usize;
            let end = start.checked_add(len).ok_or_else(|| {
                VectorError::data_corruption("UTF-8 slice overflow in GooseFrame")
            })?;
            if end > data_byte_len {
                exn::bail!(VectorError::data_corruption(
                    "UTF-8 slice out of bounds in GooseFrame"
                ));
            }
            if utf8.is_some_and(|(prefix, text)| {
                !text.is_char_boundary(start.saturating_sub(prefix))
                    || !text.is_char_boundary(end.saturating_sub(prefix))
            }) {
                exn::bail!(VectorError::data_corruption(
                    "String length splits a UTF-8 character in GooseFrame"
                ));
            }
            self.charge_logical_bytes(len, payload_repetitions)?;
            let bytes = &data_bytes[start..end];
            let view = if len <= StringView::INLINE_MAX {
                StringView::new_inline(bytes)
            } else {
                external = true;
                StringView::try_new_out_of_line(bytes, 0, sl.offset)?
            };
            views.push(view.into());
        }
        let buffers = if external {
            let shared = AlignedBuffer::from_shared_slab_bytes_internal(
                self.slab,
                data_abs_offset,
                data_byte_len,
            );
            vec![StringBuffer::Aligned(shared)]
        } else {
            Vec::new()
        };
        Ok((
            views.freeze(),
            Arc::new(buffers),
            validate_utf8 && utf8.is_none(),
        ))
    }

    fn mount_flat(
        &mut self,
        meta: &[u8],
        pos: &mut usize,
        dt: &DataType,
        num_rows: usize,
        payload_repetitions: usize,
    ) -> exn::Result<FlatVector, VectorError> {
        let has_nulls = read_u8(meta, pos)?;
        let nulls = match has_nulls {
            0 => None,
            1 => {
                let desc = read_buf_desc(meta, pos)?;
                Some(self.mount_bitmap(desc, num_rows)?)
            }
            v => exn::bail!(VectorError::data_corruption(format!(
                "Invalid has_nulls tag {v} in GooseFrame"
            ))),
        };
        macro_rules! mount_values {
            ($kind:ident) => {
                FlatVector::$kind {
                    values: self.mount_pod(read_buf_desc(meta, pos)?, num_rows)?,
                    nulls,
                }
            };
        }
        let flat = match dt {
            DataType::Boolean => {
                let desc = read_buf_desc(meta, pos)?;
                FlatVector::Boolean {
                    values: self.mount_bitmap(desc, num_rows)?,
                    nulls,
                }
            }
            DataType::Int8 => mount_values!(Int8),
            DataType::Int16 => mount_values!(Int16),
            DataType::Int32 => mount_values!(Int32),
            DataType::Int64 => mount_values!(Int64),
            DataType::UInt8 => mount_values!(UInt8),
            DataType::UInt16 => mount_values!(UInt16),
            DataType::UInt32 => mount_values!(UInt32),
            DataType::UInt64 => mount_values!(UInt64),
            DataType::Float32 => mount_values!(Float32),
            DataType::Float64 => mount_values!(Float64),
            DataType::Date32 => mount_values!(Date32),
            DataType::TimestampMicros => mount_values!(TimestampMicros),
            DataType::Decimal(p, s) => {
                let desc = read_buf_desc(meta, pos)?;
                let values = self.mount_pod::<i128>(desc, num_rows)?;
                if self.validate_untrusted {
                    for (row, v) in values.as_slice().iter().enumerate() {
                        if nulls.as_ref().is_none_or(|n| n.is_set(row)) {
                            goose_ir::decimal::checked(*v, *p, *s)
                                .map_err(|e| VectorError::data_corruption(e.to_string()))?;
                        }
                    }
                }
                FlatVector::Decimal128 {
                    values,
                    precision: *p,
                    scale: *s,
                    nulls,
                }
            }
            DataType::Utf8 => {
                let (views, buffers, is_ascii) = self.mount_byte_views::<StringView>(
                    meta,
                    pos,
                    true,
                    num_rows,
                    payload_repetitions,
                    nulls.as_ref(),
                )?;
                FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls,
                    is_ascii,
                }
            }
            DataType::Binary => {
                let (views, buffers, _) = self.mount_byte_views::<BinaryView>(
                    meta,
                    pos,
                    false,
                    num_rows,
                    payload_repetitions,
                    nulls.as_ref(),
                )?;
                FlatVector::Binary {
                    views,
                    buffers,
                    nulls,
                }
            }
            DataType::Variant => {
                let slices_desc = read_buf_desc(meta, pos)?;
                let arena_desc = read_buf_desc(meta, pos)?;
                let slices = self.mount_pod::<VariantSlice>(slices_desc, num_rows)?;
                let (arena_abs_offset, arena_byte_len) = self.claim_region(arena_desc, None)?;
                let arena = AlignedBuffer::from_shared_slab_bytes_internal(
                    self.slab,
                    arena_abs_offset,
                    arena_byte_len,
                );
                let arena_bytes = arena.as_slice();
                for (i, sl) in slices.as_slice().iter().enumerate() {
                    if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                        continue;
                    }
                    let start = sl.offset as usize;
                    let len = sl.len as usize;
                    let end = start.checked_add(len).ok_or_else(|| {
                        VectorError::data_corruption("Variant slice overflow in GooseFrame")
                    })?;
                    if end > arena_byte_len {
                        exn::bail!(VectorError::data_corruption(
                            "Variant slice out of bounds in GooseFrame"
                        ));
                    }
                    self.charge_logical_bytes(len, payload_repetitions)?;
                    if self.validate_untrusted {
                        self.variant_bytes_left =
                            self.variant_bytes_left.checked_sub(len).ok_or_else(|| {
                                VectorError::data_corruption(
                                    "GooseFrame exceeds Variant validation budget",
                                )
                            })?;
                        let vref = goose_ir::VariantRef::from_bytes(&arena_bytes[start..end])
                            .map_err(|e| {
                                VectorError::data_corruption(format!(
                                    "Invalid Variant payload in GooseFrame: {e}"
                                ))
                            })?;
                        vref.validate_deep().map_err(|e| {
                            VectorError::data_corruption(format!(
                                "Corrupt Variant payload in GooseFrame: {e}"
                            ))
                        })?;
                    }
                }
                FlatVector::Variant {
                    slices,
                    arena,
                    nulls,
                }
            }
            DataType::Null => exn::bail!(VectorError::data_corruption(
                "Unexpected DataType::Null in GooseFrame flat column"
            )),
            _ => exn::bail!(VectorError::data_corruption(format!(
                "Unsupported DataType in GooseFrame: {dt:?}"
            ))),
        };
        Ok(flat)
    }
}

/// Encodes a dictionary column as `COL_ENC_DICTIONARY` directly when already compact,
/// compacts referenced `Utf8`/`Binary` entries from a larger or sparse parent dictionary into
/// a dense per-batch dictionary when doing so saves wire bytes, or falls back to `COL_ENC_FLAT`.
fn encode_dictionary_or_flat(
    meta: &mut Vec<u8>,
    body: &mut BodyBuilder,
    col: &Vector,
    d: &DictionaryVector,
    data_type: &DataType,
    num_rows: usize,
) -> exn::Result<(), VectorError> {
    let dict_len = d.values.len();
    let write_dict_direct = |meta: &mut Vec<u8>,
                             body: &mut BodyBuilder,
                             values: &FlatVector,
                             indices: &[u32],
                             nulls: Option<&Bitmap>|
     -> exn::Result<(), VectorError> {
        write_u8(meta, COL_ENC_DICTIONARY);
        write_u32(meta, checked_u32(values.len())?);
        encode_flat_meta_and_body(meta, body, values)?;
        let idx_desc = body.push_pod_slice(indices);
        write_buf_desc(meta, idx_desc);
        match nulls {
            None => write_u8(meta, 0),
            Some(n) => {
                write_u8(meta, 1);
                let n_desc = body.push_bitmap(n);
                write_buf_desc(meta, n_desc);
            }
        }
        Ok(())
    };

    let encode_raw_dict =
        |meta: &mut Vec<u8>, body: &mut BodyBuilder| -> exn::Result<(), VectorError> {
            let normalized;
            let indices = if let Some(valid) = &d.nulls {
                normalized = d
                    .indices
                    .iter()
                    .enumerate()
                    .map(|(row, &index)| if valid.is_set(row) { index } else { 0 })
                    .collect::<Vec<_>>();
                &normalized
            } else {
                d.indices.as_slice()
            };
            write_dict_direct(meta, body, &d.values, indices, d.nulls.as_ref())
        };

    if !matches!(data_type, DataType::Utf8 | DataType::Binary) {
        if dict_len <= num_rows {
            return encode_raw_dict(meta, body);
        }
        write_u8(meta, COL_ENC_FLAT);
        return encode_flat_meta_and_body(meta, body, &col.try_to_flat_shared()?);
    }

    // Already small relative to the batch: keep the dictionary directly with zero remapping.
    if dict_len <= num_rows / 4 {
        return encode_raw_dict(meta, body);
    }
    if num_rows < 8 {
        if dict_len <= num_rows {
            return encode_raw_dict(meta, body);
        }
        write_u8(meta, COL_ENC_FLAT);
        return encode_flat_meta_and_body(meta, body, &col.try_to_flat_shared()?);
    }

    // Compact referenced dictionary entries for this batch. Cap uniqueness at 7/8 of rows
    // so the compacted frame stays strictly below `GooseFrame::encoded_size_bound` and aborts
    // early on high-uniqueness batches.
    let max_unique = (num_rows * 7) / 8;
    let indices = d.indices.as_slice();
    let valid = d.nulls.as_ref();
    let mut used_old = Vec::<u32>::with_capacity(max_unique.min(dict_len).min(256));
    let mut remapped = Vec::<u32>::with_capacity(num_rows);
    let mut unique_payload_bytes = 0usize;
    let mut total_payload_bytes = 0usize;
    let payload_len = |idx: usize| -> usize {
        match d.values.as_ref() {
            FlatVector::Utf8 { views, .. } => views[idx].len as usize,
            FlatVector::Binary { views, .. } => views[idx].0.len as usize,
            _ => 0,
        }
    };

    let mut aborted = false;
    if dict_len <= num_rows.saturating_mul(4) {
        let mut dense = vec![u32::MAX; dict_len];
        for (row, &old_idx) in indices.iter().enumerate() {
            if let Some(bm) = valid
                && !bm.is_set(row)
            {
                remapped.push(0);
                continue;
            }
            let idx_usize = old_idx as usize;
            if idx_usize >= dict_len {
                exn::bail!(VectorError::data_corruption(
                    "Dictionary index out of bounds during GooseFrame encode"
                ));
            }
            let extra = payload_len(idx_usize);
            total_payload_bytes = total_payload_bytes.saturating_add(extra);
            let slot = &mut dense[idx_usize];
            let new_idx = if *slot != u32::MAX {
                *slot
            } else {
                if used_old.len() >= max_unique {
                    aborted = true;
                    break;
                }
                let next = used_old.len() as u32;
                used_old.push(old_idx);
                unique_payload_bytes = unique_payload_bytes.saturating_add(extra);
                *slot = next;
                next
            };
            remapped.push(new_idx);
        }
    } else {
        let mut map = TableMap::<u32, u32>::with_capacity_and_hasher(
            max_unique.min(dict_len),
            Default::default(),
        );
        for (row, &old_idx) in indices.iter().enumerate() {
            if let Some(bm) = valid
                && !bm.is_set(row)
            {
                remapped.push(0);
                continue;
            }
            let idx_usize = old_idx as usize;
            if idx_usize >= dict_len {
                exn::bail!(VectorError::data_corruption(
                    "Dictionary index out of bounds during GooseFrame encode"
                ));
            }
            let extra = payload_len(idx_usize);
            total_payload_bytes = total_payload_bytes.saturating_add(extra);
            let new_idx = match map.entry(old_idx) {
                std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    if used_old.len() >= max_unique {
                        aborted = true;
                        break;
                    }
                    let next = used_old.len() as u32;
                    used_old.push(old_idx);
                    unique_payload_bytes = unique_payload_bytes.saturating_add(extra);
                    *e.insert(next)
                }
            };
            remapped.push(new_idx);
        }
    }

    if aborted || used_old.is_empty() {
        // Flattening can repeat a large payload beyond the reserved dictionary bound.
        if dict_len <= num_rows {
            return encode_raw_dict(meta, body);
        }
        write_u8(meta, COL_ENC_FLAT);
        return encode_flat_meta_and_body(meta, body, &col.try_to_flat_shared()?);
    }

    // Match `write_arena`'s exact wire layout (8B `VariantSlice` + payload bytes per entry):
    // require compacted dictionary encoding (unique entries + 4B index/row) to beat flat.
    let compact_est = used_old
        .len()
        .saturating_mul(8)
        .saturating_add(unique_payload_bytes)
        .saturating_add(num_rows.saturating_mul(4));
    let flat_est = num_rows
        .saturating_mul(8)
        .saturating_add(total_payload_bytes);
    if compact_est >= flat_est {
        write_u8(meta, COL_ENC_FLAT);
        return encode_flat_meta_and_body(meta, body, &col.try_to_flat_shared()?);
    }

    // If most of the parent dictionary is already referenced and fits within `num_rows`,
    // avoid copying `d.values`.
    if dict_len <= num_rows && used_old.len().saturating_mul(4) >= dict_len.saturating_mul(3) {
        return encode_raw_dict(meta, body);
    }

    let compact_values = d.values.take_shared(&used_old);
    write_dict_direct(meta, body, &compact_values, &remapped, d.nulls.as_ref())
}

/// Zero-copy 64-byte-aligned columnar frame encoder/decoder.
pub struct GooseFrame;

impl GooseFrame {
    /// Match the untrusted reader's charges, including inline and repeated payloads.
    pub(crate) fn fits_decode_limits(batch: &RowVector) -> bool {
        let rows = batch.active_rows();
        if rows > MAX_FRAME_ROWS {
            return false;
        }
        let mut bytes = rows.saturating_mul(batch.schema.nominal_row_bytes());
        for column in &batch.columns {
            if !column.data_type().is_variable_width() {
                continue;
            }
            let payload = match column.broadcast_value() {
                Some(value) => rows.saturating_mul(match value {
                    ScalarValue::Utf8(text) => text.len(),
                    ScalarValue::Binary(data) => data.len(),
                    ScalarValue::Variant(data) => data.as_bytes().len(),
                    _ => 0,
                }),
                None => batch.active_indices().fold(0usize, |total, row| {
                    let len = match column.decoded_row(row) {
                        Some(DecodedRow::Flat(FlatVector::Utf8 { views, .. }, i)) => views[i].len,
                        Some(DecodedRow::Flat(FlatVector::Binary { views, .. }, i)) => {
                            views[i].0.len
                        }
                        Some(DecodedRow::Flat(FlatVector::Variant { slices, .. }, i)) => {
                            slices[i].len
                        }
                        _ => 0,
                    };
                    total.saturating_add(len as usize)
                }),
            };
            bytes = bytes.saturating_add(payload);
        }
        bytes <= MAX_FRAME_LOGICAL_BYTES
    }

    /// Conservative peak workspace for gathering columns, packing the aligned body,
    /// and copying the finished frame into an initially empty destination buffer.
    pub fn encode_workspace_bound(batch: &RowVector) -> usize {
        // Gathered values, packed variable-width columns, a growing body and
        // the destination frame can all coexist until the encoder returns.
        Self::encoded_size_bound(batch).saturating_mul(5)
    }

    /// Upper bound on the serialized frame including metadata and alignment.
    pub fn encoded_size_bound(batch: &RowVector) -> usize {
        Self::encoded_size_bound_with_schema(&batch.schema, batch)
    }

    /// Upper bound on the serialized frame using an externally supplied schema.
    fn encoded_size_bound_with_schema(schema: &Schema, batch: &RowVector) -> usize {
        fn flattened(
            column: &Vector,
            dt: &DataType,
            rows: usize,
            select: Option<&crate::bitmap::SelectivityVector>,
        ) -> usize {
            // The nominal widths include room for inline byte views. A gathered
            // dictionary may also own an index and null flag per output row.
            let descriptors = rows.saturating_mul(dt.nominal_byte_width().saturating_add(5));
            descriptors.saturating_add(column.payload_bytes_for(0..column.len(), select, rows))
        }

        let rows = batch.active_rows();
        let mut bytes = 2 * GOOSE_FRAME_HEADER_LEN;
        for (column, field) in batch.columns.iter().zip(&schema.fields) {
            let width = match column {
                Vector::Constant(_) => flattened(column, &field.data_type, 1, None),
                Vector::Dictionary(d) if d.values.len() <= rows => flattened(
                    &d.values.to_vector(),
                    &field.data_type,
                    d.values.len(),
                    None,
                )
                .saturating_add(rows.saturating_mul(5)),
                _ => flattened(column, &field.data_type, rows, batch.selection.as_ref()),
            };
            // At most five aligned buffers and their descriptors per column.
            bytes = bytes
                .saturating_add(8 * CACHE_LINE_ALIGN)
                .saturating_add(field.name.len())
                .saturating_add(field.qualifier.as_deref().map_or(0, str::len))
                .saturating_add(width);
        }
        bytes
    }

    /// Encodes a [`RowVector`] into a single 64-byte-aligned `GooseFrame` byte buffer.
    #[cfg(feature = "test-utils")]
    pub fn encode_batch(batch: &RowVector) -> Vec<u8> {
        let mut out = Vec::new();
        Self::encode_batch_into(batch, &mut out);
        out
    }

    /// Encodes a [`RowVector`] directly into a 64-byte-aligned [`AlignedSlab`].
    #[cfg(feature = "test-utils")]
    pub fn encode_batch_aligned(batch: &RowVector) -> AlignedSlab {
        let bytes = Self::encode_batch(batch);
        MutableAlignedSlab::from_slice(&bytes).freeze()
    }

    /// Appends one complete `GooseFrame` encoding of `batch` into `out`.
    pub fn encode_batch_into(batch: &RowVector, out: &mut Vec<u8>) {
        Self::try_encode_batch_into(batch, out).expect("validated frame dimensions");
    }

    /// Returns `true` when `frame` starts with a valid `GooseFrame` header whose
    /// [`GOOSE_FRAME_FLAG_COLUMN_ENCODED`] bit is set.
    #[inline]
    pub fn is_column_encoded(frame: &[u8]) -> bool {
        frame.len() >= GOOSE_FRAME_HEADER_LEN
            && frame[0..4] == GOOSE_FRAME_MAGIC
            && (u16::from_le_bytes([frame[6], frame[7]]) & GOOSE_FRAME_FLAG_COLUMN_ENCODED) != 0
    }

    pub fn try_encode_batch_into(
        batch: &RowVector,
        out: &mut Vec<u8>,
    ) -> exn::Result<(), VectorError> {
        Self::try_encode_batch_with_schema_into(&batch.schema, batch, &[], None, out).map(|_| ())
    }

    /// Appends one complete `GooseFrame` encoding of `batch` into `out`, applying per-column
    /// [`WireColumnEncoding`] hints when a [`crate::WireColumnCodec`] is installed and the
    /// encoded payload is strictly smaller than the raw flat values buffer.
    pub fn try_encode_batch_with_column_codecs(
        batch: &RowVector,
        hints: &[Option<WireColumnEncoding>],
        reports: Option<&mut Vec<ColEncodeReport>>,
        out: &mut Vec<u8>,
    ) -> exn::Result<FrameEncodeOutcome, VectorError> {
        Self::try_encode_batch_with_schema_into(&batch.schema, batch, hints, reports, out)
    }

    fn try_encode_batch_with_schema_into(
        schema: &Schema,
        batch: &RowVector,
        hints: &[Option<WireColumnEncoding>],
        mut reports: Option<&mut Vec<ColEncodeReport>>,
        out: &mut Vec<u8>,
    ) -> exn::Result<FrameEncodeOutcome, VectorError> {
        let rows = u32::try_from(batch.active_rows())
            .map_err(|_| VectorError::overflow("Frame row count exceeds u32"))?;
        let cols = u32::try_from(schema.len())
            .map_err(|_| VectorError::overflow("Frame column count exceeds u32"))?;
        let compacted;
        let batch = if batch.selection.is_some() {
            compacted = batch.compact();
            &compacted
        } else {
            batch
        };
        let col_codec = if hints.iter().any(Option::is_some) {
            crate::source::wire_column_codec()
        } else {
            None
        };
        let mut col_scratch = Vec::new();
        if let Some(rep) = reports.as_deref_mut() {
            rep.clear();
            rep.reserve(schema.len());
        }
        let mut outcome = FrameEncodeOutcome::default();
        let mut meta = Vec::new();
        let mut body = BodyBuilder::default();

        encode_schema(&mut meta, schema)?;
        for (col_idx, (col, field)) in batch.columns.iter().zip(&schema.fields).enumerate() {
            let widened = col.widen_narrow_decimal(&field.data_type);
            let col = widened.as_ref().unwrap_or(col);
            let hint = hints.get(col_idx).copied().flatten();
            if field.data_type == DataType::Null {
                write_u8(&mut meta, COL_ENC_NULL);
                if let Some(rep) = reports.as_deref_mut() {
                    rep.push(ColEncodeReport::default());
                }
                continue;
            }
            match col {
                Vector::Constant(c) => {
                    let body_before = body.bytes.len();
                    write_u8(&mut meta, COL_ENC_CONSTANT);
                    let one = Vector::Constant(c.with_len(1)).try_to_flat()?;
                    encode_flat_meta_and_body(&mut meta, &mut body, &one)?;
                    outcome.unencoded_payload_bytes = outcome
                        .unencoded_payload_bytes
                        .saturating_add(body.bytes.len() - body_before);
                    if let Some(rep) = reports.as_deref_mut() {
                        rep.push(ColEncodeReport::default());
                    }
                }
                Vector::Dictionary(d) => {
                    let body_before = body.bytes.len();
                    encode_dictionary_or_flat(
                        &mut meta,
                        &mut body,
                        col,
                        d,
                        &field.data_type,
                        batch.num_rows,
                    )?;
                    outcome.unencoded_payload_bytes = outcome
                        .unencoded_payload_bytes
                        .saturating_add(body.bytes.len() - body_before);
                    if let Some(rep) = reports.as_deref_mut() {
                        rep.push(ColEncodeReport::default());
                    }
                }
                _ => {
                    let flat = col.try_to_flat()?;
                    let mut col_report = ColEncodeReport::default();
                    let mut wrote_encoded = false;
                    if let (Some(enc), Some(codec), Some(raw_bytes)) =
                        (hint, col_codec.as_deref(), flat_numeric_raw_bytes(&flat))
                        && raw_bytes > 0
                    {
                        col_scratch.clear();
                        let encoded = codec.encode_flat_values(&flat, enc, &mut col_scratch)?;
                        col_report.raw_bytes = raw_bytes;
                        if encoded && col_scratch.len() < raw_bytes {
                            write_u8(&mut meta, enc.tag());
                            encode_nulls_meta_and_body(&mut meta, &mut body, flat.nulls());
                            write_buf_desc(&mut meta, body.push_bytes(&col_scratch));
                            outcome.used_column_encoding = true;
                            outcome.decoded_column_bytes =
                                outcome.decoded_column_bytes.saturating_add(raw_bytes);
                            col_report.encoded_bytes = col_scratch.len();
                            col_report.used_encoding = Some(enc);
                            wrote_encoded = true;
                        } else {
                            col_report.encoded_bytes = if encoded {
                                col_scratch.len()
                            } else {
                                raw_bytes
                            };
                        }
                    }
                    if !wrote_encoded {
                        let body_before = body.bytes.len();
                        write_u8(&mut meta, COL_ENC_FLAT);
                        encode_flat_meta_and_body(&mut meta, &mut body, &flat)?;
                        outcome.unencoded_payload_bytes = outcome
                            .unencoded_payload_bytes
                            .saturating_add(body.bytes.len() - body_before);
                    }
                    if let Some(rep) = reports.as_deref_mut() {
                        rep.push(col_report);
                    }
                }
            }
        }

        let meta_len = meta.len();
        let meta_len_wire = u32::try_from(meta_len)
            .map_err(|_| VectorError::overflow("Frame metadata exceeds u32"))?;
        let padded_meta_len = align_up_64(meta_len);
        let body_len = body.bytes.len();
        let total_len = GOOSE_FRAME_HEADER_LEN + padded_meta_len + body_len;
        let flags: u16 = if outcome.used_column_encoding {
            GOOSE_FRAME_FLAG_COLUMN_ENCODED
        } else {
            0
        };

        // Reserve 8 extra bytes when column-encoded so
        // `RowVectorChunkEncoder::finish_maybe_compressed` can shift the payload in place
        // for `decoded_column_bytes: u64` with zero reallocation.
        let header_headroom = usize::from(outcome.used_column_encoding) * 8;
        let start = out.len();
        out.reserve(total_len.saturating_add(header_headroom));
        out.extend_from_slice(&GOOSE_FRAME_MAGIC);
        out.extend_from_slice(&GOOSE_FRAME_VERSION.to_le_bytes());
        out.extend_from_slice(&flags.to_le_bytes());
        out.extend_from_slice(&rows.to_le_bytes());
        out.extend_from_slice(&cols.to_le_bytes());
        out.extend_from_slice(&meta_len_wire.to_le_bytes());
        out.extend_from_slice(&(body_len as u64).to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes()); // reserved
        out.resize(start + GOOSE_FRAME_HEADER_LEN, 0);
        out.extend_from_slice(&meta);
        out.resize(start + GOOSE_FRAME_HEADER_LEN + padded_meta_len, 0);
        out.extend_from_slice(&body.bytes);
        Ok(outcome)
    }

    /// Zero-copy mounts a [`RowVector`] from a 64-byte-aligned [`AlignedSlab`] with full untrusted
    /// validation (schema, alignment, bounds, non-overlap, UTF-8 boundaries, Decimal bounds,
    /// dictionary domain, and deep Variant validation).
    pub fn mount_slab(slab: AlignedSlab) -> exn::Result<RowVector, VectorError> {
        Self::mount_slab_inner(&slab, None, true, None)
    }

    /// Zero-copy mounts a [`RowVector`] from a CRC32-verified local spill [`AlignedSlab`],
    /// preserving all structural, alignment, UTF-8 boundary, and dictionary-domain checks while
    /// skipping redundant deep recursive `VariantRef::validate_deep` traversals. Writer-origin
    /// views and a valid compression checksum alone do not certify the text payload.
    pub fn mount_slab_trusted(slab: AlignedSlab) -> exn::Result<RowVector, VectorError> {
        Self::mount_slab_inner(&slab, None, false, None)
    }

    /// Zero-copy mounts a [`RowVector`] while optionally reusing a shared `Arc<Schema>` when the
    /// frame's decoded schema matches and enforcing an optional pre-reserved column decode budget.
    pub(crate) fn mount_slab_with_schema(
        slab: AlignedSlab,
        shared_schema: Option<&Arc<Schema>>,
        column_decode_budget: Option<&mut usize>,
    ) -> exn::Result<RowVector, VectorError> {
        Self::mount_slab_inner(&slab, shared_schema, true, column_decode_budget)
    }

    fn mount_slab_inner(
        slab: &AlignedSlab,
        shared_schema: Option<&Arc<Schema>>,
        validate_untrusted: bool,
        column_decode_budget: Option<&mut usize>,
    ) -> exn::Result<RowVector, VectorError> {
        let bytes = slab.as_slice();
        if bytes.len() < GOOSE_FRAME_HEADER_LEN {
            exn::bail!(VectorError::data_corruption(format!(
                "Truncated GooseFrame header: {} < {GOOSE_FRAME_HEADER_LEN}",
                bytes.len()
            )));
        }
        if bytes[0..4] != GOOSE_FRAME_MAGIC {
            exn::bail!(VectorError::data_corruption(
                "Invalid GooseFrame magic bytes"
            ));
        }
        let mut hpos = 4usize;
        let version = read_u16(bytes, &mut hpos)?;
        if version != GOOSE_FRAME_VERSION {
            exn::bail!(VectorError::data_corruption(format!(
                "Unsupported GooseFrame version {version}"
            )));
        }
        let flags = read_u16(bytes, &mut hpos)?;
        if flags & !GOOSE_FRAME_FLAG_COLUMN_ENCODED != 0 {
            exn::bail!(VectorError::data_corruption(format!(
                "Unsupported GooseFrame flags {flags:#x}"
            )));
        }
        let num_rows = read_u32(bytes, &mut hpos)? as usize;
        if validate_untrusted && num_rows > MAX_FRAME_ROWS {
            exn::bail!(VectorError::data_corruption("GooseFrame exceeds row limit"));
        }
        let num_cols = read_u32(bytes, &mut hpos)? as usize;
        let meta_len = read_u32(bytes, &mut hpos)? as usize;
        let body_len = usize::try_from(read_u64(bytes, &mut hpos)?)
            .map_err(|_| VectorError::data_corruption("GooseFrame body_len overflow"))?;
        let reserved = read_u32(bytes, &mut hpos)?;
        if reserved != 0 {
            exn::bail!(VectorError::data_corruption(
                "Non-zero reserved field in GooseFrame header"
            ));
        }
        let padded_meta_len = align_up_64(meta_len);
        let body_start = GOOSE_FRAME_HEADER_LEN
            .checked_add(padded_meta_len)
            .ok_or_else(|| VectorError::data_corruption("GooseFrame metadata length overflow"))?;
        let expected_total = body_start
            .checked_add(body_len)
            .ok_or_else(|| VectorError::data_corruption("GooseFrame total length overflow"))?;
        if bytes.len() != expected_total {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame length {} != expected {expected_total}",
                bytes.len()
            )));
        }

        let meta = &bytes[GOOSE_FRAME_HEADER_LEN..GOOSE_FRAME_HEADER_LEN + meta_len];
        let mut mpos = 0usize;
        let decoded_schema = decode_schema(meta, &mut mpos)?;
        if decoded_schema.len() != num_cols {
            exn::bail!(VectorError::data_corruption(format!(
                "GooseFrame schema column count {} != header num_cols {num_cols}",
                decoded_schema.len()
            )));
        }
        let schema = match shared_schema {
            Some(existing) if existing.as_ref() == &decoded_schema => Arc::clone(existing),
            _ => Arc::new(decoded_schema),
        };

        let mut mount = BodyMount {
            slab,
            body_start,
            body_len,
            last_end: 0,
            validate_untrusted,
            logical_bytes_left: MAX_FRAME_LOGICAL_BYTES,
            variant_bytes_left: MAX_FRAME_LOGICAL_BYTES,
            column_decode_budget,
        };

        let mut cols = Vec::with_capacity(num_cols);
        for field in &schema.fields {
            let dt = &field.data_type;
            mount.charge_logical_bytes(dt.nominal_byte_width(), num_rows)?;
            let enc = read_u8(meta, &mut mpos)?;
            let col = match enc {
                COL_ENC_NULL => {
                    if *dt != DataType::Null {
                        exn::bail!(VectorError::data_corruption(
                            "Null column encoding used for non-Null DataType in GooseFrame"
                        ));
                    }
                    Vector::new_null(DataType::Null, num_rows)
                }
                COL_ENC_FLAT => Vector::Flat(mount.mount_flat(meta, &mut mpos, dt, num_rows, 1)?),
                COL_ENC_CONSTANT => {
                    let single = mount.mount_flat(meta, &mut mpos, dt, 1, num_rows)?;
                    Vector::new_constant(single.get_scalar(0), num_rows)
                }
                COL_ENC_DICTIONARY => {
                    let dict_len = read_u32(meta, &mut mpos)? as usize;
                    if dict_len > num_rows {
                        exn::bail!(VectorError::data_corruption(
                            "Dictionary exceeds chunk row count"
                        ));
                    }
                    let values = mount.mount_flat(meta, &mut mpos, dt, dict_len, 0)?;
                    let idx_desc = read_buf_desc(meta, &mut mpos)?;
                    let indices = mount.mount_pod::<u32>(idx_desc, num_rows)?;
                    let has_nulls = read_u8(meta, &mut mpos)?;
                    let nulls = match has_nulls {
                        0 => None,
                        1 => {
                            let n_desc = read_buf_desc(meta, &mut mpos)?;
                            Some(mount.mount_bitmap(n_desc, num_rows)?)
                        }
                        v => exn::bail!(VectorError::data_corruption(format!(
                            "Invalid dictionary has_nulls tag {v} in GooseFrame"
                        ))),
                    };
                    if dict_len == 0
                        && num_rows != 0
                        && nulls.as_ref().is_some_and(|v| !v.any_set())
                    {
                        Vector::new_null(dt.clone(), num_rows)
                    } else {
                        for (row, &index) in indices.iter().enumerate() {
                            if nulls.as_ref().is_some_and(|valid| !valid.is_set(row)) {
                                continue;
                            }
                            let index = index as usize;
                            if index >= dict_len {
                                exn::bail!(VectorError::data_corruption(
                                    "Dictionary key outside value domain"
                                ));
                            }
                            if validate_untrusted
                                && dt.is_variable_width()
                                && !values.is_null(index)
                            {
                                let len = match &values {
                                    FlatVector::Utf8 { views, .. } => views[index].len,
                                    FlatVector::Binary { views, .. } => views[index].0.len,
                                    FlatVector::Variant { slices, .. } => slices[index].len,
                                    _ => unreachable!("variable-width dictionary datatype"),
                                };
                                mount.charge_logical_bytes(len as usize, 1)?;
                            }
                        }
                        Vector::Dictionary(DictionaryVector {
                            values: Arc::new(values),
                            indices,
                            nulls,
                        })
                    }
                }
                other => {
                    let Some(wire_enc) = WireColumnEncoding::from_tag(other) else {
                        exn::bail!(VectorError::data_corruption(format!(
                            "Unknown column encoding {other} in GooseFrame"
                        )));
                    };
                    if flags & GOOSE_FRAME_FLAG_COLUMN_ENCODED == 0 {
                        exn::bail!(VectorError::data_corruption(
                            "Column-encoded tag set without GOOSE_FRAME_FLAG_COLUMN_ENCODED header flag"
                        ));
                    }
                    let elem_width = numeric_elem_byte_width(dt).ok_or_else(|| {
                        VectorError::data_corruption(format!(
                            "Column encoding {wire_enc:?} unsupported for DataType {dt:?}"
                        ))
                    })?;
                    let decoded_bytes = num_rows.checked_mul(elem_width).ok_or_else(|| {
                        VectorError::data_corruption("Column-encoded decoded byte count overflow")
                    })?;
                    if let Some(budget) = mount.column_decode_budget.as_deref_mut() {
                        *budget = budget.checked_sub(decoded_bytes).ok_or_else(|| {
                            VectorError::data_corruption(
                                "Column-encoded GooseFrame exceeds chunk decoded_column_bytes reservation",
                            )
                        })?;
                    }
                    let has_nulls = read_u8(meta, &mut mpos)?;
                    let nulls = match has_nulls {
                        0 => None,
                        1 => {
                            let desc = read_buf_desc(meta, &mut mpos)?;
                            Some(mount.mount_bitmap(desc, num_rows)?)
                        }
                        v => exn::bail!(VectorError::data_corruption(format!(
                            "Invalid has_nulls tag {v} in GooseFrame"
                        ))),
                    };
                    let data_desc = read_buf_desc(meta, &mut mpos)?;
                    let (abs_offset, byte_len) = mount.claim_region(data_desc, None)?;
                    let encoded_body = &mount.slab.as_slice()[abs_offset..abs_offset + byte_len];
                    let codec = crate::source::wire_column_codec().ok_or_else(|| {
                        VectorError::data_corruption(
                            "Column-encoded GooseFrame received without WireColumnCodec installed",
                        )
                    })?;
                    let flat = codec.decode_flat_values(
                        wire_enc,
                        dt,
                        num_rows,
                        nulls,
                        encoded_body,
                        mount.validate_untrusted,
                    )?;
                    if flat.len() != num_rows || flat.data_type() != *dt {
                        exn::bail!(VectorError::data_corruption(
                            "Column codec returned mismatched row count or DataType"
                        ));
                    }
                    Vector::Flat(flat)
                }
            };
            cols.push(col);
        }

        if mpos != meta.len() {
            exn::bail!(VectorError::data_corruption(
                "Trailing metadata bytes in GooseFrame"
            ));
        }

        RowVector::new_with_rows(schema, cols, num_rows)
    }
}

#[doc(hidden)]
#[cfg(feature = "test-utils")]
pub fn remaining_frame_budget(limit: usize, charges: &[(usize, usize)]) -> Option<usize> {
    let slab = AlignedSlab::from_slice(&[]);
    let mut mount = BodyMount {
        slab: &slab,
        body_start: 0,
        body_len: 0,
        last_end: 0,
        validate_untrusted: true,
        logical_bytes_left: limit,
        variant_bytes_left: limit,
        column_decode_budget: None,
    };
    for &(width, rows) in charges {
        mount.charge_logical_bytes(width, rows).ok()?;
    }
    Some(mount.logical_bytes_left)
}

#[doc(hidden)]
#[cfg(feature = "test-utils")]
pub fn is_ascii_frame(bytes: &[u8]) -> bool {
    matches!(unicode_suffix(bytes), Ok(None))
}
