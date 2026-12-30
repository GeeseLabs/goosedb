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

//! Zero-copy `GooseFrame` slab mounting and untrusted payload validation.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Schema;

use crate::batch::RowVector;
use crate::bitmap::Bitmap;
use crate::buffer::AlignedBuffer;
use crate::buffer::AlignedSlab;
use crate::buffer::CACHE_LINE_ALIGN;
use crate::buffer::MutableBuffer;
use crate::error::VectorError;
use crate::frame::BufferDesc;
use crate::frame::COL_ENC_CONSTANT;
use crate::frame::COL_ENC_DICTIONARY;
use crate::frame::COL_ENC_FLAT;
use crate::frame::COL_ENC_NULL;
use crate::frame::GOOSE_FRAME_FLAG_COLUMN_ENCODED;
use crate::frame::GOOSE_FRAME_HEADER_LEN;
use crate::frame::GOOSE_FRAME_MAGIC;
use crate::frame::GOOSE_FRAME_VERSION;
use crate::frame::GooseFrame;
use crate::frame::MAX_FRAME_LOGICAL_BYTES;
use crate::frame::MAX_FRAME_ROWS;
use crate::frame::Pod;
use crate::frame::align_up_64;
use crate::frame::decode_schema;
use crate::frame::numeric_elem_byte_width;
use crate::frame::read_buf_desc;
use crate::frame::read_u8;
use crate::frame::read_u16;
use crate::frame::read_u32;
use crate::frame::read_u64;
use crate::source::WireColumnEncoding;
use crate::vector::BinaryView;
use crate::vector::DictionaryVector;
use crate::vector::FlatVector;
use crate::vector::StringBuffer;
use crate::vector::StringView;
use crate::vector::VariantSlice;
use crate::vector::Vector;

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

impl GooseFrame {
    /// Zero-copy mounts a [`RowVector`] from a 64-byte-aligned [`AlignedSlab`] with full untrusted
    /// validation (schema, alignment, bounds, non-overlap, UTF-8 boundaries, Decimal bounds,
    /// dictionary domain, and deep Variant validation).
    pub fn mount_slab(slab: AlignedSlab) -> exn::Result<RowVector, VectorError> {
        Self::mount_slab_inner(&slab, None, true, None, None)
    }

    /// Zero-copy mounts a [`RowVector`] from a 64-byte-aligned [`AlignedSlab`], decoding any
    /// column-encoded payloads with `codec`.
    pub fn mount_slab_with_codec(
        slab: AlignedSlab,
        codec: Option<&dyn crate::WireColumnCodec>,
    ) -> exn::Result<RowVector, VectorError> {
        Self::mount_slab_inner(&slab, None, true, None, codec)
    }

    /// Zero-copy mounts a [`RowVector`] from a CRC32-verified local spill [`AlignedSlab`],
    /// preserving all structural, alignment, UTF-8 boundary, and dictionary-domain checks while
    /// skipping redundant deep recursive `VariantRef::validate_deep` traversals. Writer-origin
    /// views and a valid compression checksum alone do not certify the text payload.
    pub fn mount_slab_trusted(slab: AlignedSlab) -> exn::Result<RowVector, VectorError> {
        Self::mount_slab_inner(&slab, None, false, None, None)
    }

    /// Zero-copy mounts a [`RowVector`] while optionally reusing a shared `Arc<Schema>` when the
    /// frame's decoded schema matches and enforcing an optional pre-reserved column decode budget.
    pub(crate) fn mount_slab_with_schema(
        slab: AlignedSlab,
        shared_schema: Option<&Arc<Schema>>,
        column_decode_budget: Option<&mut usize>,
        col_codec: Option<&dyn crate::WireColumnCodec>,
    ) -> exn::Result<RowVector, VectorError> {
        Self::mount_slab_inner(&slab, shared_schema, true, column_decode_budget, col_codec)
    }

    fn mount_slab_inner(
        slab: &AlignedSlab,
        shared_schema: Option<&Arc<Schema>>,
        validate_untrusted: bool,
        column_decode_budget: Option<&mut usize>,
        col_codec: Option<&dyn crate::WireColumnCodec>,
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
                    let codec = col_codec.ok_or_else(|| {
                        VectorError::data_corruption(
                            "Column-encoded GooseFrame received without a WireColumnCodec",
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
