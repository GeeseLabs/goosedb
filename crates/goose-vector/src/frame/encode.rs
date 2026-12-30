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

//! `GooseFrame` sizing bounds, dictionary compaction, and aligned batch serialization.

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::TableMap;

use crate::batch::RowVector;
use crate::bitmap::Bitmap;
#[cfg(feature = "test-utils")]
use crate::buffer::AlignedSlab;
use crate::buffer::CACHE_LINE_ALIGN;
#[cfg(feature = "test-utils")]
use crate::buffer::MutableAlignedSlab;
use crate::error::VectorError;
use crate::frame::BufferDesc;
use crate::frame::COL_ENC_CONSTANT;
use crate::frame::COL_ENC_DICTIONARY;
use crate::frame::COL_ENC_FLAT;
use crate::frame::COL_ENC_NULL;
use crate::frame::ColEncodeReport;
use crate::frame::FrameEncodeOutcome;
use crate::frame::GOOSE_FRAME_FLAG_COLUMN_ENCODED;
use crate::frame::GOOSE_FRAME_HEADER_LEN;
use crate::frame::GOOSE_FRAME_MAGIC;
use crate::frame::GOOSE_FRAME_VERSION;
use crate::frame::GooseFrame;
use crate::frame::MAX_FRAME_LOGICAL_BYTES;
use crate::frame::MAX_FRAME_ROWS;
use crate::frame::Pod;
use crate::frame::align_up_64;
use crate::frame::checked_u32;
use crate::frame::encode_schema;
use crate::frame::numeric_elem_byte_width;
use crate::frame::write_buf_desc;
use crate::frame::write_u8;
use crate::frame::write_u32;
use crate::source::WireColumnEncoding;
use crate::vector::DecodedRow;
use crate::vector::DictionaryVector;
use crate::vector::FlatVector;
use crate::vector::VariantSlice;
use crate::vector::Vector;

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
    #[cfg(feature = "test-utils")]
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
        Self::try_encode_batch_with_schema_into(&batch.schema, batch, &[], None, None, out)
            .map(|_| ())
    }

    /// Appends one complete `GooseFrame` encoding of `batch` into `out`, applying per-column
    /// [`WireColumnEncoding`] hints when `codec` is provided and the encoded payload is strictly
    /// smaller than the raw flat values buffer.
    pub fn try_encode_batch_with_column_codecs(
        batch: &RowVector,
        hints: &[Option<WireColumnEncoding>],
        codec: Option<&dyn crate::WireColumnCodec>,
        reports: Option<&mut Vec<ColEncodeReport>>,
        out: &mut Vec<u8>,
    ) -> exn::Result<FrameEncodeOutcome, VectorError> {
        Self::try_encode_batch_with_schema_into(&batch.schema, batch, hints, codec, reports, out)
    }

    fn try_encode_batch_with_schema_into(
        schema: &Schema,
        batch: &RowVector,
        hints: &[Option<WireColumnEncoding>],
        col_codec: Option<&dyn crate::WireColumnCodec>,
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
            col_codec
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
                        (hint, col_codec, flat_numeric_raw_bytes(&flat))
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
}
