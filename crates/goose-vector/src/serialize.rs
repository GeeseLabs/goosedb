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

//! Wire and shuffle chunk codec unified over 64-byte-aligned [`GooseFrame`].

use std::sync::Arc;

use goose_ir::Schema;

use crate::batch::RowVector;
use crate::buffer::MutableAlignedSlab;
use crate::error::VectorError;
use crate::frame::ColEncodeReport;
use crate::frame::FrameEncodeOutcome;
use crate::frame::GooseFrame;
use crate::frame::read_bytes;
use crate::frame::read_u32;
use crate::frame::read_u64;
use crate::frame::write_u32;
use crate::source::WireColumnCodec;
use crate::source::WireColumnEncoding;

/// Bit 31 in the leading `batch_count` header word marks a compressed chunk payload:
/// `[batch_count | COMPRESSED_CHUNK_FLAG: u32 LE][uncompressed_len: u32 LE][compressed_frames]`.
pub const COMPRESSED_CHUNK_FLAG: u32 = 0x8000_0000;

/// Bit 30 in the leading `batch_count` header word marks a column-encoded chunk payload:
/// `[batch_count | COLUMN_ENCODED_CHUNK_FLAG: u32 LE][decoded_column_bytes: u64 LE][frames]`.
/// When both flags are set, `uncompressed_len: u32 LE` precedes `decoded_column_bytes: u64 LE`.
pub const COLUMN_ENCODED_CHUNK_FLAG: u32 = 0x4000_0000;

const CHUNK_FLAGS_MASK: u32 = COMPRESSED_CHUNK_FLAG | COLUMN_ENCODED_CHUNK_FLAG;
const MAX_CHUNK_BATCH_COUNT: u32 = (!CHUNK_FLAGS_MASK) - 1;

/// Minimum raw frame payload size (`1 KiB`) before attempting wire block compression.
const MIN_COMPRESS_RAW_BYTES: usize = 1024;
pub(crate) const MAX_DECOMPRESSED_CHUNK_BYTES: usize = 512 * 1024 * 1024;

/// Incrementally encodes morsels from one physical exchange as length-prefixed [`GooseFrame`]s.
/// Each append consumes only the selected values, so the wire size is independent of shared arenas.
#[derive(Default)]
pub struct RowVectorChunkEncoder {
    buf: Vec<u8>,
    batch_count: u32,
    used_column_encoding: bool,
    decoded_column_bytes: usize,
    unencoded_payload_bytes: usize,
}

impl RowVectorChunkEncoder {
    pub fn push(&mut self, batch: &RowVector) {
        self.try_push(batch)
            .expect("validated wire chunk dimensions");
    }

    pub fn try_push(&mut self, batch: &RowVector) -> exn::Result<(), VectorError> {
        self.try_push_with_column_codecs(batch, &[], None, None)
            .map(|_| ())
    }

    pub fn try_push_with_column_codecs(
        &mut self,
        batch: &RowVector,
        hints: &[Option<WireColumnEncoding>],
        codec: Option<&dyn WireColumnCodec>,
        reports: Option<&mut Vec<ColEncodeReport>>,
    ) -> exn::Result<FrameEncodeOutcome, VectorError> {
        if !GooseFrame::fits_decode_limits(batch) {
            exn::bail!(VectorError::overflow(
                "Wire frame exceeds row or logical byte limit"
            ));
        }
        self.append_frame(batch, hints, codec, reports)
    }

    fn append_frame(
        &mut self,
        batch: &RowVector,
        hints: &[Option<WireColumnEncoding>],
        codec: Option<&dyn WireColumnCodec>,
        reports: Option<&mut Vec<ColEncodeReport>>,
    ) -> exn::Result<FrameEncodeOutcome, VectorError> {
        if self.batch_count >= MAX_CHUNK_BATCH_COUNT {
            exn::bail!(VectorError::overflow(
                "Wire chunk batch count exceeds 2^30 - 1"
            ));
        }
        let initial = self.buf.len();
        if self.batch_count == 0 {
            write_u32(&mut self.buf, 0);
        }
        let len_pos = self.buf.len();
        write_u32(&mut self.buf, 0);
        let result = GooseFrame::try_encode_batch_with_column_codecs(
            batch,
            hints,
            codec,
            reports,
            &mut self.buf,
        )
        .and_then(|outcome| {
            let frame_len = u32::try_from(self.buf.len() - len_pos - 4)
                .map_err(|_| VectorError::overflow("Wire frame exceeds u32 length"))?;
            let next_decoded = self
                .decoded_column_bytes
                .checked_add(outcome.decoded_column_bytes)
                .ok_or_else(|| VectorError::overflow("Wire chunk decoded column bytes overflow"))?;
            let payload_len = self.buf.len().saturating_sub(4);
            if next_decoded > MAX_DECOMPRESSED_CHUNK_BYTES
                || payload_len
                    .checked_add(next_decoded)
                    .is_none_or(|total| total > MAX_DECOMPRESSED_CHUNK_BYTES)
            {
                exn::bail!(VectorError::overflow(
                    "Wire chunk decoded column bytes exceed chunk limit"
                ));
            }
            Ok((frame_len, outcome, next_decoded))
        });
        match result {
            Ok((frame_len, outcome, next_decoded)) => {
                self.buf[len_pos..len_pos + 4].copy_from_slice(&frame_len.to_le_bytes());
                self.batch_count += 1;
                if outcome.used_column_encoding {
                    self.used_column_encoding = true;
                    self.decoded_column_bytes = next_decoded;
                }
                self.unencoded_payload_bytes = self
                    .unencoded_payload_bytes
                    .saturating_add(outcome.unencoded_payload_bytes);
                // Keep 8 bytes of spare capacity whenever any frame in this chunk is
                // column-encoded so `finish_maybe_compressed` shifts the payload in place
                // for `decoded_column_bytes: u64` with zero reallocation at flush time.
                if self.used_column_encoding && self.buf.capacity() - self.buf.len() < 8 {
                    self.buf.reserve(8);
                }
                Ok(outcome)
            }
            Err(error) => {
                self.buf.truncate(initial);
                Err(error)
            }
        }
    }

    /// Append only if a consumer can mount the complete chunk within its decode
    /// workspace, including compression scratch, decoded column buffers, and all batch
    /// descriptors.
    pub fn try_push_bounded(
        &mut self,
        batch: &RowVector,
        decode_budget: usize,
    ) -> exn::Result<bool, VectorError> {
        self.try_push_bounded_with_column_codecs(batch, decode_budget, &[], None, None)
            .map(|outcome| outcome.is_some())
    }

    pub fn try_push_bounded_with_column_codecs(
        &mut self,
        batch: &RowVector,
        decode_budget: usize,
        hints: &[Option<WireColumnEncoding>],
        codec: Option<&dyn WireColumnCodec>,
        reports: Option<&mut Vec<ColEncodeReport>>,
    ) -> exn::Result<Option<FrameEncodeOutcome>, VectorError> {
        if !GooseFrame::fits_decode_limits(batch) {
            return Ok(None);
        }
        let previous = self.buf.len();
        let previous_used = self.used_column_encoding;
        let previous_decoded = self.decoded_column_bytes;
        let previous_unencoded = self.unencoded_payload_bytes;
        let outcome = self.append_frame(batch, hints, codec, reports)?;
        let header_extra = if self.used_column_encoding { 12 } else { 0 };
        let peak = self
            .buf
            .len()
            .saturating_add(header_extra)
            .saturating_mul(5)
            .saturating_add(self.decoded_column_bytes)
            .saturating_add(
                (self.batch_count as usize).saturating_mul(std::mem::size_of::<RowVector>()),
            );
        if peak <= decode_budget {
            return Ok(Some(outcome));
        }
        self.buf.truncate(previous);
        self.batch_count -= 1;
        self.used_column_encoding = previous_used;
        self.decoded_column_bytes = previous_decoded;
        self.unencoded_payload_bytes = previous_unencoded;
        Ok(None)
    }

    pub fn encoded_bytes(&self) -> usize {
        self.buf.len()
    }

    /// Retained allocation for the encoded chunk, including spare capacity.
    pub fn capacity_bytes(&self) -> usize {
        self.buf.capacity()
    }

    /// True when at least one pushed frame used a [`WireColumnEncoding`].
    #[cfg(feature = "test-utils")]
    pub fn has_column_encoded_frames(&self) -> bool {
        self.used_column_encoding
    }

    /// Returns `true` when outer whole-chunk LZ4 compression is worthwhile under an explicit
    /// outer-compression policy (`ShuffleWireCompression::Always` / object-store shuffle).
    ///
    /// Pure column-encoded numeric chunks skip outer LZ4 to avoid double compression, while
    /// mixed chunks carrying substantial unencoded payload (`>= 1 KiB` and `>= 25%` of the
    /// raw frame bytes, e.g. wide `Utf8`/`Binary`/`Variant` columns alongside encoded numbers)
    /// remain eligible for outer LZ4 with the dual-flag chunk header.
    pub fn should_attempt_outer_lz4(&self) -> bool {
        let raw_len = self.buf.len().saturating_sub(4);
        if raw_len < MIN_COMPRESS_RAW_BYTES {
            return false;
        }
        !FrameEncodeOutcome {
            used_column_encoding: self.used_column_encoding,
            decoded_column_bytes: self.decoded_column_bytes,
            unencoded_payload_bytes: self.unencoded_payload_bytes,
        }
        .skips_outer_lz4(raw_len, MIN_COMPRESS_RAW_BYTES)
    }

    pub fn finish(self) -> Vec<u8> {
        self.finish_maybe_compressed(false)
    }

    /// Finalizes the chunk, optionally compressing the concatenated [`GooseFrame`] payload via
    /// [`crate::wire_chunk_compression`] when `compress` is `true`,
    /// [`Self::should_attempt_outer_lz4`] holds, and the compressed representation is strictly
    /// smaller than the uncompressed chunk.
    pub fn finish_maybe_compressed(mut self, compress: bool) -> Vec<u8> {
        if self.batch_count == 0 {
            return 0u32.to_le_bytes().to_vec();
        }
        if compress
            && self.should_attempt_outer_lz4()
            && let Some(codec) = crate::source::wire_chunk_compression()
        {
            let raw = &self.buf[4..];
            if raw.len() <= MAX_DECOMPRESSED_CHUNK_BYTES {
                let uncompressed_len = raw.len() as u32;
                let header_bytes = if self.used_column_encoding { 16 } else { 8 };
                let plain_total = self
                    .buf
                    .len()
                    .saturating_add(usize::from(self.used_column_encoding) * 8);
                if let Some(compressed) = codec.compress(raw)
                    && compressed.len().saturating_add(header_bytes) < plain_total
                {
                    let mut out = Vec::with_capacity(header_bytes + compressed.len());
                    let flags = COMPRESSED_CHUNK_FLAG
                        | if self.used_column_encoding {
                            COLUMN_ENCODED_CHUNK_FLAG
                        } else {
                            0
                        };
                    write_u32(&mut out, self.batch_count | flags);
                    write_u32(&mut out, uncompressed_len);
                    if self.used_column_encoding {
                        out.extend_from_slice(&(self.decoded_column_bytes as u64).to_le_bytes());
                    }
                    out.extend_from_slice(&compressed);
                    return out;
                }
            }
        }
        if self.used_column_encoding {
            debug_assert!(self.buf.capacity() >= self.buf.len() + 8);
            let old_len = self.buf.len();
            self.buf.resize(old_len + 8, 0);
            self.buf.copy_within(4..old_len, 12);
            self.buf[..4]
                .copy_from_slice(&(self.batch_count | COLUMN_ENCODED_CHUNK_FLAG).to_le_bytes());
            self.buf[4..12].copy_from_slice(&(self.decoded_column_bytes as u64).to_le_bytes());
            return self.buf;
        }
        self.buf[..4].copy_from_slice(&self.batch_count.to_le_bytes());
        self.buf
    }
}

#[cfg(feature = "test-utils")]
pub fn encode_row_vector_chunk(batches: &[RowVector]) -> Vec<u8> {
    let mut chunk = RowVectorChunkEncoder::default();
    for batch in batches {
        chunk.push(batch);
    }
    chunk.finish()
}

#[cfg(feature = "test-utils")]
pub fn encode_row_vector_chunk_compressed(batches: &[RowVector]) -> Vec<u8> {
    try_encode_row_vector_chunk_compressed(batches).expect("validated wire chunk dimensions")
}

#[cfg(feature = "test-utils")]
pub fn try_encode_row_vector_chunk_compressed(
    batches: &[RowVector],
) -> exn::Result<Vec<u8>, VectorError> {
    let mut chunk = RowVectorChunkEncoder::default();
    for batch in batches {
        chunk.try_push(batch)?;
    }
    Ok(chunk.finish_maybe_compressed(true))
}

struct ChunkHeader {
    count: usize,
    compressed: bool,
    decoded: usize,
    decoded_column_bytes: usize,
    offset: usize,
}

fn chunk_header(data: &[u8]) -> exn::Result<ChunkHeader, VectorError> {
    let mut pos = 0;
    let raw = read_u32(data, &mut pos)?;
    let count = (raw & !CHUNK_FLAGS_MASK) as usize;
    let compressed = raw & COMPRESSED_CHUNK_FLAG != 0;
    let column_encoded = raw & COLUMN_ENCODED_CHUNK_FLAG != 0;
    let compressed_decoded = if compressed {
        let bytes = read_u32(data, &mut pos)? as usize;
        if count == 0 || bytes == 0 || bytes > MAX_DECOMPRESSED_CHUNK_BYTES {
            exn::bail!(VectorError::data_corruption(
                "Invalid compressed chunk header"
            ));
        }
        Some(bytes)
    } else {
        None
    };
    let decoded_column_bytes = if column_encoded {
        let raw_col_bytes = read_u64(data, &mut pos)?;
        let col_bytes = usize::try_from(raw_col_bytes).map_err(|_| {
            VectorError::data_corruption("Invalid column-encoded chunk decoded byte count")
        })?;
        if count == 0 || col_bytes == 0 || col_bytes > MAX_DECOMPRESSED_CHUNK_BYTES {
            exn::bail!(VectorError::data_corruption(
                "Invalid column-encoded chunk header"
            ));
        }
        col_bytes
    } else {
        0
    };
    let decoded = compressed_decoded.unwrap_or_else(|| data.len() - pos);
    if column_encoded
        && decoded
            .checked_add(decoded_column_bytes)
            .is_none_or(|total| total > MAX_DECOMPRESSED_CHUNK_BYTES)
    {
        exn::bail!(VectorError::data_corruption(
            "Column-encoded chunk exceeds maximum decoded byte limit"
        ));
    }
    if count > decoded / (crate::frame::GOOSE_FRAME_HEADER_LEN + 4) || (count == 0 && decoded != 0)
    {
        exn::bail!(VectorError::data_corruption("Invalid chunk batch count"));
    }
    Ok(ChunkHeader {
        count,
        compressed,
        decoded,
        decoded_column_bytes,
        offset: pos,
    })
}

/// Preflight the encoded input, optional inflation buffer, aligned frame copies,
/// expanded column-encoded buffers, and space for mounted views. Consumers settle
/// retained batches to actual size.
pub fn row_vector_chunk_decode_reservation(data: &[u8]) -> exn::Result<usize, VectorError> {
    let h = chunk_header(data)?;
    Ok(data
        .len()
        .saturating_add(h.decoded.saturating_mul(3 + usize::from(h.compressed)))
        .saturating_add(h.decoded_column_bytes)
        .saturating_add(h.count.saturating_mul(std::mem::size_of::<RowVector>())))
}

const MAX_RETAINED_DECODE_SCRATCH: usize = 2 << 20;

thread_local! {
    static DECODE_SCRATCH: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

fn mount_chunk_frames(
    payload: &[u8],
    count: usize,
    decoded_column_bytes: usize,
    col_codec: Option<&dyn WireColumnCodec>,
) -> exn::Result<Vec<RowVector>, VectorError> {
    let mut fpos = 0usize;
    let mut shared_schema: Option<Arc<Schema>> = None;
    let mut batches = Vec::with_capacity(count);
    let mut col_budget = decoded_column_bytes;
    for _ in 0..count {
        let frame_len = read_u32(payload, &mut fpos)? as usize;
        let frame_bytes = read_bytes(
            payload,
            &mut fpos,
            frame_len,
            "Unexpected EOF reading bytes",
        )?;
        let slab = MutableAlignedSlab::from_slice(frame_bytes).freeze();
        let batch = GooseFrame::mount_slab_with_schema(
            slab,
            shared_schema.as_ref(),
            Some(&mut col_budget),
            col_codec,
        )?;
        if shared_schema.is_none() {
            shared_schema = Some(Arc::clone(&batch.schema));
        }
        batches.push(batch);
    }
    if fpos != payload.len() {
        exn::bail!(VectorError::data_corruption("Trailing chunk bytes"));
    }
    if col_budget != 0 {
        exn::bail!(VectorError::data_corruption(
            "Column-encoded chunk decoded_column_bytes header does not match frames"
        ));
    }
    Ok(batches)
}

pub fn decode_row_vector_chunk(data: &[u8]) -> exn::Result<Vec<RowVector>, VectorError> {
    decode_row_vector_chunk_with_codec(data, None)
}

pub fn decode_row_vector_chunk_with_codec(
    data: &[u8],
    col_codec: Option<&dyn WireColumnCodec>,
) -> exn::Result<Vec<RowVector>, VectorError> {
    let h = chunk_header(data)?;
    let count = h.count;
    let pos = h.offset;
    if count == 0 {
        return Ok(Vec::new());
    }
    if !h.compressed {
        return mount_chunk_frames(&data[pos..], count, h.decoded_column_bytes, col_codec);
    }
    let uncompressed_len = h.decoded;
    let codec = crate::source::wire_chunk_compression().ok_or_else(|| {
        VectorError::data_corruption(
            "Compressed wire chunk received without WireChunkCompression installed",
        )
    })?;
    let compressed_bytes = &data[pos..];
    if uncompressed_len > MAX_RETAINED_DECODE_SCRATCH {
        let decompressed = codec.decompress(compressed_bytes, uncompressed_len)?;
        if decompressed.len() != uncompressed_len {
            exn::bail!(VectorError::data_corruption(format!(
                "Decompressed wire chunk length {} does not match expected {uncompressed_len}",
                decompressed.len()
            )));
        }
        return mount_chunk_frames(&decompressed, count, h.decoded_column_bytes, col_codec);
    }
    DECODE_SCRATCH.with(|cell| {
        let mut scratch = cell.borrow_mut();
        if scratch.len() < uncompressed_len {
            scratch.resize(uncompressed_len, 0);
        }
        codec.decompress_into(compressed_bytes, &mut scratch[..uncompressed_len])?;
        mount_chunk_frames(
            &scratch[..uncompressed_len],
            count,
            h.decoded_column_bytes,
            col_codec,
        )
    })
}
