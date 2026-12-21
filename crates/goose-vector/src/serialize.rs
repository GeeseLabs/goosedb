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
use crate::frame::GooseFrame;

fn write_u32(buf: &mut Vec<u8>, v: u32) {
    buf.extend_from_slice(&v.to_le_bytes());
}

fn read_u32(data: &[u8], pos: &mut usize) -> exn::Result<u32, VectorError> {
    if *pos + 4 > data.len() {
        exn::bail!(VectorError::data_corruption("Unexpected EOF reading u32"));
    }
    let v = u32::from_le_bytes(data[*pos..*pos + 4].try_into().unwrap());
    *pos += 4;
    Ok(v)
}

fn read_bytes<'a>(
    data: &'a [u8],
    pos: &mut usize,
    len: usize,
) -> exn::Result<&'a [u8], VectorError> {
    if len > data.len() - *pos {
        exn::bail!(VectorError::data_corruption("Unexpected EOF reading bytes"));
    }
    let slice = &data[*pos..*pos + len];
    *pos += len;
    Ok(slice)
}

/// Bit 31 in the leading `batch_count` header word marks a compressed chunk payload:
/// `[batch_count | COMPRESSED_CHUNK_FLAG: u32 LE][uncompressed_len: u32 LE][compressed_frames]`.
pub const COMPRESSED_CHUNK_FLAG: u32 = 0x8000_0000;

/// Minimum raw frame payload size (`1 KiB`) before attempting wire block compression.
const MIN_COMPRESS_RAW_BYTES: usize = 1024;
pub(crate) const MAX_DECOMPRESSED_CHUNK_BYTES: usize = 512 * 1024 * 1024;

/// Incrementally encodes morsels from one physical exchange as length-prefixed [`GooseFrame`]s.
/// Each append consumes only the selected values, so the wire size is independent of shared arenas.
#[derive(Default)]
pub struct RowVectorChunkEncoder {
    buf: Vec<u8>,
    batch_count: u32,
}

impl RowVectorChunkEncoder {
    pub fn push(&mut self, batch: &RowVector) {
        self.try_push(batch)
            .expect("validated wire chunk dimensions");
    }

    pub fn try_push(&mut self, batch: &RowVector) -> exn::Result<(), VectorError> {
        if !GooseFrame::fits_decode_limits(batch) {
            exn::bail!(VectorError::overflow(
                "Wire frame exceeds row or logical byte limit"
            ));
        }
        self.append_frame(batch)
    }

    fn append_frame(&mut self, batch: &RowVector) -> exn::Result<(), VectorError> {
        if self.batch_count >= COMPRESSED_CHUNK_FLAG - 1 {
            exn::bail!(VectorError::overflow(
                "Wire chunk batch count exceeds 2^31 - 1"
            ));
        }
        let initial = self.buf.len();
        if self.batch_count == 0 {
            write_u32(&mut self.buf, 0);
        }
        let len_pos = self.buf.len();
        write_u32(&mut self.buf, 0);
        let result = GooseFrame::try_encode_batch_into(batch, &mut self.buf).and_then(|()| {
            u32::try_from(self.buf.len() - len_pos - 4)
                .map_err(|_| VectorError::overflow("Wire frame exceeds u32 length").into())
        });
        match result {
            Ok(frame_len) => {
                self.buf[len_pos..len_pos + 4].copy_from_slice(&frame_len.to_le_bytes());
                self.batch_count += 1;
                Ok(())
            }
            Err(error) => {
                self.buf.truncate(initial);
                Err(error)
            }
        }
    }

    /// Append only if a consumer can mount the complete chunk within its decode
    /// workspace, including compression scratch and all batch descriptors.
    pub fn try_push_bounded(
        &mut self,
        batch: &RowVector,
        decode_budget: usize,
    ) -> exn::Result<bool, VectorError> {
        if !GooseFrame::fits_decode_limits(batch) {
            return Ok(false);
        }
        let previous = self.buf.len();
        self.append_frame(batch)?;
        let peak = self.buf.len().saturating_mul(5).saturating_add(
            (self.batch_count as usize).saturating_mul(std::mem::size_of::<RowVector>()),
        );
        if peak <= decode_budget {
            return Ok(true);
        }
        self.buf.truncate(previous);
        self.batch_count -= 1;
        Ok(false)
    }

    pub fn encoded_bytes(&self) -> usize {
        self.buf.len()
    }

    /// Retained allocation for the encoded chunk, including spare capacity.
    pub fn capacity_bytes(&self) -> usize {
        self.buf.capacity()
    }

    pub fn batch_count(&self) -> u32 {
        self.batch_count
    }

    pub fn finish(self) -> Vec<u8> {
        self.finish_maybe_compressed(false)
    }

    /// Finalizes the chunk, optionally compressing the concatenated [`GooseFrame`] payload via
    /// [`crate::wire_chunk_compression`] when `compress` is `true`, raw frame bytes `>= 1024`,
    /// and the compressed representation is strictly smaller than the uncompressed buffer.
    pub fn finish_maybe_compressed(mut self, compress: bool) -> Vec<u8> {
        if self.batch_count == 0 {
            return 0u32.to_le_bytes().to_vec();
        }
        if compress
            && self.buf.len() >= 4 + MIN_COMPRESS_RAW_BYTES
            && let Some(codec) = crate::source::wire_chunk_compression()
        {
            let raw = &self.buf[4..];
            if raw.len() <= MAX_DECOMPRESSED_CHUNK_BYTES {
                let uncompressed_len = raw.len() as u32;
                if let Some(compressed) = codec.compress(raw)
                    && compressed.len().saturating_add(8) < self.buf.len()
                {
                    let mut out = Vec::with_capacity(8 + compressed.len());
                    write_u32(&mut out, self.batch_count | COMPRESSED_CHUNK_FLAG);
                    write_u32(&mut out, uncompressed_len);
                    out.extend_from_slice(&compressed);
                    return out;
                }
            }
        }
        self.buf[..4].copy_from_slice(&self.batch_count.to_le_bytes());
        self.buf
    }
}

pub fn encode_row_vector_chunk(batches: &[RowVector]) -> Vec<u8> {
    let mut chunk = RowVectorChunkEncoder::default();
    for batch in batches {
        chunk.push(batch);
    }
    chunk.finish()
}

pub fn encode_row_vector_chunk_compressed(batches: &[RowVector]) -> Vec<u8> {
    try_encode_row_vector_chunk_compressed(batches).expect("validated wire chunk dimensions")
}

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
    offset: usize,
}

fn chunk_header(data: &[u8]) -> exn::Result<ChunkHeader, VectorError> {
    let mut pos = 0;
    let raw = read_u32(data, &mut pos)?;
    let count = (raw & !COMPRESSED_CHUNK_FLAG) as usize;
    let compressed = raw & COMPRESSED_CHUNK_FLAG != 0;
    let decoded = if compressed {
        let bytes = read_u32(data, &mut pos)? as usize;
        if count == 0 || bytes == 0 || bytes > MAX_DECOMPRESSED_CHUNK_BYTES {
            exn::bail!(VectorError::data_corruption(
                "Invalid compressed chunk header"
            ));
        }
        bytes
    } else {
        data.len() - pos
    };
    if count > decoded / (crate::frame::GOOSE_FRAME_HEADER_LEN + 4) || (count == 0 && decoded != 0)
    {
        exn::bail!(VectorError::data_corruption("Invalid chunk batch count"));
    }
    Ok(ChunkHeader {
        count,
        compressed,
        decoded,
        offset: pos,
    })
}

/// Preflight the encoded input, optional inflation buffer, aligned frame copies
/// and space for mounted views. Consumers settle retained batches to actual size.
pub fn row_vector_chunk_decode_reservation(data: &[u8]) -> exn::Result<usize, VectorError> {
    let h = chunk_header(data)?;
    Ok(data
        .len()
        .saturating_add(h.decoded.saturating_mul(3 + usize::from(h.compressed)))
        .saturating_add(h.count.saturating_mul(std::mem::size_of::<RowVector>())))
}

const MAX_RETAINED_DECODE_SCRATCH: usize = 2 << 20;

thread_local! {
    static DECODE_SCRATCH: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

fn mount_chunk_frames(payload: &[u8], count: usize) -> exn::Result<Vec<RowVector>, VectorError> {
    let mut fpos = 0usize;
    let mut shared_schema: Option<Arc<Schema>> = None;
    let mut batches = Vec::with_capacity(count);
    for _ in 0..count {
        let frame_len = read_u32(payload, &mut fpos)? as usize;
        let frame_bytes = read_bytes(payload, &mut fpos, frame_len)?;
        let slab = MutableAlignedSlab::from_slice(frame_bytes).freeze();
        let batch = GooseFrame::mount_slab_with_schema(slab, shared_schema.as_ref())?;
        if shared_schema.is_none() {
            shared_schema = Some(Arc::clone(&batch.schema));
        }
        batches.push(batch);
    }
    if fpos != payload.len() {
        exn::bail!(VectorError::data_corruption("Trailing chunk bytes"));
    }
    Ok(batches)
}

pub fn decode_row_vector_chunk(data: &[u8]) -> exn::Result<Vec<RowVector>, VectorError> {
    let h = chunk_header(data)?;
    let count = h.count;
    let pos = h.offset;
    if count == 0 {
        return Ok(Vec::new());
    }
    if !h.compressed {
        return mount_chunk_frames(&data[pos..], count);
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
        return mount_chunk_frames(&decompressed, count);
    }
    DECODE_SCRATCH.with(|cell| {
        let mut scratch = cell.borrow_mut();
        if scratch.len() < uncompressed_len {
            scratch.resize(uncompressed_len, 0);
        }
        codec.decompress_into(compressed_bytes, &mut scratch[..uncompressed_len])?;
        mount_chunk_frames(&scratch[..uncompressed_len], count)
    })
}
