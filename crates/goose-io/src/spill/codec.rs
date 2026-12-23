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

//! Shared spill block codec: 64-byte-aligned [`GooseFrame`] serialization, 4 MiB
//! `lz4_flex` block compression, CRC32 integrity verification, and indexed batch
//! metadata reused across local and object-store spill runtimes.

use std::fmt::Display;

use goose_ir::ErrorCode;
use goose_vector::GooseFrame;
use goose_vector::MutableAlignedSlab;
use goose_vector::RowVector;
use parking_lot::RwLock;

use crate::error::IoError;
use crate::memory::IoMemoryCharge;

/// Maximum uncompressed bytes per LZ4 compression block (`4 MiB`).
pub(crate) const SPILL_LZ4_CHUNK_BYTES: usize = 4 * 1024 * 1024;

/// Coordinates concurrent metered spill encoders. Uncontended frames encode in parallel
/// under a shared read guard; when transient peer workspaces saturate the container spill
/// reserve, the contended caller acquires an exclusive write guard so in-flight encoders
/// finish and release their temporary workspaces before retrying or subdividing.
static METERED_ENCODE_LOCK: RwLock<()> = RwLock::new(());

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ChunkIndex {
    pub file_offset: u64,
    pub compressed_len: u32,
    pub uncompressed_len: u32,
    pub crc32: u32,
}

#[derive(Debug, Clone)]
pub(crate) enum BatchIndex {
    Wire(ChunkIndex),
    Rows {
        rows: usize,
        total_uncompressed_len: usize,
        chunks: Vec<ChunkIndex>,
    },
}

impl BatchIndex {
    pub(crate) fn compressed_scratch_bytes(chunks: &[ChunkIndex]) -> usize {
        chunks
            .iter()
            .map(|c| c.compressed_len as usize)
            .max()
            .unwrap_or(0)
    }

    pub(crate) fn batch_rows(&self) -> Option<usize> {
        match self {
            Self::Wire(_) => None,
            Self::Rows { rows, .. } => Some(*rows),
        }
    }

    pub(crate) fn decoded_batch_bytes(&self) -> usize {
        match self {
            Self::Wire(block) => block.uncompressed_len as usize,
            Self::Rows {
                total_uncompressed_len,
                ..
            } => *total_uncompressed_len,
        }
    }

    pub(crate) fn read_working_bytes(&self) -> usize {
        match self {
            Self::Wire(block) => block.uncompressed_len as usize,
            Self::Rows {
                total_uncompressed_len,
                chunks,
                ..
            } => total_uncompressed_len.saturating_add(Self::compressed_scratch_bytes(chunks)),
        }
    }
}

fn encode_and_compress_bound(batch: &RowVector) -> usize {
    let encode_bound = GooseFrame::encode_workspace_bound(batch);
    let encoded_bound = GooseFrame::encoded_size_bound(batch);
    let chunk_bytes = encoded_bound.min(SPILL_LZ4_CHUNK_BYTES);
    let compression_bound = encoded_bound
        .saturating_add(lz4_flex::block::get_maximum_output_size(chunk_bytes))
        .saturating_add(4096 * size_of::<u32>());
    encode_bound.max(compression_bound)
}

/// Encodes and compresses `batch` into 4 MiB LZ4 blocks, streaming one compressed block at a
/// time to `emit_block(compressed, uncompressed_len, crc32)` and finalizing each encoded batch
/// via `finish_batch(active_rows, total_uncompressed, chunks)`. When `streaming` is true and a
/// metered container workspace rejects the full batch encoding bound, serializes against peer
/// metered encoders and subdivides recursively in row order if still too large.
pub(crate) fn encode_row_batch<B, F>(
    batch: &RowVector,
    streaming: bool,
    frame_scratch: &mut Vec<u8>,
    buffers: &IoMemoryCharge,
    emit_block: &mut B,
    finish_batch: &mut F,
) -> exn::Result<u64, IoError>
where
    B: FnMut(&[u8], u32, u32) -> exn::Result<ChunkIndex, IoError>,
    F: FnMut(usize, usize, Vec<ChunkIndex>, u64),
{
    if !buffers.is_metered() {
        return encode_admitted_batch(
            batch,
            buffers.temporary_workspace(),
            frame_scratch,
            emit_block,
            finish_batch,
        );
    }

    let upfront = encode_and_compress_bound(batch);
    {
        let _shared = METERED_ENCODE_LOCK.read();
        let mut workspace = buffers.temporary_workspace();
        match workspace.grow_to(upfront, "Spill frame encoding") {
            Ok(()) => {
                return encode_admitted_batch(
                    batch,
                    workspace,
                    frame_scratch,
                    emit_block,
                    finish_batch,
                );
            }
            Err(error) if error.code == ErrorCode::MemoryLimitExceeded => {}
            Err(error) => return Err(error),
        }
    }

    // Transient peer encoders may have saturated the shared container spill workspace.
    // Wait for all active read-guarded encoders to release their temporary workspaces
    // before retrying or subdividing.
    let _exclusive = METERED_ENCODE_LOCK.write();
    encode_row_batch_serialized(
        batch,
        streaming,
        frame_scratch,
        buffers,
        emit_block,
        finish_batch,
    )
}

fn encode_row_batch_serialized<B, F>(
    batch: &RowVector,
    streaming: bool,
    frame_scratch: &mut Vec<u8>,
    buffers: &IoMemoryCharge,
    emit_block: &mut B,
    finish_batch: &mut F,
) -> exn::Result<u64, IoError>
where
    B: FnMut(&[u8], u32, u32) -> exn::Result<ChunkIndex, IoError>,
    F: FnMut(usize, usize, Vec<ChunkIndex>, u64),
{
    let mut workspace = buffers.temporary_workspace();
    let upfront = encode_and_compress_bound(batch);
    if let Err(error) = workspace.grow_to(upfront, "Spill frame encoding") {
        drop(workspace);
        if !streaming || batch.active_rows() <= 1 {
            return Err(error);
        }
        // Only subdivide before any part of this frame is appended.
        // Readers stream the resulting frames in their original row order.
        let middle = batch.num_rows / 2;
        let mut written = 0;
        for (offset, len) in [(0, middle), (middle, batch.num_rows - middle)] {
            let part = batch.slice(offset, len);
            if part.active_rows() != 0 {
                written += encode_row_batch_serialized(
                    &part,
                    true,
                    frame_scratch,
                    buffers,
                    emit_block,
                    finish_batch,
                )?;
            }
        }
        return Ok(written);
    }
    encode_admitted_batch(batch, workspace, frame_scratch, emit_block, finish_batch)
}

fn encode_admitted_batch<B, F>(
    batch: &RowVector,
    mut workspace: IoMemoryCharge,
    frame_scratch: &mut Vec<u8>,
    emit_block: &mut B,
    finish_batch: &mut F,
) -> exn::Result<u64, IoError>
where
    B: FnMut(&[u8], u32, u32) -> exn::Result<ChunkIndex, IoError>,
    F: FnMut(usize, usize, Vec<ChunkIndex>, u64),
{
    let mut frame = std::mem::take(frame_scratch);
    frame.clear();
    GooseFrame::try_encode_batch_into(batch, &mut frame).map_err(IoError::from_vector)?;
    let total_uncompressed = frame.len();
    let chunk_bytes = total_uncompressed.min(SPILL_LZ4_CHUNK_BYTES);
    // The LZ4 block encoder uses a 4K-entry lookup table and allocates a
    // worst-case output buffer before shrinking it to the compressed length.
    let compression_bytes = frame
        .capacity()
        .saturating_add(lz4_flex::block::get_maximum_output_size(chunk_bytes))
        .saturating_add(4096 * size_of::<u32>());
    workspace.shrink_to(compression_bytes);
    workspace.grow_to(compression_bytes, "Spill compression")?;

    let mut chunks = Vec::with_capacity(total_uncompressed.div_ceil(SPILL_LZ4_CHUNK_BYTES));
    let mut batch_compressed_bytes = 0u64;
    for slice in frame.chunks(SPILL_LZ4_CHUNK_BYTES) {
        let compressed = lz4_flex::block::compress(slice);
        let crc = crc32fast::hash(&compressed);
        let block = emit_block(&compressed, slice.len() as u32, crc)?;
        batch_compressed_bytes += u64::from(block.compressed_len);
        chunks.push(block);
    }
    if !workspace.is_metered() {
        *frame_scratch = frame;
    }
    finish_batch(
        batch.active_rows(),
        total_uncompressed,
        chunks,
        batch_compressed_bytes,
    );
    Ok(batch_compressed_bytes)
}

/// Decodes an indexed row batch using `read_at(offset, dst)` to fill each compressed block,
/// verifying per-block CRC32 checksums and mounting the 64-byte-aligned [`GooseFrame`].
pub(crate) fn decode_row_batch(
    location: impl Display,
    total_uncompressed_len: usize,
    chunks: &[ChunkIndex],
    mut read_at: impl FnMut(u64, &mut [u8]) -> exn::Result<(), IoError>,
) -> exn::Result<RowVector, IoError> {
    let mut slab = MutableAlignedSlab::zeroed(total_uncompressed_len);
    let dst_all = slab.as_mut_slice();
    let mut dst_pos = 0usize;
    let mut compressed = Vec::with_capacity(BatchIndex::compressed_scratch_bytes(chunks));
    for chunk in chunks {
        let comp_len = chunk.compressed_len as usize;
        let ulen = chunk.uncompressed_len as usize;
        compressed.resize(comp_len, 0);
        read_at(chunk.file_offset, &mut compressed)?;
        let actual_crc = crc32fast::hash(&compressed);
        if actual_crc != chunk.crc32 {
            exn::bail!(IoError::data_corruption(format!(
                "Spill block CRC32 mismatch in {location} at offset {} (expected {:#010x}, got {:#010x})",
                chunk.file_offset, chunk.crc32, actual_crc
            )));
        }
        let written =
            lz4_flex::block::decompress_into(&compressed, &mut dst_all[dst_pos..dst_pos + ulen])
                .map_err(|e| {
                    exn::Exn::new(IoError::data_corruption(format!(
                        "LZ4 decompression failed for spill block in {location}: {e}"
                    )))
                })?;
        if written != ulen {
            exn::bail!(IoError::data_corruption(format!(
                "LZ4 decompressed length {written} != expected {ulen}"
            )));
        }
        dst_pos += ulen;
    }
    GooseFrame::mount_slab_trusted(slab.freeze()).map_err(IoError::from_vector)
}

pub(crate) fn verify_wire_chunk(bytes: &[u8], expected_crc: u32) -> exn::Result<(), IoError> {
    if crc32fast::hash(bytes) != expected_crc {
        exn::bail!(IoError::data_corruption("Spill wire chunk CRC32 mismatch"));
    }
    Ok(())
}
