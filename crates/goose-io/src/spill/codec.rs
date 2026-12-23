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
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_vector::GooseFrame;
use goose_vector::MutableAlignedSlab;
use goose_vector::RowVector;
use goose_vector::SpillPermit;
use goose_vector::SpillWorkspace;

use crate::error::IoError;

/// Maximum uncompressed bytes per LZ4 compression block (`4 MiB`).
pub(crate) const SPILL_LZ4_CHUNK_BYTES: usize = 4 * 1024 * 1024;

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

/// Acquires a FIFO [`SpillPermit`] from `workspace` (when metered) and encodes `batch` into
/// 4 MiB LZ4 blocks. When `streaming` is true and the batch's worst-case encoding bound
/// exceeds the dedicated workspace's available scratch capacity (`TooLarge`), subdivides
/// recursively in row order while holding zero permits.
pub(crate) fn encode_row_batch_with_workspace<B, F>(
    batch: &RowVector,
    streaming: bool,
    frame_scratch: &mut Vec<u8>,
    workspace: Option<&Arc<SpillWorkspace>>,
    emit_block: &mut B,
    finish_batch: &mut F,
) -> exn::Result<u64, IoError>
where
    B: FnMut(&[u8], u32, u32) -> exn::Result<ChunkIndex, IoError>,
    F: FnMut(usize, usize, Vec<ChunkIndex>, u64),
{
    let Some(workspace) = workspace else {
        return encode_unmetered_batch(batch, frame_scratch, emit_block, finish_batch);
    };

    let upfront = encode_and_compress_bound(batch);
    match workspace.acquire_permit(upfront, "Spill frame encoding") {
        Ok(mut permit) => {
            encode_row_batch(batch, frame_scratch, &mut permit, emit_block, finish_batch)
        }
        Err(error) if error.code == ErrorCode::MemoryLimitExceeded => {
            if !streaming || batch.active_rows() <= 1 {
                return Err(IoError::from_vector(error));
            }
            // Subdivide while holding ZERO permits so recursive retries never re-enter
            // SpillWorkspace::acquire_permit or stall peer encoders.
            let middle = batch.num_rows / 2;
            let mut written = 0;
            for (offset, len) in [(0, middle), (middle, batch.num_rows - middle)] {
                let part = batch.slice(offset, len);
                if part.active_rows() != 0 {
                    written += encode_row_batch_with_workspace(
                        &part,
                        true,
                        frame_scratch,
                        Some(workspace),
                        emit_block,
                        finish_batch,
                    )?;
                }
            }
            Ok(written)
        }
        Err(error) => Err(IoError::from_vector(error)),
    }
}

/// Encodes and compresses `batch` under an explicitly held [`SpillPermit`], shrinking or
/// resizing the permit to the exact post-encode compression scratch requirement.
pub(crate) fn encode_row_batch<B, F>(
    batch: &RowVector,
    frame_scratch: &mut Vec<u8>,
    permit: &mut SpillPermit,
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
    if compression_bytes <= permit.bytes() {
        permit.shrink_to(compression_bytes);
    } else {
        permit
            .resize(compression_bytes, "Spill compression")
            .map_err(IoError::from_vector)?;
    }

    let mut chunks = Vec::with_capacity(total_uncompressed.div_ceil(SPILL_LZ4_CHUNK_BYTES));
    let mut batch_compressed_bytes = 0u64;
    for slice in frame.chunks(SPILL_LZ4_CHUNK_BYTES) {
        let compressed = lz4_flex::block::compress(slice);
        let crc = crc32fast::hash(&compressed);
        let block = emit_block(&compressed, slice.len() as u32, crc)?;
        batch_compressed_bytes += u64::from(block.compressed_len);
        chunks.push(block);
    }
    // Metered writers do not retain `frame` in `frame_scratch` across batches.
    drop(frame);
    finish_batch(
        batch.active_rows(),
        total_uncompressed,
        chunks,
        batch_compressed_bytes,
    );
    Ok(batch_compressed_bytes)
}

fn encode_unmetered_batch<B, F>(
    batch: &RowVector,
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
    let mut chunks = Vec::with_capacity(total_uncompressed.div_ceil(SPILL_LZ4_CHUNK_BYTES));
    let mut batch_compressed_bytes = 0u64;
    for slice in frame.chunks(SPILL_LZ4_CHUNK_BYTES) {
        let compressed = lz4_flex::block::compress(slice);
        let crc = crc32fast::hash(&compressed);
        let block = emit_block(&compressed, slice.len() as u32, crc)?;
        batch_compressed_bytes += u64::from(block.compressed_len);
        chunks.push(block);
    }
    *frame_scratch = frame;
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
