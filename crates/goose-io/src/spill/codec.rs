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

use std::cell::RefCell;
use std::fmt::Display;
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_vector::GooseFrame;
use goose_vector::MutableAlignedSlab;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::SpillPermit;
use goose_vector::SpillWorkspace;
use goose_vector::Vector;

use crate::error::IoError;

/// Maximum uncompressed bytes per spill block (`4 MiB`).
pub(crate) const SPILL_LZ4_CHUNK_BYTES: usize = 4 * 1024 * 1024;
/// Bounded per-thread I/O read scratch (`256 KiB`) reused across spill decodes so
/// `decode_row_batch*` avoids whole-slab zero-fill and per-batch heap allocations.
const DECODE_SCRATCH_BYTES: usize = 256 * 1024;

/// Minimum uncompressed frame size (`8 KiB`) worth attempting adaptive LZ4 compression on
/// local scratch files; smaller frames are always written raw to avoid per-frame overhead.
const ADAPTIVE_LZ4_MIN_BYTES: usize = 8 * 1024;

thread_local! {
    static DECODE_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    static DECODE_OUT_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    static ENCODE_LZ4_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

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
    RawRows {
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
            Self::Rows { rows, .. } | Self::RawRows { rows, .. } => Some(*rows),
        }
    }

    pub(crate) fn decoded_batch_bytes(&self) -> usize {
        match self {
            Self::Wire(block) => block.uncompressed_len as usize,
            Self::Rows {
                total_uncompressed_len,
                ..
            }
            | Self::RawRows {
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
            Self::RawRows {
                total_uncompressed_len,
                ..
            } => *total_uncompressed_len,
        }
    }
}

fn raw_encode_bound(batch: &RowVector) -> usize {
    let encoded_bound = GooseFrame::encoded_size_bound(batch);
    let all_flat_unselected = batch.selection.is_none()
        && batch
            .columns
            .iter()
            .all(|col| matches!(col, Vector::Flat(_)));
    if all_flat_unselected {
        // Flat, unselected batches skip gather and dictionary flattening; peak transient
        // allocation is the staging body plus the destination frame buffer (<= 3x bound).
        encoded_bound.saturating_mul(3)
    } else {
        GooseFrame::encode_workspace_bound(batch)
    }
}

fn encode_and_compress_bound(batch: &RowVector) -> usize {
    let encode_bound = raw_encode_bound(batch);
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

/// Acquires a FIFO [`SpillPermit`] from `workspace` (when metered) and adaptively encodes
/// `batch` for local-disk scratch: tiny frames (`< 8 KiB`) and incompressible frames (where
/// LZ4 saves `< 25%`) are stored raw (`compressed = false`) to skip decode decompression,
/// while highly compressible frames use LZ4 into a reused scratch buffer to avoid 10x+ disk
/// I/O and cgroup page-cache amplification.
pub(crate) fn encode_row_batch_with_workspace_adaptive<B, F>(
    batch: &RowVector,
    streaming: bool,
    frame_scratch: &mut Vec<u8>,
    workspace: Option<&Arc<SpillWorkspace>>,
    emit_block: &mut B,
    finish_batch: &mut F,
) -> exn::Result<u64, IoError>
where
    B: FnMut(&[u8], u32, u32) -> exn::Result<ChunkIndex, IoError>,
    F: FnMut(usize, usize, Vec<ChunkIndex>, u64, bool),
{
    let Some(workspace) = workspace else {
        return encode_unmetered_batch_adaptive(batch, frame_scratch, emit_block, finish_batch);
    };

    let upfront = encode_and_compress_bound(batch);
    match workspace.acquire_permit(upfront, "Spill frame encoding") {
        Ok(mut permit) => {
            encode_row_batch_adaptive(batch, frame_scratch, &mut permit, emit_block, finish_batch)
        }
        Err(error) if error.code == ErrorCode::MemoryLimitExceeded => {
            if !streaming || batch.active_rows() <= 1 {
                return Err(IoError::from_vector(error));
            }
            let middle = batch.num_rows / 2;
            let mut written = 0;
            for (offset, len) in [(0, middle), (middle, batch.num_rows - middle)] {
                let part = batch.slice(offset, len);
                if part.active_rows() != 0 {
                    written += encode_row_batch_with_workspace_adaptive(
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

fn with_lz4_compress_scratch<R>(
    max_out_len: usize,
    f: impl FnOnce(&mut [u8]) -> exn::Result<R, IoError>,
) -> exn::Result<R, IoError> {
    if max_out_len <= DECODE_SCRATCH_BYTES {
        ENCODE_LZ4_SCRATCH.with(|cell| {
            let mut scratch = cell.borrow_mut();
            if scratch.len() < max_out_len {
                let missing = max_out_len - scratch.len();
                scratch.reserve_exact(missing);
                scratch.resize(max_out_len, 0);
            }
            f(&mut scratch[..max_out_len])
        })
    } else {
        let mut owned = vec![0u8; max_out_len];
        f(&mut owned)
    }
}

fn emit_frame_adaptive<B, F>(
    rows: usize,
    frame: &[u8],
    emit_block: &mut B,
    finish_batch: &mut F,
) -> exn::Result<u64, IoError>
where
    B: FnMut(&[u8], u32, u32) -> exn::Result<ChunkIndex, IoError>,
    F: FnMut(usize, usize, Vec<ChunkIndex>, u64, bool),
{
    let total_uncompressed = frame.len();
    let mut chunks = Vec::with_capacity(total_uncompressed.div_ceil(SPILL_LZ4_CHUNK_BYTES));
    if total_uncompressed < ADAPTIVE_LZ4_MIN_BYTES {
        let mut batch_bytes = 0u64;
        for slice in frame.chunks(SPILL_LZ4_CHUNK_BYTES) {
            let crc = crc32fast::hash(slice);
            let block = emit_block(slice, slice.len() as u32, crc)?;
            batch_bytes += u64::from(block.compressed_len);
            chunks.push(block);
        }
        finish_batch(rows, total_uncompressed, chunks, batch_bytes, false);
        return Ok(batch_bytes);
    }

    // Probe compressibility on the first chunk using a reused compression buffer.
    // Keep LZ4 when it saves at least 25% space; otherwise emit raw frames so decode skips LZ4.
    let mut iter = frame.chunks(SPILL_LZ4_CHUNK_BYTES);
    let first = iter.next().expect("non-empty frame");
    let first_max = lz4_flex::block::get_maximum_output_size(first.len());
    let (use_lz4, first_block) = with_lz4_compress_scratch(first_max, |comp_buf| {
        let comp_len = lz4_flex::block::compress_into(first, comp_buf).map_err(|e| {
            exn::Exn::new(IoError::internal(format!(
                "LZ4 compression failed for local spill block: {e}"
            )))
        })?;
        if comp_len.saturating_mul(4) <= first.len().saturating_mul(3) {
            let payload = &comp_buf[..comp_len];
            let crc = crc32fast::hash(payload);
            let block = emit_block(payload, first.len() as u32, crc)?;
            Ok((true, block))
        } else {
            let crc = crc32fast::hash(first);
            let block = emit_block(first, first.len() as u32, crc)?;
            Ok((false, block))
        }
    })?;
    let mut batch_bytes = u64::from(first_block.compressed_len);
    chunks.push(first_block);

    for slice in iter {
        if use_lz4 {
            let max_out = lz4_flex::block::get_maximum_output_size(slice.len());
            let block = with_lz4_compress_scratch(max_out, |comp_buf| {
                let comp_len = lz4_flex::block::compress_into(slice, comp_buf).map_err(|e| {
                    exn::Exn::new(IoError::internal(format!(
                        "LZ4 compression failed for local spill block: {e}"
                    )))
                })?;
                let payload = &comp_buf[..comp_len];
                let crc = crc32fast::hash(payload);
                emit_block(payload, slice.len() as u32, crc)
            })?;
            batch_bytes += u64::from(block.compressed_len);
            chunks.push(block);
        } else {
            let crc = crc32fast::hash(slice);
            let block = emit_block(slice, slice.len() as u32, crc)?;
            batch_bytes += u64::from(block.compressed_len);
            chunks.push(block);
        }
    }
    finish_batch(rows, total_uncompressed, chunks, batch_bytes, use_lz4);
    Ok(batch_bytes)
}

fn encode_row_batch_adaptive<B, F>(
    batch: &RowVector,
    frame_scratch: &mut Vec<u8>,
    permit: &mut SpillPermit,
    emit_block: &mut B,
    finish_batch: &mut F,
) -> exn::Result<u64, IoError>
where
    B: FnMut(&[u8], u32, u32) -> exn::Result<ChunkIndex, IoError>,
    F: FnMut(usize, usize, Vec<ChunkIndex>, u64, bool),
{
    let mut frame = std::mem::take(frame_scratch);
    frame.clear();
    GooseFrame::try_encode_batch_into(batch, &mut frame).map_err(IoError::from_vector)?;
    let total_uncompressed = frame.len();
    let needed = if total_uncompressed < ADAPTIVE_LZ4_MIN_BYTES {
        frame.capacity()
    } else {
        let chunk_bytes = total_uncompressed.min(SPILL_LZ4_CHUNK_BYTES);
        frame
            .capacity()
            .saturating_add(lz4_flex::block::get_maximum_output_size(chunk_bytes))
            .saturating_add(4096 * size_of::<u32>())
    };
    if needed <= permit.bytes() {
        permit.shrink_to(needed);
    } else {
        permit
            .resize(needed, "Spill compression")
            .map_err(IoError::from_vector)?;
    }

    let written = emit_frame_adaptive(batch.active_rows(), &frame, emit_block, finish_batch)?;
    drop(frame);
    Ok(written)
}

fn encode_unmetered_batch_adaptive<B, F>(
    batch: &RowVector,
    frame_scratch: &mut Vec<u8>,
    emit_block: &mut B,
    finish_batch: &mut F,
) -> exn::Result<u64, IoError>
where
    B: FnMut(&[u8], u32, u32) -> exn::Result<ChunkIndex, IoError>,
    F: FnMut(usize, usize, Vec<ChunkIndex>, u64, bool),
{
    let mut frame = std::mem::take(frame_scratch);
    frame.clear();
    GooseFrame::try_encode_batch_into(batch, &mut frame).map_err(IoError::from_vector)?;
    let written = emit_frame_adaptive(batch.active_rows(), &frame, emit_block, finish_batch)?;
    *frame_scratch = frame;
    Ok(written)
}

fn with_decode_scratch<R>(
    len: usize,
    f: impl FnOnce(&mut [u8]) -> exn::Result<R, IoError>,
) -> exn::Result<R, IoError> {
    if len <= DECODE_SCRATCH_BYTES {
        DECODE_SCRATCH.with(|cell| {
            let mut scratch = cell.borrow_mut();
            if scratch.len() < len {
                let missing = len - scratch.len();
                scratch.reserve_exact(missing);
                scratch.resize(len, 0);
            }
            f(&mut scratch[..len])
        })
    } else {
        let mut owned = vec![0u8; len];
        f(&mut owned)
    }
}

fn decompress_small_chunk_into_buffer(
    location: &impl Display,
    compressed: &[u8],
    ulen: usize,
    buf: &mut MutableBuffer<u8>,
) -> exn::Result<(), IoError> {
    DECODE_OUT_SCRATCH.with(|cell| {
        let mut out = cell.borrow_mut();
        if out.len() < ulen {
            let missing = ulen - out.len();
            out.reserve_exact(missing);
            out.resize(ulen, 0);
        }
        let written =
            lz4_flex::block::decompress_into(compressed, &mut out[..ulen]).map_err(|e| {
                exn::Exn::new(IoError::data_corruption(format!(
                    "LZ4 decompression failed for spill block in {location}: {e}"
                )))
            })?;
        if written != ulen {
            exn::bail!(IoError::data_corruption(format!(
                "LZ4 decompressed length {written} != expected {ulen}"
            )));
        }
        buf.extend_from_slice(&out[..ulen]);
        Ok(())
    })
}

/// Decodes an indexed uncompressed row batch using `read_at(offset, dst)` into a
/// 64-byte-aligned [`MutableBuffer<u8>`] without whole-slab zero-fill, verifying per-block
/// CRC32 checksums before mounting the [`GooseFrame`].
pub(crate) fn decode_row_batch_raw(
    location: impl Display,
    total_uncompressed_len: usize,
    chunks: &[ChunkIndex],
    mut read_at: impl FnMut(u64, &mut [u8]) -> exn::Result<(), IoError>,
) -> exn::Result<RowVector, IoError> {
    let mut buf = MutableBuffer::<u8>::with_capacity(total_uncompressed_len);
    for chunk in chunks {
        let comp_len = chunk.compressed_len as usize;
        let ulen = chunk.uncompressed_len as usize;
        if comp_len != ulen {
            exn::bail!(IoError::data_corruption(format!(
                "Raw spill block length mismatch in {location} at offset {} (stored {comp_len} != expected {ulen})",
                chunk.file_offset
            )));
        }
        let mut hasher = crc32fast::Hasher::new();
        let mut offset = 0usize;
        while offset < ulen {
            let step = (ulen - offset).min(DECODE_SCRATCH_BYTES);
            with_decode_scratch(step, |scratch| {
                read_at(chunk.file_offset + offset as u64, scratch)?;
                hasher.update(scratch);
                buf.extend_from_slice(scratch);
                Ok(())
            })?;
            offset += step;
        }
        let actual_crc = hasher.finalize();
        if actual_crc != chunk.crc32 {
            exn::bail!(IoError::data_corruption(format!(
                "Spill block CRC32 mismatch in {location} at offset {} (expected {:#010x}, got {:#010x})",
                chunk.file_offset, chunk.crc32, actual_crc
            )));
        }
    }
    if buf.len() != total_uncompressed_len {
        exn::bail!(IoError::data_corruption(format!(
            "Raw spill frame length {} != expected {total_uncompressed_len} in {location}",
            buf.len()
        )));
    }
    GooseFrame::mount_slab_trusted(MutableAlignedSlab::from(buf).freeze())
        .map_err(IoError::from_vector)
}

/// Decodes an indexed LZ4-compressed row batch using `read_at(offset, dst)` to fill each
/// compressed block, verifying per-block CRC32 checksums and mounting the 64-byte-aligned
/// [`GooseFrame`]. Small/medium chunks (`<= 256 KiB`) decompress via bounded TLS scratch into
/// [`MutableBuffer<u8>`] without whole-slab zero-fill; oversized chunks (`> 256 KiB`)
/// decompress directly into the target slab to avoid allocating a second `ulen`-sized buffer.
pub(crate) fn decode_row_batch(
    location: impl Display,
    total_uncompressed_len: usize,
    chunks: &[ChunkIndex],
    mut read_at: impl FnMut(u64, &mut [u8]) -> exn::Result<(), IoError>,
) -> exn::Result<RowVector, IoError> {
    let has_large_chunk = chunks
        .iter()
        .any(|c| (c.uncompressed_len as usize) > DECODE_SCRATCH_BYTES);
    if has_large_chunk {
        let mut slab = MutableAlignedSlab::zeroed(total_uncompressed_len);
        let dst_all = slab.as_mut_slice();
        let mut dst_pos = 0usize;
        for chunk in chunks {
            let comp_len = chunk.compressed_len as usize;
            let ulen = chunk.uncompressed_len as usize;
            if dst_pos.saturating_add(ulen) > total_uncompressed_len {
                exn::bail!(IoError::data_corruption(format!(
                    "Spill frame chunk overflow in {location}: {} + {ulen} > {total_uncompressed_len}",
                    dst_pos
                )));
            }
            with_decode_scratch(comp_len, |compressed| {
                read_at(chunk.file_offset, compressed)?;
                let actual_crc = crc32fast::hash(compressed);
                if actual_crc != chunk.crc32 {
                    exn::bail!(IoError::data_corruption(format!(
                        "Spill block CRC32 mismatch in {location} at offset {} (expected {:#010x}, got {:#010x})",
                        chunk.file_offset, chunk.crc32, actual_crc
                    )));
                }
                let written = lz4_flex::block::decompress_into(
                    compressed,
                    &mut dst_all[dst_pos..dst_pos + ulen],
                )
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
                Ok(())
            })?;
            dst_pos += ulen;
        }
        if dst_pos != total_uncompressed_len {
            exn::bail!(IoError::data_corruption(format!(
                "Spill frame length {dst_pos} != expected {total_uncompressed_len} in {location}"
            )));
        }
        return GooseFrame::mount_slab_trusted(slab.freeze()).map_err(IoError::from_vector);
    }

    let mut buf = MutableBuffer::<u8>::with_capacity(total_uncompressed_len);
    for chunk in chunks {
        let comp_len = chunk.compressed_len as usize;
        let ulen = chunk.uncompressed_len as usize;
        with_decode_scratch(comp_len, |compressed| {
            read_at(chunk.file_offset, compressed)?;
            let actual_crc = crc32fast::hash(compressed);
            if actual_crc != chunk.crc32 {
                exn::bail!(IoError::data_corruption(format!(
                    "Spill block CRC32 mismatch in {location} at offset {} (expected {:#010x}, got {:#010x})",
                    chunk.file_offset, chunk.crc32, actual_crc
                )));
            }
            decompress_small_chunk_into_buffer(&location, compressed, ulen, &mut buf)
        })?;
    }
    if buf.len() != total_uncompressed_len {
        exn::bail!(IoError::data_corruption(format!(
            "Spill frame length {} != expected {total_uncompressed_len} in {location}",
            buf.len()
        )));
    }
    GooseFrame::mount_slab_trusted(MutableAlignedSlab::from(buf).freeze())
        .map_err(IoError::from_vector)
}

pub(crate) fn verify_wire_chunk(bytes: &[u8], expected_crc: u32) -> exn::Result<(), IoError> {
    if crc32fast::hash(bytes) != expected_crc {
        exn::bail!(IoError::data_corruption("Spill wire chunk CRC32 mismatch"));
    }
    Ok(())
}
