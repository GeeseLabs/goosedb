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

//! Wire DTOs, compact partition tables, and remote block framing for pull shuffle.

use std::sync::Arc;

use goose_vector::RowVector;
use goose_vector::RowVectorChunkEncoder;
use parking_lot::Mutex;

use crate::distributed::DistributedError;
use crate::distributed::protocol::BufReader;
use crate::distributed::protocol::BufWriter;
use crate::distributed::protocol::ChunkPayload;

/// Status returned with a `FetchChunk` response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum FetchStatus {
    /// Returned chunks (possibly empty if clipped) and more data remains within the requested
    /// slice.
    MoreData,
    /// Producer is still running and no readable bytes are available yet at `byte_offset`.
    Pending,
    /// Terminal response for the requested `[start_offset, end_offset)` slice; any final chunks
    /// are included in `chunks`, saving an extra empty EOF round-trip.
    Eof,
}

impl FetchStatus {
    /// Encodes status as a single wire byte.
    pub fn to_wire(self) -> u8 {
        match self {
            Self::MoreData => 0,
            Self::Pending => 1,
            Self::Eof => 2,
        }
    }

    /// Decodes a wire status byte.
    pub fn from_wire(tag: u8) -> exn::Result<Self, DistributedError> {
        match tag {
            0 => Ok(Self::MoreData),
            1 => Ok(Self::Pending),
            2 => Ok(Self::Eof),
            other => Err(DistributedError::data_corruption(format!(
                "Invalid pull shuffle fetch status tag {other}"
            ))
            .into()),
        }
    }
}

/// Request to fetch framed chunks from one producer's partition byte range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct FetchChunkRequest {
    pub job_id: u64,
    pub exchange_id: u64,
    pub attempt_id: u64,
    pub partition_id: u16,
    /// Inclusive starting byte offset within the partition's logical byte stream.
    pub byte_offset: u64,
    /// Exclusive upper byte bound (`u64::MAX` reads through partition EOF).
    ///
    /// A chunk is included iff `byte_offset <= chunk.byte_offset < end_offset`.
    pub end_offset: u64,
    /// Maximum encoded chunk bytes to return in one response (at least one chunk is always
    /// returned if an oversized single chunk starts inside the slice).
    pub max_bytes: u32,
    /// Optional bounded wait (ms) when the producer is still active (pipelined-over-pull).
    pub wait_ms: u32,
    /// True when the consumer is pulling from a concurrently executing producer stage whose
    /// attempt may not yet be registered or sealed.
    pub pipelined: bool,
}

/// Spill telemetry returned when appending an encoded shuffle wire chunk.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpillWriteOutcome {
    pub spilled_bytes: u64,
    pub created_file: bool,
}

/// Response returned by `ShufflePartitionStore::fetch_chunks` and `FetchShuffleChunk` RPCs.
#[derive(Debug, Clone)]
pub struct FetchChunkResponse {
    pub chunks: Vec<ChunkPayload>,
    pub next_offset: u64,
    pub status: FetchStatus,
}

/// Local fast-path fetch item preserving zero-copy `RowVector` batches when available.
#[derive(Debug, Clone)]
pub enum LocalFetchItem {
    Rows(RowVector),
    Wire(ChunkPayload),
}

/// Response returned by `ShufflePartitionStore::fetch_local`.
#[derive(Debug, Clone)]
pub struct LocalFetchResponse {
    pub items: Vec<LocalFetchItem>,
    pub next_offset: u64,
    pub status: FetchStatus,
}

/// Descriptor of one contiguous overflow block stored remotely in object storage
/// (`ShuffleSegmentId { job, attempt: segment_attempt, fragment: segment_fragment }`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct RemoteBlockExtent {
    pub partition_id: u16,
    pub start_offset: u64,
    pub end_offset: u64,
    pub segment_attempt: u64,
    pub segment_fragment: u32,
    pub wire_len: u32,
}

impl RemoteBlockExtent {
    pub(crate) const WIRE_BYTES: usize = 2 + 8 + 8 + 8 + 4 + 4;

    pub(crate) fn encode_into(&self, w: &mut BufWriter) {
        w.u16(self.partition_id);
        w.u64(self.start_offset);
        w.u64(self.end_offset);
        w.u64(self.segment_attempt);
        w.u32(self.segment_fragment);
        w.u32(self.wire_len);
    }

    pub(crate) fn decode(r: &mut BufReader<'_>) -> exn::Result<Self, DistributedError> {
        Ok(Self {
            partition_id: r.u16()?,
            start_offset: r.u64()?,
            end_offset: r.u64()?,
            segment_attempt: r.u64()?,
            segment_fragment: r.u32()?,
            wire_len: r.u32()?,
        })
    }
}

/// Serializes `(logical_byte_offset, wire_payload)` chunks into one self-framed remote overflow
/// block: `[u32 count_le]([u64 offset_le][u32 len_le][bytes])*`.
pub(crate) fn encode_remote_block(
    chunks: &[(u64, ChunkPayload)],
) -> Result<Vec<u8>, DistributedError> {
    let count = u32::try_from(chunks.len())
        .map_err(|_| DistributedError::internal("Remote shuffle overflow block chunk overflow"))?;
    let total_bytes = chunks.iter().fold(4usize, |acc, (_, c)| {
        acc.saturating_add(12).saturating_add(c.len())
    });
    if u32::try_from(total_bytes).is_err() {
        return Err(DistributedError::internal(
            "Remote shuffle overflow block exceeds 4 GiB limit",
        ));
    }
    let mut out = Vec::with_capacity(total_bytes);
    out.extend_from_slice(&count.to_le_bytes());
    for (offset, payload) in chunks {
        let len = u32::try_from(payload.len())
            .map_err(|_| DistributedError::internal("Shuffle chunk exceeds 4 GiB limit"))?;
        out.extend_from_slice(&offset.to_le_bytes());
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(payload.as_ref());
    }
    Ok(out)
}

/// Decodes a remote overflow block and extracts zero-copy `ChunkPayload` slices whose logical
/// starting `byte_offset` lies in `[start_offset, end_offset)`.
pub(crate) fn decode_remote_block_slice(
    block: Vec<u8>,
    charge: crate::MemoryReservation,
    start_offset: u64,
    end_offset: u64,
) -> Result<Vec<ChunkPayload>, DistributedError> {
    let block: Arc<dyn AsRef<[u8]> + Send + Sync> = Arc::new(RemoteBlock {
        bytes: block,
        _charge: charge,
    });
    let bytes = block.as_ref().as_ref();
    if bytes.len() < 4 {
        return Err(DistributedError::data_corruption(
            "Truncated remote shuffle overflow block header",
        ));
    }
    let count = u32::from_le_bytes(bytes[0..4].try_into().expect("4-byte count")) as usize;
    let mut cursor = 4usize;
    let mut out = Vec::new();
    for _ in 0..count {
        if cursor.saturating_add(12) > bytes.len() {
            return Err(DistributedError::data_corruption(
                "Truncated remote shuffle overflow chunk header",
            ));
        }
        let chunk_offset =
            u64::from_le_bytes(bytes[cursor..cursor + 8].try_into().expect("8-byte offset"));
        let chunk_len = u32::from_le_bytes(
            bytes[cursor + 8..cursor + 12]
                .try_into()
                .expect("4-byte len"),
        ) as usize;
        cursor += 12;
        let end = cursor.checked_add(chunk_len).ok_or_else(|| {
            DistributedError::data_corruption("Remote shuffle overflow chunk length overflow")
        })?;
        if end > bytes.len() {
            return Err(DistributedError::data_corruption(
                "Truncated remote shuffle overflow chunk payload",
            ));
        }
        if chunk_offset >= start_offset && chunk_offset < end_offset {
            out.push(ChunkPayload::from_arc_slice(
                Arc::clone(&block),
                cursor,
                chunk_len,
            ));
        }
        cursor = end;
    }
    if cursor != bytes.len() {
        return Err(DistributedError::data_corruption(
            "Trailing bytes in remote shuffle overflow block",
        ));
    }
    Ok(out)
}

struct RemoteBlock {
    bytes: Vec<u8>,
    _charge: crate::MemoryReservation,
}

impl AsRef<[u8]> for RemoteBlock {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

/// Compact per-producer partition offset/length table reported once per stage (`P x 8B`),
/// optionally carrying remote overflow block extents for hybrid `Local + Remote` stages.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct CompactPartitionTable {
    pub attempt_id: u64,
    pub producer_id: u32,
    pub total_rows: u64,
    /// Exact logical byte length of each partition `0..P`.
    pub partition_bytes: Vec<u64>,
    /// True iff at least one chunk remains hosted locally (hot memory or local spill disk) on
    /// this producer worker; false when all output resides in remote object storage (or is empty).
    pub has_local_chunks: bool,
    /// Sorted, disjoint byte-range blocks overflowed to remote object storage.
    pub remote_extents: Vec<RemoteBlockExtent>,
}

impl CompactPartitionTable {
    /// Creates a local-only compact partition table with no remote overflow extents.
    pub fn local_only(
        attempt_id: u64,
        producer_id: u32,
        total_rows: u64,
        partition_bytes: Vec<u64>,
    ) -> Self {
        let has_local_chunks = partition_bytes.iter().any(|&b| b > 0);
        Self {
            attempt_id,
            producer_id,
            total_rows,
            partition_bytes,
            has_local_chunks,
            remote_extents: Vec::new(),
        }
    }

    /// Number of partitions in this table.
    pub fn num_partitions(&self) -> u16 {
        u16::try_from(self.partition_bytes.len()).unwrap_or(u16::MAX)
    }

    /// Total logical bytes across all partitions.
    pub fn total_bytes(&self) -> u64 {
        self.partition_bytes
            .iter()
            .copied()
            .fold(0u64, u64::saturating_add)
    }
}

pub(crate) fn encode_row_vector_wire(batch: &RowVector) -> Result<Vec<u8>, DistributedError> {
    let mut encoder = RowVectorChunkEncoder::default();
    encoder
        .try_push(batch)
        .map_err(|e| DistributedError::from_vector_value(&e))?;
    Ok(encoder.finish_maybe_compressed(false))
}

pub(crate) fn encode_hot_local_payload(
    batch: &RowVector,
    wire: &Mutex<Option<Arc<Vec<u8>>>>,
) -> Result<ChunkPayload, DistributedError> {
    if let Some(existing) = wire.lock().clone() {
        return Ok(ChunkPayload::from_arc_vec(existing));
    }
    Ok(ChunkPayload::from_owner(encode_row_vector_wire(batch)?))
}
