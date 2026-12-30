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

//! Compact P x 8B exchange directories and exact byte-range skew slicing.

use std::collections::HashMap;
use std::sync::Arc;

use crate::distributed::DistributedError;
use crate::distributed::partition_store::CompactPartitionTable;
use crate::distributed::partition_store::RemoteBlockExtent;
use crate::distributed::protocol::BufReader;
use crate::distributed::protocol::BufWriter;

/// One producer entry inside an [`ExchangeDirectory`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducerPartitionEntry {
    pub attempt_id: u64,
    pub producer_id: u32,
    pub addr_idx: u32,
    pub total_rows: u64,
    pub partition_bytes: Vec<u64>,
    pub has_local_chunks: bool,
    pub remote_extents: Vec<RemoteBlockExtent>,
}

/// One concrete byte-range slice to pull from a specific producer partition, either locally
/// (`remote_block: None`) or directly from remote object storage (`remote_block: Some(_)`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionByteSlice {
    pub exchange_id: u64,
    pub attempt_id: u64,
    pub producer_id: u32,
    pub producer_addr: String,
    pub partition_id: u16,
    pub start_offset: u64,
    pub end_offset: u64,
    pub remote_block: Option<RemoteBlockExtent>,
}

impl PartitionByteSlice {
    /// Byte span covered by this slice (`0` if empty or unbounded `u64::MAX` sentinel).
    #[cfg(feature = "test-utils")]
    pub fn bounded_bytes(&self) -> u64 {
        if self.end_offset == u64::MAX {
            0
        } else {
            self.end_offset.saturating_sub(self.start_offset)
        }
    }
}

/// Splits a logical byte-range slice against sorted, disjoint `remote_extents` for its partition.
/// Local gaps retain `remote_block: None`; overlapped remote blocks receive `remote_block: Some`.
fn split_slice_for_remote(
    base: PartitionByteSlice,
    extents: &[RemoteBlockExtent],
) -> Vec<PartitionByteSlice> {
    if extents.is_empty() || base.start_offset >= base.end_offset {
        return vec![base];
    }
    let mut matching: Vec<&RemoteBlockExtent> = extents
        .iter()
        .filter(|ext| {
            ext.partition_id == base.partition_id
                && ext.end_offset > base.start_offset
                && ext.start_offset < base.end_offset
        })
        .collect();
    if matching.is_empty() {
        return vec![base];
    }
    matching.sort_by_key(|ext| ext.start_offset);
    let mut out = Vec::with_capacity(matching.len() * 2 + 1);
    let mut cursor = base.start_offset;
    for ext in matching {
        let ov_start = cursor.max(ext.start_offset);
        let ov_end = base.end_offset.min(ext.end_offset);
        if ov_start > cursor {
            out.push(PartitionByteSlice {
                start_offset: cursor,
                end_offset: ov_start,
                remote_block: None,
                ..base.clone()
            });
        }
        if ov_end > ov_start {
            out.push(PartitionByteSlice {
                start_offset: ov_start,
                end_offset: ov_end,
                remote_block: Some(*ext),
                ..base.clone()
            });
            cursor = ov_end;
        }
    }
    if cursor < base.end_offset {
        out.push(PartitionByteSlice {
            start_offset: cursor,
            end_offset: base.end_offset,
            remote_block: None,
            ..base
        });
    }
    out
}

/// Coordinator-assembled compact exchange directory across all producer workers.
///
/// Call [`ExchangeDirectory::freeze`] once to obtain an `Arc<[u8]>` [`PreSerializedDirectory`]
/// that can be broadcast zero-copy to every downstream worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExchangeDirectory {
    pub exchange_id: u64,
    pub num_partitions: u16,
    pub producer_addrs: Vec<String>,
    pub entries: Vec<ProducerPartitionEntry>,
}

/// Pre-serialized `Arc<[u8]>` wire image of an [`ExchangeDirectory`] for zero-copy fan-out.
#[derive(Debug, Clone)]
pub struct PreSerializedDirectory {
    #[cfg(feature = "test-utils")]
    exchange_id: u64,
    #[cfg(feature = "test-utils")]
    num_partitions: u16,
    wire_bytes: Arc<[u8]>,
}

impl PreSerializedDirectory {
    /// Exchange identifier.
    #[cfg(feature = "test-utils")]
    pub fn exchange_id(&self) -> u64 {
        self.exchange_id
    }

    /// Number of logical partitions in the directory.
    #[cfg(feature = "test-utils")]
    pub fn num_partitions(&self) -> u16 {
        self.num_partitions
    }

    /// Shared immutable wire bytes (`Arc<[u8]>`) suitable for zero-copy vectored broadcast.
    #[cfg(feature = "test-utils")]
    pub fn as_bytes(&self) -> &[u8] {
        &self.wire_bytes
    }

    /// Clones the shared byte handle in `O(1)` without copying payload bytes.
    pub fn wire_arc(&self) -> Arc<[u8]> {
        Arc::clone(&self.wire_bytes)
    }

    /// Decodes the frozen wire image back into an [`ExchangeDirectory`].
    pub fn decode(&self) -> exn::Result<ExchangeDirectory, DistributedError> {
        ExchangeDirectory::decode_bytes(&self.wire_bytes)
    }
}

impl ExchangeDirectory {
    /// Builds a validated directory from per-producer compact partition tables.
    pub fn from_tables(
        exchange_id: u64,
        num_partitions: u16,
        producers: Vec<(String, CompactPartitionTable)>,
    ) -> Result<Self, DistributedError> {
        let mut addr_indices: HashMap<String, u32> = HashMap::new();
        let mut producer_addrs = Vec::new();
        let mut entries = Vec::with_capacity(producers.len());
        let expected = usize::from(num_partitions);
        for (addr, table) in producers {
            if table.partition_bytes.len() != expected {
                return Err(DistributedError::data_corruption(format!(
                    "Producer {} reported {} partitions, expected {expected}",
                    table.producer_id,
                    table.partition_bytes.len()
                )));
            }
            let addr_idx = match addr_indices.get(&addr) {
                Some(&idx) => idx,
                None => {
                    let idx = u32::try_from(producer_addrs.len()).map_err(|_| {
                        DistributedError::internal("Exchange producer count overflow")
                    })?;
                    producer_addrs.push(addr.clone());
                    addr_indices.insert(addr, idx);
                    idx
                }
            };
            entries.push(ProducerPartitionEntry {
                attempt_id: table.attempt_id,
                producer_id: table.producer_id,
                addr_idx,
                total_rows: table.total_rows,
                partition_bytes: table.partition_bytes,
                has_local_chunks: table.has_local_chunks,
                remote_extents: table.remote_extents,
            });
        }
        Ok(Self {
            exchange_id,
            num_partitions,
            producer_addrs,
            entries,
        })
    }

    /// True iff any producer entry in this directory still hosts local (memory or local-disk)
    /// chunks.
    pub fn has_local_chunks(&self) -> bool {
        self.entries.iter().any(|e| e.has_local_chunks)
    }

    /// True iff any producer entry in this directory overflowed at least one block to remote
    /// storage.
    pub fn has_remote_extents(&self) -> bool {
        self.entries.iter().any(|e| !e.remote_extents.is_empty())
    }

    /// Total rows reported across all producers.
    #[cfg(feature = "test-utils")]
    pub fn total_rows(&self) -> u64 {
        self.entries
            .iter()
            .map(|e| e.total_rows)
            .fold(0u64, u64::saturating_add)
    }

    /// Total logical bytes reported across all producers and partitions.
    #[cfg(feature = "test-utils")]
    pub fn total_bytes(&self) -> u64 {
        self.entries
            .iter()
            .flat_map(|e| e.partition_bytes.iter().copied())
            .fold(0u64, u64::saturating_add)
    }

    /// Aggregated logical bytes per partition `0..num_partitions`.
    #[cfg(feature = "test-utils")]
    pub fn per_partition_bytes(&self) -> Vec<u64> {
        let mut totals = vec![0u64; usize::from(self.num_partitions)];
        for entry in &self.entries {
            for (dst, &bytes) in totals.iter_mut().zip(&entry.partition_bytes) {
                *dst = dst.saturating_add(bytes);
            }
        }
        totals
    }

    /// Serializes this directory once into a shared immutable [`PreSerializedDirectory`].
    pub fn freeze(&self) -> PreSerializedDirectory {
        let mut w = BufWriter::new();
        self.encode_into(&mut w);
        PreSerializedDirectory {
            #[cfg(feature = "test-utils")]
            exchange_id: self.exchange_id,
            #[cfg(feature = "test-utils")]
            num_partitions: self.num_partitions,
            wire_bytes: Arc::from(w.buf.into_boxed_slice()),
        }
    }

    /// Encodes the directory into a [`BufWriter`].
    pub fn encode_into(&self, w: &mut BufWriter) {
        w.u64(self.exchange_id);
        w.u16(self.num_partitions);
        w.write_slice(&self.producer_addrs, |w, addr| w.str(addr));
        w.write_slice(&self.entries, |w, entry| {
            w.u64(entry.attempt_id);
            w.u32(entry.producer_id);
            w.u32(entry.addr_idx);
            w.u64(entry.total_rows);
            for &bytes in entry
                .partition_bytes
                .iter()
                .take(usize::from(self.num_partitions))
            {
                w.u64(bytes);
            }
            w.u8(u8::from(entry.has_local_chunks));
            w.write_slice(&entry.remote_extents, |w, ext| ext.encode_into(w));
        });
    }

    /// Decodes a directory from its exact frozen byte image.
    pub fn decode_bytes(bytes: &[u8]) -> exn::Result<Self, DistributedError> {
        let mut r = BufReader::new(bytes);
        let dir = Self::decode(&mut r)?;
        if r.remaining() != 0 {
            return Err(DistributedError::data_corruption(
                "Trailing bytes in serialized exchange directory",
            )
            .into());
        }
        Ok(dir)
    }

    /// Decodes a directory from a [`BufReader`].
    pub fn decode(r: &mut BufReader<'_>) -> exn::Result<Self, DistributedError> {
        let exchange_id = r.u64()?;
        let num_partitions = r.u16()?;
        let part_count = usize::from(num_partitions);
        let producer_addrs = r.read_vec(BufReader::str)?;
        let entry_count = r.collection_len()?;
        let min_entry_bytes = 8usize
            .saturating_add(4)
            .saturating_add(4)
            .saturating_add(8)
            .saturating_add(part_count.saturating_mul(8))
            .saturating_add(1)
            .saturating_add(4);
        if min_entry_bytes == 0 || entry_count > r.remaining() / min_entry_bytes {
            return Err(
                DistributedError::data_corruption("Truncated exchange directory entries").into(),
            );
        }
        let mut entries = Vec::with_capacity(entry_count);
        for _ in 0..entry_count {
            let attempt_id = r.u64()?;
            let producer_id = r.u32()?;
            let addr_idx = r.u32()?;
            if (addr_idx as usize) >= producer_addrs.len() {
                return Err(DistributedError::data_corruption(
                    "Exchange directory producer address index out of bounds",
                )
                .into());
            }
            let total_rows = r.u64()?;
            let mut partition_bytes = Vec::with_capacity(part_count);
            for _ in 0..part_count {
                partition_bytes.push(r.u64()?);
            }
            let has_local_chunks = r.u8()? != 0;
            let ext_count = r.collection_len()?;
            if ext_count > r.remaining() / RemoteBlockExtent::WIRE_BYTES {
                return Err(DistributedError::data_corruption(
                    "Truncated exchange directory remote extents",
                )
                .into());
            }
            let mut remote_extents = Vec::with_capacity(ext_count);
            for _ in 0..ext_count {
                remote_extents.push(RemoteBlockExtent::decode(r)?);
            }
            entries.push(ProducerPartitionEntry {
                attempt_id,
                producer_id,
                addr_idx,
                total_rows,
                partition_bytes,
                has_local_chunks,
                remote_extents,
            });
        }
        Ok(Self {
            exchange_id,
            num_partitions,
            producer_addrs,
            entries,
        })
    }

    /// Plans full-partition and exact byte-range skew-split fetch slices for one consumer worker.
    ///
    /// Each `(partition_id, slice_idx, slice_count)` entry in `skew_splits` deterministically
    /// partitions the partition's non-empty producer outputs across `k = slice_count` workers in
    /// canonical `self.entries` order:
    /// - Producers that already fit within a worker's fair share stay intact as whole-producer
    ///   slices so slight size differences never create tiny leading slivers that steal another
    ///   producer's chunks at `byte_offset = 0`.
    /// - Only producers that exceed the per-worker split threshold (e.g. when `producers < k` or
    ///   one producer holds a disproportionate share) are sub-sliced into equal byte intervals.
    /// - All resulting pieces are assigned to `0..k` by deterministic LPT bin-packing so every byte
    ///   `[0, bytes)` of every producer belongs to exactly one slice with zero duplicates and zero
    ///   dropped rows.
    pub fn plan_worker_slices_with_skew(
        &self,
        assigned_partitions: &[u16],
        skew_splits: &[(u16, u16, u16)],
        worker_id: u32,
        include_unsealed: bool,
    ) -> Vec<PartitionByteSlice> {
        let mut slices = self.plan_worker_slices(assigned_partitions, worker_id, include_unsealed);
        let producer_count = self.entries.len();
        if producer_count == 0 || skew_splits.is_empty() {
            return slices;
        }
        let shift = (worker_id as usize) % producer_count;
        for &(partition_id, slice_idx, slice_count) in skew_splits {
            let part_idx = usize::from(partition_id);
            let k = usize::from(slice_count.max(1));
            let target_slice = usize::from(slice_idx).min(k.saturating_sub(1));
            let non_empty: Vec<(usize, &ProducerPartitionEntry, u64)> = self
                .entries
                .iter()
                .enumerate()
                .filter_map(|(entry_idx, entry)| {
                    let bytes = entry.partition_bytes.get(part_idx).copied().unwrap_or(0);
                    (bytes > 0).then_some((entry_idx, entry, bytes))
                })
                .collect();
            if non_empty.is_empty() {
                continue;
            }
            let total: u128 = non_empty.iter().map(|&(_, _, b)| u128::from(b)).sum();
            let fair_share = total.div_ceil(k as u128).max(1);
            // Keep roughly balanced producers whole when there are already at least `k`
            // non-empty producers; split any oversized producer (or when fewer than `k`
            // producers contributed) so all `k` workers receive balanced work.
            let split_threshold = if non_empty.len() >= k {
                fair_share.saturating_add(fair_share / 2)
            } else {
                fair_share
            };

            let mut pieces: Vec<(u64, usize, &ProducerPartitionEntry, u64, u64)> =
                Vec::with_capacity(non_empty.len());
            for (entry_idx, entry, bytes) in non_empty {
                let b128 = u128::from(bytes);
                let sub_count = if k > 1 && b128 > split_threshold {
                    b128.div_ceil(fair_share).clamp(2, k as u128) as usize
                } else {
                    1
                };
                for sub in 0..sub_count {
                    let start = (b128 * (sub as u128) / (sub_count as u128)) as u64;
                    let end = (b128 * ((sub + 1) as u128) / (sub_count as u128)) as u64;
                    if start < end {
                        pieces.push((end - start, entry_idx, entry, start, end));
                    }
                }
            }

            // Deterministic LPT bin-packing across `0..k` so every consumer agrees on ownership.
            pieces.sort_by(|a, b| {
                b.0.cmp(&a.0)
                    .then_with(|| a.1.cmp(&b.1))
                    .then_with(|| a.3.cmp(&b.3))
            });
            let mut loads = vec![0u128; k];
            let mut part_slices: Vec<(usize, PartitionByteSlice)> = Vec::new();
            for (len, entry_idx, entry, start, end) in pieces {
                let owner = (0..k).min_by_key(|&idx| (loads[idx], idx)).unwrap_or(0);
                loads[owner] = loads[owner].saturating_add(u128::from(len));
                if owner == target_slice {
                    let addr = &self.producer_addrs[entry.addr_idx as usize];
                    let base = PartitionByteSlice {
                        exchange_id: self.exchange_id,
                        attempt_id: entry.attempt_id,
                        producer_id: entry.producer_id,
                        producer_addr: addr.clone(),
                        partition_id,
                        start_offset: start,
                        end_offset: end,
                        remote_block: None,
                    };
                    for sub in split_slice_for_remote(base, &entry.remote_extents) {
                        part_slices.push((entry_idx, sub));
                    }
                }
            }
            if part_slices.len() > 1 {
                part_slices.sort_by_key(|(entry_idx, slice)| {
                    (
                        (entry_idx + producer_count - shift) % producer_count,
                        slice.start_offset,
                    )
                });
            }
            slices.extend(part_slices.into_iter().map(|(_, slice)| slice));
        }
        slices
    }

    /// Replaces one producer entry after fragment replay onto a surviving worker.
    pub fn replace_producer(
        &mut self,
        producer_id: u32,
        addr: String,
        table: CompactPartitionTable,
    ) {
        let addr_idx = match self.producer_addrs.iter().position(|a| a == &addr) {
            Some(idx) => idx as u32,
            None => {
                let idx = self.producer_addrs.len() as u32;
                self.producer_addrs.push(addr);
                idx
            }
        };
        let mut partition_bytes = table.partition_bytes;
        partition_bytes.resize(usize::from(self.num_partitions), 0);
        if let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.producer_id == producer_id)
        {
            entry.attempt_id = table.attempt_id;
            entry.addr_idx = addr_idx;
            entry.total_rows = table.total_rows;
            entry.partition_bytes = partition_bytes;
            entry.has_local_chunks = table.has_local_chunks;
            entry.remote_extents = table.remote_extents;
        } else {
            self.entries.push(ProducerPartitionEntry {
                producer_id,
                attempt_id: table.attempt_id,
                addr_idx,
                total_rows: table.total_rows,
                partition_bytes,
                has_local_chunks: table.has_local_chunks,
                remote_extents: table.remote_extents,
            });
            self.entries.sort_by_key(|e| e.producer_id);
        }
    }

    /// Plans full-partition fetch slices for `assigned_partitions` on `worker_id`, rotating
    /// producers by `worker_id` (local producer first) to prevent N-to-1 incast.
    pub fn plan_worker_slices(
        &self,
        assigned_partitions: &[u16],
        worker_id: u32,
        include_unsealed: bool,
    ) -> Vec<PartitionByteSlice> {
        let producer_count = self.entries.len();
        if producer_count == 0 || assigned_partitions.is_empty() {
            return Vec::new();
        }
        let shift = (worker_id as usize) % producer_count;
        let mut slices = Vec::new();
        for offset in 0..producer_count {
            let entry = &self.entries[(shift + offset) % producer_count];
            let addr = &self.producer_addrs[entry.addr_idx as usize];
            for &partition_id in assigned_partitions {
                let Some(&bytes) = entry.partition_bytes.get(usize::from(partition_id)) else {
                    continue;
                };
                if bytes == 0 && !include_unsealed {
                    continue;
                }
                let base = PartitionByteSlice {
                    exchange_id: self.exchange_id,
                    attempt_id: entry.attempt_id,
                    producer_id: entry.producer_id,
                    producer_addr: addr.clone(),
                    partition_id,
                    start_offset: 0,
                    end_offset: if include_unsealed { u64::MAX } else { bytes },
                    remote_block: None,
                };
                slices.extend(split_slice_for_remote(base, &entry.remote_extents));
            }
        }
        slices
    }
}
