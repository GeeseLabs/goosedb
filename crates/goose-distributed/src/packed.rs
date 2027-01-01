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

//! Immutable attempt segments. A little-endian bucket directory points to
// consecutive
//! offset/length pairs in the index; data frames retain their existing wire encoding.

use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use goose_exec::ExecError;
use goose_exec::MemoryPool;
use goose_exec::MemoryReservation;
use goose_vector::ShuffleSegmentId;
use goose_vector::ShuffleSegmentWriter;
use goose_vector::ShuffleStore;

use crate::DistributedError;
use crate::protocol::ChunkPayload;
use crate::protocol::ChunkRun;

pub const MAGIC: &[u8; 8] = b"GOOSSEG1";
pub const HEADER: usize = 24;
pub const ENTRY: usize = 12;
pub const RECORD_CHARGE: usize = size_of::<(u16, u64, u64, u32)>() + ENTRY;
pub const INDEX_PREFIX_BYTES: usize = 64 << 10;
pub const WINDOW: usize = 8 << 20;

fn max_adaptive_stage_bytes_for_host(host: &goose_ir::GlobalContext, pool: &MemoryPool) -> usize {
    if pool.is_bounded() {
        return (pool.limit_bytes() / 8).clamp(128 << 20, 1024 << 20);
    }
    host.memory_capacity_bytes()
        .map(|bytes| (bytes / 16).clamp(128 << 20, 1024 << 20))
        .unwrap_or(256 << 20)
}

/// Resolves the staging buffer of a producer that writes to `num_owners` consumers against `host`.
pub fn adaptive_stage_limit_for_host(
    host: &goose_ir::GlobalContext,
    requested: usize,
    num_owners: usize,
    block: usize,
    pool: &MemoryPool,
) -> usize {
    if requested == 0 {
        return 0;
    }
    let desired = requested
        .max(num_owners.saturating_mul(WINDOW))
        .min(max_adaptive_stage_bytes_for_host(host, pool));
    if !pool.is_bounded() {
        return desired;
    }
    let capped = desired
        .min(pool.limit_bytes() / 8)
        .min(pool.available_bytes() / 4);
    if capped >= block.saturating_mul(2) {
        capped
    } else {
        0
    }
}

/// Resolves the staging buffer of a producer that writes to `num_owners` consumers.
///
/// A store that requests no staging streams frames directly. Otherwise the buffer
/// grows so that every consumer can accumulate a full [`WINDOW`], up to
/// `max_adaptive_stage_bytes`. A bounded pool further caps it at an eighth of its
/// limit and a quarter of its current headroom. A buffer smaller than two upload
/// blocks disables staging.
pub fn adaptive_stage_limit(
    requested: usize,
    num_owners: usize,
    block: usize,
    pool: &MemoryPool,
) -> usize {
    if requested == 0 {
        return 0;
    }
    if pool.is_bounded() {
        let max_stage = (pool.limit_bytes() / 8).clamp(128 << 20, 1024 << 20);
        let desired = requested
            .max(num_owners.saturating_mul(WINDOW))
            .min(max_stage);
        let capped = desired
            .min(pool.limit_bytes() / 8)
            .min(pool.available_bytes() / 4);
        return if capped >= block.saturating_mul(2) {
            capped
        } else {
            0
        };
    }
    if let Some(host) = goose_exec::pool::try_active_driver_host() {
        return adaptive_stage_limit_for_host(&host, requested, num_owners, block, pool);
    }
    requested
        .max(num_owners.saturating_mul(WINDOW))
        .min(256 << 20)
}

/// Bytes charged for one staged frame: its payload plus the staging entry.
fn staged_charge(len: usize) -> usize {
    len.saturating_add(size_of::<(u16, u64, Vec<u8>)>())
}

/// Multipart backends may hold `concurrency` in-flight parts plus the current block while an
/// encoder copies a slice from a larger frame into the next owned write.
pub(crate) fn writer_workspace(block: usize) -> usize {
    writer_workspace_for(block, 1)
}

pub(crate) fn writer_workspace_for(block: usize, concurrency: usize) -> usize {
    block.saturating_mul(concurrency.max(1).saturating_add(2))
}

/// Cap on the resident segment directories and entry slices of one stage's consumers.
pub fn directory_budget(limit: usize) -> usize {
    (limit / 16).min(8 * WINDOW)
}

pub(crate) fn read_workspace(len: usize) -> usize {
    // The primary, a possible hedge and conversion to contiguous bytes can
    // overlap. Oversized frames also own their destination across window reads.
    let request = len.min(WINDOW).saturating_mul(3);
    if len > WINDOW {
        len.saturating_add(request)
    } else {
        request
    }
}

pub fn index_prefix_budget(pool: &Arc<MemoryPool>) -> usize {
    INDEX_PREFIX_BYTES.min(pool.available_bytes().max(HEADER))
}

pub fn id(job: u64, run: ChunkRun) -> ShuffleSegmentId {
    ShuffleSegmentId {
        job,
        attempt: run.attempt,
        fragment: run.fragment,
    }
}

pub struct SealedSegment {
    store: Arc<dyn ShuffleStore>,
    id: ShuffleSegmentId,
    index: Vec<u8>,
    _reservation: MemoryReservation,
}

impl SealedSegment {
    pub fn publish(self, completion: Vec<u8>) -> Result<(), DistributedError> {
        self.store
            .publish(self.id, self.index, completion)
            .map_err(|e| DistributedError::from_io_value(&e))
    }
}

/// Frames staged for one consumer until they are written as one contiguous run.
#[derive(Default)]
pub struct OwnerStage {
    frames: Vec<(u16, u64, Vec<u8>)>,
    /// Sum of `staged_charge` over `frames`.
    pub bytes: usize,
}

pub struct Publisher<'a> {
    store: &'a Arc<dyn ShuffleStore>,
    id: ShuffleSegmentId,
    writer: Option<Box<dyn ShuffleSegmentWriter + 'a>>,
    block: usize,
    concurrency: usize,
    reserved_block: usize,
    pub records: Vec<(u16, u64, u64, u32)>,
    buckets: usize,
    bytes: u64,
    reservation: MemoryReservation,
    /// Consumer that reads each bucket. Empty when staging is disabled.
    bucket_owners: Vec<u16>,
    /// Staged frames of each consumer. Empty when staging is disabled.
    pub owners: Vec<OwnerStage>,
    pub staged_bytes: usize,
    pub stage_limit: usize,
    pub stage_reservation: MemoryReservation,
}

impl<'a> Publisher<'a> {
    /// Opens a segment whose buckets each belong to a distinct consumer.
    #[cfg(feature = "test-utils")]
    pub fn open(
        store: &'a Arc<dyn ShuffleStore>,
        job: u64,
        attempt: u64,
        fragment: usize,
        buckets: usize,
        pool: &Arc<MemoryPool>,
    ) -> Result<Self, DistributedError> {
        let bucket_owners: Vec<u16> = (0..buckets)
            .map(|bucket| u16::try_from(bucket).unwrap_or(u16::MAX))
            .collect();
        Self::open_with_owners(store, job, attempt, fragment, &bucket_owners, pool)
    }

    /// Opens the segment of one producer attempt. Bucket `b` is read by consumer
    /// `bucket_owners[b]`, and the segment has `bucket_owners.len()` buckets.
    ///
    /// Staged frames are grouped by consumer so that each flush writes one
    /// consumer's buckets as a single contiguous run.
    pub fn open_with_owners(
        store: &'a Arc<dyn ShuffleStore>,
        job: u64,
        attempt: u64,
        fragment: usize,
        bucket_owners: &[u16],
        pool: &Arc<MemoryPool>,
    ) -> Result<Self, DistributedError> {
        let buckets = bucket_owners.len();
        if buckets == 0 {
            return Err(DistributedError::internal("Shuffle segment needs a bucket"));
        }
        let mut reservation = MemoryReservation::new(Some(pool.clone()), "Packed shuffle writer");
        reservation
            .try_grow((buckets + 1) * 8 + HEADER)
            .map_err(|e| (*e).clone())?;
        let block = store.segment_block_bytes().max(1);
        let max_concurrency = store.segment_upload_concurrency().max(1);
        // Acquire the multipart window before producers can fill the same pool with queued
        // frames, scaling down concurrency when memory is tight so sub-part writes stay viable.
        let mut concurrency = 1usize;
        let mut reserved_block = 0usize;
        if pool.is_bounded() {
            let budget = pool.limit_bytes() / 2;
            let live_budget = pool.available_bytes() / 2;
            for cand in (1..=max_concurrency).rev() {
                let ws = writer_workspace_for(block, cand);
                let fits = if cand > 1 {
                    ws <= budget && ws <= live_budget
                } else {
                    ws <= budget
                };
                if fits {
                    match reservation.try_grow(ws) {
                        Ok(()) => {
                            concurrency = cand;
                            reserved_block = block;
                            break;
                        }
                        Err(e) if cand == 1 => {
                            return Err((*e).clone());
                        }
                        Err(_) => {}
                    }
                }
            }
        } else {
            concurrency = max_concurrency;
        }
        let num_owners = bucket_owners
            .iter()
            .copied()
            .max()
            .map_or(1, |max| usize::from(max) + 1);
        let mut stage_limit =
            adaptive_stage_limit(store.segment_stage_bytes(), num_owners, block, pool);
        // Without headroom for the ownership tables, frames stream directly.
        let tables = std::mem::size_of_val(bucket_owners) + num_owners * size_of::<OwnerStage>();
        if stage_limit > 0 && reservation.try_grow(tables).is_err() {
            stage_limit = 0;
        }
        let mut owners = Vec::new();
        let bucket_owners = if stage_limit > 0 {
            owners.resize_with(num_owners, OwnerStage::default);
            bucket_owners.to_vec()
        } else {
            Vec::new()
        };
        let mut records = Vec::new();
        if pool.is_bounded() {
            // Reserve initial index metadata capacity up front alongside the upload window so
            // concurrent operators sharing a tight pool cannot starve the writer's first
            // frame records before it finishes publishing.
            let budget_records = (pool.limit_bytes() / 64) / RECORD_CHARGE;
            let mut initial_records = buckets.saturating_mul(4).clamp(64, 512).min(budget_records);
            while initial_records > 0 {
                if reservation
                    .try_grow(initial_records * RECORD_CHARGE)
                    .is_ok()
                {
                    records.reserve_exact(initial_records);
                    break;
                }
                initial_records /= 2;
            }
        }
        let fragment = u32::try_from(fragment)
            .map_err(|_| DistributedError::internal("Invalid shuffle fragment"))?;
        Ok(Self {
            store,
            id: ShuffleSegmentId {
                job,
                attempt,
                fragment,
            },
            writer: None,
            block,
            concurrency,
            reserved_block,
            records,
            buckets,
            bytes: 0,
            reservation,
            bucket_owners,
            owners,
            staged_bytes: 0,
            stage_limit,
            stage_reservation: MemoryReservation::new(Some(pool.clone()), "Packed shuffle staging"),
        })
    }
    pub fn append(
        &mut self,
        bucket: u16,
        seq: u64,
        bytes: Vec<u8>,
    ) -> Result<(), DistributedError> {
        if bytes.is_empty() || u32::try_from(bytes.len()).is_err() {
            return Err(DistributedError::internal("Invalid shuffle frame length"));
        }
        if self.stage_limit == 0 {
            return self.write_chunk(bucket, seq, bytes);
        }
        let owner = self.owner_of(bucket);
        let charge = staged_charge(bytes.len());
        if charge >= self.stage_limit {
            // Write the owner's staged frames first so that its run stays contiguous.
            self.flush_owner(owner)?;
            return self.write_chunk(bucket, seq, bytes);
        }
        while self.staged_bytes.saturating_add(charge) > self.stage_limit {
            if !self.flush_largest_owner()? {
                break;
            }
        }
        let bytes = bytes.into_boxed_slice().into_vec();
        // Under memory pressure, evict staged owners before bypassing the stage.
        while self.stage_reservation.try_grow(charge).is_err() {
            if !self.flush_largest_owner()? {
                return self.write_chunk(bucket, seq, bytes);
            }
        }
        let stage = &mut self.owners[owner];
        stage.frames.push((bucket, seq, bytes));
        stage.bytes += charge;
        self.staged_bytes += charge;
        if self.staged_bytes >= self.stage_limit {
            self.flush_largest_owner()?;
        }
        Ok(())
    }
    fn owner_of(&self, bucket: u16) -> usize {
        self.bucket_owners
            .get(usize::from(bucket))
            .map_or(0, |&owner| usize::from(owner))
            .min(self.owners.len().saturating_sub(1))
    }
    /// Writes the owner holding the most staged bytes, preferring the lowest index on
    /// a tie. The other owners keep accumulating toward a full [`WINDOW`]. Returns
    /// `false` when nothing is staged.
    fn flush_largest_owner(&mut self) -> Result<bool, DistributedError> {
        let largest = self
            .owners
            .iter()
            .enumerate()
            .filter(|(_, stage)| stage.bytes > 0)
            .max_by_key(|&(owner, stage)| (stage.bytes, Reverse(owner)))
            .map(|(owner, _)| owner);
        let Some(owner) = largest else {
            return Ok(false);
        };
        self.flush_owner(owner)?;
        Ok(true)
    }
    /// Writes one owner's staged frames as a single run ordered by `(bucket, seq)`.
    fn flush_owner(&mut self, owner: usize) -> Result<(), DistributedError> {
        let Some(stage) = self.owners.get_mut(owner).map(std::mem::take) else {
            return Ok(());
        };
        self.staged_bytes = self.staged_bytes.saturating_sub(stage.bytes);
        let mut pending = stage.bytes;
        let mut frames = stage.frames;
        frames.sort_unstable_by_key(|&(bucket, seq, _)| (bucket, seq));
        for (bucket, seq, bytes) in frames {
            // Release the charge first: the writer may need that headroom for the frame.
            let charge = staged_charge(bytes.len());
            pending = pending.saturating_sub(charge);
            self.stage_reservation.shrink(charge);
            if let Err(err) = self.write_chunk(bucket, seq, bytes) {
                // The remaining frames of this owner are dropped with the iterator.
                self.stage_reservation.shrink(pending);
                return Err(err);
            }
        }
        Ok(())
    }
    /// Writes every owner's staged frames in owner order.
    fn flush_all_staged(&mut self) -> Result<(), DistributedError> {
        for owner in 0..self.owners.len() {
            self.flush_owner(owner)?;
        }
        self.stage_reservation.clear();
        Ok(())
    }
    fn write_chunk(
        &mut self,
        bucket: u16,
        seq: u64,
        bytes: Vec<u8>,
    ) -> Result<(), DistributedError> {
        let len = u32::try_from(bytes.len())
            .ok()
            .filter(|&n| n != 0)
            .ok_or_else(|| DistributedError::internal("Invalid shuffle frame length"))?;
        if self.records.len() == self.records.capacity() {
            let target = self.records.len().max(8);
            let additional = if self.reservation.try_grow(target * RECORD_CHARGE).is_ok() {
                target
            } else {
                // Under memory pressure, flush staged owners and grow one record at a time
                // instead of failing on a full doubling increment while peer stages hold the pool.
                while self.reservation.try_grow(RECORD_CHARGE).is_err() {
                    if !self.flush_largest_owner()? {
                        self.reservation
                            .try_grow(RECORD_CHARGE)
                            .map_err(|e| (*e).clone())?;
                        break;
                    }
                }
                if self.records.len() < self.records.capacity() {
                    self.reservation.shrink(RECORD_CHARGE);
                    0
                } else {
                    1
                }
            };
            if additional > 0 {
                self.records.reserve_exact(additional);
            }
        }
        self.records.push((bucket, seq, self.bytes, len));
        self.bytes = self
            .bytes
            .checked_add(u64::from(len))
            .ok_or_else(|| DistributedError::internal("Shuffle segment exceeds address space"))?;
        let required = self.bytes.min(self.block as u64) as usize;
        if required > self.reserved_block {
            self.reservation
                .try_grow(writer_workspace_for(
                    required - self.reserved_block,
                    self.concurrency,
                ))
                .map_err(|e| (*e).clone())?;
            self.reserved_block = required;
        }
        if self.writer.is_none() {
            self.writer = Some(
                self.store
                    .segment_writer_concurrent(self.id, self.concurrency)
                    .map_err(|e| DistributedError::from_io_value(&e))?,
            );
        }
        let writer = self.writer.as_mut().expect("open segment");
        if bytes.len() <= self.block {
            // A short payload may have come from a much larger encoder allocation.
            writer
                .append(bytes.into_boxed_slice().into_vec())
                .map_err(|e| DistributedError::from_io_value(&e))?;
        } else {
            // A backend must not pin an entire large frame in its final partial block.
            for part in bytes.chunks(self.block) {
                writer
                    .append(part.to_vec())
                    .map_err(|e| DistributedError::from_io_value(&e))?;
            }
        }
        Ok(())
    }
    pub fn finish(mut self) -> Result<SealedSegment, DistributedError> {
        self.flush_all_staged()?;
        drop(self.stage_reservation);
        self.records.sort_unstable_by_key(|&(b, s, _, _)| (b, s));
        let directory = (self.buckets + 1) * 8;
        let mut index = Vec::with_capacity(HEADER + directory + self.records.len() * ENTRY);
        index.extend_from_slice(MAGIC);
        index.extend_from_slice(&self.bytes.to_le_bytes());
        index.extend_from_slice(&(self.buckets as u64).to_le_bytes());
        let mut start = 0;
        for bucket in 0..=self.buckets {
            index.extend_from_slice(&(start as u64).to_le_bytes());
            let count = self.records[start..].partition_point(|r| usize::from(r.0) == bucket);
            if self.records[start..start + count]
                .iter()
                .enumerate()
                .any(|(i, r)| r.1 != i as u64)
            {
                return Err(DistributedError::internal(
                    "Incomplete shuffle frame sequence",
                ));
            }
            start += count;
        }
        for (_, _, offset, len) in self.records {
            index.extend_from_slice(&offset.to_le_bytes());
            index.extend_from_slice(&len.to_le_bytes());
        }
        if let Some(mut writer) = self.writer {
            writer
                .finish()
                .map_err(|e| DistributedError::from_io_value(&e))?;
        }
        self.reservation
            .try_resize(index.capacity())
            .map_err(|e| (*e).clone())?;
        Ok(SealedSegment {
            store: self.store.clone(),
            id: self.id,
            index,
            _reservation: self.reservation,
        })
    }
}
pub fn corrupt() -> exn::Exn<ExecError> {
    ExecError::data_corruption("Invalid packed shuffle index").into()
}
fn word(bytes: &[u8]) -> u64 {
    u64::from_le_bytes(bytes[..8].try_into().expect("8-byte field"))
}
struct OwnedBytes {
    bytes: Vec<u8>,
    _reservation: MemoryReservation,
}
struct FrameSlice {
    data: Arc<OwnedBytes>,
    range: Range<usize>,
}
impl AsRef<[u8]> for FrameSlice {
    fn as_ref(&self) -> &[u8] {
        &self.data.bytes[self.range.clone()]
    }
}

pub struct Segment {
    id: ShuffleSegmentId,
    store: Arc<dyn ShuffleStore>,
    data_bytes: u64,
    buckets: usize,
    index_bytes: u64,
    /// Cumulative entry count before each bucket, plus the total. Absent only when the
    /// pool cannot hold it.
    directory: Option<Vec<u64>>,
    /// Resident `(offset, len)` entries of the buckets this consumer reads.
    entries: Option<ResidentEntries>,
    _reservation: MemoryReservation,
}

/// Index entries `first..first + bytes.len() / ENTRY`.
struct ResidentEntries {
    first: u64,
    bytes: Vec<u8>,
}

impl ResidentEntries {
    fn get(&self, entry: u64) -> Option<&[u8]> {
        let at = usize::try_from(entry.checked_sub(self.first)?).ok()?;
        self.bytes.get(at.checked_mul(ENTRY)?..)?.get(..ENTRY)
    }
}

/// Smallest contiguous entry span covering `buckets`, or every entry when `None`.
fn entry_span(directory: &[u64], buckets: Option<&[u16]>) -> Range<u64> {
    let total = directory[directory.len() - 1];
    let Some(buckets) = buckets else {
        return 0..total;
    };
    let spans = buckets
        .iter()
        .map(|&bucket| usize::from(bucket))
        .filter(|&bucket| bucket + 1 < directory.len())
        .map(|bucket| directory[bucket]..directory[bucket + 1])
        .filter(|span| !span.is_empty());
    let (first, end) = spans.fold((u64::MAX, 0), |(first, end), span| {
        (first.min(span.start), end.max(span.end))
    });
    if first < end { first..end } else { 0..0 }
}

impl Segment {
    #[cfg(feature = "test-utils")]
    pub fn open(
        store: &Arc<dyn ShuffleStore>,
        job: u64,
        run: ChunkRun,
        pool: &Arc<MemoryPool>,
    ) -> exn::Result<Self, ExecError> {
        let id = id(job, run);
        let prefix_bytes = index_prefix_budget(pool);
        let prefetched = store
            .segment_index_prefix(id, prefix_bytes)
            .map_err(ExecError::from_io)?;
        Self::open_with_prefix(store, job, run, pool, prefetched)
    }

    /// Opens a segment and keeps the entries of every bucket resident when they fit.
    #[cfg(feature = "test-utils")]
    pub fn open_with_prefix(
        store: &Arc<dyn ShuffleStore>,
        job: u64,
        run: ChunkRun,
        pool: &Arc<MemoryPool>,
        prefetched: (u64, Vec<u8>),
    ) -> exn::Result<Self, ExecError> {
        Self::open_with_prefix_for_buckets(store, job, run, pool, prefetched, None)
    }

    /// Opens a segment from a prefetched index prefix.
    ///
    /// The bucket directory always stays resident when the pool admits it. Only the
    /// entries of `buckets` (every bucket when `None`) are loaded, in at most one range
    /// read, so a consumer holds about `1 / consumers` of a large index. Entries of other
    /// buckets are read on demand.
    pub fn open_with_prefix_for_buckets(
        store: &Arc<dyn ShuffleStore>,
        job: u64,
        run: ChunkRun,
        pool: &Arc<MemoryPool>,
        prefetched: (u64, Vec<u8>),
        buckets: Option<&[u16]>,
    ) -> exn::Result<Self, ExecError> {
        let id = id(job, run);
        let (index_bytes, mut prefix) = prefetched;
        let size = usize::try_from(index_bytes).map_err(|_| corrupt())?;
        if size < HEADER {
            return Err(corrupt());
        }
        prefix.truncate(size);
        let fetch = |start: usize, len: usize| -> exn::Result<Vec<u8>, ExecError> {
            let bytes = store
                .segment_range(id, true, start as u64, len)
                .map_err(ExecError::from_io)?;
            if bytes.len() == len {
                Ok(bytes)
            } else {
                Err(corrupt())
            }
        };
        if prefix.len() < HEADER {
            prefix = fetch(0, HEADER)?;
        }
        if &prefix[..8] != MAGIC {
            return Err(corrupt());
        }
        let data_bytes = word(&prefix[8..]);
        let num_buckets = usize::try_from(word(&prefix[16..])).map_err(|_| corrupt())?;
        if !(1..=65536).contains(&num_buckets) {
            return Err(corrupt());
        }
        let entries_at = HEADER + (num_buckets + 1) * 8;
        if size < entries_at || !(size - entries_at).is_multiple_of(ENTRY) {
            return Err(corrupt());
        }
        let total_entries = ((size - entries_at) / ENTRY) as u64;
        let mut reservation =
            MemoryReservation::new(Some(pool.clone()), "Shuffle segment directory");
        let directory = if reservation.try_grow(entries_at - HEADER).is_ok() {
            if prefix.len() < entries_at {
                let tail = fetch(prefix.len(), entries_at - prefix.len())?;
                prefix.extend_from_slice(&tail);
            }
            let directory: Vec<u64> = prefix[HEADER..entries_at]
                .as_chunks::<8>()
                .0
                .iter()
                .map(|word| u64::from_le_bytes(*word))
                .collect();
            if directory[0] != 0
                || directory[num_buckets] != total_entries
                || !directory.is_sorted()
            {
                return Err(corrupt());
            }
            Some(directory)
        } else {
            None
        };
        let entries = match &directory {
            Some(directory) => {
                let span = entry_span(directory, buckets);
                let len = (span.end - span.start) as usize * ENTRY;
                let resident = len <= WINDOW
                    && len <= pool.available_bytes() / 8
                    && reservation.try_grow(read_workspace(len)).is_ok();
                if resident {
                    let start = entries_at + span.start as usize * ENTRY;
                    let end = start + len;
                    let cached = prefix.len().clamp(start, end);
                    let mut bytes = Vec::with_capacity(len);
                    bytes.extend_from_slice(prefix.get(start..cached).unwrap_or_default());
                    if cached < end {
                        bytes.extend(fetch(cached, end - cached)?);
                    }
                    reservation.shrink(read_workspace(len) - len);
                    Some(ResidentEntries {
                        first: span.start,
                        bytes,
                    })
                } else {
                    None
                }
            }
            None => None,
        };
        Ok(Self {
            id,
            store: store.clone(),
            data_bytes,
            buckets: num_buckets,
            index_bytes,
            directory,
            entries,
            _reservation: reservation,
        })
    }
    pub(crate) fn id(&self) -> ShuffleSegmentId {
        self.id
    }
    pub(crate) fn store(&self) -> &Arc<dyn ShuffleStore> {
        &self.store
    }
    pub(crate) fn request_observer(&self) -> Option<goose_vector::source::ShuffleRequestObserver> {
        self.store.request_observer()
    }
    pub(crate) fn coalesce_gap_bytes(&self) -> u64 {
        self.store.segment_coalesce_gap_bytes() as u64
    }
    pub(crate) fn coalesce_max_amplification_pct(&self) -> u64 {
        self.store.segment_coalesce_max_amplification_pct().max(100)
    }
    fn index_range(&self, at: u64, len: usize) -> exn::Result<Vec<u8>, ExecError> {
        at.checked_add(len as u64)
            .filter(|e| *e <= self.index_bytes)
            .ok_or_else(corrupt)?;
        let bytes = self
            .store
            .segment_range(self.id, true, at, len)
            .map_err(ExecError::from_io)?;
        if bytes.len() != len {
            return Err(corrupt());
        }
        Ok(bytes)
    }
    /// Whether the entries of the consumer's buckets resolve from memory.
    pub fn inline(&self) -> bool {
        self.entries.is_some()
    }
    pub fn extent(&self, run: ChunkRun, seq: u64) -> exn::Result<Range<u64>, ExecError> {
        let bucket = usize::from(run.bucket);
        if bucket >= self.buckets || seq >= run.count {
            return Err(corrupt());
        }
        let (first, end) = match &self.directory {
            Some(directory) => (directory[bucket], directory[bucket + 1]),
            None => {
                let b = self.index_range((HEADER + 8 * bucket) as u64, 16)?;
                (word(&b), word(&b[8..]))
            }
        };
        if end.checked_sub(first) != Some(run.count) {
            return Err(corrupt());
        }
        let entry = first + seq;
        let fetched;
        let b = match self.entries.as_ref().and_then(|e| e.get(entry)) {
            Some(b) => b,
            None => {
                let at = entry
                    .checked_mul(ENTRY as u64)
                    .and_then(|r| r.checked_add((HEADER + (self.buckets + 1) * 8) as u64))
                    .ok_or_else(corrupt)?;
                fetched = self.index_range(at, ENTRY)?;
                &fetched
            }
        };
        let start = word(b);
        let len = u32::from_le_bytes(b[8..ENTRY].try_into().expect("length"));
        let end = start
            .checked_add(u64::from(len))
            .filter(|n| *n <= self.data_bytes && len > 0)
            .ok_or_else(corrupt)?;
        Ok(start..end)
    }
    pub fn read(
        &self,
        ranges: &[Range<u64>],
        pool: &Arc<MemoryPool>,
    ) -> exn::Result<Vec<ChunkPayload>, ExecError> {
        let start = ranges[0].start;
        let len = usize::try_from(ranges.last().unwrap().end - start).map_err(|_| corrupt())?;
        let mut reservation = MemoryReservation::new(Some(pool.clone()), "Shuffle segment read");
        reservation.try_grow(read_workspace(len))?;
        self.read_charged(ranges, reservation)
    }
    pub(crate) fn read_charged(
        &self,
        ranges: &[Range<u64>],
        reservation: MemoryReservation,
    ) -> exn::Result<Vec<ChunkPayload>, ExecError> {
        let start = ranges[0].start;
        let len = usize::try_from(ranges.last().unwrap().end - start).map_err(|_| corrupt())?;
        let fetch = |offset, count| {
            self.store
                .segment_range(self.id, false, offset, count)
                .map_err(ExecError::from_io)
        };
        let bytes = if len <= WINDOW {
            fetch(start, len)?
        } else {
            // One indivisible encoded frame can exceed the range window.
            let mut bytes = Vec::with_capacity(len);
            for offset in (0..len).step_by(WINDOW) {
                bytes.extend(fetch(start + offset as u64, (len - offset).min(WINDOW))?);
            }
            bytes
        };
        if bytes.len() != len {
            return Err(corrupt());
        }
        self.store.record_coalesced_ranges(ranges.len() - 1);
        self.finish_prefetched_read(ranges, bytes, reservation)
    }
    pub(crate) fn finish_prefetched_read(
        &self,
        ranges: &[Range<u64>],
        bytes: Vec<u8>,
        mut reservation: MemoryReservation,
    ) -> exn::Result<Vec<ChunkPayload>, ExecError> {
        let start = ranges[0].start;
        let len = usize::try_from(ranges.last().unwrap().end - start).map_err(|_| corrupt())?;
        if bytes.len() != len {
            return Err(corrupt());
        }
        reservation.shrink(read_workspace(len) - len);
        let data = Arc::new(OwnedBytes {
            bytes,
            _reservation: reservation,
        });
        Ok(ranges
            .iter()
            .map(|r| {
                ChunkPayload::from_owner(FrameSlice {
                    data: data.clone(),
                    range: (r.start - start) as usize..(r.end - start) as usize,
                })
            })
            .collect())
    }
}

/// Parameters describing one Tier-1 raw-frame coalescing task over committed object-store segments.
pub struct CoalesceRequest<'a> {
    pub store: &'a Arc<dyn ShuffleStore>,
    pub job: u64,
    pub input_runs: &'a [ChunkRun],
    pub output_attempt: u64,
    pub output_fragment: u32,
    pub num_buckets: u16,
    pub bucket_owners: &'a [u16],
    pub pool: &'a Arc<MemoryPool>,
    pub cancelled: &'a std::sync::atomic::AtomicBool,
}

/// Re-packs a subset of committed producer segments into one coalesced object-store segment
/// without decoding or re-compressing row payloads.
///
/// Each input segment is read sequentially in offset-sorted `WINDOW`-sized batches and fed
/// directly into [`Publisher::open_with_owners`], grouping frames contiguously per consumer
/// owner so downstream consumers open `O(sqrt(N))` coalesced segments instead of `N` raw ones.
pub fn coalesce_segments(req: CoalesceRequest<'_>) -> Result<Vec<ChunkRun>, DistributedError> {
    let CoalesceRequest {
        store,
        job,
        input_runs,
        output_attempt,
        output_fragment,
        num_buckets,
        bucket_owners,
        pool,
        cancelled,
    } = req;
    if input_runs.is_empty() {
        return Ok(Vec::new());
    }
    let buckets = usize::from(num_buckets.max(1));
    let mut by_segment: BTreeMap<(u64, u32), Vec<ChunkRun>> = BTreeMap::new();
    for &run in input_runs {
        if run.count > 0 {
            by_segment
                .entry((run.attempt, run.fragment))
                .or_default()
                .push(run);
        }
    }
    if by_segment.is_empty() {
        return Ok(Vec::new());
    }
    let directories = pool.child(directory_budget(pool.limit_bytes()));
    let prefix_bytes = index_prefix_budget(&directories);
    let ordered_segments: Vec<((u64, u32), Vec<ChunkRun>)> = by_segment.into_iter().collect();
    let prefix_reqs: Vec<_> = ordered_segments
        .iter()
        .map(|(_, runs)| (id(job, runs[0]), prefix_bytes, store.request_observer()))
        .collect();
    let prefixes = store
        .segment_index_prefixes(&prefix_reqs, ordered_segments.len().clamp(1, 16))
        .map_err(|e| DistributedError::from_io_value(&e))?;

    let fallback_owners;
    let owners: &[u16] = if bucket_owners.len() == buckets {
        bucket_owners
    } else {
        fallback_owners = vec![0u16; buckets];
        &fallback_owners
    };
    let mut publisher = Publisher::open_with_owners(
        store,
        job,
        output_attempt,
        output_fragment as usize,
        owners,
        pool,
    )?;
    let mut next_seq = vec![0u64; buckets];
    let read_window = if pool.is_bounded() {
        WINDOW.min((pool.limit_bytes() / 8).max(64 << 10)) as u64
    } else {
        WINDOW as u64
    };

    for ((_, runs), prefetched) in ordered_segments.into_iter().zip(prefixes) {
        if cancelled.load(Ordering::Acquire) {
            return Err(DistributedError::cancelled("Shuffle coalescing cancelled"));
        }
        let seg = Segment::open_with_prefix_for_buckets(
            store,
            job,
            runs[0],
            &directories,
            prefetched,
            None,
        )
        .map_err(|e| (*e).clone())?;
        let mut extents: Vec<(u16, Range<u64>)> = Vec::new();
        for run in &runs {
            for seq in 0..run.count {
                let ext = seg.extent(*run, seq).map_err(|e| (*e).clone())?;
                extents.push((run.bucket, ext));
            }
        }
        extents.sort_unstable_by_key(|(_, r)| r.start);
        let max_gap = seg.coalesce_gap_bytes();
        let amp_pct = seg.coalesce_max_amplification_pct();
        let mut idx = 0usize;
        while idx < extents.len() {
            if cancelled.load(Ordering::Acquire) {
                return Err(DistributedError::cancelled("Shuffle coalescing cancelled"));
            }
            let first = extents[idx].1.clone();
            let mut window = ExtentWindow::new(&first, max_gap, amp_pct, read_window);
            let mut batch_buckets = vec![extents[idx].0];
            let mut batch_ranges = vec![first];
            idx += 1;
            while idx < extents.len() && batch_ranges.len() < 1024 {
                let (bucket, ref range) = extents[idx];
                if window.candidate_span(range).is_none() {
                    break;
                }
                window.accept(range);
                batch_buckets.push(bucket);
                batch_ranges.push(range.clone());
                idx += 1;
            }
            let payloads = seg.read(&batch_ranges, pool).map_err(|e| (*e).clone())?;
            for (bucket, payload) in batch_buckets.into_iter().zip(payloads) {
                let b = usize::from(bucket);
                if b >= buckets {
                    return Err(DistributedError::data_corruption(
                        "Coalesced shuffle bucket out of range",
                    ));
                }
                let seq = next_seq[b];
                next_seq[b] = seq.saturating_add(1);
                publisher.append(bucket, seq, payload.to_vec())?;
            }
        }
    }

    publisher.finish()?.publish(vec![1])?;
    let mut out_runs = Vec::new();
    for (b, &count) in next_seq.iter().enumerate() {
        if count > 0 {
            out_runs.push(ChunkRun {
                attempt: output_attempt,
                fragment: output_fragment,
                bucket: b as u16,
                count,
            });
        }
    }
    Ok(out_runs)
}

/// Bounded byte-range coalescing window shared by object-store shuffle readers
/// and exchange coalescers.
pub(crate) struct ExtentWindow {
    start: u64,
    end: u64,
    fetched: u64,
    max_gap: u64,
    amp_pct: u64,
    max_window: u64,
}

impl ExtentWindow {
    pub(crate) fn new(first: &Range<u64>, max_gap: u64, amp_pct: u64, max_window: u64) -> Self {
        Self {
            start: first.start,
            end: first.end,
            fetched: first.end - first.start,
            max_gap,
            amp_pct,
            max_window,
        }
    }

    /// Returns the expanded total window span (`range.end - start`) when `range`
    /// satisfies monotonicity, gap, amplification, and window limits.
    pub(crate) fn candidate_span(&self, range: &Range<u64>) -> Option<u64> {
        if range.start < self.end || range.start - self.end > self.max_gap {
            return None;
        }
        let useful = self.fetched + (range.end - range.start);
        let max_span = useful.saturating_mul(self.amp_pct) / 100;
        let span = range.end - self.start;
        (span <= self.max_window.min(max_span)).then_some(span)
    }

    pub(crate) fn accept(&mut self, range: &Range<u64>) {
        self.fetched += range.end - range.start;
        self.end = range.end;
    }
}
