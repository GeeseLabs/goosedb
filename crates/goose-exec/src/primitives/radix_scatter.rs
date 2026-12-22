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

//! Unified radix partitioning primitives shared across spilling hash operators:
//!
//! - Orthogonal two-level radix bit extraction (`P1 = 64 -> P2 = 4..=64`) decorrelated from
//!   hash-table directory low bits.
//! - 64-byte cache-line-aligned software write-combining buffers (`WcIndexLine` and `WcRecordBuf`)
//!   to eliminate TLB and cache thrashing during high-fanout scatter.
//! - 64 KiB paged row-store partition buffers (`RadixPagedScatter`) backed by `MemoryPool`
//!   reservations and zero-spike `SpillRuntime` flushing with leak-free `Drop` semantics.
//! - Deterministic reservoir-sampled `Chao1` / `max_key_freq` skew detector (`SkewDetector`) that
//!   switches single-key-dominated partitions directly to chunked streaming fallback instead of
//!   futile recursive spilling.

use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::hash::TableMap;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::spill_partitions;
use crate::primitives::hash::hash_mix64;

/// Default Level-1 (depth 0) radix fanout (`6` bits).
pub const LEVEL1_FANOUT: usize = 64;
/// Minimum Level-2 (depth 1) radix fanout (`2` bits).
pub const LEVEL2_MIN_FANOUT: usize = 4;
/// Maximum Level-2 (depth 1) radix fanout (`6` bits).
pub const LEVEL2_MAX_FANOUT: usize = 64;
/// Maximum radix partitioning depth (`depth 0 -> depth 1 -> chunked fallback`).
pub const MAX_RADIX_DEPTH: u8 = 2;
/// Fixed page size (`64 KiB`) for paged row-store radix scatter buffers.
pub const RADIX_PAGE_BYTES: usize = 64 * 1024;
/// Cache-line width (`64 B`) for software write-combining index lines.
pub const WC_LINE_BYTES: usize = 64;
/// Number of `u32` row indices per 64-byte write-combining line (`16 * 4 B = 64 B`).
pub const WC_INDEX_CAP: usize = WC_LINE_BYTES / size_of::<u32>();
/// Per-partition write-combining record staging size (`256 B` = 4 cache lines; `16 KiB` total
/// across 64 partitions, staying L1d-resident).
pub const WC_RECORD_STAGING_BYTES: usize = 256;

const RADIX_PAGE_MAGIC: u32 = 0x5244_5850; // "RDXP"
const RADIX_PAGE_HEADER_BYTES: usize = 16;
const RECORD_META_BYTES: usize = size_of::<u64>() + size_of::<u32>();

const RADIX_DEPTH_SEED_BASE: u64 = 0xa076_1d64_78bd_642f;
const RADIX_DEPTH_SEED_STEP: u64 = 0xe703_7ed1_a0b4_28db;
const RESERVOIR_SEED: u64 = 0x517c_c1b7_2722_0a95;
const SKEW_SAMPLE_CAP: usize = 4096;

/// Mixes a raw 64-bit key hash with a depth-specific orthogonal seed.
///
/// The seed constants are independent of hash-table directory mixing so radix partition
/// bits never correlate with hash directory low bits or earlier radix depths.
#[inline(always)]
pub const fn radix_mix_hash(raw_hash: u64, depth: u8) -> u64 {
    let seed =
        RADIX_DEPTH_SEED_BASE.wrapping_add((depth as u64).wrapping_mul(RADIX_DEPTH_SEED_STEP));
    hash_mix64(raw_hash, seed)
}

/// Extracts a radix partition index in `0..num_partitions` from the high bits of the
/// depth-mixed hash (`num_partitions` must be a non-zero power of two).
#[inline(always)]
pub const fn radix_partition(raw_hash: u64, depth: u8, num_partitions: usize) -> usize {
    debug_assert!(num_partitions > 0 && num_partitions.is_power_of_two());
    if num_partitions <= 1 {
        return 0;
    }
    let shift = 64 - num_partitions.trailing_zeros();
    (radix_mix_hash(raw_hash, depth) >> shift) as usize
}

/// Chooses the Level-1 (depth 0) radix fanout (`P1`, power of two up to `64`).
///
/// Uses `P1 = 64` for substantial inputs (`estimated_bytes >= 256 KiB`) whenever memory
/// headroom permits (`>= 512 KiB`), while scaling down via `spill_partitions` for small
/// synthetic volumes or ultra-tight bounded pools so staging metadata never starves worker
/// slices.
pub fn choose_level1_fanout(
    estimated_bytes: usize,
    pool: Option<&MemoryPool>,
    drivers: usize,
) -> usize {
    let base = spill_partitions(estimated_bytes, pool);
    let preferred = if estimated_bytes >= LEVEL1_FANOUT * 4 * 1024 {
        match pool.filter(|p| p.is_bounded()) {
            // Require enough headroom for 64 partitions' minimal scratch + write-combining lines.
            Some(p) if p.limit_bytes() >= LEVEL1_FANOUT * 8 * 1024 => LEVEL1_FANOUT,
            None => LEVEL1_FANOUT,
            Some(_) => base,
        }
    } else {
        base
    };
    preferred
        .max(base)
        .max(drivers.clamp(1, LEVEL1_FANOUT).next_power_of_two())
        .min(LEVEL1_FANOUT)
        .next_power_of_two()
}

/// Chooses the Level-2 (depth 1) radix fanout (`P2` in `4..=64`, power of two) based on
/// the ratio of observed partition size to available pool headroom.
pub fn choose_level2_fanout(observed_bytes: usize, pool: Option<&MemoryPool>) -> usize {
    let target = pool
        .filter(|p| p.is_bounded())
        .map_or(32 << 20, |p| (p.limit_bytes() / 4).max(64 << 10));
    let desired = observed_bytes
        .div_ceil(target.max(1))
        .saturating_mul(2)
        .clamp(LEVEL2_MIN_FANOUT, LEVEL2_MAX_FANOUT)
        .next_power_of_two();
    let pool_cap = match pool.filter(|p| p.is_bounded()) {
        Some(p) if p.limit_bytes() < 512 * 1024 => 8,
        Some(p) if p.limit_bytes() < 2 * 1024 * 1024 => 16,
        _ => LEVEL2_MAX_FANOUT,
    };
    desired
        .min(pool_cap)
        .clamp(LEVEL2_MIN_FANOUT, LEVEL2_MAX_FANOUT)
}

/// 64-byte cache-line-aligned software write-combining line for row-index scatter.
#[repr(C, align(64))]
#[derive(Clone, Copy)]
struct WcIndexLine {
    rows: [u32; WC_INDEX_CAP],
}

impl Default for WcIndexLine {
    fn default() -> Self {
        Self {
            rows: [0u32; WC_INDEX_CAP],
        }
    }
}

/// Reusable 64-byte write-combining scatter buffer for routing row indices into up to
/// `P = 64` radix partitions with L1d-resident staging (`64 * 64 B = 4 KiB`).
pub struct RadixIndexScatter {
    lines: Vec<WcIndexLine>,
    lens: Vec<u8>,
}

impl RadixIndexScatter {
    /// Creates a new write-combining index scatter buffer for `num_partitions` partitions.
    pub fn new(num_partitions: usize) -> Self {
        debug_assert!(num_partitions > 0 && num_partitions.is_power_of_two());
        Self {
            lines: vec![WcIndexLine::default(); num_partitions],
            lens: vec![0u8; num_partitions],
        }
    }

    /// Routes `0..hashes.len()` into `num_partitions` row-index buckets in a single pass,
    /// flushing 64-byte bursts whenever a partition's staging line fills.
    pub fn scatter(
        &mut self,
        hashes: &[u64],
        depth: u8,
        skew: Option<&mut SkewDetector>,
    ) -> Vec<Vec<u32>> {
        let parts = self.lines.len();
        debug_assert!(parts > 0 && parts.is_power_of_two());
        self.lens.fill(0);

        if let Some(sk) = skew {
            sk.observe_slice(hashes);
        }

        let mean = hashes.len() / parts;
        // 6.25% headroom prevents Vec doubling reallocations under uniform hash variance.
        let est_per_part = mean
            .saturating_add((mean >> 4).max(WC_INDEX_CAP))
            .max(WC_INDEX_CAP);
        let mut buckets: Vec<Vec<u32>> = (0..parts)
            .map(|_| Vec::with_capacity(est_per_part))
            .collect();

        if parts == 1 {
            buckets[0].extend(0..hashes.len() as u32);
            return buckets;
        }

        let shift = 64 - parts.trailing_zeros();
        let seed =
            RADIX_DEPTH_SEED_BASE.wrapping_add((depth as u64).wrapping_mul(RADIX_DEPTH_SEED_STEP));
        let lines = self.lines.as_mut_slice();
        let lens = self.lens.as_mut_slice();

        for (row, &raw_hash) in hashes.iter().enumerate() {
            let part = (hash_mix64(raw_hash, seed) >> shift) as usize;
            let len = lens[part] as usize;
            let line = &mut lines[part];
            line.rows[len] = row as u32;
            let next_len = len + 1;
            if next_len == WC_INDEX_CAP {
                buckets[part].extend_from_slice(&line.rows);
                lens[part] = 0;
            } else {
                lens[part] = next_len as u8;
            }
        }

        for part in 0..parts {
            let rem = lens[part] as usize;
            if rem > 0 {
                buckets[part].extend_from_slice(&lines[part].rows[..rem]);
                lens[part] = 0;
            }
        }
        buckets
    }
}

/// Reason a partition switches from recursive radix splitting to chunked streaming fallback.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkewReason {
    /// Radix depth limit (`MAX_RADIX_DEPTH`) reached.
    DepthLimitReached,
    /// A single key dominates at least half of sampled rows; no hash seed can split it.
    SingleKeyDominance,
    /// Estimated total distinct cardinality (`Chao1`) is too small to split further.
    LowDistinctCardinality,
    /// Observed post-split partition share showed no meaningful volume reduction.
    NoPartitionProgress,
}

/// Partitioning action recommended by [`SkewReport::decide`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkewDecision {
    /// Proceed with Level-2 radix repartitioning at `next_depth` and `fanout`.
    Repartition { next_depth: u8, fanout: usize },
    /// Fall back directly to bounded chunked streaming join/aggregation.
    ChunkedFallback(SkewReason),
}

/// Summary statistics computed from deterministic reservoir-sampled key hashes.
#[derive(Debug, Clone, Copy)]
pub struct SkewReport {
    /// Total rows observed across the stream.
    pub total_rows: usize,
    /// Number of rows retained in the deterministic sample (`<= 4096`).
    pub sample_rows: usize,
    /// Distinct key hashes observed in the sample (`S_obs`).
    pub observed_distinct: usize,
    /// Number of sample keys occurring exactly once (`f1`).
    pub singletons: usize,
    /// Number of sample keys occurring exactly twice (`f2`).
    pub doubletons: usize,
    /// Bias-corrected Chao1 lower-bound distinct count estimate.
    pub chao1_distinct: f64,
    /// Fraction of sampled rows belonging to the single most frequent key hash (`0.0..=1.0`).
    pub max_key_freq: f64,
}

impl SkewReport {
    /// Decides whether an overflowing partition should recurse to Level-2 radix splitting
    /// or switch immediately to chunked streaming fallback.
    pub fn decide(
        &self,
        current_depth: u8,
        observed_bytes: usize,
        pool: Option<&MemoryPool>,
        max_part_share: Option<f64>,
    ) -> SkewDecision {
        let next_depth = current_depth.saturating_add(1);
        if next_depth >= MAX_RADIX_DEPTH {
            return SkewDecision::ChunkedFallback(SkewReason::DepthLimitReached);
        }
        if self.sample_rows >= 64 && self.max_key_freq >= 0.50 {
            return SkewDecision::ChunkedFallback(SkewReason::SingleKeyDominance);
        }
        if self.sample_rows >= 256 && self.chao1_distinct <= 2.0 && self.max_key_freq >= 0.35 {
            return SkewDecision::ChunkedFallback(SkewReason::LowDistinctCardinality);
        }
        if max_part_share.is_some_and(|share| share >= 0.85) {
            return SkewDecision::ChunkedFallback(SkewReason::NoPartitionProgress);
        }
        SkewDecision::Repartition {
            next_depth,
            fanout: choose_level2_fanout(observed_bytes, pool),
        }
    }
}

/// Deterministic `O(1)`-memory reservoir sampler computing `Chao1` distinctness and
/// `max_key_freq` to catch extreme single-key skew before futile recursive spilling.
#[derive(Clone)]
pub struct SkewDetector {
    total_rows: usize,
    reservoir: Vec<u64>,
}

impl Default for SkewDetector {
    fn default() -> Self {
        Self::new()
    }
}

impl SkewDetector {
    /// Creates an empty skew detector (allocates lazily up to `4096` `u64` entries).
    pub fn new() -> Self {
        Self {
            total_rows: 0,
            reservoir: Vec::new(),
        }
    }

    /// Observes a single 64-bit key hash into the deterministic reservoir.
    #[inline]
    pub fn observe(&mut self, raw_hash: u64) {
        let idx = self.total_rows;
        self.total_rows = idx.saturating_add(1);
        if idx < SKEW_SAMPLE_CAP {
            self.reservoir.push(raw_hash);
        } else {
            let slot = (hash_mix64(idx as u64, RESERVOIR_SEED) as usize) % (idx + 1);
            if slot < SKEW_SAMPLE_CAP {
                self.reservoir[slot] = raw_hash;
            }
        }
    }

    /// Observes a slice of 64-bit key hashes.
    #[inline]
    pub fn observe_slice(&mut self, hashes: &[u64]) {
        for &h in hashes {
            self.observe(h);
        }
    }

    /// Merges sampled hashes from a per-slice detector without re-evaluating key expressions.
    pub fn merge_from(&mut self, other: &Self) {
        self.observe_slice(&other.reservoir);
    }

    /// Total rows observed so far.
    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    /// Computes exact `Chao1` and `max_key_freq` statistics over the retained sample.
    pub fn report(&self) -> SkewReport {
        let sample_rows = self.reservoir.len();
        if sample_rows == 0 {
            return SkewReport {
                total_rows: self.total_rows,
                sample_rows: 0,
                observed_distinct: 0,
                singletons: 0,
                doubletons: 0,
                chao1_distinct: 0.0,
                max_key_freq: 0.0,
            };
        }
        let mut freq: TableMap<u64, u32> = TableMap::default();
        freq.reserve(sample_rows.min(1024));
        for &h in &self.reservoir {
            *freq.entry(h).or_insert(0) += 1;
        }
        let observed_distinct = freq.len();
        let mut singletons = 0usize;
        let mut doubletons = 0usize;
        let mut max_count = 0u32;
        for &cnt in freq.values() {
            if cnt == 1 {
                singletons += 1;
            } else if cnt == 2 {
                doubletons += 1;
            }
            if cnt > max_count {
                max_count = cnt;
            }
        }
        let s_obs = observed_distinct as f64;
        let f1 = singletons as f64;
        let f2 = doubletons as f64;
        let chao1_distinct = if doubletons > 0 {
            s_obs + (f1 * f1) / (2.0 * f2)
        } else {
            s_obs + (f1 * (f1 - 1.0).max(0.0)) / 2.0
        };
        SkewReport {
            total_rows: self.total_rows,
            sample_rows,
            observed_distinct,
            singletons,
            doubletons,
            chao1_distinct,
            max_key_freq: max_count as f64 / sample_rows as f64,
        }
    }
}

/// 64-byte cache-line-aligned per-partition write-combining record staging slot.
#[repr(C, align(64))]
struct WcRecordBuf {
    data: [u8; WC_RECORD_STAGING_BYTES],
    len: usize,
    rows: u32,
    var_bytes: u32,
}

impl Default for WcRecordBuf {
    fn default() -> Self {
        Self {
            data: [0u8; WC_RECORD_STAGING_BYTES],
            len: 0,
            rows: 0,
            var_bytes: 0,
        }
    }
}

/// Self-contained 64 KiB (or single oversized record) paged row-store block produced by
/// [`RadixPagedScatter`]. Ready for in-memory iteration or direct `write_wire_chunk` spill.
#[derive(Clone)]
pub struct RadixPage {
    bytes: Vec<u8>,
}

impl RadixPage {
    fn new(fixed_width: usize, capacity: usize) -> Self {
        let cap = capacity.max(RADIX_PAGE_HEADER_BYTES);
        let mut bytes = Vec::with_capacity(cap);
        bytes.resize(RADIX_PAGE_HEADER_BYTES, 0);
        bytes[0..4].copy_from_slice(&RADIX_PAGE_MAGIC.to_le_bytes());
        bytes[4..8].copy_from_slice(&(fixed_width as u32).to_le_bytes());
        Self { bytes }
    }

    /// Validates and wraps raw bytes decoded from `SpillFileReader::read_wire_chunk`.
    pub fn from_wire_bytes(bytes: Vec<u8>) -> exn::Result<Self, ExecError> {
        if bytes.len() < RADIX_PAGE_HEADER_BYTES {
            exn::bail!(ExecError::internal("Truncated radix scatter page header"));
        }
        let magic = u32::from_le_bytes(bytes[0..4].try_into().unwrap());
        if magic != RADIX_PAGE_MAGIC {
            exn::bail!(ExecError::internal("Invalid radix scatter page magic"));
        }
        let page = Self { bytes };
        let mut records = page.iter();
        let variable: usize = records.by_ref().map(|(_, _, var)| var.len()).sum();
        if records.remaining != 0
            || records.pos != page.bytes.len()
            || variable != page.var_bytes_len() as usize
        {
            exn::bail!(ExecError::internal("Invalid radix scatter page records"));
        }
        Ok(page)
    }

    /// Raw serialized bytes of this page (including the 16-byte header).
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Allocated capacity in bytes.
    pub fn allocated_bytes(&self) -> usize {
        self.bytes.capacity()
    }

    /// Fixed-width payload length per record in this page.
    pub fn fixed_width(&self) -> usize {
        u32::from_le_bytes(self.bytes[4..8].try_into().unwrap()) as usize
    }

    /// Number of records stored in this page.
    pub fn row_count(&self) -> u32 {
        u32::from_le_bytes(self.bytes[8..12].try_into().unwrap())
    }

    /// Total variable-length payload bytes stored in this page.
    pub fn var_bytes_len(&self) -> u32 {
        u32::from_le_bytes(self.bytes[12..16].try_into().unwrap())
    }

    fn record_append(&mut self, rows_added: u32, var_added: u32, raw: &[u8]) {
        self.bytes.extend_from_slice(raw);
        let new_rows = self.row_count().wrapping_add(rows_added);
        let new_var = self.var_bytes_len().wrapping_add(var_added);
        self.bytes[8..12].copy_from_slice(&new_rows.to_le_bytes());
        self.bytes[12..16].copy_from_slice(&new_var.to_le_bytes());
    }

    /// Iterates `(raw_hash, fixed_slice, var_slice)` over every record in this page.
    pub fn iter(&self) -> RadixPageIter<'_> {
        RadixPageIter {
            bytes: &self.bytes,
            pos: RADIX_PAGE_HEADER_BYTES,
            fixed_width: self.fixed_width(),
            remaining: self.row_count(),
        }
    }
}

/// Zero-copy sequential record iterator over a [`RadixPage`].
pub struct RadixPageIter<'a> {
    bytes: &'a [u8],
    pos: usize,
    fixed_width: usize,
    remaining: u32,
}

impl<'a> Iterator for RadixPageIter<'a> {
    type Item = (u64, &'a [u8], &'a [u8]);

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0
            || self
                .pos
                .checked_add(RECORD_META_BYTES)?
                .checked_add(self.fixed_width)?
                > self.bytes.len()
        {
            return None;
        }
        let hash = u64::from_le_bytes(self.bytes[self.pos..self.pos + 8].try_into().ok()?);
        let fixed_start = self.pos + 8;
        let fixed_end = fixed_start + self.fixed_width;
        let fixed = &self.bytes[fixed_start..fixed_end];
        let var_len =
            u32::from_le_bytes(self.bytes[fixed_end..fixed_end + 4].try_into().ok()?) as usize;
        let var_start = fixed_end + 4;
        let var_end = var_start.checked_add(var_len)?;
        if var_end > self.bytes.len() {
            return None;
        }
        self.pos = var_end;
        self.remaining -= 1;
        Some((hash, fixed, &self.bytes[var_start..var_end]))
    }
}

/// Finalized output of one partition from [`RadixPagedScatter::finish`].
pub struct RadixPartitionData {
    /// Sealed spill file holding pages flushed to disk under memory pressure, if any.
    pub spilled: Option<Box<dyn SpillFileReader>>,
    /// Pages still resident in memory after finalizing.
    pub in_memory_pages: Vec<RadixPage>,
    /// Total records routed into this partition (spilled + in-memory).
    pub row_count: usize,
    /// Per-partition skew report observed while scattering.
    pub skew: SkewReport,
    /// Reservation keeping `in_memory_pages` charged until dropped.
    _reservation: MemoryReservation,
}

impl RadixPartitionData {
    /// Visits every `(raw_hash, fixed_bytes, var_bytes)` record in this partition (spilled
    /// pages first, then in-memory pages) in insertion order.
    pub fn for_each_record(
        &self,
        mut visit: impl FnMut(u64, &[u8], &[u8]) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        if let Some(reader) = &self.spilled {
            for idx in 0..reader.num_batches() {
                let raw = reader.read_wire_chunk(idx).map_err(ExecError::from_io)?;
                let page = RadixPage::from_wire_bytes(raw)?;
                for (h, fixed, var) in page.iter() {
                    visit(h, fixed, var)?;
                }
            }
        }
        for page in &self.in_memory_pages {
            for (h, fixed, var) in page.iter() {
                visit(h, fixed, var)?;
            }
        }
        Ok(())
    }

    /// Bytes currently retained in memory by this partition's resident pages.
    pub fn reserved_bytes(&self) -> usize {
        self._reservation.bytes()
    }
}

struct PagedPartitionSlot {
    wc: WcRecordBuf,
    active_page: Option<RadixPage>,
    full_pages: Vec<RadixPage>,
    writer: Option<Box<dyn SpillFileWriter>>,
    row_count: usize,
    skew: SkewDetector,
}

/// Two-level-capable 64B write-combining + 64 KiB paged row-store radix scatterer with
/// strict `MemoryPool` pre-reservation and zero-spike `SpillRuntime` flushing.
///
/// Dropping the scatterer at any point (normal exit, error, or query cancellation) releases
/// 100% of its `MemoryPool` reservation cleanly.
pub struct RadixPagedScatter {
    tag_prefix: String,
    depth: u8,
    fixed_width: usize,
    num_partitions: usize,
    slots: Vec<PagedPartitionSlot>,
    spill_runtime: Option<Arc<dyn SpillRuntime>>,
    pool: Option<Arc<MemoryPool>>,
    reservation: MemoryReservation,
    spilled_bytes: u64,
    spilled_pages: usize,
    global_skew: SkewDetector,
    spill_failed: bool,
}

impl RadixPagedScatter {
    /// Creates a new paged radix scatterer for `num_partitions` partitions (power of two).
    ///
    /// Reserves the fixed L1 write-combining staging table up front in `pool` when bounded.
    pub fn try_new(
        tag_prefix: impl Into<String>,
        depth: u8,
        num_partitions: usize,
        fixed_width: usize,
        pool: Option<Arc<MemoryPool>>,
        spill_runtime: Option<Arc<dyn SpillRuntime>>,
    ) -> exn::Result<Self, ExecError> {
        debug_assert!(num_partitions > 0 && num_partitions.is_power_of_two());
        let mut reservation = MemoryReservation::new(pool.clone(), "RadixPagedScatter");
        let staging_bytes = num_partitions.saturating_mul(size_of::<WcRecordBuf>());
        reservation.try_grow(staging_bytes)?;
        let slots = (0..num_partitions)
            .map(|_| PagedPartitionSlot {
                wc: WcRecordBuf::default(),
                active_page: None,
                full_pages: Vec::new(),
                writer: None,
                row_count: 0,
                skew: SkewDetector::new(),
            })
            .collect();
        Ok(Self {
            tag_prefix: tag_prefix.into(),
            depth,
            fixed_width,
            num_partitions,
            slots,
            spill_runtime,
            pool,
            reservation,
            spilled_bytes: 0,
            spilled_pages: 0,
            global_skew: SkewDetector::new(),
            spill_failed: false,
        })
    }

    /// Total compressed bytes flushed to `SpillRuntime` so far.
    pub fn spilled_bytes(&self) -> u64 {
        self.spilled_bytes
    }

    /// Total 64 KiB pages flushed to `SpillRuntime` so far.
    pub fn spilled_pages(&self) -> usize {
        self.spilled_pages
    }

    /// Global skew statistics observed across all pushed records.
    pub fn global_skew_report(&self) -> SkewReport {
        self.global_skew.report()
    }

    /// Appends one `(raw_hash, fixed_bytes, var_bytes)` record into its radix partition via
    /// the partition's 64-byte-aligned write-combining buffer and 64 KiB row-store pages.
    pub fn push_record(
        &mut self,
        raw_hash: u64,
        fixed_bytes: &[u8],
        var_bytes: &[u8],
    ) -> exn::Result<(), ExecError> {
        if self.spill_failed {
            exn::bail!(ExecError::internal("Radix scatter spill failed"));
        }
        debug_assert_eq!(fixed_bytes.len(), self.fixed_width);
        let var_len = u32::try_from(var_bytes.len())
            .map_err(|_| ExecError::overflow("Radix scatter record exceeds u32 length"))?;
        let rec_len = RECORD_META_BYTES
            .checked_add(self.fixed_width)
            .and_then(|n| n.checked_add(var_bytes.len()))
            .ok_or_else(|| ExecError::overflow("Radix scatter record byte length overflow"))?;

        let part = radix_partition(raw_hash, self.depth, self.num_partitions);

        // If the record fits in the L1 write-combining slot, stage it there first.
        if rec_len <= WC_RECORD_STAGING_BYTES {
            if self.slots[part].wc.len + rec_len > WC_RECORD_STAGING_BYTES {
                self.flush_wc_slot(part)?;
            }
            let wc = &mut self.slots[part].wc;
            let pos = wc.len;
            wc.data[pos..pos + 8].copy_from_slice(&raw_hash.to_le_bytes());
            let f_end = pos + 8 + self.fixed_width;
            wc.data[pos + 8..f_end].copy_from_slice(fixed_bytes);
            wc.data[f_end..f_end + 4].copy_from_slice(&var_len.to_le_bytes());
            wc.data[f_end + 4..f_end + 4 + var_bytes.len()].copy_from_slice(var_bytes);
            wc.len = pos + rec_len;
            wc.rows += 1;
            wc.var_bytes = wc.var_bytes.wrapping_add(var_len);
        } else {
            self.flush_wc_slot(part)?;
            let mut raw = Vec::with_capacity(rec_len);
            raw.extend_from_slice(&raw_hash.to_le_bytes());
            raw.extend_from_slice(fixed_bytes);
            raw.extend_from_slice(&var_len.to_le_bytes());
            raw.extend_from_slice(var_bytes);
            self.append_raw_to_page(part, 1, var_len, &raw)?;
        }
        self.global_skew.observe(raw_hash);
        self.slots[part].skew.observe(raw_hash);
        self.slots[part].row_count += 1;
        Ok(())
    }

    fn flush_wc_slot(&mut self, part: usize) -> exn::Result<(), ExecError> {
        let len = self.slots[part].wc.len;
        if len == 0 {
            return Ok(());
        }
        let mut copy = [0u8; WC_RECORD_STAGING_BYTES];
        copy[..len].copy_from_slice(&self.slots[part].wc.data[..len]);
        let rows = self.slots[part].wc.rows;
        let var_bytes = self.slots[part].wc.var_bytes;
        self.append_raw_to_page(part, rows, var_bytes, &copy[..len])?;
        self.slots[part].wc.len = 0;
        self.slots[part].wc.rows = 0;
        self.slots[part].wc.var_bytes = 0;
        Ok(())
    }

    fn append_raw_to_page(
        &mut self,
        part: usize,
        rows_added: u32,
        var_added: u32,
        raw: &[u8],
    ) -> exn::Result<(), ExecError> {
        let needs_new_page = match &self.slots[part].active_page {
            Some(page) => page.bytes.len() + raw.len() > page.bytes.capacity(),
            None => true,
        };
        if needs_new_page {
            if let Some(full) = self.slots[part].active_page.take() {
                if self.slots[part].writer.is_some() {
                    self.spill_single_page(part, full)?;
                } else {
                    self.slots[part].full_pages.push(full);
                }
            }
            let page_cap = RADIX_PAGE_BYTES.max(RADIX_PAGE_HEADER_BYTES + raw.len());
            self.reserve_or_spill(page_cap, part)?;
            self.slots[part].active_page = Some(RadixPage::new(self.fixed_width, page_cap));
        }
        let page = self.slots[part]
            .active_page
            .as_mut()
            .expect("active page initialized");
        page.record_append(rows_added, var_added, raw);
        Ok(())
    }

    fn reserve_or_spill(
        &mut self,
        needed: usize,
        prefer_part: usize,
    ) -> exn::Result<(), ExecError> {
        loop {
            match self.reservation.try_grow(needed) {
                Ok(()) => return Ok(()),
                Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                    if !self.spill_one_victim(prefer_part)? {
                        return Err(err);
                    }
                }
                Err(err) => return Err(err),
            }
        }
    }

    /// Flushes the largest resident partition's pages to `SpillRuntime`, releasing their
    /// reservation immediately so allocation never spikes above the `MemoryPool` ceiling.
    fn spill_one_victim(&mut self, prefer_part: usize) -> exn::Result<bool, ExecError> {
        if self.spill_runtime.is_none() {
            return Ok(false);
        }
        // Pick the partition holding the most resident full-page bytes first; if none have
        // full pages, spill the largest non-empty active page.
        let mut best_part = None;
        let mut best_bytes = 0usize;
        for (idx, slot) in self.slots.iter().enumerate() {
            let full_bytes: usize = slot.full_pages.iter().map(RadixPage::allocated_bytes).sum();
            if full_bytes > best_bytes {
                best_bytes = full_bytes;
                best_part = Some(idx);
            }
        }
        if let Some(victim) = best_part {
            let pages = std::mem::take(&mut self.slots[victim].full_pages);
            for page in pages {
                self.spill_single_page(victim, page)?;
            }
            return Ok(true);
        }
        // No full pages: flush the largest active page (preferring other partitions first,
        // then `prefer_part` if needed).
        let mut active_victim = None;
        let mut active_bytes = 0usize;
        for (idx, slot) in self.slots.iter().enumerate() {
            if idx == prefer_part {
                continue;
            }
            if let Some(page) = &slot.active_page
                && page.allocated_bytes() > active_bytes
            {
                active_bytes = page.allocated_bytes();
                active_victim = Some(idx);
            }
        }
        if active_victim.is_none()
            && let Some(page) = &self.slots[prefer_part].active_page
            && page.allocated_bytes() > 0
        {
            active_victim = Some(prefer_part);
        }
        if let Some(victim) = active_victim
            && let Some(page) = self.slots[victim].active_page.take()
        {
            self.spill_single_page(victim, page)?;
            return Ok(true);
        }
        Ok(false)
    }

    fn spill_single_page(&mut self, part: usize, page: RadixPage) -> exn::Result<(), ExecError> {
        // Once detached, a page cannot be retried after a partial spill write.
        self.spill_failed = true;
        let Some(rt) = &self.spill_runtime else {
            return Err(exn::Exn::new(ExecError::memory_limit_exceeded(
                "RadixPagedScatter exceeded pool without SpillRuntime",
            )));
        };
        let alloc_bytes = page.allocated_bytes();
        if self.slots[part].writer.is_none() {
            let tag = format!("{}_d{}_p{}", self.tag_prefix, self.depth, part);
            let w = rt.create_spill_file(&tag).map_err(ExecError::from_io)?;
            self.slots[part].writer = Some(w);
        }
        let writer = self.slots[part]
            .writer
            .as_mut()
            .expect("spill writer initialized");
        let written = writer
            .write_wire_chunk(page.as_bytes())
            .map_err(ExecError::from_io)?;
        self.spilled_bytes = self.spilled_bytes.saturating_add(written);
        self.spilled_pages += 1;
        drop(page);
        self.reservation.shrink(alloc_bytes);
        self.spill_failed = false;
        Ok(())
    }

    /// Flushes all write-combining staging slots, seals spill files, transfers remaining
    /// in-memory page reservations to per-partition [`RadixPartitionData`], and releases
    /// the staging reservation.
    pub fn finish(mut self) -> exn::Result<Vec<RadixPartitionData>, ExecError> {
        if self.spill_failed {
            exn::bail!(ExecError::internal("Radix scatter spill failed"));
        }
        for part in 0..self.num_partitions {
            self.flush_wc_slot(part)?;
        }
        let mut out = Vec::with_capacity(self.num_partitions);
        for part in 0..self.num_partitions {
            // If this partition already opened a spill file, flush its tail pages too so
            // all records stay strictly ordered in the spill reader.
            if self.slots[part].writer.is_some() {
                let tail_full = std::mem::take(&mut self.slots[part].full_pages);
                for page in tail_full {
                    self.spill_single_page(part, page)?;
                }
                if let Some(active) = self.slots[part].active_page.take() {
                    self.spill_single_page(part, active)?;
                }
            }
            let slot = &mut self.slots[part];
            let spilled = slot
                .writer
                .take()
                .map(|w| w.finish().map_err(ExecError::from_io))
                .transpose()?;
            let mut in_memory_pages = std::mem::take(&mut slot.full_pages);
            if let Some(active) = slot.active_page.take() {
                in_memory_pages.push(active);
            }
            let resident_bytes: usize =
                in_memory_pages.iter().map(RadixPage::allocated_bytes).sum();
            let mut part_res = MemoryReservation::new(self.pool.clone(), "RadixPartitionPages");
            if resident_bytes > 0 {
                part_res.take_charge(&mut self.reservation, resident_bytes)?;
            }
            out.push(RadixPartitionData {
                spilled,
                in_memory_pages,
                row_count: slot.row_count,
                skew: slot.skew.report(),
                _reservation: part_res,
            });
        }
        self.reservation.clear();
        Ok(out)
    }
}
