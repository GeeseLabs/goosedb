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
//! - 64-byte cache-line-aligned software write-combining index buffers (`WcIndexLine`) to eliminate
//!   TLB and cache thrashing during high-fanout scatter.
//! - Deterministic reservoir-sampled `Chao1` / `max_key_freq` skew detector (`SkewDetector`) that
//!   switches single-key-dominated partitions directly to chunked streaming fallback instead of
//!   futile recursive spilling.

use goose_ir::hash::TableMap;

use crate::memory_pool::MemoryPool;
use crate::memory_pool::spill_partitions;
use crate::primitives::hash::hash_mix64;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileSlice;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::tile::TileSink;
use crate::primitives::tile::TileTrap;

/// Default Level-1 (depth 0) radix fanout (`6` bits).
pub const LEVEL1_FANOUT: usize = 64;
/// Minimum Level-2 (depth 1) radix fanout (`2` bits).
pub const LEVEL2_MIN_FANOUT: usize = 4;
/// Maximum Level-2 (depth 1) radix fanout (`6` bits).
pub const LEVEL2_MAX_FANOUT: usize = 64;
/// Maximum radix partitioning depth (`depth 0 -> depth 1 -> chunked fallback`).
pub const MAX_RADIX_DEPTH: u8 = 2;
/// Cache-line width (`64 B`) for software write-combining index lines.
pub const WC_LINE_BYTES: usize = 64;
/// Number of `u32` row indices per 64-byte write-combining line (`16 * 4 B = 64 B`).
pub const WC_INDEX_CAP: usize = WC_LINE_BYTES / size_of::<u32>();

const RADIX_DEPTH_SEED_BASE: u64 = 0xa076_1d64_78bd_642f;
const RADIX_DEPTH_SEED_STEP: u64 = 0xe703_7ed1_a0b4_28db;
const RESERVOIR_SEED: u64 = 0x517c_c1b7_2722_0a95;
const SKEW_SAMPLE_CAP: usize = 4096;

/// Initial aggregate partitions use hash bits starting at bit 48. Increasing
/// the fanout keeps each existing bucket number in the low bits of the new one.
#[inline(always)]
pub(crate) const fn group_partition(hash: u64, fanout: usize) -> usize {
    debug_assert!(fanout.is_power_of_two());
    ((hash >> 48) as usize) & (fanout - 1)
}

/// Mixes a raw 64-bit key hash with a depth-specific orthogonal seed.
///
/// The seed constants are independent of hash-table directory mixing so radix partition
/// bits never correlate with hash directory low bits or earlier radix depths.
#[cfg(feature = "test-utils")]
#[inline(always)]
pub const fn radix_mix_hash(raw_hash: u64, depth: u8) -> u64 {
    let seed =
        RADIX_DEPTH_SEED_BASE.wrapping_add((depth as u64).wrapping_mul(RADIX_DEPTH_SEED_STEP));
    hash_mix64(raw_hash, seed)
}

/// Extracts a radix partition index in `0..num_partitions` from the high bits of the
/// depth-mixed hash (`num_partitions` must be a non-zero power of two).
#[cfg(feature = "test-utils")]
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

        let mut sink = TileSink::RadixScatter(RadixScatter {
            shift: 64 - parts.trailing_zeros(),
            seed: RADIX_DEPTH_SEED_BASE
                .wrapping_add(u64::from(depth).wrapping_mul(RADIX_DEPTH_SEED_STEP)),
            lines: &mut self.lines,
            lens: &mut self.lens,
            buckets: &mut buckets,
            full: 0,
        });
        for (index, words) in hashes.chunks(TILE_LANES).enumerate() {
            let tile = TileSlice {
                base_idx: index * TILE_LANES,
                tile_len: words.len(),
                sel: None,
                active_mask: tile_mask_for_len(words.len()),
            };
            sink.route(tile, words);
        }
        for part in 0..parts {
            let rem = self.lens[part] as usize;
            if rem > 0 {
                buckets[part].extend_from_slice(&self.lines[part].rows[..rem]);
                self.lens[part] = 0;
            }
        }
        buckets
    }
}

/// The payload is a row handle. The spill writer gathers the full tuple
/// only after this sink hands off a complete partition.
pub(super) struct RadixScatter<'a> {
    shift: u32,
    seed: u64,
    lines: &'a mut [WcIndexLine],
    lens: &'a mut [u8],
    buckets: &'a mut [Vec<u32>],
    full: usize,
}

impl RadixScatter<'_> {
    #[inline]
    pub(super) fn append(&mut self, tile: TileSlice<'_>, hashes: &[u64]) -> TileTrap {
        let mut todo = tile.active_mask;
        while todo != 0 {
            let lane = todo.trailing_zeros() as usize;
            let p = (hash_mix64(hashes[lane], self.seed) >> self.shift) as usize;
            let n = usize::from(self.lens[p]);
            let line = &mut self.lines[p];
            line.rows[n] = tile.row_id(lane);
            if n + 1 == WC_INDEX_CAP {
                let out = &mut self.buckets[p];
                if out.capacity() - out.len() < WC_INDEX_CAP {
                    // The line still owns its old prefix. The current lane
                    // is the first uncommitted one and will overwrite its slot.
                    self.full = p;
                    return TileTrap::SinkFull {
                        committed_mask: tile.active_mask ^ todo,
                    };
                }
                out.extend_from_slice(&line.rows);
                self.lens[p] = 0;
            } else {
                self.lens[p] = (n + 1) as u8;
            }
            todo &= todo - 1;
        }
        TileTrap::Completed(tile.active_mask)
    }

    #[cold]
    pub(super) fn grow(&mut self) {
        self.buckets[self.full].reserve(WC_INDEX_CAP);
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
    /// Number of rows retained in the deterministic sample (`<= 4096`).
    pub sample_rows: usize,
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
                sample_rows: 0,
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
        let chao1_distinct = chao1_distinct(observed_distinct, singletons, doubletons);
        SkewReport {
            sample_rows,
            chao1_distinct,
            max_key_freq: max_count as f64 / sample_rows as f64,
        }
    }
}

/// Chao1 lower bound on true distinct cardinality from sample `observed`, singletons `f1`, and
/// doubletons `f2`.
#[inline]
pub(crate) fn chao1_distinct(observed: usize, singletons: usize, doubletons: usize) -> f64 {
    let s_obs = observed as f64;
    let f1 = singletons as f64;
    if doubletons > 0 {
        s_obs + (f1 * f1) / (2.0 * (doubletons as f64))
    } else {
        s_obs + f1 * (singletons.saturating_sub(1) as f64) / 2.0
    }
}
