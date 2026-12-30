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

//! Probabilistic membership tests and their optional complete list of pruning keys.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::hash::hash_u64;

// Each block has 64 bits. Four expected keys per block targets 16 bits per key;
// sparse_key_bytes uses the 512-byte minimum for tiny lists. Budgeted lists may use up to 8 KiB.
const TARGET_KEYS_PER_BLOCK: usize = 4;
const MIN_BLOCKS: usize = 64;
const MAX_METADATA_KEY_BYTES: usize = 8 * 1024;
// Select the block with low hash bits and its three probes with disjoint high six-bit slices.
const PROBE_SHIFTS: [u32; 3] = [46, 52, 58];
// Engage range-blocked locality mapping once the Bloom filter exceeds L1D (4,096 * 8 = 32 KiB).
pub const RANGE_BLOCK_MIN_BLOCKS: usize = 4_096;
// Per-block popcount threshold above which a 64-bit word is considered overloaded
// ((44/64)^3 ~= 32.5% block false-positive rate, versus ~11-20 bits set on uniform filters).
const RANGE_BLOCK_OVERLOAD_BITS: u32 = 44;

/// Monotonic fixed-point range mapping `[min, min + span] -> 0..num_blocks`
/// via one 64x64->128 high-multiply (`(off * scale) >> 64`).
/// Preserves L1/L2 cache locality for sorted or clustered integer keys while
/// keeping three independent hashed bit probes inside each 64-bit block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeBlock {
    min: i64,
    span: u64,
    scale: u64,
}

impl RangeBlock {
    /// Returns a range mapping when `num_blocks >= RANGE_BLOCK_MIN_BLOCKS` and
    /// `span >= num_blocks`, guaranteeing `scale` fits in `u64` and every offset
    /// in `0..=span` maps strictly inside `0..num_blocks`.
    #[inline]
    pub fn try_new(min: i64, max: i64, num_blocks: usize) -> Option<Self> {
        if min > max || num_blocks < RANGE_BLOCK_MIN_BLOCKS {
            return None;
        }
        let span = max.abs_diff(min);
        if span < num_blocks as u64 {
            return None;
        }
        let scale = (((num_blocks as u128) << 64) / (u128::from(span) + 1)) as u64;
        Some(Self { min, span, scale })
    }

    #[inline(always)]
    pub fn block_index(self, key: i64) -> Option<usize> {
        let off = (key as u64).wrapping_sub(self.min as u64);
        if off > self.span {
            return None;
        }
        Some((((u128::from(off)) * (u128::from(self.scale))) >> 64) as usize)
    }
}

#[inline(always)]
pub fn probe_mask_for_hash(hash: u64) -> u64 {
    let bit = |shift| 1u64 << ((hash >> shift) & u64::from(u64::BITS - 1));
    let [first, second, third] = PROBE_SHIFTS;
    bit(first) | bit(second) | bit(third)
}

#[inline]
fn probe_mask(hash: u64) -> u64 {
    probe_mask_for_hash(hash)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BloomKeyMode {
    Hashed,
    Range(RangeBlock),
}

/// Cache-friendly 64-bit register-blocked Bloom filter (3 probes per 64-bit word).
#[derive(Debug, Clone, PartialEq)]
pub struct BloomFilter {
    blocks: Arc<Vec<u64>>,
    key_mode: BloomKeyMode,
    // Complete integer key set, when small enough to prune gaps in file metadata.
    sparse_keys: Vec<i64>,
}

impl BloomFilter {
    fn block_count(expected_keys: usize) -> usize {
        (expected_keys / TARGET_KEYS_PER_BLOCK)
            .max(MIN_BLOCKS)
            .next_power_of_two()
    }

    /// Returns the allocation size in bytes for a Bloom filter sized to `expected_keys`.
    #[inline]
    pub fn estimated_bytes(expected_keys: usize) -> usize {
        let num_blocks = Self::block_count(expected_keys);
        num_blocks.saturating_mul(std::mem::size_of::<u64>())
    }

    /// Size limit for tiny literal lists and convenience builders without a metadata budget.
    pub fn sparse_key_bytes(rows: usize) -> usize {
        let bytes = rows.saturating_mul(size_of::<i64>());
        if bytes <= Self::estimated_bytes(0) {
            bytes
        } else {
            0
        }
    }

    /// Keep metadata pruning keys within 8 KiB and the joint Bloom allocation
    /// within four times the standalone Bloom size.
    pub fn metadata_key_bytes(rows: usize, distinct: usize) -> usize {
        let bytes = rows.saturating_mul(size_of::<i64>());
        let bloom = Self::estimated_bytes(distinct);
        if bytes <= MAX_METADATA_KEY_BYTES
            && bytes.saturating_add(bloom)
                <= bloom.saturating_mul(crate::runtime_filter::EXACT_FILTER_BUDGET_MULTIPLIER)
        {
            bytes
        } else {
            0
        }
    }

    pub fn block_count_for(expected_keys: usize) -> usize {
        Self::block_count(expected_keys)
    }

    /// Returns true when a range-blocked Bloom array has not suffered skew-induced
    /// block saturation (at most 10% of populated blocks exceed 44/64 set bits).
    pub fn range_blocks_healthy(blocks: &[u64]) -> bool {
        let mut non_empty = 0usize;
        let mut overloaded = 0usize;
        for &word in blocks {
            if word != 0 {
                non_empty += 1;
                if word.count_ones() > RANGE_BLOCK_OVERLOAD_BITS {
                    overloaded += 1;
                }
            }
        }
        overloaded.saturating_mul(10) <= non_empty
    }

    pub fn from_built_blocks(blocks: Vec<u64>, range_block: Option<RangeBlock>) -> Self {
        assert!(blocks.len().is_power_of_two());
        Self {
            blocks: Arc::new(blocks),
            key_mode: range_block.map_or(BloomKeyMode::Hashed, BloomKeyMode::Range),
            sparse_keys: Vec::new(),
        }
    }

    pub fn with_expected_keys(expected_keys: usize) -> Self {
        let num_blocks = Self::block_count(expected_keys);
        Self {
            blocks: Arc::new(vec![0u64; num_blocks]),
            key_mode: BloomKeyMode::Hashed,
            sparse_keys: Vec::new(),
        }
    }

    /// Shared blocks received from an exchange, without retaining a second copy.
    pub fn from_blocks(words: Arc<Vec<u64>>) -> Self {
        assert!(words.len().is_power_of_two());
        Self {
            blocks: words,
            key_mode: BloomKeyMode::Hashed,
            sparse_keys: Vec::new(),
        }
    }

    #[inline(always)]
    fn mask(&self) -> usize {
        self.blocks.len() - 1
    }

    /// Block index and probe bits of `hash` in a ring of `len` (a power of two) words.
    #[inline(always)]
    fn block_probe(len: usize, hash: u64) -> (usize, u64) {
        ((hash as usize) & (len - 1), probe_mask(hash))
    }

    pub fn insert_block_hash(blocks: &mut [u64], hash: u64) {
        let (i, m) = Self::block_probe(blocks.len(), hash);
        blocks[i] |= m;
    }

    /// Concurrent form of [`Self::insert_block_hash`] with the same bit layout.
    /// Reads first so duplicate keys do not contend for the cache line.
    #[inline]
    pub fn insert_block_hash_atomic(blocks: &[AtomicU64], hash: u64) {
        let (i, m) = Self::block_probe(blocks.len(), hash);
        let slot = &blocks[i];
        if slot.load(Ordering::Relaxed) & m != m {
            slot.fetch_or(m, Ordering::Relaxed);
        }
    }

    /// Concurrent insertion of a signed 64-bit integer key matching [`Self::might_contain_i64`].
    #[inline]
    pub fn insert_i64_atomic(blocks: &[AtomicU64], key: i64) {
        Self::insert_block_hash_atomic(blocks, hash_u64(key as u64));
    }

    #[inline]
    pub(crate) fn insert_hash(&mut self, h: u64) {
        debug_assert!(
            matches!(self.key_mode, BloomKeyMode::Hashed),
            "cannot insert hashed keys into a range-blocked BloomFilter"
        );
        Self::insert_block_hash(Arc::make_mut(&mut self.blocks).as_mut_slice(), h);
    }

    #[inline]
    pub fn range_block(&self) -> Option<RangeBlock> {
        match self.key_mode {
            BloomKeyMode::Hashed => None,
            BloomKeyMode::Range(rb) => Some(rb),
        }
    }

    #[inline]
    pub fn blocks_slice(&self) -> &[u64] {
        self.blocks.as_slice()
    }

    #[inline]
    pub fn might_contain_hash(&self, h: u64) -> bool {
        debug_assert!(
            matches!(self.key_mode, BloomKeyMode::Hashed),
            "range-blocked BloomFilter must be probed via might_contain_i64"
        );
        let idx = (h as usize) & self.mask();
        let m = probe_mask(h);
        (self.blocks[idx] & m) == m
    }

    #[inline]
    pub fn might_contain_i64(&self, key: i64) -> bool {
        let h = hash_u64(key as u64);
        let idx = match self.key_mode {
            BloomKeyMode::Range(rb) => {
                let Some(idx) = rb.block_index(key) else {
                    return false;
                };
                idx
            }
            BloomKeyMode::Hashed => (h as usize) & self.mask(),
        };
        let m = probe_mask(h);
        (self.blocks[idx] & m) == m
    }

    pub(crate) fn from_integer_keys(
        keys: impl Iterator<Item = i64>,
        distinct: usize,
        sparse_bytes: usize,
    ) -> Self {
        let mut filter = BloomFilter::with_expected_keys(distinct);
        let retain = keys.size_hint().1.is_some_and(|n| {
            let bytes = BloomFilter::metadata_key_bytes(n, distinct);
            bytes != 0 && bytes <= sparse_bytes
        });
        if retain {
            filter
                .sparse_keys
                .reserve_exact(keys.size_hint().1.unwrap());
        }
        for key in keys {
            filter.insert_hash(hash_u64(key as u64));
            if retain {
                filter.sparse_keys.push(key);
            }
        }
        filter.sparse_keys.sort_unstable();
        filter.sparse_keys.dedup();
        filter
    }

    pub(crate) fn sorted_keys(&self) -> &[i64] {
        &self.sparse_keys
    }

    pub(crate) fn allocated_bytes(&self) -> usize {
        self.blocks.capacity() * size_of::<u64>() + self.sparse_keys.capacity() * size_of::<i64>()
    }
}

/// Eight little-endian words per Parquet split block.
pub const SBBF_BLOCK_BYTES: usize = size_of::<[u32; 8]>();

/// A headerless split-block Bloom filter over caller-provided bytes.
/// The storage format determines how values are hashed.
pub struct Sbbf256<B>(B);

impl<B: AsRef<[u8]>> Sbbf256<B> {
    /// Each block must be complete and addressable by the upper 32 hash bits.
    pub fn new(bytes: B) -> Option<Self> {
        let len = bytes.as_ref().len();
        let blocks = u32::try_from(len / SBBF_BLOCK_BYTES).ok()?;
        (blocks != 0 && len.is_multiple_of(SBBF_BLOCK_BYTES)).then_some(Self(bytes))
    }

    #[inline]
    fn probe(&self, hash: u64) -> (usize, [u32; 8]) {
        // Parquet split-block multipliers select one bit per lane from the low hash bits.
        const SALT: [u32; 8] = [
            0x47b6_137b,
            0x4497_4d91,
            0x8824_ad5b,
            0xa2b7_289d,
            0x7054_95c7,
            0x2df1_424b,
            0x9efc_4947,
            0x5c6b_fb31,
        ];
        let blocks = self.0.as_ref().len() / SBBF_BLOCK_BYTES;
        let index = (((hash >> 32) * blocks as u64) >> 32) as usize;
        let bits = SALT.map(|salt| 1u32 << ((hash as u32).wrapping_mul(salt) >> 27));
        (index, bits)
    }

    #[inline]
    pub fn might_contain(&self, hash: u64) -> bool {
        let (index, bits) = self.probe(hash);
        let (blocks, _) = self.0.as_ref().as_chunks::<SBBF_BLOCK_BYTES>();
        let (words, _) = blocks[index].as_chunks::<4>();
        words
            .iter()
            .zip(bits)
            .all(|(word, bit)| u32::from_le_bytes(*word) & bit != 0)
    }
}

impl<B: AsRef<[u8]> + AsMut<[u8]>> Sbbf256<B> {
    #[inline]
    pub fn insert(&mut self, hash: u64) {
        let (index, bits) = self.probe(hash);
        let (blocks, _) = self.0.as_mut().as_chunks_mut::<SBBF_BLOCK_BYTES>();
        let (words, _) = blocks[index].as_chunks_mut::<4>();
        for (word, bit) in words.iter_mut().zip(bits) {
            *word = (u32::from_le_bytes(*word) | bit).to_le_bytes();
        }
    }
}
