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

//! Dense and rank-indexed bitsets for exact membership of integer offsets.

use std::sync::Arc;

use crate::runtime_filter::BloomFilter;

// Default upper span safety cap for unbounded exact bitsets (~4 MiB).
pub const EXACT_BITSET_MAX_SPAN: i128 = 33_554_432;
const SMALL_EXACT_BYTES: usize = 32 * 1024;

/// Returns true when an exact dense bitset over `span + 1` values is memory-competitive
/// with a Bloom filter of `key_count` entries and fits within `max_bitset_bytes`.
#[inline]
pub fn exact_bitset_allowed_with_budget(
    span: i128,
    key_count: usize,
    max_bitset_bytes: usize,
) -> bool {
    if span < 0 || max_bitset_bytes == 0 {
        return false;
    }
    let Some(num_bits) = (span as u128).checked_add(1) else {
        return false;
    };
    let bitset_bytes = num_bits.div_ceil(8);
    if bitset_bytes > max_bitset_bytes as u128 {
        return false;
    }
    bitset_bytes <= competitive_exact_bytes(key_count) as u128
}

fn competitive_exact_bytes(key_count: usize) -> usize {
    SMALL_EXACT_BYTES.max(
        BloomFilter::estimated_bytes(key_count)
            .saturating_mul(crate::runtime_filter::EXACT_FILTER_BUDGET_MULTIPLIER),
    )
}

/// Exact offsets stored densely or with one rank entry per 4096 values.
#[derive(Debug, Clone, PartialEq)]
pub struct ExactBitset {
    words: Arc<Vec<u64>>,
    index: Option<WordIndex>,
}

#[derive(Debug, Clone, PartialEq)]
struct WordIndex {
    present: Vec<u64>,
    ranks: Vec<u32>,
    logical_words: usize,
}

impl From<Vec<u64>> for ExactBitset {
    fn from(words: Vec<u64>) -> Self {
        Arc::new(words).into()
    }
}

impl From<Arc<Vec<u64>>> for ExactBitset {
    fn from(words: Arc<Vec<u64>>) -> Self {
        Self { words, index: None }
    }
}

impl ExactBitset {
    pub fn cardinality(&self) -> usize {
        self.words
            .iter()
            .map(|word| word.count_ones() as usize)
            .sum()
    }

    pub fn allocated_bytes(&self) -> usize {
        self.words.capacity() * size_of::<u64>()
            + self.index.as_ref().map_or(0, |i| {
                i.present.capacity() * size_of::<u64>() + i.ranks.capacity() * size_of::<u32>()
            })
    }

    #[inline]
    pub(crate) fn covers_offset(&self, offset: u64) -> bool {
        let words = self
            .index
            .as_ref()
            .map_or(self.words.len(), |i| i.logical_words);
        offset >> 6 < words as u64
    }

    /// An incomplete precomputed dense bitmap only supplies a conservative hint.
    #[inline]
    pub fn might_contain_offset(&self, offset: u64) -> bool {
        let word = offset >> 6;
        if let Some(index) = &self.index {
            if word >= index.logical_words as u64 {
                return true;
            }
            let block = word as usize / 64;
            let bit = 1u64 << (word % 64);
            let present = index.present[block];
            if present == 0 {
                return false;
            }
            let rank = index.ranks[block] + (present & (bit - 1)).count_ones();
            // A missing word ranks at the next occupied word or one past the end.
            let value = self.words.get(rank as usize).copied().unwrap_or(0);
            return (present & bit != 0) & (value & (1u64 << (offset % 64)) != 0);
        }
        usize::try_from(word)
            .ok()
            .and_then(|i| self.words.get(i))
            .is_none_or(|value| value & (1u64 << (offset % 64)) != 0)
    }
}

/// Sealed block presence directory and prefix ranks for building a compressed [`ExactBitset`].
pub struct CompressedBitsetDirectory {
    present: Vec<u64>,
    ranks: Vec<u32>,
    logical_words: usize,
    nonempty_words: usize,
}

impl CompressedBitsetDirectory {
    pub fn nonempty_words(&self) -> usize {
        self.nonempty_words
    }

    #[inline]
    pub fn word_rank(&self, offset: u64) -> Option<usize> {
        let word = usize::try_from(offset >> 6).ok()?;
        let block = word / 64;
        let bit = 1u64 << (word % 64);
        let mask = *self.present.get(block)?;
        if mask & bit == 0 {
            return None;
        }
        Some(self.ranks[block] as usize + (mask & (bit - 1)).count_ones() as usize)
    }

    pub fn finish(self, words: Vec<u64>) -> Option<ExactBitset> {
        if words.len() != self.nonempty_words {
            return None;
        }
        Some(ExactBitset {
            words: Arc::new(words),
            index: Some(WordIndex {
                present: self.present,
                ranks: self.ranks,
                logical_words: self.logical_words,
            }),
        })
    }
}

/// An allocation ceiling established before reading keys or reserving any output buffers.
pub struct CompressedBitsetPlan {
    logical_words: usize,
    blocks: usize,
    max_nonempty: usize,
    bytes: usize,
}

impl CompressedBitsetPlan {
    pub fn max_bytes(&self) -> usize {
        self.bytes
    }

    pub fn blocks(&self) -> usize {
        self.blocks
    }

    pub fn logical_words(&self) -> usize {
        self.logical_words
    }

    pub fn new(span: i128, rows: usize, distinct: usize, budget: usize) -> Option<Self> {
        // Tiny key sets already retain their complete values for row-group range pruning.
        if span < 0 || rows == 0 || BloomFilter::sparse_key_bytes(rows) != 0 {
            return None;
        }
        let logical_words = usize::try_from(span / 64).ok()?.checked_add(1)?;
        let blocks = logical_words.div_ceil(64);
        let max_nonempty = rows.min(logical_words);
        u32::try_from(max_nonempty).ok()?;
        let bytes = blocks
            .checked_mul(size_of::<u64>() + size_of::<u32>())?
            .checked_add(max_nonempty.checked_mul(size_of::<u64>())?)?;
        // Use the same memory premium as a dense exact filter, including the directory.
        let ceiling = competitive_exact_bytes(distinct).min(budget);
        (bytes <= ceiling && bytes < logical_words.saturating_mul(8)).then_some(Self {
            logical_words,
            blocks,
            max_nonempty,
            bytes,
        })
    }

    pub fn seal_present(self, present: Vec<u64>) -> Option<CompressedBitsetDirectory> {
        if present.len() != self.blocks {
            return None;
        }
        let mut count = 0usize;
        let mut ranks = Vec::with_capacity(self.blocks);
        for &block in &present {
            ranks.push(u32::try_from(count).ok()?);
            count += block.count_ones() as usize;
        }
        if count > self.max_nonempty {
            return None;
        }
        Some(CompressedBitsetDirectory {
            present,
            ranks,
            logical_words: self.logical_words,
            nonempty_words: count,
        })
    }

    pub fn build(self, offsets: impl Iterator<Item = u64> + Clone) -> Option<ExactBitset> {
        let mut present = vec![0u64; self.blocks];
        for offset in offsets.clone() {
            let word = usize::try_from(offset >> 6).ok()?;
            if word >= self.logical_words {
                return None;
            }
            present[word / 64] |= 1 << (word % 64);
        }
        let dir = self.seal_present(present)?;
        let mut words = vec![0u64; dir.nonempty_words()];
        for offset in offsets {
            let rank = dir.word_rank(offset)?;
            words[rank] |= 1 << (offset % 64);
        }
        dir.finish(words)
    }
}
