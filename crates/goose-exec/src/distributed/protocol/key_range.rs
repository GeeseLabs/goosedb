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

//! Mergeable integer and typed scalar key-range summaries and blocked Bloom filters.

use std::sync::Arc;

use crate::MemoryPool;
use crate::distributed::protocol::buf::BufReader;
use crate::distributed::protocol::buf::BufWriter;
use crate::distributed::protocol::key_range_codec::MAX_TYPED_BOUND_BYTES;
use crate::distributed::protocol::key_range_codec::decode_bounded_key_range;
use crate::distributed::protocol::key_range_codec::encode_bounded_key_range;
use crate::memory_pool::MemoryReservation;

/// Typed `(min, max)` scalar summary for non-integer filter keys, preventing illegal
/// simultaneous active+dropped states.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) enum TypedBounds {
    /// No typed scalar bounds recorded (integer key or empty).
    #[default]
    Absent,
    /// Active inclusive `(min, max)` scalar endpoints of matching type.
    Active((goose_ir::ScalarValue, goose_ir::ScalarValue)),
    /// Typed bounds were discarded due to an oversized variable-width value or mismatched merge.
    Dropped,
}

impl TypedBounds {
    pub(crate) fn is_tracked(&self) -> bool {
        !matches!(self, Self::Absent)
    }

    pub(crate) fn as_pair(&self) -> Option<&(goose_ir::ScalarValue, goose_ir::ScalarValue)> {
        match self {
            Self::Active(pair) => Some(pair),
            Self::Absent | Self::Dropped => None,
        }
    }

    pub(crate) fn take_pair(&mut self) -> Option<(goose_ir::ScalarValue, goose_ir::ScalarValue)> {
        match std::mem::take(self) {
            Self::Active(pair) => Some(pair),
            other => {
                *self = other;
                None
            }
        }
    }

    pub(crate) fn observe_utf8(&mut self, s: &str, max_bytes: usize) {
        if matches!(self, Self::Dropped) {
            return;
        }
        if s.len() > max_bytes {
            *self = Self::Dropped;
            return;
        }
        match self {
            Self::Absent => {
                *self = Self::Active((
                    goose_ir::ScalarValue::Utf8(s.to_owned()),
                    goose_ir::ScalarValue::Utf8(s.to_owned()),
                ));
            }
            Self::Active((goose_ir::ScalarValue::Utf8(lo), goose_ir::ScalarValue::Utf8(hi))) => {
                if s < lo.as_str() {
                    lo.clear();
                    lo.push_str(s);
                }
                if s > hi.as_str() {
                    hi.clear();
                    hi.push_str(s);
                }
            }
            Self::Active(..) | Self::Dropped => {}
        }
    }

    pub(crate) fn observe_binary(&mut self, bytes: &[u8], max_bytes: usize) {
        if matches!(self, Self::Dropped) {
            return;
        }
        if bytes.len() > max_bytes {
            *self = Self::Dropped;
            return;
        }
        match self {
            Self::Absent => {
                *self = Self::Active((
                    goose_ir::ScalarValue::Binary(bytes.to_vec()),
                    goose_ir::ScalarValue::Binary(bytes.to_vec()),
                ));
            }
            Self::Active((
                goose_ir::ScalarValue::Binary(lo),
                goose_ir::ScalarValue::Binary(hi),
            )) => {
                if bytes < lo.as_slice() {
                    lo.clear();
                    lo.extend_from_slice(bytes);
                }
                if bytes > hi.as_slice() {
                    hi.clear();
                    hi.extend_from_slice(bytes);
                }
            }
            Self::Active(..) | Self::Dropped => {}
        }
    }

    pub(crate) fn observe_scalar(&mut self, value: goose_ir::ScalarValue, max_bytes: usize) {
        if matches!(self, Self::Dropped) {
            return;
        }
        let oversized = match &value {
            goose_ir::ScalarValue::Utf8(s) => s.len() > max_bytes,
            goose_ir::ScalarValue::Binary(b) => b.len() > max_bytes,
            _ => false,
        };
        if oversized {
            *self = Self::Dropped;
            return;
        }
        match self {
            Self::Absent => *self = Self::Active((value.clone(), value)),
            Self::Active((lo, hi)) => {
                if value
                    .sql_partial_cmp(lo)
                    .is_some_and(|ord| ord == std::cmp::Ordering::Less)
                {
                    *lo = value.clone();
                }
                if value
                    .sql_partial_cmp(hi)
                    .is_some_and(|ord| ord == std::cmp::Ordering::Greater)
                {
                    *hi = value;
                }
            }
            Self::Dropped => {}
        }
    }

    pub(crate) fn merge(&mut self, other: Self) {
        match (&mut *self, other) {
            (Self::Dropped, _) | (_, Self::Dropped) => *self = Self::Dropped,
            (Self::Absent, Self::Absent) => {}
            (Self::Active((s_lo, s_hi)), Self::Active((o_lo, o_hi))) => {
                if s_lo.data_type() != o_lo.data_type() {
                    *self = Self::Dropped;
                } else {
                    if o_lo
                        .sql_partial_cmp(s_lo)
                        .is_some_and(|ord| ord == std::cmp::Ordering::Less)
                    {
                        *s_lo = o_lo;
                    }
                    if o_hi
                        .sql_partial_cmp(s_hi)
                        .is_some_and(|ord| ord == std::cmp::Ordering::Greater)
                    {
                        *s_hi = o_hi;
                    }
                }
            }
            _ => *self = Self::Dropped,
        }
    }
}

/// Mergeable statistics for an equality or range filter key (signed/unsigned integers, dates,
/// timestamps, decimals, strings, binary values, or multi-column composite hash keys).
/// For signed integer keys, `mask` is an exact set when the total range spans at most 64 values,
/// and `words` holds an exact ring while the observed range fits it, promoting to a blocked
/// Bloom once `is_bloom`. Non-integer scalar keys store typed `(min, max)` in `typed_bounds`
/// alongside a 64-bit hashed blocked Bloom in `words`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRange {
    pub min: i64,
    pub max: i64,
    pub mask: u64,
    pub(crate) is_bloom: bool,
    pub(crate) words: Vec<u64>,
    pub(crate) typed_bounds: TypedBounds,
}

impl rkyv::Archive for KeyRange {
    type Archived = rkyv::vec::ArchivedVec<u8>;
    type Resolver = (rkyv::vec::VecResolver, usize);

    fn resolve(&self, (resolver, len): Self::Resolver, out: rkyv::Place<Self::Archived>) {
        rkyv::vec::ArchivedVec::resolve_from_len(len, resolver, out);
    }
}

impl<S: rkyv::rancor::Fallible + rkyv::ser::Allocator + rkyv::ser::Writer + ?Sized>
    rkyv::Serialize<S> for KeyRange
{
    fn serialize(&self, serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        let mut w = BufWriter::new();
        encode_bounded_key_range(self, KeyRange::MAX_WORDS.saturating_mul(8), &mut w);
        let resolver = rkyv::vec::ArchivedVec::serialize_from_slice(&w.buf, serializer)?;
        Ok((resolver, w.buf.len()))
    }
}

impl<D> rkyv::Deserialize<KeyRange, D> for rkyv::vec::ArchivedVec<u8>
where
    D: rkyv::rancor::Fallible + ?Sized,
    D::Error: rkyv::rancor::Source,
{
    fn deserialize(&self, _: &mut D) -> Result<KeyRange, D::Error> {
        let mut r = BufReader::new(self.as_slice());
        let (range, _res) =
            decode_bounded_key_range(&mut r, KeyRange::MAX_WORDS.saturating_mul(8), None).map_err(
                |_| {
                    <D::Error as rkyv::rancor::Source>::new(goose_ir::rkyv_ext::WireDecodeError(
                        "Invalid bounded integer membership range",
                    ))
                },
            )?;
        if r.remaining() != 0 {
            return Err(<D::Error as rkyv::rancor::Source>::new(
                goose_ir::rkyv_ext::WireDecodeError("Trailing bytes in bounded KeyRange payload"),
            ));
        }
        Ok(range)
    }
}

impl Default for KeyRange {
    fn default() -> Self {
        Self {
            min: i64::MAX,
            max: i64::MIN,
            mask: 0,
            is_bloom: false,
            words: Vec::new(),
            typed_bounds: TypedBounds::Absent,
        }
    }
}

impl KeyRange {
    /// Maximum number of cross-stage filter columns summarized per exchange.
    pub(crate) const MAX_FILTER_KEYS: usize = 8;
    /// Maximum number of columns in one composite equality filter key.
    pub(crate) const MAX_COMPOSITE_KEY_COLS: usize = 8;
    /// A producer and its consumers agree on one bounded power-of-two word count.
    /// 16M 64-bit words (128 MiB, 1G bits) keep a Bloom over ~268M distinct keys at
    /// 4 bits per key, below the saturation cutoff, and fit one 256 MiB frame.
    /// Smaller builds still size proportionally via `capacity()`.
    pub(crate) const MAX_WORDS: usize = 1 << 24;
    /// Creates an empty range with an explicit power-of-two word buffer.
    pub fn with_words(words: Vec<u64>, is_bloom: bool) -> Self {
        Self {
            min: i64::MAX,
            max: i64::MIN,
            mask: 0,
            is_bloom,
            words,
            typed_bounds: TypedBounds::Absent,
        }
    }

    /// Returns whether this range's membership buffer is hashed as a blocked Bloom filter.
    pub fn is_bloom(&self) -> bool {
        self.is_bloom
    }

    /// Returns the underlying 64-bit membership words (empty when MinMax-only).
    pub fn words(&self) -> &[u64] {
        &self.words
    }

    /// Returns typed `(min, max)` scalar bounds when summarized for non-i64 scalar types.
    pub fn typed_bounds(&self) -> Option<&(goose_ir::ScalarValue, goose_ir::ScalarValue)> {
        self.typed_bounds.as_pair()
    }

    /// Inserts one integer equality key into this range summary.
    pub fn insert_key(&mut self, value: i64, pool: Option<&std::sync::Arc<MemoryPool>>) {
        self.insert(value, pool);
    }

    /// Inserts one non-null typed scalar value alongside its canonical 64-bit hash.
    pub fn insert_typed_scalar(&mut self, value: goose_ir::ScalarValue, hash: u64) {
        if value.is_null() {
            return;
        }
        self.insert_hash_only(hash);
        self.typed_bounds
            .observe_scalar(value, MAX_TYPED_BOUND_BYTES);
    }

    /// Inserts one canonical 64-bit composite-key hash (without scalar bounds).
    pub fn insert_hash_only(&mut self, hash: u64) {
        if self.mask == 0 {
            self.min = 0;
            self.max = 0;
        }
        self.mask |= 1;
        self.is_bloom = true;
        if !self.words.is_empty() {
            goose_vector::BloomFilter::insert_block_hash(&mut self.words, hash);
        }
    }

    /// Concurrent hash insert into a Bloom ring shared by a producer's drivers.
    pub(crate) fn insert_shared_hash(words: &[std::sync::atomic::AtomicU64], hash: u64) {
        goose_vector::BloomFilter::insert_block_hash_atomic(words, hash);
    }

    /// Finalizes a typed/composite Bloom filter built in shared atomic words.
    pub(crate) fn from_shared_typed(mask: u64, words: Vec<u64>, typed_bounds: TypedBounds) -> Self {
        Self {
            min: if mask == 0 { i64::MAX } else { 0 },
            max: if mask == 0 { i64::MIN } else { 0 },
            mask,
            is_bloom: true,
            words,
            typed_bounds,
        }
    }

    /// Returns `true` when blocked Bloom words remain below the cube-weighted block
    /// false-positive rate
    /// saturation cutoff (`mean((popcount(w)/64)^3) <= 0.75`).
    pub(crate) fn bloom_words_healthy(words: &[u64]) -> bool {
        if words.is_empty() {
            return false;
        }
        let sum: u64 = words
            .iter()
            .map(|word| u64::from(word.count_ones()).pow(3))
            .sum();
        sum * 4 <= words.len() as u64 * 64u64.pow(3) * 3
    }

    /// Returns the blocked Bloom words for a typed scalar or composite key if non-empty and
    /// below the saturation cutoff.
    pub(crate) fn into_bloom_words(self) -> Option<Arc<Vec<u64>>> {
        if self.mask == 0 || !self.is_bloom || !Self::bloom_words_healthy(&self.words) {
            return None;
        }
        Some(Arc::new(self.words))
    }

    /// Power-of-two word count for `rows` distinct keys, at most `MAX_WORDS`.
    pub(crate) fn capacity(rows: Option<f64>) -> usize {
        rows.map_or(4096, |n| {
            let keys = (n.max(0.).ceil() as usize).min(Self::MAX_WORDS * 4);
            (goose_vector::BloomFilter::estimated_bytes(keys) / 8).min(Self::MAX_WORDS)
        })
    }

    fn wide(&self, min: i64, max: i64) -> bool {
        max.div_euclid(64).abs_diff(min.div_euclid(64)) >= self.words.len() as u64
    }

    fn hash_value(words: &mut [u64], value: i64) {
        goose_vector::BloomFilter::insert_block_hash(words, goose_ir::hash::hash_u64(value as u64));
    }

    /// Concurrent `hash_value` into a Bloom ring shared by a producer's drivers.
    pub(crate) fn insert_shared(words: &[std::sync::atomic::AtomicU64], value: i64) {
        goose_vector::BloomFilter::insert_block_hash_atomic(
            words,
            goose_ir::hash::hash_u64(value as u64),
        );
    }

    /// Summary of keys a producer inserted with `insert_shared`. When it also kept
    /// every observed key and their span fits the ring, they replay exactly.
    pub(crate) fn from_shared(
        min: i64,
        max: i64,
        mask: u64,
        mut words: Vec<u64>,
        observed: Option<Vec<i64>>,
    ) -> Self {
        if let Some(keys) = observed.filter(|_| Self::word_count(min, max) <= words.len() as u64) {
            words.fill(0);
            let mut exact = Self {
                words,
                ..Self::default()
            };
            // Every key lies in `min..=max`, so the ring never needs conversion.
            keys.into_iter().for_each(|key| exact.insert(key, None));
            debug_assert_eq!((exact.min, exact.max, exact.mask), (min, max, mask));
            return exact;
        }
        Self {
            min,
            max,
            mask,
            is_bloom: true,
            words,
            typed_bounds: TypedBounds::Absent,
        }
    }

    // Convert once, while the exact ring still uniquely identifies every key.
    fn promote(&mut self, pool: Option<&std::sync::Arc<MemoryPool>>) {
        if self.is_bloom || self.mask == 0 || self.words.is_empty() {
            return;
        }
        if self.wide(self.min, self.max) {
            // An exact ring is never wider than its capacity. Treat it as already hashed.
            self.is_bloom = true;
            return;
        }
        let capacity = self.words.len();
        let mut scratch = MemoryReservation::new(pool.cloned(), "Shuffle key conversion");
        if scratch.try_grow(capacity * 8).is_err() {
            self.words = Vec::new();
            return;
        }
        let old = std::mem::replace(&mut self.words, vec![0; capacity]);
        for word in self.min.div_euclid(64)..=self.max.div_euclid(64) {
            let mut bits = old[word as usize & (capacity - 1)];
            while bits != 0 {
                Self::hash_value(
                    &mut self.words,
                    word * 64 + i64::from(bits.trailing_zeros()),
                );
                bits &= bits - 1;
            }
        }
        self.is_bloom = true;
    }

    pub(crate) fn insert(&mut self, value: i64, pool: Option<&std::sync::Arc<MemoryPool>>) {
        if value < self.min || value > self.max {
            let (min, max) = (self.min.min(value), self.max.max(value));
            if self.wide(min, max) {
                self.promote(pool);
            }
            self.min = min;
            self.max = max;
        }
        self.mask |= 1 << (value as u64 & 63);
        let capacity = self.words.len();
        if capacity != 0 {
            if self.is_bloom || self.wide(self.min, self.max) {
                Self::hash_value(&mut self.words, value);
            } else {
                self.words[(value as u64 as usize / 64) & (capacity - 1)] |=
                    1 << (value as u64 & 63);
            }
        }
    }

    pub(crate) fn word_count(min: i64, max: i64) -> u64 {
        max.div_euclid(64).abs_diff(min.div_euclid(64)) + 1
    }

    pub(crate) fn merge(&mut self, mut other: Self, pool: Option<&std::sync::Arc<MemoryPool>>) {
        if other.mask == 0 {
            return;
        }
        if self.mask == 0 {
            *self = other;
            return;
        }
        self.typed_bounds
            .merge(std::mem::take(&mut other.typed_bounds));
        let (min, max) = (self.min.min(other.min), self.max.max(other.max));
        if self.words.len() != other.words.len() {
            // A participant may decline the allocation. Never consume a partial set.
            self.words = Vec::new();
            other.words = Vec::new();
        }
        if !self.words.is_empty() && (self.is_bloom || other.is_bloom || self.wide(min, max)) {
            self.promote(pool);
            other.promote(pool);
        }
        self.min = min;
        self.max = max;
        self.mask |= other.mask;
        if !self.words.is_empty() && !other.words.is_empty() {
            for (a, b) in self.words.iter_mut().zip(other.words) {
                *a |= b;
            }
            self.is_bloom |= other.is_bloom;
        } else {
            self.words = Vec::new();
        }
    }

    pub(crate) fn into_scan_set(mut self, slot: usize) -> Option<goose_ir::ScanKeySet> {
        if self.words.is_empty() || self.max.abs_diff(self.min) < 64 {
            return None;
        }
        let base = self.min & !63;
        let capacity = self.words.len();
        let bloom = self.is_bloom || self.wide(self.min, self.max);
        // A Bloom ring is addressed by hash, so every word stays in place.
        let len = if bloom {
            capacity
        } else {
            Self::word_count(base, self.max).min(capacity as u64) as usize
        };
        if !bloom {
            self.words
                .rotate_left((base as u64 as usize / 64) & (capacity - 1));
            self.words.truncate(len);
            self.words.shrink_to_fit();
        }
        // A near-dense membership adds per-row work with little rejection.
        (if bloom {
            // The three probes share a block. Estimate false positives per
            // block before averaging, so a skewed fill cannot hide full blocks.
            Self::bloom_words_healthy(&self.words)
        } else {
            let distinct: u64 = self.words.iter().map(|w| u64::from(w.count_ones())).sum();
            distinct * 2 <= self.max.abs_diff(self.min).saturating_add(1)
        })
        .then(|| goose_ir::ScanKeySet {
            base,
            max: self.max,
            slot,
            is_bloom: bloom,
            words: std::sync::Arc::new(self.words),
        })
    }
}
