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

use std::ops::Deref;
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::ErrorReport;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::error::MAX_ERROR_CAUSE_FRAMES;

use super::buf::BufReader;
use super::buf::BufWriter;
use super::plan_codec::decode_rkyv_bytes;
use super::plan_codec::encode_rkyv_bytes;
use super::plan_codec::validate_partitioning;
use super::plan_codec::validate_physical_plan;
use super::plan_codec::validate_profile_node;
use super::plan_codec::validate_schema;
use crate::MemoryPool;
use crate::distributed::DistributedError;
use crate::distributed::dispatch::StageSplitPolicy;
use crate::distributed::partition_store::CompactPartitionTable;
use crate::distributed::partition_store::FetchChunkRequest;
use crate::distributed::partition_store::FetchChunkResponse;
use crate::distributed::partition_store::FetchStatus;
use crate::distributed::partition_store::MAX_SHUFFLE_PARTITIONS;
use crate::distributed::runtime_filter_codec::MAX_TYPED_BOUND_BYTES;
use crate::distributed::runtime_filter_codec::decode_bounded_key_range;
use crate::distributed::runtime_filter_codec::encode_bounded_key_range;
use crate::memory_pool::MemoryReservation;
use crate::metrics::ExecutionProfileNode;
use crate::planner::PhysicalPlan;

/// Shared committed frame whose backing owner may hold a memory reservation.
/// An incoming encoded RPC frame can expose its body without copying it.
#[derive(Clone)]
pub struct ChunkPayload {
    owner: Arc<dyn AsRef<[u8]> + Send + Sync>,
    offset: usize,
    len: usize,
}

impl ChunkPayload {
    pub(crate) fn from_owner(owner: impl AsRef<[u8]> + Send + Sync + 'static) -> Self {
        let len = owner.as_ref().len();
        Self {
            owner: Arc::new(owner),
            offset: 0,
            len,
        }
    }

    fn from_arc_slice(
        owner: Arc<dyn AsRef<[u8]> + Send + Sync>,
        offset: usize,
        len: usize,
    ) -> Self {
        Self { owner, offset, len }
    }
}

impl From<Vec<u8>> for ChunkPayload {
    fn from(bytes: Vec<u8>) -> Self {
        Self::from_owner(bytes)
    }
}

impl Deref for ChunkPayload {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.owner.as_ref().as_ref()[self.offset..self.offset + self.len]
    }
}

impl std::fmt::Debug for ChunkPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkPayload")
            .field("len", &self.len())
            .finish()
    }
}

struct RedactedGrants<'a>(&'a [goose_vector::WireGrantEntry]);

impl std::fmt::Debug for RedactedGrants<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let prefixes: Vec<std::borrow::Cow<'_, str>> = self
            .0
            .iter()
            .map(goose_vector::WireGrantEntry::redacted_prefix)
            .collect();
        f.debug_struct("Grants")
            .field("count", &self.0.len())
            .field("prefixes", &prefixes)
            .finish()
    }
}

#[derive(Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ObjectStoreShuffleSpec {
    pub shuffle_uri: String,
    pub credentials: Vec<goose_vector::WireGrantEntry>,
}

impl std::fmt::Debug for ObjectStoreShuffleSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectStoreShuffleSpec")
            .field(
                "shuffle_uri",
                &goose_vector::redact_wire_uri(&self.shuffle_uri),
            )
            .field("credentials", &RedactedGrants(&self.credentials))
            .finish()
    }
}

/// Per-bucket shuffle volume reported by a producer worker in `StageResult`.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct BucketStat {
    pub key_ranges: Vec<(u32, KeyRange)>,
    /// Multi-column composite equality key 64-bit hash Bloom summaries, emitted once per
    /// producer stage (aligned with `OutgoingExchange::composite_filter_keys`).
    pub composite_key_blooms: Vec<(Vec<u32>, KeyRange)>,
    /// Reservoir-sampled sort-key tuples emitted once per producer stage when
    /// `OutgoingExchange::sort_sample_exprs` is non-empty.
    pub sort_samples: Vec<Vec<goose_ir::ScalarValue>>,
    pub bucket_id: u16,
    pub rows: u64,
    pub bytes: u64,
    pub digest: u64,
    pub has_null_key: bool,
    pub output: Option<ChunkRun>,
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
    pub(crate) typed_bounds: Option<(goose_ir::ScalarValue, goose_ir::ScalarValue)>,
    pub(crate) typed_bounds_dropped: bool,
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
            typed_bounds: None,
            typed_bounds_dropped: false,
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
            typed_bounds: None,
            typed_bounds_dropped: false,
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
        self.typed_bounds.as_ref()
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
        if !self.typed_bounds_dropped {
            let oversized = match &value {
                goose_ir::ScalarValue::Utf8(s) => s.len() > MAX_TYPED_BOUND_BYTES,
                goose_ir::ScalarValue::Binary(b) => b.len() > MAX_TYPED_BOUND_BYTES,
                _ => false,
            };
            if oversized {
                self.typed_bounds = None;
                self.typed_bounds_dropped = true;
            } else {
                match &mut self.typed_bounds {
                    None => self.typed_bounds = Some((value.clone(), value)),
                    Some((lo, hi)) => {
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
                }
            }
        }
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
    pub(crate) fn from_shared_typed(
        mask: u64,
        words: Vec<u64>,
        typed_bounds: Option<(goose_ir::ScalarValue, goose_ir::ScalarValue)>,
        typed_bounds_dropped: bool,
    ) -> Self {
        Self {
            min: if mask == 0 { i64::MAX } else { 0 },
            max: if mask == 0 { i64::MIN } else { 0 },
            mask,
            is_bloom: true,
            words,
            typed_bounds,
            typed_bounds_dropped,
        }
    }

    /// Returns the blocked Bloom words for a typed scalar or composite key if non-empty and
    /// below the saturation cutoff.
    pub(crate) fn into_bloom_words(self) -> Option<Arc<Vec<u64>>> {
        if self.mask == 0 || self.words.is_empty() || !self.is_bloom {
            return None;
        }
        let len = self.words.len();
        let sum: u64 = self
            .words
            .iter()
            .map(|word| u64::from(word.count_ones()).pow(3))
            .sum();
        (sum * 4 <= len as u64 * 64u64.pow(3) * 3).then(|| Arc::new(self.words))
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
            typed_bounds: None,
            typed_bounds_dropped: false,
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

    pub(super) fn word_count(min: i64, max: i64) -> u64 {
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
        if self.typed_bounds_dropped || other.typed_bounds_dropped {
            self.typed_bounds = None;
            self.typed_bounds_dropped = true;
        } else {
            match (&mut self.typed_bounds, other.typed_bounds.take()) {
                (Some((s_lo, s_hi)), Some((o_lo, o_hi))) => {
                    if s_lo.data_type() != o_lo.data_type() {
                        self.typed_bounds = None;
                        self.typed_bounds_dropped = true;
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
                (None, None) => {}
                _ => {
                    self.typed_bounds = None;
                    self.typed_bounds_dropped = true;
                }
            }
        }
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
            let sum: u64 = self
                .words
                .iter()
                .map(|word| u64::from(word.count_ones()).pow(3))
                .sum();
            sum * 4 <= len as u64 * 64u64.pow(3) * 3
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

/// Immutable contiguous chunks of one completed producer attempt in one virtual bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ChunkRun {
    pub attempt: u64,
    pub fragment: u32,
    pub bucket: u16,
    pub count: u64,
}

/// Bucket IDs are strictly below num_buckets (u16). The final value names the
/// completion record written only after every data chunk has been acknowledged.
pub const COMPLETION_BUCKET: u16 = u16::MAX;

/// Sub-bucket chunk range `(bucket_id, chunk_offset, chunk_stride)` used by AQE skew-split to
/// partition a hot probe bucket's committed frames disjointly across `chunk_stride` workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct SkewChunkSlice {
    pub bucket_id: u16,
    pub chunk_offset: u16,
    pub chunk_stride: u16,
}

/// Assigned virtual buckets, optional skew slices, and pull directory for one incoming
/// `ExchangeSource` on a worker.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct IncomingExchangeSpec {
    pub exchange_id: u64,
    pub total_buckets: u16,
    pub is_broadcast: bool,
    pub assigned_buckets: Vec<u16>,
    pub skew_slices: Vec<SkewChunkSlice>,
    pub committed: Vec<ChunkRun>,
    pub producer_addrs: Vec<String>,
    /// Pre-serialized `ExchangeDirectory` (`P x 8B` per producer) broadcast zero-copy to
    /// consumers for pull-based `ShufflePartitionStore` exchanges.
    pub pull_directory: Option<Arc<[u8]>>,
    /// True when pulling from a concurrently executing producer stage (pipelined-over-pull).
    pub pipelined: bool,
    /// Globally reduced empty/NULL facts for hash-partitioned uncorrelated `LeftMarkIn` builds.
    pub membership_facts: Option<crate::operators::subquery_join::MembershipFacts>,
}

#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct OutgoingExchange {
    /// Columns to summarize during shuffle: `(column_slot, membership_words)`.
    /// `membership_words == 0` tracks only `min`/`max`/presence for range bounds.
    pub filter_keys: Vec<(u32, u32)>,
    /// Multi-column composite equality keys to summarize into 64-bit hash Blooms:
    /// `(column_slots, membership_words)`.
    pub composite_filter_keys: Vec<(Vec<u32>, u32)>,
    /// True when producers must track whether any active row has a NULL hash key 0.
    pub track_null_key: bool,
    /// Optional sort-key expressions to reservoir-sample during shuffle for downstream
    /// sampled range-partitioned global sorting.
    pub sort_sample_exprs: Vec<goose_ir::SortExpr>,
    /// Optional ordered range-partition specification overriding `partitioning` during scatter.
    pub range_partition: Option<Box<crate::distributed::range_sort::RangePartitionSpec>>,
    pub attempt: Option<u64>,
    pub local_target_idx: Option<usize>,
    pub exchange_id: u64,
    pub partitioning: Partitioning,
    pub target_addrs: Vec<String>,
    pub num_buckets: u16,
    pub bucket_owners: Vec<u16>,
    pub wire_compression: crate::ShuffleWireCompression,
    pub stream_overlap: bool,
    pub object_store: Option<ObjectStoreShuffleSpec>,
    /// Optional remote object store used for three-tier reservoir overflow (`Memory -> Local Disk
    /// -> S3 Overflow`) in `ShuffleMode::Auto` on direct-TCP clusters.
    pub overflow_object_store: Option<ObjectStoreShuffleSpec>,
}

impl OutgoingExchange {
    pub(in crate::distributed) fn profile_receiver(&self, bucket: usize) -> Option<u32> {
        if matches!(self.partitioning, Partitioning::Broadcast) {
            None
        } else {
            self.bucket_owners.get(bucket).copied().map(u32::from)
        }
    }
    pub fn for_targets(
        exchange_id: u64,
        partitioning: Partitioning,
        target_addrs: Vec<String>,
        hash_buckets: usize,
        object_store: Option<ObjectStoreShuffleSpec>,
        wire_compression: crate::ShuffleWireCompression,
    ) -> Self {
        let num_targets = target_addrs.len().max(1);
        let num_buckets = match &partitioning {
            Partitioning::Single | Partitioning::Broadcast => 1u16,
            Partitioning::RoundRobin(n) => (*n).min(num_targets).clamp(1, u16::MAX as usize) as u16,
            Partitioning::Hash(_, _) => hash_buckets.clamp(1, u16::MAX as usize) as u16,
        };
        let bucket_owners: Vec<u16> =
            if object_store.is_some() && usize::from(num_buckets) > num_targets {
                // Assign contiguous bucket blocks per consumer so producer flushes emit each
                // consumer's frames back-to-back inside the packed segment for range coalescing.
                let nb = usize::from(num_buckets).max(1);
                (0..num_buckets)
                    .map(|b| ((usize::from(b) * num_targets) / nb) as u16)
                    .collect()
            } else {
                (0..num_buckets)
                    .map(|b| (b as usize % num_targets) as u16)
                    .collect()
            };
        Self {
            filter_keys: Vec::new(),
            composite_filter_keys: Vec::new(),
            track_null_key: false,
            sort_sample_exprs: Vec::new(),
            range_partition: None,
            attempt: None,
            local_target_idx: None,
            exchange_id,
            partitioning,
            target_addrs,
            num_buckets,
            bucket_owners,
            wire_compression,
            stream_overlap: false,
            object_store,
            overflow_object_store: None,
        }
    }
}

#[derive(Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ScanCreditEndpoint {
    pub addr: String,
    pub instance: u64,
}

#[derive(Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct EncodedStageScan {
    pub table_name: String,
    pub schema: Schema,
    pub kind_tag: u8,
    /// Source descriptor, held once for every worker of the stage. A stage frame carries it
    /// after the control message (see `WireMessage::payload_parts`).
    #[rkyv(with = AfterControlMessage)]
    pub payload: Arc<[u8]>,
    pub credentials: Vec<goose_vector::WireGrantEntry>,
}

impl std::fmt::Debug for EncodedStageScan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncodedStageScan")
            .field("table_name", &self.table_name)
            .field("schema", &self.schema)
            .field("kind_tag", &self.kind_tag)
            .field("payload_len", &self.payload.len())
            .field("credentials", &RedactedGrants(&self.credentials))
            .finish()
    }
}

/// Leaves a payload out of the `rkyv` control message of a stage frame, whose sender appends
/// it and whose decoder restores it.
struct AfterControlMessage;

impl rkyv::with::ArchiveWith<Arc<[u8]>> for AfterControlMessage {
    type Archived = ();
    type Resolver = ();

    fn resolve_with(_: &Arc<[u8]>, _: Self::Resolver, out: rkyv::Place<Self::Archived>) {
        out.write(());
    }
}

impl<S: rkyv::rancor::Fallible + ?Sized> rkyv::with::SerializeWith<Arc<[u8]>, S>
    for AfterControlMessage
{
    fn serialize_with(_: &Arc<[u8]>, _: &mut S) -> Result<Self::Resolver, S::Error> {
        Ok(())
    }
}

impl<D: rkyv::rancor::Fallible + ?Sized> rkyv::with::DeserializeWith<(), Arc<[u8]>, D>
    for AfterControlMessage
{
    fn deserialize_with(_: &(), _: &mut D) -> Result<Arc<[u8]>, D::Error> {
        Ok(Arc::default())
    }
}

/// Physical transport lane separating low-latency control messages from stage execution
/// and bulk shuffle data fetches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum RpcLane {
    /// Heartbeats, job open/cancel/clear, dynamic work leases, progress, and runtime filters.
    #[default]
    Control,
    /// Blocking stage execution (`RunStage`, `RunSinkStage`, compaction, coalescing).
    Stage,
    /// Bulk pull-based shuffle partition fetches (`FetchShuffleChunk`).
    Data,
}

/// Rejects bulk data-plane variants inside `rkyv` control frames: `StageResultBatch`,
/// `FetchShuffleChunkReply`, and `FetchShuffleBatchReply` always use their dedicated
/// zero-copy raw framing tags (`RESULT_BATCH_TAG`, `FETCH_SHUFFLE_CHUNK_REPLY_TAG`,
/// `FETCH_SHUFFLE_BATCH_REPLY_TAG`).
struct RejectBulkInRkyv;

impl<T> rkyv::with::ArchiveWith<T> for RejectBulkInRkyv {
    type Archived = ();
    type Resolver = ();

    fn resolve_with(_: &T, _: Self::Resolver, out: rkyv::Place<Self::Archived>) {
        out.write(());
    }
}

impl<T, S> rkyv::with::SerializeWith<T, S> for RejectBulkInRkyv
where
    S: rkyv::rancor::Fallible + ?Sized,
    S::Error: rkyv::rancor::Source,
{
    fn serialize_with(_: &T, _: &mut S) -> Result<Self::Resolver, S::Error> {
        Err(<S::Error as rkyv::rancor::Source>::new(
            goose_ir::rkyv_ext::WireDecodeError(
                "Bulk shuffle data frame must use raw zero-copy framing",
            ),
        ))
    }
}

impl<T, D> rkyv::with::DeserializeWith<(), T, D> for RejectBulkInRkyv
where
    D: rkyv::rancor::Fallible + ?Sized,
    D::Error: rkyv::rancor::Source,
{
    fn deserialize_with(_: &(), _: &mut D) -> Result<T, D::Error> {
        Err(<D::Error as rkyv::rancor::Source>::new(
            goose_ir::rkyv_ext::WireDecodeError(
                "Bulk shuffle data frame must use raw zero-copy framing",
            ),
        ))
    }
}

#[derive(Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum WireMessage {
    Authenticate {
        token: crate::distributed::transport::RpcAuthToken,
    },
    ChargeScanBytes {
        job_id: u64,
        worker: String,
        bytes: u64,
        desired_bytes: u64,
        refund_bytes: u64,
    },
    ScanCreditGranted {
        granted_bytes: u64,
    },
    ShuffleProfile {
        instance_id: u64,
        active_tasks: u32,
        #[rkyv(with = rkyv::with::AsBox)]
        edges: crate::metrics::shuffle::ShuffleProfile,
    },
    OpenJob {
        profile_shuffle: bool,
        job_id: u64,
        #[rkyv(with = rkyv::with::AsBox)]
        scan_credit: Option<(String, ScanCreditEndpoint)>,
        #[rkyv(with = rkyv::with::AsBox)]
        read_limits: goose_vector::ReadLimits,
    },
    CancelJob {
        job_id: u64,
    },
    StageResultBatch {
        #[rkyv(with = RejectBulkInRkyv)]
        bytes: ChunkPayload,
    },
    ResultCredit,
    StopResultStream,
    RunStage {
        stream_results: bool,
        job_id: u64,
        stage_id: u64,
        worker_id: usize,
        num_workers: usize,
        plan: Arc<PhysicalPlan>,
        stage_scans: Vec<EncodedStageScan>,
        outgoing: Option<Box<OutgoingExchange>>,
        #[rkyv(with = rkyv::with::AsBox)]
        incoming_shuffle: Option<ObjectStoreShuffleSpec>,
        /// When non-empty alongside `incoming_shuffle: Some(..)`, restricts object-store reads to
        /// the listed exchange IDs so a stage can mix offloaded and direct-TCP inputs.
        incoming_object_store_exchanges: Vec<u64>,
        incoming_exchanges: Vec<IncomingExchangeSpec>,
        #[rkyv(with = rkyv::with::AsBox)]
        split_policy: Option<StageSplitPolicy>,
        #[rkyv(with = rkyv::with::AsBox)]
        memory_limit_bytes: Option<u64>,
        /// Bounds this attempt of the stage; a recovery attempt may end before the query.
        #[rkyv(with = rkyv::with::AsBox)]
        deadline: goose_vector::QueryDeadline,
        /// The query's own deadline. Shuffle transfers of the stage's output stop with it,
        /// never with an earlier attempt-specific `deadline`.
        #[rkyv(with = rkyv::with::AsBox)]
        query_deadline: goose_vector::QueryDeadline,
        #[rkyv(with = rkyv::with::AsBox)]
        max_scan_bytes: Option<u64>,
        tenant: goose_ir::TenantTag,
        /// Identifies this execution of the fragment to [`Self::CancelAttempt`].
        #[rkyv(with = rkyv::with::AsBox)]
        attempt: Option<u64>,
    },
    StageResult {
        #[rkyv(with = rkyv::with::AsBox)]
        task_path: Option<goose_ir::task_path::Sample>,
        #[rkyv(with = rkyv::with::AsBox)]
        progress: goose_vector::WorkerScanSnapshot,
        batches_bytes: Vec<u8>,
        #[rkyv(with = rkyv::with::AsBox)]
        profile: ExecutionProfileNode,
        peak_memory_bytes: u64,
        #[rkyv(with = rkyv::with::AsBox)]
        effective_memory_limit_bytes: Option<u64>,
        bucket_stats: Vec<BucketStat>,
        /// Compact `P x 8B` byte-offset table emitted by pull-based `ShufflePartitionStore`
        /// producers for zero-copy coordinator directory broadcast.
        #[rkyv(with = rkyv::with::AsBox)]
        partition_table: Option<CompactPartitionTable>,
    },
    ReadStaticProgress {
        job_id: u64,
    },
    StaticProgress {
        #[rkyv(with = rkyv::with::AsBox)]
        sample: goose_vector::WorkerScanSnapshot,
    },
    ClearJob {
        job_id: u64,
    },
    Ack,
    Error {
        code: ErrorCode,
        message: String,
        report: Option<Box<ErrorReport>>,
    },
    Shutdown,
    Ping {
        version: u32,
    },
    PreparePipelineStage {
        job_id: u64,
        stage_id: u64,
        reserve: bool,
        tenant: goose_ir::TenantTag,
        #[rkyv(with = rkyv::with::AsBox)]
        deadline: goose_vector::QueryDeadline,
    },
    PipelineBusy,
    ReadWorkerSlots {
        after: u64,
    },
    WorkerSlots {
        instance_id: u64,
        #[rkyv(with = rkyv::with::AsBox)]
        snapshot: crate::distributed::slots::SlotSnapshot,
    },
    Pong {
        instance_id: u64,
        cpu_cores: u32,
        slot_capacity: u32,
        active_tasks: u32,
    },
    RunSinkStage {
        job_id: u64,
        stage_id: u64,
        worker_id: usize,
        num_workers: usize,
        run_id: String,
        plan: Arc<PhysicalPlan>,
        stage_scans: Vec<EncodedStageScan>,
        sink_credentials: Vec<goose_vector::WireGrantEntry>,
        #[rkyv(with = rkyv::with::AsBox)]
        incoming_shuffle: Option<ObjectStoreShuffleSpec>,
        /// When non-empty alongside `incoming_shuffle: Some(..)`, restricts object-store reads to
        /// the listed exchange IDs so a sink stage can mix offloaded and direct-TCP inputs.
        incoming_object_store_exchanges: Vec<u64>,
        incoming_exchanges: Vec<IncomingExchangeSpec>,
        #[rkyv(with = rkyv::with::AsBox)]
        split_policy: Option<StageSplitPolicy>,
        #[rkyv(with = rkyv::with::AsBox)]
        memory_limit_bytes: Option<u64>,
        #[rkyv(with = rkyv::with::AsBox)]
        deadline: goose_vector::QueryDeadline,
        #[rkyv(with = rkyv::with::AsBox)]
        max_scan_bytes: Option<u64>,
        tenant: goose_ir::TenantTag,
    },
    SinkStageResult {
        #[rkyv(with = rkyv::with::AsBox)]
        task_path: Option<goose_ir::task_path::Sample>,
        #[rkyv(with = rkyv::with::AsBox)]
        progress: goose_vector::WorkerScanSnapshot,
        outcomes_json: Vec<u8>,
        #[rkyv(with = rkyv::with::AsBox)]
        profile: ExecutionProfileNode,
        peak_memory_bytes: u64,
        #[rkyv(with = rkyv::with::AsBox)]
        effective_memory_limit_bytes: Option<u64>,
    },
    RunCompactionTask {
        job_id: u64,
        task_json: Vec<u8>,
    },
    CompactionTaskResult {
        outcome_json: Vec<u8>,
    },
    /// Tier-1 object-store shuffle coalescing task merging a group of committed producer
    /// segments into one coalesced segment without decoding row payloads.
    CoalesceShuffleSegments {
        job_id: u64,
        exchange_id: u64,
        output_attempt: u64,
        output_fragment: u32,
        num_buckets: u16,
        bucket_owners: Vec<u16>,
        input_runs: Vec<ChunkRun>,
        #[rkyv(with = rkyv::with::AsBox)]
        object_store: ObjectStoreShuffleSpec,
        #[rkyv(with = rkyv::with::AsBox)]
        memory_limit_bytes: Option<u64>,
        #[rkyv(with = rkyv::with::AsBox)]
        deadline: goose_vector::QueryDeadline,
    },
    /// Committed chunk runs produced by one Tier-1 object-store shuffle coalescing task.
    CoalescedShuffleResult {
        runs: Vec<ChunkRun>,
    },
    /// Upgrades a freshly authenticated TCP connection to the isolated `RpcLane::Data`
    /// pull-shuffle fetch server, removing it permanently from the control-plane reactor.
    OpenDataChannel,
    /// Confirms the socket has been transferred to the worker's isolated `DataFetchServer`.
    OpenDataChannelAck,
    /// Pull-based byte-range fetch request over `RpcLane::Data`.
    FetchShuffleChunk {
        #[rkyv(with = rkyv::with::AsBox)]
        req: FetchChunkRequest,
    },
    /// Zero-copy vectored chunk response for [`Self::FetchShuffleChunk`].
    FetchShuffleChunkReply {
        #[rkyv(with = RejectBulkInRkyv)]
        resp: FetchChunkResponse,
    },
    /// Batched pull-based byte-range fetch request over `RpcLane::Data` targeting one producer.
    FetchShuffleBatch {
        /// Shared response byte cap across all `reqs` in this batch.
        max_total_bytes: u32,
        /// Stop after the first response whose status is not [`FetchStatus::Eof`].
        stop_on_incomplete: bool,
        reqs: Vec<FetchChunkRequest>,
    },
    /// Zero-copy vectored chunk responses for a processed prefix of [`Self::FetchShuffleBatch`].
    FetchShuffleBatchReply {
        #[rkyv(with = RejectBulkInRkyv)]
        resps: Vec<FetchChunkResponse>,
    },
    /// Guided Self-Scheduling dynamic work-lease request sent over `RpcLane::Control`.
    LeaseWork {
        job_id: u64,
        stage_id: u64,
        worker_id: u32,
    },
    /// Guided Self-Scheduling work-lease reply containing leased split/slice IDs.
    WorkLeaseReply {
        unit_ids: Vec<u32>,
        exhausted: bool,
    },
    /// Stops one execution of a fragment and drops its output, leaving the job and its other
    /// stages untouched. Valid before, during and after the execution.
    CancelAttempt {
        job_id: u64,
        attempt: u64,
    },
    /// Scheduled form of RunCompactionTask. Keep the original wire tag for legacy callers.
    RunCompactionTaskV2 {
        job_id: u64,
        group_id: u64,
        task_json: Vec<u8>,
        tenant: goose_ir::TenantTag,
        deadline: goose_vector::QueryDeadline,
    },
}

impl std::fmt::Debug for WireMessage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Authenticate { token } => f
                .debug_struct("Authenticate")
                .field("token", token)
                .finish(),
            Self::ChargeScanBytes {
                job_id,
                worker,
                bytes,
                desired_bytes,
                refund_bytes,
            } => f
                .debug_struct("ChargeScanBytes")
                .field("job_id", job_id)
                .field("worker", worker)
                .field("bytes", bytes)
                .field("desired_bytes", desired_bytes)
                .field("refund_bytes", refund_bytes)
                .finish(),
            Self::ScanCreditGranted { granted_bytes } => f
                .debug_struct("ScanCreditGranted")
                .field("granted_bytes", granted_bytes)
                .finish(),
            Self::ShuffleProfile {
                instance_id,
                active_tasks,
                edges,
            } => f
                .debug_struct("ShuffleProfile")
                .field("instance_id", instance_id)
                .field("active_tasks", active_tasks)
                .field("edges", edges)
                .finish(),
            Self::OpenJob {
                profile_shuffle,
                job_id,
                scan_credit,
                read_limits,
            } => f
                .debug_struct("OpenJob")
                .field("profile_shuffle", profile_shuffle)
                .field("job_id", job_id)
                .field("scan_credit", scan_credit)
                .field("read_limits", read_limits)
                .finish(),
            Self::CancelJob { job_id } => {
                f.debug_struct("CancelJob").field("job_id", job_id).finish()
            }
            Self::StageResultBatch { bytes } => f
                .debug_struct("StageResultBatch")
                .field("bytes", bytes)
                .finish(),
            Self::ResultCredit => f.write_str("ResultCredit"),
            Self::StopResultStream => f.write_str("StopResultStream"),
            Self::RunStage {
                stream_results,
                job_id,
                stage_id,
                worker_id,
                num_workers,
                plan: _,
                stage_scans,
                outgoing,
                incoming_shuffle,
                incoming_object_store_exchanges,
                incoming_exchanges,
                split_policy,
                memory_limit_bytes,
                deadline,
                query_deadline,
                max_scan_bytes,
                tenant,
                attempt,
            } => f
                .debug_struct("RunStage")
                .field("stream_results", stream_results)
                .field("job_id", job_id)
                .field("stage_id", stage_id)
                .field("worker_id", worker_id)
                .field("num_workers", num_workers)
                .field("stage_scans", stage_scans)
                .field("outgoing", outgoing)
                .field("incoming_shuffle", incoming_shuffle)
                .field(
                    "incoming_object_store_exchanges",
                    incoming_object_store_exchanges,
                )
                .field("incoming_exchanges", incoming_exchanges)
                .field("split_policy", split_policy)
                .field("memory_limit_bytes", memory_limit_bytes)
                .field("deadline", deadline)
                .field("query_deadline", query_deadline)
                .field("max_scan_bytes", max_scan_bytes)
                .field("tenant", tenant)
                .field("attempt", attempt)
                .finish_non_exhaustive(),
            Self::StageResult {
                task_path,
                progress,
                batches_bytes,
                profile: _,
                peak_memory_bytes,
                effective_memory_limit_bytes,
                bucket_stats,
                partition_table,
            } => f
                .debug_struct("StageResult")
                .field("task_path", task_path)
                .field("progress", progress)
                .field("batches_bytes_len", &batches_bytes.len())
                .field("peak_memory_bytes", peak_memory_bytes)
                .field("effective_memory_limit_bytes", effective_memory_limit_bytes)
                .field("bucket_stats_len", &bucket_stats.len())
                .field("has_partition_table", &partition_table.is_some())
                .finish_non_exhaustive(),
            Self::ReadStaticProgress { job_id } => f
                .debug_struct("ReadStaticProgress")
                .field("job_id", job_id)
                .finish(),
            Self::StaticProgress { sample } => f
                .debug_struct("StaticProgress")
                .field("sample", sample)
                .finish(),
            Self::ClearJob { job_id } => {
                f.debug_struct("ClearJob").field("job_id", job_id).finish()
            }
            Self::Ack => f.write_str("Ack"),
            Self::Error {
                code,
                message,
                report,
            } => f
                .debug_struct("Error")
                .field("code", code)
                .field("message", message)
                .field("has_report", &report.is_some())
                .finish(),
            Self::Shutdown => f.write_str("Shutdown"),
            Self::Ping { version } => f.debug_struct("Ping").field("version", version).finish(),
            Self::PreparePipelineStage {
                job_id,
                stage_id,
                reserve,
                tenant,
                deadline,
            } => f
                .debug_struct("PreparePipelineStage")
                .field("job_id", job_id)
                .field("stage_id", stage_id)
                .field("reserve", reserve)
                .field("tenant", tenant)
                .field("deadline", deadline)
                .finish(),
            Self::PipelineBusy => f.write_str("PipelineBusy"),
            Self::ReadWorkerSlots { after } => f
                .debug_struct("ReadWorkerSlots")
                .field("after", after)
                .finish(),
            Self::WorkerSlots {
                instance_id,
                snapshot,
            } => f
                .debug_struct("WorkerSlots")
                .field("instance_id", instance_id)
                .field("snapshot", snapshot)
                .finish(),
            Self::Pong {
                instance_id,
                cpu_cores,
                slot_capacity,
                active_tasks,
            } => f
                .debug_struct("Pong")
                .field("instance_id", instance_id)
                .field("cpu_cores", cpu_cores)
                .field("slot_capacity", slot_capacity)
                .field("active_tasks", active_tasks)
                .finish(),
            Self::RunSinkStage {
                job_id,
                stage_id,
                worker_id,
                num_workers,
                run_id,
                plan: _,
                stage_scans,
                sink_credentials,
                incoming_shuffle,
                incoming_object_store_exchanges,
                incoming_exchanges,
                split_policy,
                memory_limit_bytes,
                deadline,
                max_scan_bytes,
                tenant,
            } => f
                .debug_struct("RunSinkStage")
                .field("job_id", job_id)
                .field("stage_id", stage_id)
                .field("worker_id", worker_id)
                .field("num_workers", num_workers)
                .field("run_id", run_id)
                .field("stage_scans", stage_scans)
                .field("sink_credentials", &RedactedGrants(sink_credentials))
                .field("incoming_shuffle", incoming_shuffle)
                .field(
                    "incoming_object_store_exchanges",
                    incoming_object_store_exchanges,
                )
                .field("incoming_exchanges", incoming_exchanges)
                .field("split_policy", split_policy)
                .field("memory_limit_bytes", memory_limit_bytes)
                .field("deadline", deadline)
                .field("max_scan_bytes", max_scan_bytes)
                .field("tenant", tenant)
                .finish_non_exhaustive(),
            Self::SinkStageResult {
                task_path,
                progress,
                outcomes_json,
                profile: _,
                peak_memory_bytes,
                effective_memory_limit_bytes,
            } => f
                .debug_struct("SinkStageResult")
                .field("task_path", task_path)
                .field("progress", progress)
                .field("outcomes_json_len", &outcomes_json.len())
                .field("peak_memory_bytes", peak_memory_bytes)
                .field("effective_memory_limit_bytes", effective_memory_limit_bytes)
                .finish_non_exhaustive(),
            Self::RunCompactionTask { job_id, task_json }
            | Self::RunCompactionTaskV2 {
                job_id, task_json, ..
            } => f
                .debug_struct("RunCompactionTask")
                .field("job_id", job_id)
                .field("task_json_len", &task_json.len())
                .finish(),
            Self::CompactionTaskResult { outcome_json } => f
                .debug_struct("CompactionTaskResult")
                .field("outcome_json_len", &outcome_json.len())
                .finish(),
            Self::CoalesceShuffleSegments {
                job_id,
                exchange_id,
                output_attempt,
                output_fragment,
                num_buckets,
                bucket_owners,
                input_runs,
                object_store,
                memory_limit_bytes,
                deadline,
            } => f
                .debug_struct("CoalesceShuffleSegments")
                .field("job_id", job_id)
                .field("exchange_id", exchange_id)
                .field("output_attempt", output_attempt)
                .field("output_fragment", output_fragment)
                .field("num_buckets", num_buckets)
                .field("bucket_owners_len", &bucket_owners.len())
                .field("input_runs_len", &input_runs.len())
                .field("object_store", object_store)
                .field("memory_limit_bytes", memory_limit_bytes)
                .field("deadline", deadline)
                .finish(),
            Self::CoalescedShuffleResult { runs } => f
                .debug_struct("CoalescedShuffleResult")
                .field("runs_len", &runs.len())
                .finish(),
            Self::OpenDataChannel => f.write_str("OpenDataChannel"),
            Self::OpenDataChannelAck => f.write_str("OpenDataChannelAck"),
            Self::FetchShuffleChunk { req } => f
                .debug_struct("FetchShuffleChunk")
                .field("req", req)
                .finish(),
            Self::FetchShuffleChunkReply { resp } => f
                .debug_struct("FetchShuffleChunkReply")
                .field("resp", resp)
                .finish(),
            Self::FetchShuffleBatch {
                max_total_bytes,
                stop_on_incomplete,
                reqs,
            } => f
                .debug_struct("FetchShuffleBatch")
                .field("max_total_bytes", max_total_bytes)
                .field("stop_on_incomplete", stop_on_incomplete)
                .field("reqs_len", &reqs.len())
                .finish(),
            Self::FetchShuffleBatchReply { resps } => f
                .debug_struct("FetchShuffleBatchReply")
                .field("resps_len", &resps.len())
                .finish(),
            Self::LeaseWork {
                job_id,
                stage_id,
                worker_id,
            } => f
                .debug_struct("LeaseWork")
                .field("job_id", job_id)
                .field("stage_id", stage_id)
                .field("worker_id", worker_id)
                .finish(),
            Self::WorkLeaseReply {
                unit_ids,
                exhausted,
            } => f
                .debug_struct("WorkLeaseReply")
                .field("unit_ids_len", &unit_ids.len())
                .field("exhausted", exhausted)
                .finish(),
            Self::CancelAttempt { job_id, attempt } => f
                .debug_struct("CancelAttempt")
                .field("job_id", job_id)
                .field("attempt", attempt)
                .finish(),
        }
    }
}

/// Current worker RPC envelope version.
pub const PROTOCOL_VERSION: u32 = 1;

/// Peers must agree on the derived `rkyv` control layout and the stage frame layout. Every
/// control and stage frame ends with this tag.
const WORKER_LAYOUT: [u8; 4] = *b"XARK";

pub(crate) fn incompatible_version(peer: u32) -> DistributedError {
    DistributedError::data_corruption(format!(
        "Incompatible distributed protocol version {peer}, expected {PROTOCOL_VERSION}"
    ))
}

fn validate_tenant(tenant: &mut goose_ir::TenantTag) -> exn::Result<(), DistributedError> {
    *tenant = goose_ir::TenantTag::new(tenant.id(), tenant.weight())
        .map_err(|e| DistributedError::data_corruption(e.to_string()))?;
    Ok(())
}

fn validate_incoming_exchanges(
    specs: &[IncomingExchangeSpec],
) -> exn::Result<(), DistributedError> {
    for spec in specs {
        if spec.skew_slices.iter().any(|s| s.chunk_stride == 0) {
            exn::bail!(DistributedError::data_corruption(
                "Invalid zero skew slice stride"
            ));
        }
        if let Some(facts) = spec.membership_facts
            && facts.right_is_empty
            && facts.right_has_null
        {
            exn::bail!(DistributedError::data_corruption(
                "Invalid membership facts: empty build cannot contain NULL"
            ));
        }
    }
    Ok(())
}

fn validate_outgoing_exchange(out: &OutgoingExchange) -> exn::Result<(), DistributedError> {
    if out.filter_keys.len() > KeyRange::MAX_FILTER_KEYS
        || out.composite_filter_keys.len() > KeyRange::MAX_FILTER_KEYS
    {
        exn::bail!(DistributedError::data_corruption(
            "Too many exchange filter keys"
        ));
    }
    let mut total_words = 0usize;
    for (idx, &(slot, words)) in out.filter_keys.iter().enumerate() {
        if out.filter_keys[..idx].iter().any(|&(seen, _)| seen == slot) {
            exn::bail!(DistributedError::data_corruption(
                "Duplicate exchange filter key"
            ));
        }
        if words != 0 && (!words.is_power_of_two() || words as usize > KeyRange::MAX_WORDS) {
            exn::bail!(DistributedError::data_corruption(
                "Invalid exchange filter capacity"
            ));
        }
        total_words = total_words.saturating_add(words as usize);
        if total_words > KeyRange::MAX_WORDS {
            exn::bail!(DistributedError::data_corruption(
                "Excessive exchange filter capacity"
            ));
        }
    }
    for (idx, (slots, words)) in out.composite_filter_keys.iter().enumerate() {
        if slots.len() < 2
            || slots.len() > KeyRange::MAX_COMPOSITE_KEY_COLS
            || out.composite_filter_keys[..idx]
                .iter()
                .any(|(seen, _)| seen == slots)
        {
            exn::bail!(DistributedError::data_corruption(
                "Invalid composite exchange filter key"
            ));
        }
        if *words != 0 && (!words.is_power_of_two() || *words as usize > KeyRange::MAX_WORDS) {
            exn::bail!(DistributedError::data_corruption(
                "Invalid composite exchange filter capacity"
            ));
        }
        total_words = total_words.saturating_add(*words as usize);
        if total_words > KeyRange::MAX_WORDS {
            exn::bail!(DistributedError::data_corruption(
                "Excessive exchange filter capacity"
            ));
        }
    }
    validate_partitioning(&out.partitioning)?;
    let n = out.target_addrs.len();
    if let Some(local_idx) = out.local_target_idx
        && local_idx >= n
    {
        exn::bail!(DistributedError::data_corruption(
            "Invalid local exchange destination"
        ));
    }
    if out.num_buckets == 0 || out.bucket_owners.len() != usize::from(out.num_buckets) {
        exn::bail!(DistributedError::data_corruption(
            "Invalid outgoing virtual bucket owner table length"
        ));
    }
    if n > 0
        && out
            .bucket_owners
            .iter()
            .any(|&owner| usize::from(owner) >= n)
    {
        exn::bail!(DistributedError::data_corruption(
            "Virtual bucket owner index out of target bounds"
        ));
    }
    if out.sort_sample_exprs.len() > crate::distributed::range_sort::MAX_SORT_SAMPLE_COLS {
        exn::bail!(DistributedError::data_corruption(
            "Too many sort sample expressions"
        ));
    }
    if let Some(rp) = &out.range_partition
        && (rp.exprs.is_empty()
            || rp.exprs.len() > crate::distributed::range_sort::MAX_SORT_SAMPLE_COLS
            || rp.num_partitions == 0
            || rp.num_partitions != out.num_buckets
            || rp.splitters.len() > crate::distributed::range_sort::MAX_RANGE_SPLITTERS
            || rp.splitters.iter().any(|s| s.len() != rp.exprs.len()))
    {
        exn::bail!(DistributedError::data_corruption(
            "Invalid range partition specification"
        ));
    }
    Ok(())
}

fn validate_bucket_stats(stats: &[BucketStat]) -> exn::Result<(), DistributedError> {
    // Each producer summarizes its stage once across all virtual buckets.
    let mut have_summary = false;
    let mut have_composite = false;
    for stat in stats {
        if stat.has_null_key && stat.rows == 0 {
            exn::bail!(DistributedError::data_corruption(
                "Invalid bucket stats: empty bucket cannot contain NULL key"
            ));
        }
        if stat.key_ranges.len() > KeyRange::MAX_FILTER_KEYS
            || (!stat.key_ranges.is_empty() && have_summary)
        {
            exn::bail!(DistributedError::data_corruption(
                "Invalid integer membership range"
            ));
        }
        if !stat.key_ranges.is_empty() {
            have_summary = true;
        }
        if stat.composite_key_blooms.len() > KeyRange::MAX_FILTER_KEYS
            || (!stat.composite_key_blooms.is_empty() && have_composite)
        {
            exn::bail!(DistributedError::data_corruption(
                "Invalid composite membership range"
            ));
        }
        if !stat.composite_key_blooms.is_empty() {
            have_composite = true;
        }
        if stat.sort_samples.len() > crate::distributed::range_sort::MAX_SORT_SAMPLES_PER_WORKER
            || stat
                .sort_samples
                .iter()
                .any(|s| s.len() > crate::distributed::range_sort::MAX_SORT_SAMPLE_COLS)
        {
            exn::bail!(DistributedError::data_corruption(
                "Invalid sort sample payload"
            ));
        }
        let mut total_capacity = 0usize;
        for (idx, (slot, range)) in stat.key_ranges.iter().enumerate() {
            if stat.key_ranges[..idx].iter().any(|(seen, _)| seen == slot) {
                exn::bail!(DistributedError::data_corruption(
                    "Duplicate integer membership key"
                ));
            }
            if range.mask != 0 {
                total_capacity = total_capacity.saturating_add(range.words.len());
                if total_capacity > KeyRange::MAX_WORDS {
                    exn::bail!(DistributedError::data_corruption(
                        "Excessive integer membership range"
                    ));
                }
            }
        }
        for (idx, (slots, range)) in stat.composite_key_blooms.iter().enumerate() {
            if slots.len() < 2
                || slots.len() > KeyRange::MAX_COMPOSITE_KEY_COLS
                || stat.composite_key_blooms[..idx]
                    .iter()
                    .any(|(seen, _)| seen == slots)
            {
                exn::bail!(DistributedError::data_corruption(
                    "Invalid composite membership key"
                ));
            }
            if range.mask != 0 {
                total_capacity = total_capacity.saturating_add(range.words.len());
                if total_capacity > KeyRange::MAX_WORDS {
                    exn::bail!(DistributedError::data_corruption(
                        "Excessive composite membership range"
                    ));
                }
            }
        }
    }
    Ok(())
}

fn validate_split_policy(policy: &StageSplitPolicy) -> exn::Result<(), DistributedError> {
    if let Some(lease) = &policy.work_lease
        && (lease.server_addr.is_empty()
            || lease.total_units == 0
            || lease.initial_units.iter().any(|&u| u >= lease.total_units))
    {
        exn::bail!(DistributedError::data_corruption(
            "Invalid work lease specification"
        ));
    }
    if policy.extended_scan_blooms.len() > KeyRange::MAX_FILTER_KEYS * 2 {
        exn::bail!(DistributedError::data_corruption(
            "Too many extended scan bloom filters"
        ));
    }
    let mut total_words = 0usize;
    for bloom in &policy.extended_scan_blooms {
        if bloom.col_slots.is_empty() || bloom.col_slots.len() > KeyRange::MAX_COMPOSITE_KEY_COLS {
            exn::bail!(DistributedError::data_corruption(
                "Invalid extended scan bloom column slots"
            ));
        }
        if let Some((lo, hi)) = &bloom.utf8_bounds
            && (bloom.col_slots.len() != 1
                || lo.len() > MAX_TYPED_BOUND_BYTES
                || hi.len() > MAX_TYPED_BOUND_BYTES
                || lo > hi)
        {
            exn::bail!(DistributedError::data_corruption(
                "Invalid extended scan UTF-8 bounds"
            ));
        }
        if !bloom.words.is_empty() && !bloom.words.len().is_power_of_two() {
            exn::bail!(DistributedError::data_corruption(
                "Invalid extended scan bloom word count"
            ));
        }
        total_words = total_words.saturating_add(bloom.words.len());
        if total_words > KeyRange::MAX_WORDS {
            exn::bail!(DistributedError::data_corruption(
                "Excessive extended scan bloom memory"
            ));
        }
    }
    Ok(())
}

fn validate_wire_message(msg: &mut WireMessage) -> exn::Result<(), DistributedError> {
    match msg {
        WireMessage::RunCompactionTaskV2 { tenant, .. } => validate_tenant(tenant)?,
        WireMessage::ShuffleProfile { edges, .. } => {
            use crate::metrics::shuffle::HASH_SAMPLE;
            use crate::metrics::shuffle::MAX_PEERS;
            if edges.edges.len() > MAX_PEERS {
                exn::bail!(DistributedError::data_corruption("Too many shuffle edges"));
            }
            let omitted_count = edges.omitted_edges.smallest.len();
            if omitted_count > HASH_SAMPLE
                || (edges.omitted_edges.approximate && omitted_count != HASH_SAMPLE)
            {
                exn::bail!(DistributedError::data_corruption(
                    "Invalid omitted-edge sample"
                ));
            }
        }
        WireMessage::RunStage {
            stream_results,
            plan,
            stage_scans,
            outgoing,
            incoming_exchanges,
            split_policy,
            tenant,
            ..
        } => {
            if *stream_results && outgoing.is_some() {
                exn::bail!(DistributedError::data_corruption(
                    "An exchange producer cannot also stream root results"
                ));
            }
            validate_physical_plan(plan, 0)?;
            for scan in stage_scans {
                validate_schema(&scan.schema)?;
            }
            if let Some(out) = outgoing {
                validate_outgoing_exchange(out)?;
            }
            validate_incoming_exchanges(incoming_exchanges)?;
            if let Some(policy) = split_policy {
                validate_split_policy(policy)?;
            }
            validate_tenant(tenant)?;
        }
        WireMessage::RunSinkStage {
            plan,
            stage_scans,
            incoming_exchanges,
            split_policy,
            tenant,
            ..
        } => {
            validate_physical_plan(plan, 0)?;
            for scan in stage_scans {
                validate_schema(&scan.schema)?;
            }
            validate_incoming_exchanges(incoming_exchanges)?;
            if let Some(policy) = split_policy {
                validate_split_policy(policy)?;
            }
            validate_tenant(tenant)?;
        }
        WireMessage::PreparePipelineStage { tenant, .. } => {
            validate_tenant(tenant)?;
        }
        WireMessage::StageResult {
            profile,
            bucket_stats,
            partition_table,
            ..
        } => {
            validate_profile_node(profile, 0)?;
            validate_bucket_stats(bucket_stats)?;
            if let Some(table) = partition_table
                && table.partition_bytes.len() > MAX_SHUFFLE_PARTITIONS
            {
                exn::bail!(DistributedError::data_corruption(
                    "Compact partition byte table exceeds partition limit"
                ));
            }
        }
        WireMessage::SinkStageResult { profile, .. } => {
            validate_profile_node(profile, 0)?;
        }
        WireMessage::Error {
            code,
            message,
            report: Some(report),
        } => {
            if report.causes.len() > MAX_ERROR_CAUSE_FRAMES {
                exn::bail!(DistributedError::data_corruption(format!(
                    "Wire ErrorReport cause count {} exceeds limit {MAX_ERROR_CAUSE_FRAMES}",
                    report.causes.len()
                )));
            }
            report.code = *code;
            report.category = code.category();
            report.retryable = code.is_retryable();
            report.message = message.clone();
            report.enforce_bounds();
        }
        WireMessage::WorkerSlots { snapshot, .. } => {
            if snapshot.events.len() > crate::distributed::slots::EVENT_HISTORY {
                exn::bail!(DistributedError::data_corruption(
                    "Worker slot history exceeds the event limit"
                ));
            }
        }
        WireMessage::FetchShuffleBatch { reqs, .. } => {
            if reqs.len() > WireMessage::MAX_FETCH_BATCH_REQS {
                exn::bail!(DistributedError::data_corruption(
                    "Fetch shuffle batch request count exceeds limit"
                ));
            }
        }
        WireMessage::ResultCredit | WireMessage::StopResultStream => {
            exn::bail!(DistributedError::data_corruption(
                "Root stream control signal must use 1-byte raw framing"
            ));
        }
        _ => {}
    }
    Ok(())
}

impl WireMessage {
    pub fn ping() -> Self {
        Self::Ping {
            version: PROTOCOL_VERSION,
        }
    }

    pub fn stage_tenant(&self) -> goose_ir::TenantTag {
        match self {
            Self::RunCompactionTaskV2 { tenant, .. }
            | Self::RunStage { tenant, .. }
            | Self::RunSinkStage { tenant, .. } => tenant.clone(),
            _ => goose_ir::TenantTag::default(),
        }
    }

    pub(crate) fn stage_scan_limit(&self) -> Option<u64> {
        match self {
            Self::RunStage { max_scan_bytes, .. } | Self::RunSinkStage { max_scan_bytes, .. } => {
                *max_scan_bytes
            }
            _ => None,
        }
    }

    pub(crate) fn stage_deadline(&self) -> goose_vector::QueryDeadline {
        match self {
            Self::RunCompactionTaskV2 { deadline, .. }
            | Self::PreparePipelineStage { deadline, .. }
            | Self::RunStage { deadline, .. }
            | Self::RunSinkStage { deadline, .. } => *deadline,
            _ => Default::default(),
        }
    }

    /// The deadline of the query a stage belongs to, which outlives a recovery attempt's own.
    pub(crate) fn query_deadline(&self) -> goose_vector::QueryDeadline {
        match self {
            Self::RunStage { query_deadline, .. } => *query_deadline,
            _ => self.stage_deadline(),
        }
    }

    /// Classifies this message into its physical transport lane (`Control`, `Stage`, or `Data`).
    pub fn lane(&self) -> RpcLane {
        match self {
            Self::OpenDataChannel
            | Self::OpenDataChannelAck
            | Self::FetchShuffleChunk { .. }
            | Self::FetchShuffleChunkReply { .. }
            | Self::FetchShuffleBatch { .. }
            | Self::FetchShuffleBatchReply { .. } => RpcLane::Data,
            _ if self.is_blocking_stage_message() => RpcLane::Stage,
            _ => RpcLane::Control,
        }
    }

    /// These leaf handlers can wait for a bulk transfer.
    pub(in crate::distributed) fn transfers_shuffle(&self) -> bool {
        matches!(
            self,
            Self::FetchShuffleChunk { .. } | Self::FetchShuffleBatch { .. }
        )
    }

    /// The job of a pull-shuffle transfer request.
    pub(in crate::distributed) fn transfer_job(&self) -> Option<u64> {
        match self {
            Self::FetchShuffleChunk { req } => Some(req.job_id),
            Self::FetchShuffleBatch { reqs, .. } => reqs.first().map(|r| r.job_id),
            _ => None,
        }
    }

    pub(in crate::distributed) fn drains_job(&self) -> bool {
        matches!(self, Self::CancelJob { .. } | Self::ClearJob { .. })
    }

    pub(in crate::distributed) fn stage_identity(&self) -> Option<(u64, u64)> {
        match self {
            Self::RunCompactionTaskV2 {
                job_id, group_id, ..
            } => Some((*job_id, *group_id)),
            Self::RunCompactionTask { job_id, .. }
            | Self::CoalesceShuffleSegments { job_id, .. } => Some((*job_id, 0)),
            Self::RunStage {
                job_id, stage_id, ..
            }
            | Self::RunSinkStage {
                job_id, stage_id, ..
            } => Some((*job_id, *stage_id)),
            _ => None,
        }
    }

    pub(in crate::distributed) fn is_blocking_stage_message(&self) -> bool {
        self.stage_identity().is_some()
    }

    pub fn error(code: ErrorCode, message: impl Into<String>) -> Self {
        Self::Error {
            code,
            message: message.into(),
            report: None,
        }
    }

    pub fn from_distributed(err: DistributedError) -> Self {
        Self::Error {
            code: err.code,
            message: err.message,
            report: err.report,
        }
    }

    fn stage_scans(&self) -> Option<&[EncodedStageScan]> {
        match self {
            Self::RunStage { stage_scans, .. } | Self::RunSinkStage { stage_scans, .. } => {
                Some(stage_scans)
            }
            _ => None,
        }
    }

    /// Splits this message's frame into bytes built for this send and slices it borrows, so
    /// retained result bytes and the scan payloads shared by a stage's workers are written to
    /// each socket without a copy.
    pub(crate) fn payload_parts(&self) -> (Vec<u8>, Vec<&[u8]>) {
        if let Self::StageResultBatch { bytes } = self {
            let mut header = BufWriter::new();
            header.u8(Self::RESULT_BATCH_TAG);
            header.u32(bytes.len() as u32);
            return (header.buf, vec![bytes]);
        }
        let Some(scans) = self.stage_scans() else {
            return (self.encode(), Vec::new());
        };
        // The transport rejects a frame above its size limit, far below `u32::MAX`.
        let control = encode_rkyv_bytes(self);
        let mut header = BufWriter::new();
        header.u8(Self::STAGE_FRAME_TAG);
        header.u32(PROTOCOL_VERSION);
        header.u32(scans.len() as u32);
        header.u32(control.len() as u32);
        for scan in scans {
            header.u32(scan.payload.len() as u32);
        }
        header.buf.extend_from_slice(&control);
        let shared = scans
            .iter()
            .map(|scan| &*scan.payload)
            .chain([&WORKER_LAYOUT[..]])
            .collect();
        (header.buf, shared)
    }

    /// Single derived `rkyv` control-frame tag (`b'R'`). Bulk data-plane replies keep their
    /// dedicated zero-copy raw tags so `transport::framing` can schedule and scatter-gather
    /// `ChunkPayload` slices without copying.
    const RKYV_FRAME_TAG: u8 = b'R';
    /// `RunStage` and `RunSinkStage`: the control message and, after it, each scan's payload.
    const STAGE_FRAME_TAG: u8 = b'S';
    pub(crate) const RESULT_BATCH_TAG: u8 = 76;
    const RESULT_CREDIT_TAG: u8 = 77;
    const STOP_RESULT_STREAM_TAG: u8 = 78;
    pub(crate) const FETCH_SHUFFLE_CHUNK_REPLY_TAG: u8 = 91;
    pub(crate) const FETCH_SHUFFLE_BATCH_REPLY_TAG: u8 = 95;
    const MAX_FETCH_BATCH_REQS: usize = 256;

    /// Returns `true` when an encoded [`WireMessage`] payload carries a bulk data or stage frame
    /// that should be subject to outbound data-queue backpressure rather than the high-priority
    /// control lane.
    pub fn is_bulk_payload(payload: &[u8]) -> bool {
        matches!(
            payload.first().copied(),
            Some(
                Self::RESULT_BATCH_TAG
                    | Self::FETCH_SHUFFLE_CHUNK_REPLY_TAG
                    | Self::FETCH_SHUFFLE_BATCH_REPLY_TAG
                    | Self::STAGE_FRAME_TAG
            )
        )
    }

    pub(crate) fn decode_owned(
        owner: impl AsRef<[u8]> + Send + Sync + 'static,
    ) -> exn::Result<Self, DistributedError> {
        let payload = owner.as_ref();
        match payload.first().copied() {
            Some(Self::FETCH_SHUFFLE_BATCH_REPLY_TAG) => {
                if payload.len() < 5 {
                    exn::bail!(DistributedError::data_corruption(
                        "Truncated fetch shuffle batch reply header"
                    ));
                }
                let resp_count = u32::from_le_bytes(payload[1..5].try_into().unwrap()) as usize;
                let mut pos = 5usize;
                if resp_count > Self::MAX_FETCH_BATCH_REQS
                    || resp_count > (payload.len() - pos) / 13
                {
                    exn::bail!(DistributedError::data_corruption(
                        "Invalid fetch shuffle batch reply count"
                    ));
                }
                let mut resp_meta = Vec::with_capacity(resp_count);
                for _ in 0..resp_count {
                    resp_meta.push(parse_fetch_resp_spans(payload, &mut pos)?);
                }
                if pos != payload.len() {
                    exn::bail!(DistributedError::data_corruption(
                        "Trailing bytes in fetch shuffle batch reply"
                    ));
                }
                let owner: Arc<dyn AsRef<[u8]> + Send + Sync> = Arc::new(owner);
                let resps = resp_meta
                    .into_iter()
                    .map(|parsed| parsed.materialize(&owner))
                    .collect();
                Ok(Self::FetchShuffleBatchReply { resps })
            }
            Some(Self::FETCH_SHUFFLE_CHUNK_REPLY_TAG) => {
                let mut pos = 1usize;
                let parsed = parse_fetch_resp_spans(payload, &mut pos)?;
                if pos != payload.len() {
                    exn::bail!(DistributedError::data_corruption(
                        "Trailing bytes in fetch shuffle chunk reply"
                    ));
                }
                let owner: Arc<dyn AsRef<[u8]> + Send + Sync> = Arc::new(owner);
                Ok(Self::FetchShuffleChunkReply {
                    resp: parsed.materialize(&owner),
                })
            }
            Some(Self::RESULT_BATCH_TAG) => {
                let mut header = BufReader::new(&payload[1..]);
                let len = header.u32()? as usize;
                if len != header.remaining() {
                    exn::bail!(DistributedError::data_corruption(
                        "Invalid result batch length"
                    ));
                }
                Ok(Self::StageResultBatch {
                    bytes: ChunkPayload::from_arc_slice(Arc::new(owner), 5, len),
                })
            }
            _ => Self::decode(payload),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        match self {
            WireMessage::StageResultBatch { bytes } => {
                let mut w = BufWriter::new();
                w.u8(Self::RESULT_BATCH_TAG);
                w.bytes(bytes);
                return w.buf;
            }
            WireMessage::RunStage { .. } | WireMessage::RunSinkStage { .. } => {
                let (mut frame, shared) = self.payload_parts();
                shared.iter().for_each(|part| frame.extend_from_slice(part));
                return frame;
            }
            WireMessage::ResultCredit => return vec![Self::RESULT_CREDIT_TAG],
            WireMessage::StopResultStream => return vec![Self::STOP_RESULT_STREAM_TAG],
            WireMessage::FetchShuffleChunkReply { resp } => {
                let mut w = BufWriter::new();
                w.u8(Self::FETCH_SHUFFLE_CHUNK_REPLY_TAG);
                write_fetch_chunk_resp(&mut w, resp);
                return w.buf;
            }
            WireMessage::FetchShuffleBatchReply { resps } => {
                let mut w = BufWriter::new();
                w.u8(Self::FETCH_SHUFFLE_BATCH_REPLY_TAG);
                w.write_slice(resps, write_fetch_chunk_resp);
                return w.buf;
            }
            _ => {}
        }

        let version = match self {
            WireMessage::Ping { version } => *version,
            _ => PROTOCOL_VERSION,
        };
        let body = if let WireMessage::Error {
            code,
            message,
            report: Some(report),
        } = self
        {
            let mut bounded = (**report).clone();
            bounded.code = *code;
            bounded.category = code.category();
            bounded.retryable = code.is_retryable();
            bounded.message = message.clone();
            bounded.enforce_bounds();
            let normalized = WireMessage::Error {
                code: *code,
                message: message.clone(),
                report: Some(Box::new(bounded)),
            };
            encode_rkyv_bytes(&normalized)
        } else {
            encode_rkyv_bytes(self)
        };

        let mut out = Vec::with_capacity(1 + 4 + body.len() + 4);
        out.push(Self::RKYV_FRAME_TAG);
        out.extend_from_slice(&version.to_le_bytes());
        out.extend_from_slice(&body);
        out.extend_from_slice(&WORKER_LAYOUT);
        out
    }

    pub fn decode(data: &[u8]) -> exn::Result<Self, DistributedError> {
        let Some(&tag) = data.first() else {
            exn::bail!(DistributedError::data_corruption("EOF reading wire tag"));
        };
        match tag {
            Self::RESULT_BATCH_TAG => {
                let mut r = BufReader::new(&data[1..]);
                let bytes = r.bytes()?.into();
                if r.remaining() != 0 {
                    exn::bail!(DistributedError::data_corruption(
                        "Unexpected bytes after the wire message"
                    ));
                }
                Ok(Self::StageResultBatch { bytes })
            }
            Self::RESULT_CREDIT_TAG => {
                if data.len() != 1 {
                    exn::bail!(DistributedError::data_corruption(
                        "Unexpected bytes after the wire message"
                    ));
                }
                Ok(Self::ResultCredit)
            }
            Self::STOP_RESULT_STREAM_TAG => {
                if data.len() != 1 {
                    exn::bail!(DistributedError::data_corruption(
                        "Unexpected bytes after the wire message"
                    ));
                }
                Ok(Self::StopResultStream)
            }
            Self::FETCH_SHUFFLE_CHUNK_REPLY_TAG => {
                let mut r = BufReader::new(&data[1..]);
                let resp = read_fetch_chunk_resp(&mut r)?;
                if r.remaining() != 0 {
                    exn::bail!(DistributedError::data_corruption(
                        "Unexpected bytes after the wire message"
                    ));
                }
                Ok(Self::FetchShuffleChunkReply { resp })
            }
            Self::FETCH_SHUFFLE_BATCH_REPLY_TAG => {
                let mut r = BufReader::new(&data[1..]);
                let resps = r.read_vec(read_fetch_chunk_resp)?;
                if resps.len() > Self::MAX_FETCH_BATCH_REQS {
                    exn::bail!(DistributedError::data_corruption(
                        "Fetch shuffle batch reply count exceeds limit"
                    ));
                }
                if r.remaining() != 0 {
                    exn::bail!(DistributedError::data_corruption(
                        "Unexpected bytes after the wire message"
                    ));
                }
                Ok(Self::FetchShuffleBatchReply { resps })
            }
            Self::RKYV_FRAME_TAG => {
                if data.len() < 9 {
                    exn::bail!(DistributedError::data_corruption(
                        "Truncated wire frame header or layout trailer"
                    ));
                }
                let version = u32::from_le_bytes(data[1..5].try_into().unwrap());
                let mut msg: WireMessage = decode_rkyv_bytes(strip_layout(&data[5..])?)?;
                if msg.stage_scans().is_some() {
                    exn::bail!(DistributedError::data_corruption(
                        "Stage request must use stage framing"
                    ));
                }
                match &msg {
                    WireMessage::Ping { version: ping_v } => {
                        if *ping_v != version {
                            return Err(incompatible_version(version).into());
                        }
                    }
                    _ => {
                        if version != PROTOCOL_VERSION {
                            return Err(incompatible_version(version).into());
                        }
                    }
                }
                validate_wire_message(&mut msg)?;
                Ok(msg)
            }
            Self::STAGE_FRAME_TAG => {
                let mut msg = decode_stage_frame(strip_layout(&data[1..])?)?;
                validate_wire_message(&mut msg)?;
                Ok(msg)
            }
            t => Err(exn::Exn::new(DistributedError::data_corruption(format!(
                "Incompatible worker layout (unknown wire tag {t}); use matching worker and coordinator versions"
            )))),
        }
    }
}

/// Removes the layout tag that ends a control or stage frame.
fn strip_layout(frame: &[u8]) -> exn::Result<&[u8], DistributedError> {
    match frame.split_last_chunk() {
        Some((body, &WORKER_LAYOUT)) => Ok(body),
        _ => exn::bail!(DistributedError::data_corruption(
            "Incompatible worker layout"
        )),
    }
}

/// Decodes a stage frame after its tag: the protocol version, the scan count, the control
/// message length, each scan payload's length, the control message and the payloads.
fn decode_stage_frame(frame: &[u8]) -> exn::Result<WireMessage, DistributedError> {
    let truncated = || DistributedError::data_corruption("Truncated stage frame");
    let u32_at = |at: usize| {
        let bytes = frame.get(at..)?.first_chunk()?;
        Some(u32::from_le_bytes(*bytes))
    };
    let version = u32_at(0).ok_or_else(truncated)?;
    if version != PROTOCOL_VERSION {
        return Err(incompatible_version(version).into());
    }
    let count = u32_at(4).ok_or_else(truncated)? as usize;
    let control_len = u32_at(8).ok_or_else(truncated)? as usize;
    let lengths_end = count
        .checked_mul(4)
        .and_then(|bytes| bytes.checked_add(12))
        .filter(|&end| end <= frame.len())
        .ok_or_else(truncated)?;
    let (control, mut payloads) = frame[lengths_end..]
        .split_at_checked(control_len)
        .ok_or_else(truncated)?;
    let mut msg: WireMessage = decode_rkyv_bytes(control)?;
    let (WireMessage::RunStage { stage_scans, .. } | WireMessage::RunSinkStage { stage_scans, .. }) =
        &mut msg
    else {
        exn::bail!(DistributedError::data_corruption(
            "Stage frame holds another message"
        ));
    };
    if stage_scans.len() != count {
        exn::bail!(DistributedError::data_corruption(
            "Stage frame payload count does not match its scans"
        ));
    }
    for (idx, scan) in stage_scans.iter_mut().enumerate() {
        let len = u32_at(12 + idx * 4).ok_or_else(truncated)? as usize;
        let (payload, rest) = payloads.split_at_checked(len).ok_or_else(truncated)?;
        scan.payload = payload.into();
        payloads = rest;
    }
    if !payloads.is_empty() {
        exn::bail!(DistributedError::data_corruption(
            "Trailing bytes in stage frame"
        ));
    }
    Ok(msg)
}

struct ParsedFetchResp {
    next_offset: u64,
    status: FetchStatus,
    spans: Vec<(usize, usize)>,
}

impl ParsedFetchResp {
    fn materialize(self, owner: &Arc<dyn AsRef<[u8]> + Send + Sync>) -> FetchChunkResponse {
        FetchChunkResponse {
            chunks: self
                .spans
                .into_iter()
                .map(|(offset, len)| ChunkPayload::from_arc_slice(Arc::clone(owner), offset, len))
                .collect(),
            next_offset: self.next_offset,
            status: self.status,
        }
    }
}

fn parse_fetch_resp_spans(
    payload: &[u8],
    pos: &mut usize,
) -> exn::Result<ParsedFetchResp, DistributedError> {
    if payload.len().saturating_sub(*pos) < 13 {
        exn::bail!(DistributedError::data_corruption(
            "Truncated fetch shuffle reply entry"
        ));
    }
    let next_offset = u64::from_le_bytes(payload[*pos..*pos + 8].try_into().unwrap());
    let status = FetchStatus::from_wire(payload[*pos + 8])?;
    let count = u32::from_le_bytes(payload[*pos + 9..*pos + 13].try_into().unwrap()) as usize;
    *pos += 13;
    if count > (payload.len() - *pos) / 4 {
        exn::bail!(DistributedError::data_corruption(
            "Invalid fetch shuffle reply chunk count"
        ));
    }
    let mut spans = Vec::with_capacity(count);
    for _ in 0..count {
        if payload.len().saturating_sub(*pos) < 4 {
            exn::bail!(DistributedError::data_corruption(
                "Truncated fetch shuffle chunk length"
            ));
        }
        let len = u32::from_le_bytes(payload[*pos..*pos + 4].try_into().unwrap()) as usize;
        *pos += 4;
        if payload.len().saturating_sub(*pos) < len {
            exn::bail!(DistributedError::data_corruption(
                "Invalid fetch shuffle chunk length"
            ));
        }
        spans.push((*pos, len));
        *pos += len;
    }
    Ok(ParsedFetchResp {
        next_offset,
        status,
        spans,
    })
}

fn write_fetch_chunk_resp(w: &mut BufWriter, resp: &FetchChunkResponse) {
    w.u64(resp.next_offset);
    w.u8(resp.status.to_wire());
    w.u32(resp.chunks.len() as u32);
    for chunk in &resp.chunks {
        w.bytes(chunk);
    }
}

fn read_fetch_chunk_resp(
    r: &mut BufReader<'_>,
) -> exn::Result<FetchChunkResponse, DistributedError> {
    let next_offset = r.u64()?;
    let status = FetchStatus::from_wire(r.u8()?)?;
    let count = r.collection_len()?;
    let mut chunks = Vec::with_capacity(count);
    for _ in 0..count {
        chunks.push(ChunkPayload::from(r.bytes()?));
    }
    Ok(FetchChunkResponse {
        chunks,
        next_offset,
        status,
    })
}
