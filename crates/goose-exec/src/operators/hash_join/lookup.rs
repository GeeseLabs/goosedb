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

//! Shared equijoin and correlated-domain lookup. Chains retain original build
//! row IDs so residual predicates and payload gathers see the same row.
mod build;
mod probe;

use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_vector::FlatVector;
use goose_vector::runtime_filter::probe_mask_for_hash;

#[cfg(feature = "test-utils")]
pub use self::build::build_direct;
pub(crate) use self::build::existence_bitset_bytes;
pub use self::build::fill_chunks;
pub use self::build::validity;
pub use self::probe::Probe;
pub(crate) use self::probe::equal_value;
pub(crate) use self::probe::equal_value_with_nulls;
pub(crate) use self::probe::find_salted_u64_first;
use crate::error::ExecError;
use crate::operators::hash_join::hash_u64;
use crate::pool::MorselThreadPool;
use crate::primitives::hash::hash_mix64;
use crate::primitives::key_pack::DomainField;
use crate::primitives::key_pack::NarrowDomain;
use crate::primitives::key_pack::hash_flat_key_columns as hashed;
use crate::primitives::key_pack::hash_wide;
use crate::primitives::key_pack::i64_domain_compatible;
use crate::primitives::key_pack::pack_cross_type_int_probe;
use crate::primitives::key_pack::pack_domain_probe;
use crate::primitives::key_pack::pack_single_u64;

/// Default upper cap on direct-mapped integer bucket table bytes when query memory is unbounded.
pub const DEFAULT_MAX_DIRECT_BYTES: usize = 256 * 1024 * 1024;

/// Decorrelates a 64-bit hash before indexing the local salted directory so keys
/// pre-partitioned by distributed `Exchange(Hash)` on low bits (`h & (W - 1)`) spread
/// uniformly across all local buckets and preserve the 16-bit salted Bloom tag selectivity.
#[inline(always)]
pub fn mix_directory_hash(h: u64) -> u64 {
    ((h ^ (h >> 32)).wrapping_mul(0x9e37_79b9_7f4a_7c15)).rotate_right(32)
}

/// Computes a non-zero 2-distinct-bit 16-bit salted Bloom tag from the high-entropy
/// upper 16 bits of a mixed directory hash `sh`.
///
/// Multiple colliding keys in the same bucket OR their tags into the 16-bit tag slot of
/// the 64-bit directory word, allowing unmatched probes to reject empty buckets and >96%
/// of false collisions via `(dir_tag & probe_tag) != probe_tag` in a single word load.
#[inline(always)]
pub fn salted_tag(sh: u64) -> u16 {
    let hi = (sh >> 48) as u32;
    let b1 = hi & 15;
    let b2 = (b1 + 1 + ((((hi >> 4) & 255) * 15) >> 8)) & 15;
    (1u16 << b1) | (1u16 << b2)
}

/// Resolves the contiguous entry slice `[start, end)` encoded in a non-zero 64-bit directory
/// word (`bits 48..64 = tag`, `bits 16..48 = start`, `bits 0..16 = len` or `u16::MAX` escape).
#[inline(always)]
pub(crate) fn resolve_bucket_range(
    word: u64,
    slot: usize,
    overflow_lens: &[(u32, u32)],
) -> (usize, usize) {
    let start = ((word >> 16) & 0xFFFF_FFFF) as usize;
    let raw_len = (word & 0xFFFF) as u32;
    let len = if raw_len < u16::MAX as u32 {
        raw_len as usize
    } else {
        let idx = overflow_lens
            .binary_search_by_key(&(slot as u32), |&(s, _)| s)
            .expect("overflow bucket length recorded during salted directory build");
        overflow_lens[idx].1 as usize
    };
    (start, start + len)
}

/// Compact zero-padding flat entry for `DomainU64` hashed joins (12 bytes).
#[repr(C, packed(4))]
#[derive(Clone, Copy, Default, Debug)]
pub struct EntryU64 {
    pub key: u64,
    pub row_id: u32,
}

impl EntryU64 {
    #[inline(always)]
    pub(crate) const fn new(key: u64, row_id: u32) -> Self {
        Self { key, row_id }
    }
}

/// Compact zero-padding flat entry for `DomainU128` hashed joins (20 bytes).
#[repr(C, packed(4))]
#[derive(Clone, Copy, Default, Debug)]
pub struct EntryU128 {
    pub key: u128,
    pub row_id: u32,
}

impl EntryU128 {
    #[inline(always)]
    pub(crate) const fn new(key: u128, row_id: u32) -> Self {
        Self { key, row_id }
    }
}

/// Compact zero-padding flat entry for `Generic` hashed joins (12 bytes).
#[repr(C, packed(4))]
#[derive(Clone, Copy, Default, Debug)]
pub struct EntryGeneric {
    pub hash: u64,
    pub row_id: u32,
}

impl EntryGeneric {
    #[inline(always)]
    pub(crate) const fn new(hash: u64, row_id: u32) -> Self {
        Self { hash, row_id }
    }
}

/// Compact power-of-two directory slot count for the 64-bit salted-tag directory.
/// With a 16-bit Bloom tag and contiguous flat bucket entries, 1x next-power-of-two
/// keeps the 64-bit directory at the same L3 footprint as an untagged 2x u32 array
/// while still rejecting >96% of false bucket collisions on a single directory load.
pub(crate) fn salted_bucket_count(rows: usize) -> exn::Result<usize, ExecError> {
    rows.max(16)
        .checked_next_power_of_two()
        .ok_or_else(|| exn::Exn::new(ExecError::overflow("Hash join directory count overflow")))
}

pub(crate) type SaltedU64Info<'a> = (&'a [EntryU64], &'a [u64], &'a [(u32, u32)]);
pub(crate) type SaltedU128Info<'a> = (&'a [EntryU128], &'a [u64], &'a [(u32, u32)]);
pub(crate) type SaltedGenericInfo<'a> = (
    &'a [EntryGeneric],
    &'a [u64],
    &'a [(u32, u32)],
    &'a [FlatVector],
    &'a [bool],
);

/// Chainless 64-bit salted-tag hash directory paired with its contiguous bucket-ordered entries.
pub struct SaltedTable<E> {
    pub(crate) directory: Vec<u64>,
    pub(crate) overflow_lens: Vec<(u32, u32)>,
    pub(crate) entries: Vec<E>,
}

impl<E: Sync> SaltedTable<E> {
    /// Check only colliding buckets. Limit the comparison work on adversarial
    /// skew: an unproven key domain must use the multi-match cursor.
    fn unique_by(&self, equal: impl Fn(&E, &E) -> bool + Sync) -> bool {
        let check_range = |start_slot: usize, end_slot: usize, mut budget: usize| -> bool {
            for slot in start_slot..end_slot {
                let word = self.directory[slot];
                if word == 0 {
                    continue;
                }
                let raw_len = (word & 0xFFFF) as u32;
                if raw_len <= 1 {
                    continue;
                }
                let (start, end) = resolve_bucket_range(word, slot, &self.overflow_lens);
                let bucket = &self.entries[start..end];
                for i in 0..bucket.len() {
                    let first = &bucket[i];
                    for other in &bucket[i + 1..] {
                        let Some(left) = budget.checked_sub(1) else {
                            return false;
                        };
                        budget = left;
                        if equal(first, other) {
                            return false;
                        }
                    }
                }
            }
            true
        };
        let slots = self.directory.len();
        if slots < crate::operators::hash_join::PARALLEL_INIT_MIN_ELEMS {
            return check_range(0, slots, self.entries.len().max(1024));
        }
        let workers = MorselThreadPool::current().num_workers().max(1);
        let chunk = slots.div_ceil(workers).max(1);
        let num_chunks = slots.div_ceil(chunk);
        let non_unique = std::sync::atomic::AtomicBool::new(false);
        MorselThreadPool::current().scope(num_chunks, &|ci| {
            if non_unique.load(std::sync::atomic::Ordering::Relaxed) {
                return;
            }
            let start = ci * chunk;
            let end = (start + chunk).min(slots);
            let budget = self.entries.len().div_ceil(num_chunks).max(1024);
            if !check_range(start, end, budget) {
                non_unique.store(true, std::sync::atomic::Ordering::Relaxed);
            }
        });
        !non_unique.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl<E> SaltedTable<E> {
    fn approx_memory_bytes(&self) -> usize {
        self.directory
            .capacity()
            .saturating_mul(std::mem::size_of::<u64>())
            .saturating_add(
                self.overflow_lens
                    .capacity()
                    .saturating_mul(std::mem::size_of::<(u32, u32)>()),
            )
            .saturating_add(
                self.entries
                    .capacity()
                    .saturating_mul(std::mem::size_of::<E>()),
            )
    }
}

pub(crate) struct IntBitsetView<'a> {
    pub(crate) min: i64,
    pub(crate) span: u64,
    pub(crate) words: &'a Arc<Vec<u64>>,
    pub(crate) null_matches: bool,
}

pub enum Storage {
    All,
    Empty,
    NullOnly,

    Direct {
        min: i64,
        max: i64,
        distinct: usize,
        buckets: Vec<u32>,
        next: Vec<u32>,
    },
    IntBitset {
        min: i64,
        max: i64,
        dt: DataType,
        words: Arc<Vec<u64>>,
        null_matches: bool,
    },
    DomainU64 {
        layout: NarrowDomain,
        table: SaltedTable<EntryU64>,
    },
    DomainU128 {
        fields: Vec<DomainField>,
        table: SaltedTable<EntryU128>,
    },

    Generic {
        table: SaltedTable<EntryGeneric>,
    },
}

pub struct Lookup {
    pub keys: Vec<FlatVector>,
    pub(crate) key_types: Vec<DataType>,
    pub(crate) null_equals_null: Vec<bool>,
    pub storage: Storage,
    pub(crate) rows: usize,
    pub(crate) matchable_rows: usize,
    pub(crate) unique_single_int: OnceLock<bool>,
}

#[derive(Default)]
pub struct KeyScratch {
    narrow: Vec<u64>,
    wide: Vec<u128>,
}

impl KeyScratch {
    pub fn buffers(&mut self) -> (&mut Vec<u64>, &mut Vec<u128>) {
        (&mut self.narrow, &mut self.wide)
    }
}

pub(crate) enum LookupUse<'a> {
    Rows(&'a [bool]),
    /// Only contains() is used. No caller needs a matching row ID.
    Exists,
}

impl Lookup {
    fn probe_types_compatible(&self, len: usize, probe_type: impl Fn(usize) -> DataType) -> bool {
        let exact =
            len == self.key_types.len() && (0..len).all(|i| probe_type(i) == self.key_types[i]);
        exact
            || match &self.storage {
                Storage::IntBitset { dt, .. } => {
                    len == 1 && i64_domain_compatible(&probe_type(0), dt)
                }
                Storage::Direct { .. } | Storage::DomainU64 { .. } | Storage::DomainU128 { .. } => {
                    len == self.key_types.len()
                        && (0..len)
                            .all(|i| i64_domain_compatible(&probe_type(i), &self.key_types[i]))
                }
                Storage::Generic { .. } => {
                    len == self.key_types.len()
                        && (0..len).all(|i| {
                            let pt = probe_type(i);
                            let bt = &self.key_types[i];
                            pt == *bt || (pt.is_numeric() && bt.is_numeric())
                        })
                }
                Storage::NullOnly => len == 1,
                Storage::All | Storage::Empty => false,
            }
    }

    /// Drops retained raw build key vectors when probing with `probe_types` never
    /// reads `self.keys` (`Storage::Empty`, or `Direct`/`DomainU64`/`DomainU128`
    /// with compatible probe types). Callers must invoke this only after any
    /// runtime-filter construction on this table has finished.
    pub fn release_redundant_keys(&mut self, probe_types: &[DataType]) -> bool {
        if self.keys.is_empty() {
            return false;
        }
        let safe = match &self.storage {
            Storage::Empty | Storage::NullOnly | Storage::IntBitset { .. } => true,
            Storage::All | Storage::Generic { .. } => false,
            Storage::Direct { .. } | Storage::DomainU64 { .. } | Storage::DomainU128 { .. } => {
                self.probe_types_compatible(probe_types.len(), |i| probe_types[i].clone())
            }
        };
        if !safe {
            return false;
        }
        self.keys.clear();
        self.keys.shrink_to_fit();
        true
    }

    pub(crate) fn matchable_rows(&self) -> usize {
        self.matchable_rows
    }

    pub(crate) fn is_null_safe_key(&self, idx: usize) -> bool {
        self.null_equals_null.get(idx) == Some(&true)
    }

    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    pub(crate) fn from_int_bitset(
        min: i64,
        max: i64,
        dt: DataType,
        words: Arc<Vec<u64>>,
        rows: usize,
        null_matches: bool,
    ) -> Self {
        Self {
            keys: Vec::new(),
            key_types: vec![dt.clone()],
            null_equals_null: if null_matches { vec![true] } else { Vec::new() },
            storage: Storage::IntBitset {
                min,
                max,
                dt,
                words,
                null_matches,
            },
            rows,
            matchable_rows: 0,
            unique_single_int: OnceLock::new(),
        }
    }

    pub(crate) fn null_only_existence(dt: DataType, rows: usize) -> Self {
        Self {
            keys: Vec::new(),
            key_types: vec![dt],
            null_equals_null: vec![true],
            storage: Storage::NullOnly,
            rows,
            matchable_rows: rows,
            unique_single_int: OnceLock::new(),
        }
    }

    pub(crate) fn empty_existence(rows: usize) -> Self {
        Self {
            keys: Vec::new(),
            key_types: Vec::new(),
            null_equals_null: Vec::new(),
            storage: Storage::Empty,
            rows,
            matchable_rows: 0,
            unique_single_int: OnceLock::new(),
        }
    }

    pub fn is_empty_storage(&self) -> bool {
        matches!(self.storage, Storage::Empty)
    }

    pub fn is_null_only(&self) -> bool {
        matches!(self.storage, Storage::NullOnly)
    }

    pub fn int_bitset_info(&self) -> Option<(i64, u64, &[u64], DataType)> {
        match &self.storage {
            Storage::IntBitset {
                min,
                max,
                dt,
                words,
                ..
            } => Some((*min, min.abs_diff(*max), words.as_slice(), dt.clone())),
            _ => None,
        }
    }

    pub(crate) fn int_bitset_null_matches(&self) -> bool {
        matches!(
            self.storage,
            Storage::IntBitset {
                null_matches: true,
                ..
            }
        )
    }

    pub(crate) fn int_bitset_words(&self) -> Option<IntBitsetView<'_>> {
        match &self.storage {
            Storage::IntBitset {
                min,
                max,
                words,
                null_matches,
                ..
            } => Some(IntBitsetView {
                min: *min,
                span: min.abs_diff(*max),
                words,
                null_matches: *null_matches,
            }),
            _ => None,
        }
    }

    pub(crate) fn int_bitset_rf(&self) -> Option<(i64, i64, &DataType, &Arc<Vec<u64>>)> {
        match &self.storage {
            Storage::IntBitset {
                min,
                max,
                dt,
                words,
                null_matches: false,
            } => Some((*min, *max, dt, words)),
            _ => None,
        }
    }

    pub fn unique_direct_info(&self) -> Option<(u64, &[u32], DataType)> {
        match &self.storage {
            Storage::Direct {
                min, buckets, next, ..
            } if next.is_empty() => {
                Some((*min as u64, buckets.as_slice(), self.key_types[0].clone()))
            }
            _ => None,
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn has_direct_links(&self) -> bool {
        matches!(&self.storage, Storage::Direct { next, .. } if !next.is_empty())
    }

    /// O(1) structural check for single-integer lookup layouts whose key uniqueness can
    /// be verified on demand via [`Self::unique_integer_type`].
    pub fn single_integer_type(&self) -> Option<DataType> {
        match &self.storage {
            Storage::Direct { .. }
            | Storage::DomainU64 {
                layout: NarrowDomain::SingleInt,
                ..
            } => Some(self.key_types[0].clone()),
            _ => None,
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn unique_single_int_checked(&self) -> bool {
        self.unique_single_int.get().is_some()
    }

    /// Only matchable keys contribute. Compare packed keys directly and
    /// verify hash collisions in the original typed domain for generic keys.
    /// This does not trigger the deferred aggregate-key selection cache.
    pub(crate) fn has_duplicate_keys(&self) -> bool {
        match &self.storage {
            Storage::Empty => false,
            Storage::NullOnly | Storage::All => self.matchable_rows > 1,
            Storage::Direct { next, .. } => !next.is_empty(),
            Storage::IntBitset {
                words,
                null_matches,
                ..
            } => {
                self.matchable_rows
                    > words.iter().map(|w| w.count_ones() as usize).sum::<usize>()
                        + usize::from(*null_matches)
            }
            Storage::DomainU64 { table, .. } => !table.unique_by(|a, b| a.key == b.key),
            Storage::DomainU128 { table, .. } => !table.unique_by(|a, b| a.key == b.key),
            Storage::Generic { table } => !table.unique_by(|a, b| {
                a.hash == b.hash
                    && self.keys.iter().enumerate().all(|(i, k)| {
                        equal_value_with_nulls(
                            k,
                            a.row_id as usize,
                            k,
                            b.row_id as usize,
                            self.is_null_safe_key(i),
                        )
                    })
            }),
        }
    }

    /// Prove uniqueness of matching integer keys. Hash collisions do not imply
    /// duplicate keys; abandon this optional proof if comparisons exceed O(rows).
    pub fn unique_integer_type(&self) -> Option<DataType> {
        let dt = self.single_integer_type()?;
        if let Storage::Direct { next, .. } = &self.storage {
            return next.is_empty().then_some(dt);
        }
        let unique = *self.unique_single_int.get_or_init(|| {
            let Storage::DomainU64 {
                layout: NarrowDomain::SingleInt,
                table,
            } = &self.storage
            else {
                return false;
            };
            table.unique_by(|a, b| a.key == b.key)
        });
        unique.then_some(dt)
    }

    pub(crate) fn salted_u64_info(&self) -> Option<SaltedU64Info<'_>> {
        match &self.storage {
            Storage::DomainU64 { table, .. } => Some((
                table.entries.as_slice(),
                table.directory.as_slice(),
                table.overflow_lens.as_slice(),
            )),
            _ => None,
        }
    }

    pub(crate) fn salted_u128_info(&self) -> Option<SaltedU128Info<'_>> {
        match &self.storage {
            Storage::DomainU128 { table, .. } => Some((
                table.entries.as_slice(),
                table.directory.as_slice(),
                table.overflow_lens.as_slice(),
            )),
            _ => None,
        }
    }

    pub(crate) fn salted_generic_info(&self) -> Option<SaltedGenericInfo<'_>> {
        match &self.storage {
            Storage::Generic { table } => Some((
                table.entries.as_slice(),
                table.directory.as_slice(),
                table.overflow_lens.as_slice(),
                self.keys.as_slice(),
                self.null_equals_null.as_slice(),
            )),
            _ => None,
        }
    }

    /// Number of composite-key entries stored in the salted directory (`0` for non-salted
    /// or single-key layouts).
    pub(crate) fn composite_salted_entry_count(&self) -> usize {
        if self.key_types.len() < 2 {
            return 0;
        }
        match &self.storage {
            Storage::DomainU64 { table, .. } => table.entries.len(),
            Storage::DomainU128 { table, .. } => table.entries.len(),
            Storage::Generic { table } => table.entries.len(),
            _ => 0,
        }
    }

    /// Populates a 64-bit split-block Bloom word slice directly from the contiguous salted
    /// entry array without re-evaluating build key expressions or re-hashing generic keys.
    pub(crate) fn fill_composite_bloom(
        &self,
        words: &mut [u64],
        mask: usize,
        seed: u64,
        drivers: usize,
    ) -> bool {
        let n = self.composite_salted_entry_count();
        if n == 0 || words.is_empty() {
            return false;
        }
        let workers = MorselThreadPool::effective_workers(n, 16, drivers);

        macro_rules! fill_entries {
            ($slice:expr, $raw_hash:expr) => {{
                let slice = $slice;
                let raw_hash = $raw_hash;
                if workers <= 1 {
                    for e in slice {
                        let mh = hash_mix64(raw_hash(e), seed);
                        let idx = (mh as usize) & mask;
                        words[idx] |= probe_mask_for_hash(mh.rotate_right(32));
                    }
                } else {
                    let atomics = AtomicU64::from_mut_slice(words);
                    let chunk = slice.len().div_ceil(workers);
                    MorselThreadPool::current().scope(workers, &|w| {
                        let start = (w * chunk).min(slice.len());
                        let end = (start + chunk).min(slice.len());
                        for e in &slice[start..end] {
                            let mh = hash_mix64(raw_hash(e), seed);
                            let idx = (mh as usize) & mask;
                            let bits = probe_mask_for_hash(mh.rotate_right(32));
                            let slot = &atomics[idx];
                            if (slot.load(Ordering::Relaxed) & bits) != bits {
                                slot.fetch_or(bits, Ordering::Relaxed);
                            }
                        }
                    });
                }
            }};
        }

        match &self.storage {
            Storage::DomainU64 { table, .. } => {
                fill_entries!(table.entries.as_slice(), |e: &EntryU64| hash_u64(e.key));
                true
            }
            Storage::DomainU128 { table, .. } => {
                fill_entries!(table.entries.as_slice(), |e: &EntryU128| hash_wide(e.key));
                true
            }
            Storage::Generic { table } => {
                fill_entries!(table.entries.as_slice(), |e: &EntryGeneric| e.hash);
                true
            }
            _ => false,
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn salted_directory(&self) -> &[u64] {
        match &self.storage {
            Storage::DomainU64 { table, .. } => &table.directory,
            Storage::DomainU128 { table, .. } => &table.directory,
            Storage::Generic { table } => &table.directory,
            _ => &[],
        }
    }

    pub fn is_direct_int(&self) -> bool {
        matches!(self.storage, Storage::Direct { .. })
    }

    pub fn is_unique_direct(&self) -> bool {
        self.unique_direct_info().is_some()
    }

    pub(crate) fn is_all_null_single_int(&self) -> bool {
        self.key_types.len() == 1 && matches!(self.storage, Storage::Empty)
    }

    pub fn approx_memory_bytes(&self) -> usize {
        let mut seen = goose_ir::hash::TableSet::default();
        let mut keys_bytes = self.null_equals_null.capacity();
        let mut visit = |id: usize, bytes: usize| {
            if seen.insert(id) {
                keys_bytes = keys_bytes.saturating_add(bytes);
            }
        };
        for key in &self.keys {
            key.visit_allocations(&mut visit);
        }
        let storage_bytes = match &self.storage {
            Storage::All | Storage::Empty | Storage::NullOnly => 0,
            Storage::Direct { buckets, next, .. } => buckets
                .capacity()
                .saturating_mul(std::mem::size_of::<u32>())
                .saturating_add(next.capacity().saturating_mul(std::mem::size_of::<u32>())),
            Storage::IntBitset { words, .. } => {
                words.capacity().saturating_mul(std::mem::size_of::<u64>())
            }
            Storage::DomainU64 { table, .. } => table.approx_memory_bytes(),
            Storage::DomainU128 { table, .. } => table.approx_memory_bytes(),
            Storage::Generic { table } => table.approx_memory_bytes(),
        };
        keys_bytes.saturating_add(storage_bytes)
    }

    pub fn direct_domain(&self) -> Option<(i64, i64, usize)> {
        match self.storage {
            Storage::Direct {
                min, max, distinct, ..
            } => Some((min, max, distinct)),
            _ => None,
        }
    }

    pub fn probe<'a>(
        &'a self,
        keys: &'a [FlatVector],
        rows: usize,
        scratch: (&'a mut Vec<u64>, &'a mut Vec<u128>),
    ) -> Probe<'a> {
        let mut compatible = self.probe_types_compatible(keys.len(), |i| keys[i].data_type());
        let mut probe_valid = validity(keys, &self.null_equals_null);
        if let (false, Storage::IntBitset { dt, .. }, [key]) = (compatible, &self.storage, keys) {
            // The bitset keeps no build keys, so map the probe into the build domain.
            scratch.0.resize(rows, 0);
            probe_valid = pack_cross_type_int_probe(key, dt, scratch.0, probe_valid);
            compatible = true;
        } else if compatible {
            match &self.storage {
                Storage::All | Storage::Empty | Storage::NullOnly => {}
                Storage::Direct { .. }
                | Storage::IntBitset { .. }
                | Storage::DomainU64 {
                    layout: NarrowDomain::SingleInt,
                    ..
                } => {
                    scratch.0.resize(rows, 0);
                    pack_single_u64(&keys[0], 0, scratch.0);
                }
                Storage::DomainU64 {
                    layout: NarrowDomain::Integer(fields),
                    ..
                } => {
                    scratch.0.resize(rows, 0);
                    probe_valid = pack_domain_probe(keys, fields, scratch.0, probe_valid);
                }
                Storage::DomainU128 { fields, .. } => {
                    scratch.1.resize(rows, 0);
                    probe_valid = pack_domain_probe(keys, fields, scratch.1, probe_valid);
                }
                Storage::Generic { .. } => {
                    scratch.0.resize(rows, 0);
                    hashed(keys, 0, scratch.0);
                }
            }
        }
        Probe {
            index: self,
            keys,
            narrow: scratch.0,
            wide: scratch.1,
            compatible,
            valid: probe_valid,
        }
    }
}
