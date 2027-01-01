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

//! Vectorized hash-join lookup probe cursors and typed key equality.

use std::cell::Cell;

use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;

use crate::operators::hash_join::EMPTY_BUCKET;
use crate::operators::hash_join::NULL_ROW_SENTINEL;
use crate::operators::hash_join::filter::CompositeBloomFilter;
use crate::operators::hash_join::hash_u64;
use crate::operators::hash_join::lookup::EntryGeneric;
use crate::operators::hash_join::lookup::EntryU64;
use crate::operators::hash_join::lookup::EntryU128;
use crate::operators::hash_join::lookup::Lookup;
use crate::operators::hash_join::lookup::SaltedTable;
use crate::operators::hash_join::lookup::Storage;
use crate::operators::hash_join::lookup::mix_directory_hash;
use crate::operators::hash_join::lookup::resolve_bucket_range;
use crate::operators::hash_join::lookup::salted_tag;
use crate::primitives::key_pack::NarrowDomain;
use crate::primitives::key_pack::hash_wide;

/// A morsel binds a dictionary and publishes Bloom counts once on drop.
pub(crate) struct BoundProbe<'a> {
    keys: BoundKeys<'a>,
    bloom: Option<&'a CompositeBloomFilter>,
    seen: Cell<u64>,
    passed: Cell<u64>,
}

enum BoundKeys<'a> {
    Batch(Probe<'a>, Option<&'a DictionaryVector>),
    Registers(&'a Lookup),
}

impl Drop for BoundProbe<'_> {
    fn drop(&mut self) {
        if let Some(bloom) = self.bloom {
            bloom.record_batch(self.seen.get(), self.passed.get());
        }
    }
}

impl<'a> BoundProbe<'a> {
    pub(crate) fn new(
        probe: Probe<'a>,
        dictionary: Option<&'a DictionaryVector>,
        bloom: Option<&'a CompositeBloomFilter>,
    ) -> Self {
        Self {
            bloom: bloom.filter(|b| probe.compatible && !b.is_bypassed()),
            keys: BoundKeys::Batch(probe, dictionary),
            seen: Cell::new(0),
            passed: Cell::new(0),
        }
    }

    pub(crate) fn registers(index: &'a Lookup, bloom: Option<&'a CompositeBloomFilter>) -> Self {
        Self {
            bloom: bloom.filter(|b| !b.is_bypassed()),
            keys: BoundKeys::Registers(index),
            seen: Cell::new(0),
            passed: Cell::new(0),
        }
    }

    /// Reject impossible composite matches before the directory lookup.
    /// Publish selectivity once per morsel, including outer and anti probes.
    #[inline]
    fn passes_bloom(&self, hash: u64) -> bool {
        let Some(bloom) = self.bloom else {
            return true;
        };
        self.seen.set(self.seen.get() + 1);
        let hit = bloom.might_contain_hash(hash);
        self.passed.set(self.passed.get() + u64::from(hit));
        hit
    }

    pub(crate) fn null_key(&self, row: usize) -> bool {
        let BoundKeys::Batch(probe, None) = &self.keys else {
            unreachable!("unary NOT IN key");
        };
        probe.keys[0].is_null(row)
    }

    pub(crate) fn cursor(&self, row: usize) -> MatchCursor<'_> {
        let BoundKeys::Batch(probe, dictionary) = &self.keys else {
            unreachable!("unbound input");
        };
        let row = if let Some(dict) = dictionary {
            if dict.nulls.as_ref().is_some_and(|valid| !valid.is_set(row)) {
                return MatchCursor::default();
            }
            dict.indices[row] as usize
        } else {
            row
        };
        if self.bloom.is_some() {
            if probe.valid.as_ref().is_some_and(|b| !b.is_set(row)) {
                return MatchCursor::default();
            }
            let hash = match probe.index.storage {
                Storage::DomainU64 { .. } => hash_u64(probe.narrow[row]),
                Storage::DomainU128 { .. } => hash_wide(probe.wide[row]),
                Storage::Generic { .. } => probe.narrow[row],
                _ => return probe.cursor(row),
            };
            if !self.passes_bloom(hash) {
                return MatchCursor::default();
            }
        }
        probe.cursor(row)
    }

    /// Use the build domain for a composite that depends on a preceding
    /// gather. Constant fields still constrain the key despite occupying
    /// no bits. Every member must be non-null and within its own domain.
    #[inline]
    pub(crate) fn packed(
        &self,
        parts: impl ExactSizeIterator<Item = Option<u64>>,
    ) -> MatchCursor<'_> {
        let BoundKeys::Registers(index) = self.keys else {
            unreachable!("register input");
        };
        let fields = match &index.storage {
            Storage::DomainU64 {
                layout: NarrowDomain::Integer(fields),
                ..
            }
            | Storage::DomainU128 { fields, .. } => fields,
            _ => unreachable!("packed key layout"),
        };
        debug_assert_eq!(parts.len(), fields.len());
        let mut key = 0u128;
        for (part, field) in parts.zip(fields) {
            let Some(word) = part else {
                return MatchCursor::default();
            };
            let delta = word.wrapping_sub(field.min as u64);
            if delta > field.span {
                return MatchCursor::default();
            }
            if field.span != 0 {
                key |= u128::from(delta) << field.shift;
            }
        }
        if let Storage::DomainU128 { table, .. } = &index.storage {
            if self.passes_bloom(hash_wide(key)) {
                return MatchCursor::wide(table, key);
            }
        } else if self.passes_bloom(hash_u64(key as u64)) {
            return MatchCursor::word(index, key as u64);
        }
        MatchCursor::default()
    }

    /// Bind both field bounds and the salted directory once per tile.
    /// A field above a full-width predecessor has shift 64 but must
    /// still match its constant before it contributes zero bits.
    #[inline]
    pub(crate) fn pair_lookup(&self) -> Option<impl Fn(u64, u64) -> u32 + '_> {
        let BoundKeys::Registers(index) = self.keys else {
            return None;
        };
        let Storage::DomainU64 {
            layout: NarrowDomain::Integer(fields),
            table,
        } = &index.storage
        else {
            return None;
        };
        let [a, b] = fields.as_slice() else {
            return None;
        };
        Some(move |left: u64, right: u64| {
            let x = left.wrapping_sub(a.min as u64);
            let y = right.wrapping_sub(b.min as u64);
            if x > a.span || y > b.span {
                return EMPTY_BUCKET;
            }
            let key = x.wrapping_shl(a.shift) | y.wrapping_shl(b.shift);
            if !self.passes_bloom(hash_u64(key)) {
                return EMPTY_BUCKET;
            }
            find_salted_u64_first(key, &table.entries, &table.directory, &table.overflow_lens)
                .unwrap_or(EMPTY_BUCKET)
        })
    }

    #[inline]
    pub(crate) fn first(&self, row: usize) -> u32 {
        // A non-expanding integer probe can read the bucket directly.
        // Avoid constructing a resumable cursor for every lane.
        if let BoundKeys::Batch(probe, None) = &self.keys
            && probe.compatible
            && let Storage::DomainU64 { table, .. } = &probe.index.storage
        {
            if probe.valid.as_ref().is_some_and(|v| !v.is_set(row)) {
                return NULL_ROW_SENTINEL;
            }
            let key = probe.narrow[row];
            if !self.passes_bloom(hash_u64(key)) {
                return NULL_ROW_SENTINEL;
            }
            return find_salted_u64_first(
                key,
                &table.entries,
                &table.directory,
                &table.overflow_lens,
            )
            .unwrap_or(NULL_ROW_SENTINEL);
        }
        self.cursor(row).next().unwrap_or(NULL_ROW_SENTINEL)
    }
}

pub struct Probe<'a> {
    pub(crate) index: &'a Lookup,
    pub(crate) keys: &'a [FlatVector],
    pub(crate) narrow: &'a [u64],
    pub(crate) wide: &'a [u128],
    pub(crate) compatible: bool,
    pub(crate) valid: Option<Bitmap>,
}

impl Probe<'_> {
    pub fn hashed_u64_slices(&self) -> Option<(&[u64], Option<&Bitmap>)> {
        if self.compatible && matches!(self.index.storage, Storage::DomainU64 { .. }) {
            Some((self.narrow, self.valid.as_ref()))
        } else {
            None
        }
    }

    #[inline]
    fn equal(&self, row: usize, br: usize) -> bool {
        debug_assert_eq!(self.keys.len(), self.index.keys.len());
        self.keys
            .iter()
            .zip(&self.index.keys)
            .enumerate()
            .all(|(idx, (p, b))| {
                equal_value_with_nulls(p, row, b, br, self.index.is_null_safe_key(idx))
            })
    }

    /// A resumable walk in exactly the same order as `visit`. No hash,
    /// validity check or prefix tag needs to be repeated on resumption.
    #[inline]
    pub fn cursor(&self, row: usize) -> MatchCursor<'_> {
        let index = self.index;
        match &index.storage {
            Storage::Empty => return MatchCursor::default(),
            Storage::NullOnly => {
                return MatchCursor::rows(0..usize::from(self.keys[0].is_null(row)));
            }
            Storage::IntBitset {
                min,
                max,
                words,
                null_matches,
                ..
            } => {
                let found = if self.keys[0].is_null(row) {
                    *null_matches
                } else {
                    let offset = self.narrow[row].wrapping_sub(*min as u64);
                    self.valid.as_ref().is_none_or(|v| v.is_set(row))
                        && offset <= min.abs_diff(*max)
                        && words[(offset >> 6) as usize] & (1u64 << (offset & 63)) != 0
                };
                return MatchCursor::rows(0..usize::from(found));
            }
            _ => {}
        }
        if self.valid.as_ref().is_some_and(|v| !v.is_set(row)) {
            return MatchCursor::default();
        }
        if !self.compatible || matches!(index.storage, Storage::All) {
            return MatchCursor {
                range: 0..index.rows,
                source: Bucket::Scan { probe: self, row },
            };
        }
        match &index.storage {
            Storage::Direct { .. } | Storage::DomainU64 { .. } => {
                MatchCursor::word(index, self.narrow[row])
            }
            Storage::DomainU128 { table, .. } => MatchCursor::wide(table, self.wide[row]),
            Storage::Generic { table } => {
                let hash = self.narrow[row];
                MatchCursor {
                    range: bucket(table, hash),
                    source: Bucket::Generic {
                        entries: &table.entries,
                        hash,
                        probe: self,
                        row,
                    },
                }
            }
            Storage::Empty | Storage::NullOnly | Storage::All | Storage::IntBitset { .. } => {
                unreachable!()
            }
        }
    }

    pub fn visit(&self, row: usize, mut visit: impl FnMut(u32) -> bool) {
        for id in self.cursor(row) {
            if !visit(id) {
                break;
            }
        }
    }

    pub fn contains(&self, row: usize) -> bool {
        self.cursor(row).next().is_some()
    }
}

enum Bucket<'a> {
    Rows,
    Scan {
        probe: &'a Probe<'a>,
        row: usize,
    },
    Links(&'a [u32]),
    Narrow {
        entries: &'a [EntryU64],
        key: u64,
    },
    Wide {
        entries: &'a [EntryU128],
        key: u128,
    },
    Generic {
        entries: &'a [EntryGeneric],
        hash: u64,
        probe: &'a Probe<'a>,
        row: usize,
    },
}

/// The range always points to the next unread candidate. Direct tables
/// use `range.start` as the head of a chain terminated by `EMPTY_BUCKET`.
pub struct MatchCursor<'a> {
    range: std::ops::Range<usize>,
    source: Bucket<'a>,
}

impl Default for MatchCursor<'_> {
    fn default() -> Self {
        Self::rows(0..0)
    }
}

#[inline]
fn bucket<E>(table: &SaltedTable<E>, hash: u64) -> std::ops::Range<usize> {
    let sh = mix_directory_hash(hash);
    let slot = sh as usize & (table.directory.len() - 1);
    let word = table.directory[slot];
    let tag = salted_tag(sh);
    if ((word >> 48) as u16 & tag) != tag {
        return 0..0;
    }
    let (start, end) = resolve_bucket_range(word, slot, &table.overflow_lens);
    start..end
}

impl<'a> MatchCursor<'a> {
    #[inline]
    pub(crate) fn rows(range: std::ops::Range<usize>) -> Self {
        Self {
            range,
            source: Bucket::Rows,
        }
    }

    #[inline]
    fn wide(table: &'a SaltedTable<EntryU128>, key: u128) -> Self {
        Self {
            range: bucket(table, hash_wide(key)),
            source: Bucket::Wide {
                entries: &table.entries,
                key,
            },
        }
    }

    /// Probe a narrow domain without materializing an array of keys.
    #[inline]
    pub(crate) fn word(index: &'a Lookup, key: u64) -> Self {
        match &index.storage {
            Storage::Direct {
                min, buckets, next, ..
            } => {
                let offset = key.wrapping_sub(*min as u64);
                let head = if offset < buckets.len() as u64 {
                    buckets[offset as usize]
                } else {
                    EMPTY_BUCKET
                };
                Self {
                    range: head as usize..EMPTY_BUCKET as usize,
                    source: Bucket::Links(next),
                }
            }
            Storage::DomainU64 { table, .. } => Self {
                range: bucket(table, hash_u64(key)),
                source: Bucket::Narrow {
                    entries: &table.entries,
                    key,
                },
            },
            _ => unreachable!("narrow lookup domain"),
        }
    }
}

impl Iterator for MatchCursor<'_> {
    type Item = u32;

    #[inline]
    fn next(&mut self) -> Option<u32> {
        match self.source {
            Bucket::Rows => self.range.next().map(|i| i as u32),
            Bucket::Links(next) => {
                let id = self.range.start as u32;
                if id == EMPTY_BUCKET {
                    return None;
                }
                self.range.start = if next.is_empty() {
                    EMPTY_BUCKET
                } else {
                    next[id as usize]
                } as usize;
                Some(id)
            }
            Bucket::Scan { probe, row } => self
                .range
                .find(|&id| probe.equal(row, id))
                .map(|id| id as u32),
            Bucket::Narrow { entries, key } => self.range.find_map(|i| {
                let e = &entries[i];
                (e.key == key).then_some(e.row_id)
            }),
            Bucket::Wide { entries, key } => self.range.find_map(|i| {
                let e = &entries[i];
                (e.key == key).then_some(e.row_id)
            }),
            Bucket::Generic {
                entries,
                hash,
                probe,
                row,
            } => self.range.find_map(|i| {
                let e = &entries[i];
                (e.hash == hash && probe.equal(row, e.row_id as usize)).then_some(e.row_id)
            }),
        }
    }
}

/// Returns the first matching build row ID for `key` in a chainless salted `u64` directory.
#[inline]
pub(crate) fn find_salted_u64_first(
    key: u64,
    entries: &[EntryU64],
    directory: &[u64],
    overflow: &[(u32, u32)],
) -> Option<u32> {
    let sh = mix_directory_hash(hash_u64(key));
    let slot = sh as usize & (directory.len() - 1);
    let word = directory[slot];
    let tag = salted_tag(sh);
    if ((word >> 48) as u16 & tag) != tag {
        return None;
    }
    let (start, end) = resolve_bucket_range(word, slot, overflow);
    for entry in &entries[start..end] {
        if entry.key == key {
            return Some(entry.row_id);
        }
    }
    None
}

pub(crate) fn equal_value(p: &FlatVector, i: usize, b: &FlatVector, j: usize) -> bool {
    equal_value_with_nulls(p, i, b, j, false)
}

pub(crate) fn equal_value_with_nulls(
    p: &FlatVector,
    i: usize,
    b: &FlatVector,
    j: usize,
    null_equals_null: bool,
) -> bool {
    use FlatVector::*;
    if p.is_null(i) || b.is_null(j) {
        return null_equals_null && p.is_null(i) && b.is_null(j);
    }
    match (p, b) {
        (Int8 { values: a, .. }, Int8 { values: b, .. }) => a[i] == b[j],
        (Int16 { values: a, .. }, Int16 { values: b, .. }) => a[i] == b[j],
        (UInt8 { values: a, .. }, UInt8 { values: b, .. }) => a[i] == b[j],
        (UInt16 { values: a, .. }, UInt16 { values: b, .. }) => a[i] == b[j],
        (UInt32 { values: a, .. }, UInt32 { values: b, .. }) => a[i] == b[j],
        (UInt64 { values: a, .. }, UInt64 { values: b, .. }) => a[i] == b[j],
        (Int32 { values: a, .. }, Int32 { values: b, .. })
        | (Date32 { values: a, .. }, Date32 { values: b, .. }) => a[i] == b[j],
        (Int64 { values: a, .. }, Int64 { values: b, .. })
        | (TimestampMicros { values: a, .. }, TimestampMicros { values: b, .. }) => a[i] == b[j],
        (
            Decimal128 {
                values: a,
                scale: s,
                ..
            },
            Decimal128 {
                values: b,
                scale: t,
                ..
            },
        ) => {
            if s == t {
                a[i] == b[j]
            } else {
                goose_ir::decimal::compare(a[i], *s, b[j], *t).is_eq()
            }
        }
        (Float64 { values: a, .. }, Float64 { values: b, .. }) => {
            goose_ir::types::OrderedF64(a[i]) == goose_ir::types::OrderedF64(b[j])
        }
        (Float32 { values: a, .. }, Float32 { values: b, .. }) => {
            goose_ir::types::OrderedF32(a[i]) == goose_ir::types::OrderedF32(b[j])
        }
        (Boolean { values: a, .. }, Boolean { values: b, .. }) => a.is_set(i) == b.is_set(j),
        (
            Utf8 {
                views: a,
                buffers: av,
                ..
            },
            Utf8 {
                views: b,
                buffers: bv,
                ..
            },
        ) => a[i].eq_view(&b[j], av, bv),
        (
            Binary {
                views: a,
                buffers: av,
                ..
            },
            Binary {
                views: b,
                buffers: bv,
                ..
            },
        ) => a[i].0.eq_view(&b[j].0, av, bv),
        (
            Variant {
                slices: a,
                arena: arena_a,
                ..
            },
            Variant {
                slices: b,
                arena: arena_b,
                ..
            },
        ) => a[i].as_variant(arena_a.as_slice()) == b[j].as_variant(arena_b.as_slice()),
        _ => p
            .get_scalar(i)
            .sql_partial_cmp(&b.get_scalar(j))
            .is_some_and(|o| o.is_eq()),
    }
}
