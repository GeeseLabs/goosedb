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

use goose_vector::Bitmap;
use goose_vector::FlatVector;

use crate::operators::hash_join::EMPTY_BUCKET;
use crate::operators::hash_join::hash_u64;
use crate::operators::hash_join::lookup::EntryU64;
use crate::operators::hash_join::lookup::Lookup;
use crate::operators::hash_join::lookup::Storage;
use crate::operators::hash_join::lookup::mix_directory_hash;
use crate::operators::hash_join::lookup::resolve_bucket_range;
use crate::operators::hash_join::lookup::salted_tag;
use crate::operators::hash_join::lookup_pack::hash_wide;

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

    pub(crate) fn hashed_u128_slices(&self) -> Option<(&[u128], Option<&Bitmap>)> {
        if self.compatible && matches!(self.index.storage, Storage::DomainU128 { .. }) {
            Some((self.wide, self.valid.as_ref()))
        } else {
            None
        }
    }

    pub(crate) fn hashed_generic_slices(&self) -> Option<(&[u64], &[FlatVector], Option<&Bitmap>)> {
        if self.compatible && matches!(self.index.storage, Storage::Generic { .. }) {
            Some((self.narrow, self.keys, self.valid.as_ref()))
        } else {
            None
        }
    }

    pub fn visit(&self, row: usize, mut visit: impl FnMut(u32) -> bool) {
        let index = self.index;
        if matches!(index.storage, Storage::Empty) {
            return;
        }
        if matches!(index.storage, Storage::NullOnly) {
            if self.keys[0].is_null(row) {
                let _ = visit(0);
            }
            return;
        }
        if let Storage::IntBitset {
            min,
            max,
            words,
            null_matches,
            ..
        } = &index.storage
        {
            if self.keys[0].is_null(row) {
                if *null_matches {
                    let _ = visit(0);
                }
                return;
            }
            if self.valid.as_ref().is_some_and(|v| !v.is_set(row)) {
                return;
            }
            let offset = self.narrow[row].wrapping_sub(*min as u64);
            if offset <= min.abs_diff(*max)
                && (words[(offset >> 6) as usize] & (1u64 << (offset & 63))) != 0
            {
                let _ = visit(0);
            }
            return;
        }
        if self.valid.as_ref().is_some_and(|v| !v.is_set(row)) {
            return;
        }
        let equal = |br: usize| {
            debug_assert_eq!(
                self.keys.len(),
                index.keys.len(),
                "Lookup::keys required for Generic/All/incompatible probe fallback"
            );
            self.keys
                .iter()
                .zip(&index.keys)
                .enumerate()
                .all(|(idx, (p, b))| {
                    equal_value_with_nulls(p, row, b, br, index.is_null_safe_key(idx))
                })
        };
        if !self.compatible {
            debug_assert!(
                !matches!(index.storage, Storage::IntBitset { .. }),
                "integer bitset probes are packed into the build domain"
            );
            for br in 0..index.rows {
                if equal(br) && !visit(br as u32) {
                    break;
                }
            }
            return;
        }
        if matches!(index.storage, Storage::All) {
            for br in 0..index.rows {
                if equal(br) && !visit(br as u32) {
                    break;
                }
            }
            return;
        }
        if let Storage::IntBitset { .. } = &index.storage {
            unreachable!("handled before generic lookup")
        }
        match &index.storage {
            Storage::Direct {
                min, buckets, next, ..
            } => {
                let offset = self.narrow[row].wrapping_sub(*min as u64);
                if offset < buckets.len() as u64 {
                    let head = buckets[offset as usize];
                    if head != EMPTY_BUCKET && visit(head) && !next.is_empty() {
                        let mut cur = next[head as usize];
                        while cur != EMPTY_BUCKET && visit(cur) {
                            cur = next[cur as usize];
                        }
                    }
                }
            }
            Storage::DomainU64 { table, .. } => {
                let k = self.narrow[row];
                let sh = mix_directory_hash(hash_u64(k));
                let slot = sh as usize & (table.directory.len() - 1);
                let word = table.directory[slot];
                let tag = salted_tag(sh);
                if ((word >> 48) as u16 & tag) != tag {
                    return;
                }
                let (start, end) = resolve_bucket_range(word, slot, &table.overflow_lens);
                for entry in &table.entries[start..end] {
                    if entry.key == k && !visit(entry.row_id) {
                        break;
                    }
                }
            }
            Storage::DomainU128 { table, .. } => {
                let k = self.wide[row];
                let sh = mix_directory_hash(hash_wide(k));
                let slot = sh as usize & (table.directory.len() - 1);
                let word = table.directory[slot];
                let tag = salted_tag(sh);
                if ((word >> 48) as u16 & tag) != tag {
                    return;
                }
                let (start, end) = resolve_bucket_range(word, slot, &table.overflow_lens);
                for entry in &table.entries[start..end] {
                    if entry.key == k && !visit(entry.row_id) {
                        break;
                    }
                }
            }
            Storage::Generic { table } => {
                let h = self.narrow[row];
                let sh = mix_directory_hash(h);
                let slot = sh as usize & (table.directory.len() - 1);
                let word = table.directory[slot];
                let tag = salted_tag(sh);
                if ((word >> 48) as u16 & tag) != tag {
                    return;
                }
                let (start, end) = resolve_bucket_range(word, slot, &table.overflow_lens);
                for entry in &table.entries[start..end] {
                    if entry.hash == h && equal(entry.row_id as usize) && !visit(entry.row_id) {
                        break;
                    }
                }
            }
            Storage::All | Storage::Empty | Storage::NullOnly | Storage::IntBitset { .. } => {
                unreachable!()
            }
        }
    }
    pub fn contains(&self, row: usize) -> bool {
        let mut found = false;
        self.visit(row, |_| {
            found = true;
            false
        });
        found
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
