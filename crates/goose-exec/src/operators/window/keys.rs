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

//! Partition grouping for `WindowExec`, backed by `primitives::key_pack::PackedLayout` and
//! `primitives::open_addr`.

use std::convert::Infallible;
use std::sync::Arc;

use goose_ir::DataType;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::Vector;

use crate::operators::hash_agg::table::KeyColReader;
use crate::operators::ordering::column_comparator;
use crate::primitives::key_pack::PackedLayout;
use crate::primitives::key_pack::PackedWord;
use crate::primitives::key_pack::U192;
use crate::primitives::key_pack::hash_key_columns;
use crate::primitives::open_addr::EMPTY_SLOT;
use crate::primitives::open_addr::LoadFactor;
use crate::primitives::open_addr::MIN_TABLE_SLOTS;
use crate::primitives::open_addr::OpenAddrTable;
use crate::primitives::open_addr::ProbeInput;
use crate::primitives::open_addr::grow_slots;
use crate::primitives::open_addr::probe_slot;

const TILE: usize = 64;

fn scatter_by_ids(rows: Vec<u32>, ids: Vec<u32>, counts: Vec<u32>) -> (Vec<u32>, Vec<usize>) {
    let mut offsets = Vec::with_capacity(counts.len() + 1);
    offsets.push(0);
    for count in counts {
        offsets.push(offsets.last().unwrap() + count as usize);
    }
    let mut cursor = offsets[..offsets.len() - 1].to_vec();
    let mut grouped = vec![0u32; rows.len()];
    for (row, id) in rows.into_iter().zip(ids) {
        let slot = &mut cursor[id as usize];
        grouped[*slot] = row;
        *slot += 1;
    }
    (grouped, offsets)
}

pub(crate) fn is_single_int(keys: &[FlatVector]) -> bool {
    matches!(keys, [single] if goose_vector::for_each_ord_int_flat!(single, |_, _| true, false))
}

fn groups_packed<K: PackedWord>(
    rows: Vec<u32>,
    keys: &[FlatVector],
    layout: &PackedLayout,
) -> (Vec<u32>, Vec<usize>) {
    let readers: Vec<KeyColReader<'_>> = keys.iter().map(KeyColReader::from_flat).collect();
    let init_slots = (rows.len() / 16).clamp(MIN_TABLE_SLOTS, 4_096);
    let empty_specs = Arc::new(Vec::new());
    let mut table = OpenAddrTable::<K>::with_accumulators(init_slots, &empty_specs, 0);
    let mut counts = Vec::<u32>::with_capacity(init_slots / 2);
    let mut ids = Vec::with_capacity(rows.len());
    let mut packed = [K::default(); TILE];
    let mut hashes = [0u64; TILE];
    let mut tile_gids = [0u32; TILE];

    for chunk in rows.chunks(TILE) {
        let len = chunk.len();
        let valid_mask = if readers.len() == 1 {
            let reader = &readers[0];
            let mut mask = 0u64;
            let mut any_null = false;
            for (i, &row) in chunk.iter().enumerate() {
                match reader.word(row as usize) {
                    Some(bits) => {
                        let word = K::shifted(bits, 0);
                        packed[i] = word;
                        hashes[i] = word.hash();
                        mask |= 1u64 << i;
                    }
                    None => {
                        packed[i] = K::default();
                        hashes[i] = 0;
                        any_null = true;
                    }
                }
            }
            any_null.then_some(mask)
        } else {
            for (i, &row) in chunk.iter().enumerate() {
                let r = row as usize;
                let mut word = K::default();
                for (reader, &field) in readers.iter().zip(&layout.fields) {
                    word |= match reader.word(r) {
                        Some(bits) => K::shifted(bits, field.offset),
                        None => K::shifted(1, field.null_bit.expect("nullable packed field")),
                    };
                }
                packed[i] = word;
                hashes[i] = word.hash();
            }
            None
        };

        let _ = table.probe_groups(
            ProbeInput {
                keys: &packed[..len],
                hashes: &hashes[..len],
                valid_mask,
            },
            &mut tile_gids[..len],
            |_, _| Ok::<(), Infallible>(()),
        );
        if table.num_groups() > counts.len() {
            counts.resize(table.num_groups(), 0);
        }
        for &gid in &tile_gids[..len] {
            counts[gid as usize] += 1;
        }
        ids.extend_from_slice(&tile_gids[..len]);
    }
    drop(table);
    scatter_by_ids(rows, ids, counts)
}

/// Rows of each SQL partition occupy a contiguous span. Fixed-width `1..=8` column keys
/// up to 192 bits pack directly into `OpenAddrTable` (`u64` / `u128` / `U192`);
/// variable-width keys fall back to flat linear probing over representative input rows.
pub fn groups(rows: Vec<u32>, hashes: &[u64], keys: &[FlatVector]) -> (Vec<u32>, Vec<usize>) {
    if keys.is_empty() {
        let n = rows.len();
        return (rows, vec![0, n]);
    }
    let key_types: Vec<DataType> = keys.iter().map(FlatVector::data_type).collect();
    let non_null: Vec<bool> = keys
        .iter()
        .map(|k| k.nulls().is_none_or(Bitmap::all_set))
        .collect();
    if let Some(layout) = PackedLayout::fixed(&key_types, &non_null) {
        return if layout.bits <= 64 {
            groups_packed::<u64>(rows, keys, &layout)
        } else if layout.bits <= 128 {
            groups_packed::<u128>(rows, keys, &layout)
        } else {
            groups_packed::<U192>(rows, keys, &layout)
        };
    }

    let key_vecs: Vec<Vector> = keys.iter().map(|key| Vector::Flat(key.clone())).collect();
    let total_rows = keys[0].len();
    let computed_hashes = if hashes.is_empty() && rows.len().saturating_mul(4) >= total_rows {
        let mut h = vec![0u64; total_rows];
        hash_key_columns(&key_vecs, &mut h);
        h
    } else {
        Vec::new()
    };
    let hash_slice = if !hashes.is_empty() {
        hashes
    } else {
        &computed_hashes
    };

    let comparisons: Vec<_> = keys
        .iter()
        .map(|key| column_comparator(key, true, true))
        .collect();
    let equal = |a: u32, b: u32| {
        comparisons
            .iter()
            .all(|compare| compare(a as usize, b as usize).is_eq())
    };

    let init_slots = LoadFactor::SevenTenths.slots_for((rows.len() / 16).clamp(16, 4_096));
    let mut slots = vec![EMPTY_SLOT; init_slots];
    let mut group_rows = Vec::<u32>::new();
    let mut group_hashes = Vec::<u64>::new();
    let mut counts = Vec::<u32>::new();
    let mut ids = Vec::with_capacity(rows.len());
    for &row in &rows {
        let hash = if let Some(&h) = hash_slice.get(row as usize) {
            h
        } else {
            goose_function::hash_key_row(&key_vecs, row as usize)
        };
        let mut pos = probe_slot(&slots, hash, |g| {
            g == EMPTY_SLOT
                || (group_hashes[g as usize] == hash && equal(group_rows[g as usize], row))
        });
        let id = if slots[pos] != EMPTY_SLOT {
            slots[pos]
        } else {
            if group_rows.len() >= LoadFactor::SevenTenths.limit(slots.len()) {
                grow_slots(
                    &mut slots,
                    MIN_TABLE_SLOTS,
                    EMPTY_SLOT,
                    |g| g == EMPTY_SLOT,
                    |g| group_hashes[g as usize],
                    None,
                )
                .expect("unbounded window partition slot capacity overflow");
                pos = probe_slot(&slots, hash, |g| g == EMPTY_SLOT);
            }
            let id = group_rows.len() as u32;
            slots[pos] = id;
            group_rows.push(row);
            group_hashes.push(hash);
            counts.push(0);
            id
        };
        counts[id as usize] += 1;
        ids.push(id);
    }
    drop(slots);
    scatter_by_ids(rows, ids, counts)
}
