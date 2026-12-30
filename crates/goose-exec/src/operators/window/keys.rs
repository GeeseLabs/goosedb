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

use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::Vector;

use crate::operators::ordering::column_comparator;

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

fn groups_single_int<T: Copy>(
    rows: Vec<u32>,
    values: &[T],
    nulls: Option<&Bitmap>,
    to_u64: impl Fn(T) -> u64,
) -> (Vec<u32>, Vec<usize>) {
    let init_cap = (rows.len() / 16).clamp(64, 4_096);
    let mut map = goose_ir::hash::TableMap::<u64, u32>::with_capacity_and_hasher(
        init_cap,
        Default::default(),
    );
    let mut null_gid: Option<u32> = None;
    let mut counts = Vec::<u32>::with_capacity(init_cap);
    let mut ids = Vec::with_capacity(rows.len());
    match nulls {
        Some(bm) if !bm.all_set() => {
            for &row in &rows {
                let r = row as usize;
                let id = if !bm.is_set(r) {
                    match null_gid {
                        Some(id) => id,
                        None => {
                            let id = counts.len() as u32;
                            counts.push(0);
                            null_gid = Some(id);
                            id
                        }
                    }
                } else {
                    let key = to_u64(values[r]);
                    *map.entry(key).or_insert_with(|| {
                        let id = counts.len() as u32;
                        counts.push(0);
                        id
                    })
                };
                counts[id as usize] += 1;
                ids.push(id);
            }
        }
        _ => {
            for &row in &rows {
                let key = to_u64(values[row as usize]);
                let id = *map.entry(key).or_insert_with(|| {
                    let id = counts.len() as u32;
                    counts.push(0);
                    id
                });
                counts[id as usize] += 1;
                ids.push(id);
            }
        }
    }
    drop(map);
    scatter_by_ids(rows, ids, counts)
}

/// Rows of each SQL partition occupy a contiguous span. Collision chains use
/// representative input rows, independently of the final scatter positions.
/// When `hashes` is empty on a single fixed-width integer key, groups directly
/// by integer value without a global hash array.
pub fn groups(rows: Vec<u32>, hashes: &[u64], keys: &[FlatVector]) -> (Vec<u32>, Vec<usize>) {
    if keys.is_empty() {
        let n = rows.len();
        return (rows, vec![0, n]);
    }
    if let [single] = keys {
        goose_vector::for_each_ord_int_flat!(
            single,
            |values, nulls| {
                return groups_single_int(rows, values.as_slice(), nulls.as_ref(), |v| {
                    i128::from(v) as u64
                });
            },
            {}
        );
    }
    const EMPTY: u32 = u32::MAX;
    let key_vecs: Vec<Vector> = keys.iter().map(|key| Vector::Flat(key.clone())).collect();
    let comparisons: Vec<_> = keys
        .iter()
        .map(|key| column_comparator(key, true, true))
        .collect();
    let equal = |a: u32, b: u32| {
        comparisons
            .iter()
            .all(|compare| compare(a as usize, b as usize).is_eq())
    };
    let mut heads = goose_ir::hash::TableMap::<u64, u32>::default();
    let mut groups = Vec::<(u32, u32, u32)>::new();
    let mut ids = Vec::with_capacity(rows.len());
    for &row in &rows {
        let hash = if let Some(&h) = hashes.get(row as usize) {
            h
        } else {
            goose_function::hash_key_row(&key_vecs, row as usize)
        };
        let head = heads.get(&hash).copied().unwrap_or(EMPTY);
        let mut current = head;
        let id = loop {
            if current == EMPTY {
                let id = groups.len() as u32;
                groups.push((row, head, 0));
                heads.insert(hash, id);
                break id;
            }
            let idx = current as usize;
            if equal(groups[idx].0, row) {
                break current;
            }
            current = groups[idx].1;
        };
        groups[id as usize].2 += 1;
        ids.push(id);
    }
    drop(heads);
    let counts = groups.into_iter().map(|(_, _, count)| count).collect();
    scatter_by_ids(rows, ids, counts)
}
