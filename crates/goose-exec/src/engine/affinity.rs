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

//! Stage-local bounded-load rendezvous placement for immutable scan ranges.
use std::sync::Arc;

use goose_ir::hash::hash_u64;
use goose_vector::IoMorsel;

use crate::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

pub fn path_hash(path: &str) -> u64 {
    goose_ir::hash::hash_bytes(path.as_bytes())
}

pub(crate) fn object_key(object: &str, range: u64) -> u64 {
    hash_u64(path_hash(object) ^ hash_u64(range))
}

pub fn key(split: &IoMorsel, subdivide: bool) -> Option<u64> {
    let (object, range) = split.locality_key()?;
    let unit = object_key(object, range);
    if let IoMorsel::Custom(m) = split
        && subdivide
    {
        return Some(hash_u64(unit ^ m.locality_offset()));
    }
    Some(unit)
}

pub(crate) struct Placements {
    ranges: Vec<(u64, u128)>,
    subdivide: bool,
    _charge: MemoryReservation,
}

impl Placements {
    pub(crate) fn owned_files(
        files: &[(&str, u64)],
        ring: &[u64],
        shard: usize,
        shared_cache: bool,
        pool: Option<Arc<MemoryPool>>,
    ) -> exn::Result<Vec<bool>, ExecError> {
        let mut charge = MemoryReservation::new(pool, "Scan affinity");
        charge.try_resize(
            files
                .len()
                .saturating_mul(size_of::<(u64, u128)>())
                .saturating_add(ring.len().saturating_mul(size_of::<u128>())),
        )?;
        let mut ranges: Vec<(u64, u128)> = files
            .iter()
            .map(|&(name, size)| (object_key(name, 0), u128::from(size.max(1))))
            .collect();
        ranges.sort_unstable_by_key(|&(key, _)| key);
        ranges.dedup_by(|next, first| {
            if next.0 != first.0 {
                return false;
            }
            first.1 += next.1;
            true
        });
        assign(&mut ranges, ring, shared_cache);
        ranges.sort_unstable_by_key(|&(key, _)| key);
        let owned = files
            .iter()
            .map(|&(name, _)| {
                let key = object_key(name, 0);
                let idx = ranges
                    .binary_search_by_key(&key, |&(k, _)| k)
                    .expect("file key is present in affinity inventory");
                ranges[idx].1 == shard as u128
            })
            .collect();
        charge.clear();
        Ok(owned)
    }

    pub(crate) fn inventory(
        splits: &[IoMorsel],
        row_bytes: usize,
        workers: usize,
        stable_offsets: bool,
        pool: Option<Arc<MemoryPool>>,
    ) -> exn::Result<Option<Self>, ExecError> {
        let mut charge = MemoryReservation::new(pool, "Scan affinity");
        charge.try_resize(
            splits
                .len()
                .saturating_mul(size_of::<(u64, u128)>())
                .saturating_add(workers.saturating_mul(size_of::<u128>())),
        )?;
        let mut ranges = Vec::with_capacity(splits.len());
        let mut subdivide = false;
        loop {
            for split in splits {
                let IoMorsel::Custom(m) = split else {
                    return Ok(None);
                };
                let Some(range) = key(split, subdivide) else {
                    return Ok(None);
                };
                let bytes = m
                    .estimated_storage_bytes()
                    .unwrap_or_else(|| m.estimated_rows().saturating_mul(row_bytes) as u64);
                ranges.push((range, u128::from(bytes.max(1))));
            }
            ranges.sort_unstable_by_key(|&(key, _)| key);
            ranges.dedup_by(|next, first| {
                if next.0 != first.0 {
                    return false;
                }
                first.1 += next.1;
                true
            });
            if !stable_offsets || subdivide || ranges.len() >= workers || splits.len() < workers {
                break;
            }
            ranges.clear();
            subdivide = true;
        }
        Ok(Some(Self {
            ranges,
            subdivide,
            _charge: charge,
        }))
    }

    /// Keep this shard's splits and count its storage groups with no surviving split.
    /// A subdivided group can have several owners, so it cannot be counted here.
    pub(crate) fn retain(
        mut self,
        splits: &mut Vec<IoMorsel>,
        ring: &[u64],
        shard: usize,
        shared_cache: bool,
    ) -> exn::Result<usize, ExecError> {
        assign(&mut self.ranges, ring, shared_cache);
        self.ranges.sort_unstable_by_key(|&(key, _)| key);
        // Use the first unused owner slot to mark an owned group seen at least once.
        // A local filter can change the number and offsets of splits within a group.
        let retained = ring.len() as u128;
        let mut unknown = false;
        splits.retain(|s| {
            let Some(idx) = key(s, self.subdivide)
                .and_then(|key| self.ranges.binary_search_by_key(&key, |&(k, _)| k).ok())
            else {
                unknown = true;
                return false;
            };
            let owner = &mut self.ranges[idx].1;
            if *owner == shard as u128 {
                *owner = retained;
            }
            *owner == retained
        });
        if unknown {
            exn::bail!(ExecError::internal(
                "Filtered scan range is absent from the shared affinity inventory"
            ));
        }
        if self.subdivide {
            return Ok(0);
        }
        Ok(self
            .ranges
            .iter()
            .filter(|&&(_, owner)| owner == shard as u128)
            .count())
    }
}

/// Reuse each range's byte-weight slot for its assigned worker once priced.
pub fn assign(ranges: &mut [(u64, u128)], ring: &[u64], shared_cache: bool) {
    let total: u128 = ranges.iter().map(|&(_, w)| w).sum();
    // With a shared cache, assign each group to the lightest worker. Separate
    // disks allow 25% slack to keep ranges on their rendezvous owners.
    let ceiling = if shared_cache {
        0
    } else {
        (total * 5).div_ceil(4 * ring.len() as u128)
    };
    ranges.sort_unstable_by_key(|&(k, w)| (std::cmp::Reverse(w), k));
    let mut load = vec![0_u128; ring.len()];
    for (key, weight) in ranges {
        let bytes = *weight;
        // If no worker can accept an indivisible range, minimize the overflow.
        let owner = (0..ring.len())
            .min_by_key(|&i| {
                let overflow = (load[i] + bytes).saturating_sub(ceiling);
                (
                    overflow,
                    std::cmp::Reverse(hash_u64(*key ^ ring[i])),
                    std::cmp::Reverse(ring[i]),
                )
            })
            .expect("a distributed scan has workers");
        load[owner] += bytes;
        *weight = owner as u128;
    }
}
