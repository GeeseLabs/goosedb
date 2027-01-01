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

//! Lock-free open-addressing extrema tables indexed by candidate equality key.

use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering::Relaxed;

use goose_ir::BinaryOp;

use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::pool::MorselThreadPool;

pub struct Extrema {
    pub minimum: AtomicI64,
    pub maximum: AtomicI64,
}

impl Extrema {
    pub fn empty() -> Self {
        Self {
            minimum: AtomicI64::new(i64::MAX),
            maximum: AtomicI64::new(i64::MIN),
        }
    }

    pub fn observe(&self, minimum: i64, maximum: i64) {
        if minimum < self.minimum.load(Relaxed) {
            self.minimum.fetch_min(minimum, Relaxed);
        }
        if maximum > self.maximum.load(Relaxed) {
            self.maximum.fetch_max(maximum, Relaxed);
        }
    }

    pub(crate) fn matches(&self, value: i64, comparison: BinaryOp) -> bool {
        let (min, max) = (self.minimum.load(Relaxed), self.maximum.load(Relaxed));
        min <= max
            && match comparison {
                BinaryOp::NotEq => value != min || value != max,
                BinaryOp::Lt => value < max,
                BinaryOp::LtEq => value <= max,
                BinaryOp::Gt => value > min,
                BinaryOp::GtEq => value >= min,
                _ => unreachable!("validated integer comparison"),
            }
    }
}

/// Keys and extrema share one probe slot. Zero has a separate slot so every
/// signed integer is representable without an occupancy flag on the hot path.
pub struct WitnessGroups {
    pub slots: Vec<(i64, Extrema)>,
    zero: Option<Extrema>,
    count: usize,
    bounds: (i64, i64),
}

impl Default for WitnessGroups {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            zero: None,
            count: 0,
            bounds: (i64::MAX, i64::MIN),
        }
    }
}

impl WitnessGroups {
    pub(crate) fn slots_for(entries: usize) -> Option<usize> {
        entries
            .max(4)
            .checked_mul(4)?
            .div_ceil(3)
            .checked_next_power_of_two()
    }

    pub fn position(slots: &[(i64, Extrema)], key: i64) -> usize {
        let mask = slots.len() - 1;
        // Hash exchange has already partitioned single integer keys on
        // the low bits. Reusing them here clusters a shard into long runs.
        let mut pos = goose_ir::hash::hash_u64(key as u64).rotate_right(32) as usize & mask;
        while slots[pos].0 != 0 && slots[pos].0 != key {
            pos = (pos + 1) & mask;
        }
        pos
    }

    pub fn get(&self, key: &i64) -> Option<&Extrema> {
        if *key == 0 {
            return self.zero.as_ref();
        }
        if self.slots.is_empty() {
            return None;
        }
        let (found, extrema) = &self.slots[Self::position(&self.slots, *key)];
        (*found == *key).then_some(extrema)
    }

    pub(crate) fn reserve_with_headroom(
        &mut self,
        entries: usize,
        limit: usize,
        headroom: usize,
        charge: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        let old_bytes = self.slots.len().saturating_mul(size_of::<(i64, Extrema)>());
        let (slots, bytes) = Self::slots_for(entries)
            .and_then(|n| n.checked_mul(size_of::<(i64, Extrema)>()).map(|b| (n, b)))
            .filter(|(_, bytes)| charge.bytes().saturating_add(*bytes) <= limit)
            .ok_or_else(|| {
                ExecError::memory_limit_exceeded("Candidate join index exceeds headroom")
            })?;
        charge.try_grow_with_headroom(bytes, headroom)?;
        let mut next = Self::allocate(slots).inspect_err(|_| charge.shrink(bytes))?;
        for (key, extrema) in self.slots.drain(..).filter(|(key, _)| *key != 0) {
            let pos = Self::position(&next, key);
            next[pos] = (key, extrema);
        }
        self.slots = next;
        charge.shrink(old_bytes);
        Ok(())
    }

    fn allocate(slots: usize) -> exn::Result<Vec<(i64, Extrema)>, ExecError> {
        let mut next = Vec::new();
        if next.try_reserve_exact(slots).is_err() {
            exn::bail!(ExecError::memory_limit_exceeded(
                "Candidate join index allocation refused"
            ));
        }
        next.resize_with(slots, || (0, Extrema::empty()));
        Ok(next)
    }

    #[cfg(feature = "test-utils")]
    pub fn insert(
        &mut self,
        key: i64,
        budget: usize,
        charge: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        self.insert_with_headroom(key, budget, 0, charge)
    }

    pub(crate) fn insert_with_headroom(
        &mut self,
        key: i64,
        budget: usize,
        headroom: usize,
        charge: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        if key != 0 && self.count >= self.slots.len() / 4 * 3 && self.get(&key).is_none() {
            self.reserve_with_headroom(self.count + 1, budget, headroom, charge)?;
        }
        self.insert_reserved(key);
        Ok(())
    }

    fn insert_reserved(&mut self, key: i64) {
        self.bounds.0 = self.bounds.0.min(key);
        self.bounds.1 = self.bounds.1.max(key);
        if key == 0 {
            self.zero.get_or_insert_with(Extrema::empty);
            return;
        }
        let pos = Self::position(&self.slots, key);
        if self.slots[pos].0 == 0 {
            self.slots[pos].0 = key;
            self.count += 1;
        }
    }

    pub fn len(&self) -> usize {
        self.count + usize::from(self.zero.is_some())
    }

    #[cfg(feature = "test-utils")]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn keys(&self) -> impl Iterator<Item = i64> + Clone + '_ {
        self.slots
            .iter()
            .map(|s| s.0)
            .filter(|key| *key != 0)
            .chain(self.zero.as_ref().map(|_| 0))
    }
}

pub(crate) const SHARDS: usize = 64;

#[inline]
pub(crate) fn shard(key: i64) -> usize {
    (goose_ir::hash::hash_u64(key as u64) >> (64 - SHARDS.ilog2())) as usize
}

/// Small or spilled streams keep a single incrementally grown table; larger streams
/// shard incrementally so each rehash only temporarily doubles one shard.
pub struct Sharded(Vec<WitnessGroups>);

impl Default for Sharded {
    fn default() -> Self {
        Self(vec![WitnessGroups::default()])
    }
}

impl Sharded {
    /// Incremental table sized for `rows`: keeps one shard for tiny streams and `SHARDS`
    /// lazily allocated shards for larger streams so single-shard rehashing avoids a
    /// `1.5x` whole-index memory spike.
    pub(crate) fn for_incremental(rows: usize) -> Self {
        if rows >= SHARDS * 64 {
            Self((0..SHARDS).map(|_| WitnessGroups::default()).collect())
        } else {
            Self::default()
        }
    }

    /// Estimated steady-state bytes for a parallel `SHARDS`-way build over `rows`.
    pub(crate) fn estimated_bytes(rows: usize) -> usize {
        if rows == 0 {
            return 0;
        }
        let per_shard_rows = rows.div_ceil(SHARDS);
        let per_shard_slots = WitnessGroups::slots_for(per_shard_rows).unwrap_or(usize::MAX);
        SHARDS
            .saturating_mul(per_shard_slots)
            .saturating_mul(size_of::<(i64, Extrema)>())
    }

    pub(crate) fn build(
        buckets: &[[Vec<i64>; SHARDS]],
        budget: usize,
        headroom: usize,
        charge: &mut MemoryReservation,
        check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
    ) -> exn::Result<Self, ExecError> {
        let mut sizes = [0; SHARDS];
        let mut bytes = 0usize;
        for (i, slots) in sizes.iter_mut().enumerate() {
            let rows = buckets.iter().map(|b| b[i].len()).sum();
            if rows != 0 {
                *slots = WitnessGroups::slots_for(rows).unwrap_or(usize::MAX);
                bytes = bytes.saturating_add(slots.saturating_mul(size_of::<(i64, Extrema)>()));
            }
        }
        if bytes > budget {
            exn::bail!(ExecError::memory_limit_exceeded(
                "Candidate join index exceeds headroom"
            ));
        }
        charge.try_grow_with_headroom(bytes, headroom)?;
        let pool = MorselThreadPool::current();
        let shards = pool.map(SHARDS, pool.num_workers(), |i| {
            check()?;
            let mut group = WitnessGroups {
                slots: WitnessGroups::allocate(sizes[i])?,
                ..Default::default()
            };
            for batch in buckets {
                for &key in &batch[i] {
                    group.insert_reserved(key);
                }
            }
            Ok(group)
        });
        let shards = shards
            .into_iter()
            .collect::<exn::Result<Vec<_>, ExecError>>()
            .inspect_err(|_| charge.shrink(bytes))?;
        Ok(Self(shards))
    }

    #[inline]
    pub fn get(&self, key: &i64) -> Option<&Extrema> {
        self.0[shard(*key) & (self.0.len() - 1)].get(key)
    }

    #[cfg(feature = "test-utils")]
    pub fn insert(
        &mut self,
        key: i64,
        budget: usize,
        charge: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        self.insert_with_headroom(key, budget, 0, charge)
    }

    pub(crate) fn insert_with_headroom(
        &mut self,
        key: i64,
        budget: usize,
        headroom: usize,
        charge: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        let idx = shard(key) & (self.0.len() - 1);
        self.0[idx].insert_with_headroom(key, budget, headroom, charge)
    }

    pub(crate) fn len(&self) -> usize {
        self.0.iter().map(WitnessGroups::len).sum()
    }

    pub(crate) fn key_bounds(&self) -> (i64, i64) {
        self.0.iter().fold((i64::MAX, i64::MIN), |(lo, hi), g| {
            (lo.min(g.bounds.0), hi.max(g.bounds.1))
        })
    }

    pub(crate) fn visit(&self, f: impl Fn(i64) + Sync) {
        let visit = |i: usize| self.0[i].keys().for_each(&f);
        if self.0.len() == 1 {
            visit(0);
        } else {
            MorselThreadPool::current().scope(self.0.len(), &visit);
        }
    }
}
