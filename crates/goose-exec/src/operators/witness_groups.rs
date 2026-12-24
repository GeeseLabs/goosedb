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

    pub(super) fn matches(&self, value: i64, comparison: BinaryOp) -> bool {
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

pub trait WitnessSlotValue {
    fn empty() -> Self;
}

impl WitnessSlotValue for Extrema {
    fn empty() -> Self {
        Extrema::empty()
    }
}

impl WitnessSlotValue for [Extrema; 2] {
    fn empty() -> Self {
        [Extrema::empty(), Extrema::empty()]
    }
}

pub struct NotEqState(AtomicI64);

impl NotEqState {
    pub(crate) const EMPTY: i64 = i64::MIN;
    pub(crate) const MULTIPLE: i64 = i64::MAX;

    pub fn empty() -> Self {
        Self(AtomicI64::new(Self::EMPTY))
    }

    #[inline]
    pub fn observe(&self, minimum: i64, maximum: i64) {
        debug_assert!(minimum > Self::EMPTY && maximum < Self::MULTIPLE);
        if minimum != maximum {
            if self.0.load(Relaxed) != Self::MULTIPLE {
                self.0.store(Self::MULTIPLE, Relaxed);
            }
            return;
        }
        let value = minimum;
        loop {
            let cur = self.0.load(Relaxed);
            if cur == Self::MULTIPLE || cur == value {
                return;
            }
            let next = if cur == Self::EMPTY {
                value
            } else {
                Self::MULTIPLE
            };
            if self
                .0
                .compare_exchange_weak(cur, next, Relaxed, Relaxed)
                .is_ok()
            {
                return;
            }
        }
    }

    #[inline]
    pub fn matches(&self, candidate: i64) -> bool {
        let state = self.0.load(Relaxed);
        state != Self::EMPTY && (state == Self::MULTIPLE || candidate != state)
    }
}

impl WitnessSlotValue for [NotEqState; 2] {
    fn empty() -> Self {
        [NotEqState::empty(), NotEqState::empty()]
    }
}

pub(super) trait DualWitnessValue: WitnessSlotValue + Send + Sync {
    fn observe_pair(&self, lo0: i64, hi0: i64, lo1: i64, hi1: i64);
    fn observe_first(&self, value: i64);
    fn observe_second(&self, value: i64);
    fn matches_first(&self, value: i64, comparison: BinaryOp) -> bool;
    fn matches_second(&self, value: i64, comparison: BinaryOp) -> bool;
}

impl DualWitnessValue for [Extrema; 2] {
    #[inline]
    fn observe_pair(&self, lo0: i64, hi0: i64, lo1: i64, hi1: i64) {
        if lo0 <= hi0 {
            self[0].observe(lo0, hi0);
        }
        if lo1 <= hi1 {
            self[1].observe(lo1, hi1);
        }
    }

    #[inline]
    fn observe_first(&self, value: i64) {
        self[0].observe(value, value);
    }

    #[inline]
    fn observe_second(&self, value: i64) {
        self[1].observe(value, value);
    }

    #[inline]
    fn matches_first(&self, value: i64, comparison: BinaryOp) -> bool {
        self[0].matches(value, comparison)
    }

    #[inline]
    fn matches_second(&self, value: i64, comparison: BinaryOp) -> bool {
        self[1].matches(value, comparison)
    }
}

impl DualWitnessValue for [NotEqState; 2] {
    #[inline]
    fn observe_pair(&self, lo0: i64, hi0: i64, lo1: i64, hi1: i64) {
        if lo0 <= hi0 {
            self[0].observe(lo0, hi0);
        }
        if lo1 <= hi1 {
            self[1].observe(lo1, hi1);
        }
    }

    #[inline]
    fn observe_first(&self, value: i64) {
        self[0].observe(value, value);
    }

    #[inline]
    fn observe_second(&self, value: i64) {
        self[1].observe(value, value);
    }

    #[inline]
    fn matches_first(&self, value: i64, comparison: BinaryOp) -> bool {
        debug_assert_eq!(comparison, BinaryOp::NotEq);
        self[0].matches(value)
    }

    #[inline]
    fn matches_second(&self, value: i64, comparison: BinaryOp) -> bool {
        debug_assert_eq!(comparison, BinaryOp::NotEq);
        self[1].matches(value)
    }
}

/// Keys and extrema share one probe slot. Zero has a separate slot so every
/// signed integer is representable without an occupancy flag on the hot path.
pub struct WitnessGroups<V> {
    pub slots: Vec<(i64, V)>,
    zero: Option<V>,
    count: usize,
    bounds: (i64, i64),
}

impl<V> Default for WitnessGroups<V> {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            zero: None,
            count: 0,
            bounds: (i64::MAX, i64::MIN),
        }
    }
}

impl<V: WitnessSlotValue> WitnessGroups<V> {
    pub(super) fn slots_for(entries: usize) -> Option<usize> {
        entries
            .max(4)
            .checked_mul(4)?
            .div_ceil(3)
            .checked_next_power_of_two()
    }

    pub fn position(slots: &[(i64, V)], key: i64) -> usize {
        let mask = slots.len() - 1;
        // Hash exchange has already partitioned single integer keys on
        // the low bits. Reusing them here clusters a shard into long runs.
        let mut pos = goose_ir::hash::hash_u64(key as u64).rotate_right(32) as usize & mask;
        while slots[pos].0 != 0 && slots[pos].0 != key {
            pos = (pos + 1) & mask;
        }
        pos
    }

    pub fn get(&self, key: &i64) -> Option<&V> {
        if *key == 0 {
            return self.zero.as_ref();
        }
        if self.slots.is_empty() {
            return None;
        }
        let (found, extrema) = &self.slots[Self::position(&self.slots, *key)];
        (*found == *key).then_some(extrema)
    }

    pub(super) fn reserve(
        &mut self,
        entries: usize,
        limit: usize,
        charge: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        let (slots, bytes) = Self::slots_for(entries)
            .and_then(|n| n.checked_mul(size_of::<(i64, V)>()).map(|b| (n, b)))
            .filter(|(_, bytes)| charge.bytes().saturating_add(*bytes) <= limit)
            .ok_or_else(|| {
                ExecError::memory_limit_exceeded("Candidate join index exceeds headroom")
            })?;
        charge.try_grow(bytes)?;
        let mut next = Self::allocate(slots).inspect_err(|_| charge.shrink(bytes))?;
        for (key, extrema) in self.slots.drain(..).filter(|(key, _)| *key != 0) {
            let pos = Self::position(&next, key);
            next[pos] = (key, extrema);
        }
        self.slots = next;
        charge.shrink(charge.bytes() - bytes);
        Ok(())
    }

    fn allocate(slots: usize) -> exn::Result<Vec<(i64, V)>, ExecError> {
        let mut next = Vec::new();
        if next.try_reserve_exact(slots).is_err() {
            exn::bail!(ExecError::memory_limit_exceeded(
                "Candidate join index allocation refused"
            ));
        }
        next.resize_with(slots, || (0, V::empty()));
        Ok(next)
    }

    pub fn insert(
        &mut self,
        key: i64,
        budget: usize,
        charge: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        if key != 0 && self.count >= self.slots.len() / 4 * 3 && self.get(&key).is_none() {
            self.reserve(self.count + 1, budget, charge)?;
        }
        self.insert_reserved(key);
        Ok(())
    }

    fn insert_reserved(&mut self, key: i64) {
        self.bounds.0 = self.bounds.0.min(key);
        self.bounds.1 = self.bounds.1.max(key);
        if key == 0 {
            self.zero.get_or_insert_with(V::empty);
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

pub(super) const SHARDS: usize = 64;

#[inline]
pub(super) fn shard(key: i64) -> usize {
    (goose_ir::hash::hash_u64(key as u64) >> (64 - SHARDS.ilog2())) as usize
}

/// Small or spilled streams keep a single incrementally grown table.
pub struct Sharded<V>(Vec<WitnessGroups<V>>);

impl<V> Default for Sharded<V> {
    fn default() -> Self {
        Self(vec![WitnessGroups::default()])
    }
}

impl<V: WitnessSlotValue + Send + Sync> Sharded<V> {
    pub(super) fn build(
        buckets: &[[Vec<i64>; SHARDS]],
        budget: usize,
        charge: &mut MemoryReservation,
        check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
    ) -> exn::Result<Self, ExecError> {
        let mut sizes = [0; SHARDS];
        let mut bytes = 0usize;
        for (i, slots) in sizes.iter_mut().enumerate() {
            let rows = buckets.iter().map(|b| b[i].len()).sum();
            if rows != 0 {
                *slots = WitnessGroups::<V>::slots_for(rows).unwrap_or(usize::MAX);
                bytes = bytes.saturating_add(slots.saturating_mul(size_of::<(i64, V)>()));
            }
        }
        if bytes > budget {
            exn::bail!(ExecError::memory_limit_exceeded(
                "Candidate join index exceeds headroom"
            ));
        }
        charge.try_grow(bytes)?;
        let pool = MorselThreadPool::global();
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
        Ok(Self(
            shards.into_iter().collect::<exn::Result<_, ExecError>>()?,
        ))
    }

    #[inline]
    pub fn get(&self, key: &i64) -> Option<&V> {
        self.0[shard(*key) & (self.0.len() - 1)].get(key)
    }

    fn bounds(&self) -> (i64, i64) {
        self.0.iter().fold((i64::MAX, i64::MIN), |(lo, hi), g| {
            (lo.min(g.bounds.0), hi.max(g.bounds.1))
        })
    }

    fn visit(&self, f: impl Fn(i64) + Sync) {
        let visit = |i: usize| self.0[i].keys().for_each(&f);
        if self.0.len() == 1 {
            visit(0);
        } else {
            MorselThreadPool::global().scope(self.0.len(), &visit);
        }
    }
}

pub enum WitnessTable {
    Single(Sharded<Extrema>),
    Dual(Sharded<[Extrema; 2]>),
    DualNotEq(Sharded<[NotEqState; 2]>),
}

impl WitnessTable {
    pub fn insert(
        &mut self,
        key: i64,
        budget: usize,
        charge: &mut MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Single(g) => g.0[0].insert(key, budget, charge),
            Self::Dual(g) => g.0[0].insert(key, budget, charge),
            Self::DualNotEq(g) => g.0[0].insert(key, budget, charge),
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Single(g) => g.0.iter().map(WitnessGroups::len).sum(),
            Self::Dual(g) => g.0.iter().map(WitnessGroups::len).sum(),
            Self::DualNotEq(g) => g.0.iter().map(WitnessGroups::len).sum(),
        }
    }

    pub(super) fn key_bounds(&self) -> (i64, i64) {
        match self {
            Self::Single(g) => g.bounds(),
            Self::Dual(g) => g.bounds(),
            Self::DualNotEq(g) => g.bounds(),
        }
    }

    pub(super) fn visit(&self, f: impl Fn(i64) + Sync) {
        match self {
            Self::Single(g) => g.visit(f),
            Self::Dual(g) => g.visit(f),
            Self::DualNotEq(g) => g.visit(f),
        }
    }
}
