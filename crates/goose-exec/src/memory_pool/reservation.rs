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

use std::cell::RefCell;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_vector::RowVector;

use super::MemoryPool;
use super::slabs::AcquiredSlabs;
use super::slabs::SLAB_SHARDS;
use super::slabs::ShardWriteGuards;
use super::slabs::SharedSlabs;
use super::slabs::SlabKey;
use super::slabs::group_by_shard;
use super::slabs::slab_shard_idx;
use crate::error::ExecError;

struct PoolEvalTracker {
    pool: Arc<MemoryPool>,
    live_bytes: AtomicUsize,
}

impl goose_vector::eval_memory::EvalMemoryTracker for PoolEvalTracker {
    fn try_reserve(&self, bytes: usize) -> exn::Result<(), goose_vector::VectorError> {
        goose_vector::eval_memory::EvalMemoryTracker::try_reserve(self.pool.as_ref(), bytes)?;
        self.live_bytes.fetch_add(bytes, Ordering::AcqRel);
        Ok(())
    }

    fn release(&self, bytes: usize) {
        self.live_bytes.fetch_sub(bytes, Ordering::AcqRel);
        goose_vector::eval_memory::EvalMemoryTracker::release(self.pool.as_ref(), bytes);
    }
}

thread_local! {
    static ACTIVE_POOL_SCOPES: RefCell<Vec<Weak<PoolEvalTracker>>> = const { RefCell::new(Vec::new()) };
}

impl MemoryPool {
    pub(super) fn enter_tracked_eval_scope(
        self: &Arc<Self>,
    ) -> goose_vector::eval_memory::EvalMemoryScope {
        let tracker = Arc::new(PoolEvalTracker {
            pool: Arc::clone(self),
            live_bytes: AtomicUsize::new(0),
        });
        let weak = Arc::downgrade(&tracker);
        ACTIVE_POOL_SCOPES.with(|cell| {
            let mut stack = cell.borrow_mut();
            stack.retain(|w| w.strong_count() >= 2);
            stack.push(weak);
        });
        goose_vector::eval_memory::EvalMemoryScope::enter(tracker)
    }
}

/// Minimum consecutive small `try_grow` calls before engaging wholesale quantum prefetch, so
/// one-shot allocations and tiny builds remain byte-exact without peak inflation.
const QUANTUM_MIN_SMALL_GROWS: u8 = 4;
/// Minimum logical reservation size (`64 KiB`) required before engaging wholesale quantum
/// prefetch. Small queries and tiny operators remain strictly byte-exact while real streaming
/// operators cross the threshold within 1-2 batches.
const QUANTUM_MIN_ACTIVE_BYTES: usize = 64 << 10;

/// RAII memory reservation owned by a stateful operator or driver state.
///
/// Automatically releases all held bytes (including any local wholesale quantum slack) to its
/// [`MemoryPool`] on drop.
#[derive(Debug)]
pub struct MemoryReservation {
    pool: Option<Arc<MemoryPool>>,
    bytes: usize,
    /// Portion of `bytes` accounted through the lock-free exclusive buffer fast path (never
    /// registered in `pool.slabs`). Always `<= bytes`.
    exclusive_bytes: usize,
    /// Unused wholesale quantum bytes currently pre-reserved from `pool`. Always `0` when
    /// `pool.is_none()` or when the pool disables quantum caching (`limit < 32 MiB`).
    slack: usize,
    /// Count of small incremental `try_grow` calls (`< max_quantum`), saturated at `u8::MAX`.
    small_grows: u8,
    label: &'static str,
    slabs: Option<Box<SharedSlabs>>,
}

impl MemoryReservation {
    pub fn new(pool: Option<Arc<MemoryPool>>, label: &'static str) -> Self {
        Self {
            pool,
            bytes: 0,
            exclusive_bytes: 0,
            slack: 0,
            small_grows: 0,
            label,
            slabs: None,
        }
    }

    #[inline]
    fn has_slabs(&self) -> bool {
        self.slabs.as_deref().is_some_and(|s| !s.is_empty())
    }

    #[inline]
    fn contains_slab(&self, key: &SlabKey) -> bool {
        self.slabs.as_deref().is_some_and(|s| s.contains_key(key))
    }

    #[inline]
    fn set_slabs(&mut self, slabs: SharedSlabs) {
        self.slabs = (!slabs.is_empty()).then(|| Box::new(slabs));
    }

    pub fn bytes(&self) -> usize {
        self.bytes
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn slack_bytes(&self) -> usize {
        self.slack
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn exclusive_bytes(&self) -> usize {
        self.exclusive_bytes
    }

    #[inline]
    pub(crate) fn has_exclusive_slabs(&self) -> bool {
        self.exclusive_bytes > 0
    }

    #[inline]
    fn active_quantum(&self, logical_bytes: usize) -> usize {
        if self.small_grows < QUANTUM_MIN_SMALL_GROWS || logical_bytes < QUANTUM_MIN_ACTIVE_BYTES {
            return 0;
        }
        let Some(pool) = &self.pool else {
            return 0;
        };
        let max_q = pool.reservation_max_quantum();
        if max_q == 0
            || (goose_ir::runtime::simulation_installed()
                && goose_ir::GlobalContext::current().simulation().is_some())
        {
            0
        } else {
            (logical_bytes / 4).min(max_q)
        }
    }

    #[inline]
    pub(crate) fn flush_slack(&mut self) {
        if self.slack > 0 {
            let flush = std::mem::take(&mut self.slack);
            if let Some(pool) = &self.pool {
                pool.release(flush);
            }
        }
    }

    #[inline]
    fn trim_excess_slack(&mut self) {
        if self.slack == 0 {
            return;
        }
        let q = self.active_quantum(self.bytes);
        let max_slack = q.saturating_mul(2);
        if self.slack > max_slack {
            let flush = self.slack - q;
            if let Some(pool) = &self.pool {
                pool.release(flush);
            }
            self.slack = q;
        }
    }

    /// Rank only charged bytes whose physical owner can release them. A row collector
    /// can hold externally borrowed vector buffers not represented by another pool lease.
    pub(crate) fn releasable_batch_bytes(&self, batches: &[RowVector]) -> usize {
        self.releasable_charge()
            .min(batches.iter().map(RowVector::exclusive_bytes).sum())
    }

    pub(crate) fn slab_keys(&self) -> impl Iterator<Item = SlabKey> + '_ {
        self.slabs
            .as_deref()
            .into_iter()
            .flat_map(|s| s.keys().copied())
    }

    /// Charge returned by dropping this reservation and any slabs it alone leases.
    pub(crate) fn releasable_charge(&self) -> usize {
        let Some(pool) = &self.pool else { return 0 };
        let base = self.bytes.saturating_add(self.slack);
        let Some(slabs) = self.slabs.as_deref().filter(|s| !s.is_empty()) else {
            return base;
        };
        let (offsets, grouped) = group_by_shard(
            slabs.keys().map(|&key| (slab_shard_idx(key), key)),
            slabs.len(),
        );
        let mut total = base;
        for s in 0..SLAB_SHARDS {
            let slice = &grouped[offsets[s]..offsets[s + 1]];
            if slice.is_empty() {
                continue;
            }
            let guard = pool.slabs[s].entries.read();
            for &key in slice {
                if let Some((refs, bytes)) = guard.get(&key)
                    && refs.load(Ordering::Acquire) == 1
                {
                    total = total.saturating_add(*bytes);
                }
            }
        }
        total
    }

    pub(crate) fn pool(&self) -> Option<&Arc<MemoryPool>> {
        self.pool.as_ref()
    }

    /// Atomically transfers bytes held by an `EvalMemoryScope` into `self` and resizes `self` to
    /// `target_total` with zero release-before-reserve race window and zero double-charging.
    ///
    /// When `self.pool` is `None` or backed by a different [`MemoryPool`] than `scope`, `scope`
    /// drops normally to release its held bytes back to its own tracker and `self` resizes
    /// directly against `self.pool`.
    pub fn absorb_eval_scope_resize(
        &mut self,
        scope: Option<goose_vector::eval_memory::EvalMemoryScope>,
        target_total: usize,
    ) -> exn::Result<(), ExecError> {
        let Some(pool) = self.pool.as_ref() else {
            drop(scope);
            self.bytes = target_total;
            self.exclusive_bytes = self.exclusive_bytes.min(self.bytes);
            return Ok(());
        };
        let Some(scope) = scope else {
            return self.try_resize(target_total);
        };
        let matched_tracker = ACTIVE_POOL_SCOPES.with(|cell| {
            let mut stack = cell.borrow_mut();
            stack.retain(|w| w.strong_count() >= 2);
            stack.last().and_then(Weak::upgrade)
        });
        let same_tracker = matched_tracker.as_ref().is_some_and(|t| {
            Arc::ptr_eq(&t.pool, pool)
                && t.live_bytes.load(Ordering::Acquire) >= goose_vector::eval_memory::held_bytes()
        });
        if !same_tracker {
            drop(matched_tracker);
            drop(scope);
            return self.try_resize(target_total);
        }
        let tracker = matched_tracker.expect("checked same_tracker");
        let held = scope.take_held_bytes();
        tracker.live_bytes.fetch_sub(held, Ordering::AcqRel);
        drop(tracker);
        drop(scope);
        self.absorb_reserved_bytes_resize(held, target_total)
    }

    /// Atomically absorbs `held` already-reserved pool bytes from `self.pool` into `self` and
    /// resizes `self` to `target_total`.
    pub(crate) fn absorb_reserved_bytes_resize(
        &mut self,
        held: usize,
        target_total: usize,
    ) -> exn::Result<(), ExecError> {
        if self.pool.is_none() {
            debug_assert_eq!(
                held, 0,
                "cannot absorb reserved pool bytes into an unbounded reservation"
            );
            self.bytes = target_total;
            self.exclusive_bytes = self.exclusive_bytes.min(self.bytes);
            return Ok(());
        }
        self.slack = self.slack.saturating_add(held);
        if target_total > self.bytes {
            let delta = target_total - self.bytes;
            self.try_grow(delta)?;
            self.trim_excess_slack();
        } else if target_total < self.bytes {
            self.shrink(self.bytes - target_total);
        } else {
            self.trim_excess_slack();
        }
        Ok(())
    }

    /// Atomically transfers bytes held by an `EvalMemoryScope` into `self` and grows `self` by
    /// `additional_retained` bytes.
    pub fn absorb_eval_scope(
        &mut self,
        scope: Option<goose_vector::eval_memory::EvalMemoryScope>,
        additional_retained: usize,
    ) -> exn::Result<(), ExecError> {
        let target = self.bytes.saturating_add(additional_retained);
        self.absorb_eval_scope_resize(scope, target)
    }

    pub(crate) fn sync_shared_slabs(&mut self, next: SharedSlabs) -> exn::Result<(), ExecError> {
        self.resize_state(self.bytes, next)
    }

    /// Replaces both parts of a live operator's charge in one transaction.
    /// On admission failure the previous private bytes and slab references stay held.
    pub(crate) fn resize_state(
        &mut self,
        private: usize,
        next: SharedSlabs,
    ) -> exn::Result<(), ExecError> {
        let unchanged = match self.slabs.as_deref() {
            None => next.is_empty(),
            Some(cur) => cur == &next,
        };
        if unchanged || self.pool.is_none() {
            return self.try_resize(private);
        }
        // Fast path for `clear()` / `Drop`: release private bytes and drop slabs using shared read
        // locks whenever another reservation still references them.
        if next.is_empty() && private <= self.bytes {
            self.shrink(self.bytes - private);
            let pool = self.pool.as_ref().expect("metered state");
            if let Some(old) = self.slabs.take() {
                let n = old.len();
                pool.release_slab_keys(old.into_keys(), n);
            }
            return Ok(());
        }

        // Return any idle quantum slack before computing net growth across multiple slab shards.
        self.flush_slack();
        let pool = self.pool.as_ref().expect("metered state");

        let removed_keys: Vec<SlabKey> = self
            .slab_keys()
            .filter(|key| !next.contains_key(key))
            .collect();
        let added_entries: Vec<(SlabKey, usize)> = next
            .iter()
            .filter(|(key, _)| !self.contains_slab(key))
            .map(|(&key, &bytes)| (key, bytes))
            .collect();

        let mut guards = ShardWriteGuards::lock(
            pool,
            removed_keys
                .iter()
                .copied()
                .chain(added_entries.iter().map(|&(k, _)| k)),
        );
        let added = added_entries
            .iter()
            .filter(|(key, _)| !guards.contains(key))
            .map(|(_, bytes)| *bytes)
            .fold(private.saturating_sub(self.bytes), usize::saturating_add);
        let removed = removed_keys
            .iter()
            .filter_map(|key| guards.sole_ref_bytes(key))
            .fold(self.bytes.saturating_sub(private), usize::saturating_add);
        // Reserve the net growth before publishing either refcount change.
        pool.try_reserve(added.saturating_sub(removed), self.label)?;
        for &key in &removed_keys {
            guards.dec_or_remove(key);
        }
        for &(key, bytes) in &added_entries {
            guards.insert_or_inc(key, bytes);
        }
        pool.release(removed.saturating_sub(added));
        drop(guards);
        self.bytes = private;
        self.exclusive_bytes = self.exclusive_bytes.min(self.bytes);
        self.set_slabs(next);
        Ok(())
    }

    /// Acquires a batch's private bytes and backing slabs as one transaction. An
    /// upstream operator can transfer its existing private charge into this lease.
    pub(crate) fn charge_batch(
        &mut self,
        private: usize,
        slabs: SharedSlabs,
        donor: Option<&mut Self>,
    ) -> exn::Result<(), ExecError> {
        self.charge_batch_with_exclusive(private, 0, slabs, donor)
    }

    /// Acquires a batch's private bytes, lock-free exclusive column buffer bytes, and shared
    /// backing slabs as one transaction. Exclusive buffers bypass the 64-shard `SlabKey` table
    /// completely and release symmetrically on drop even if the batch is later cloned.
    pub(crate) fn charge_batch_with_exclusive(
        &mut self,
        private: usize,
        exclusive: usize,
        slabs: SharedSlabs,
        donor: Option<&mut Self>,
    ) -> exn::Result<(), ExecError> {
        // Overwriting a live lease would leak its bytes and slab references for the
        // rest of the query, so this is checked in every build.
        if self.bytes != 0 || self.slack != 0 || self.has_slabs() {
            exn::bail!(ExecError::internal(format!(
                "{} charged a batch into a reservation that already holds {} bytes",
                self.label, self.bytes
            )));
        }
        let Some(pool) = &self.pool else {
            return Ok(());
        };
        let direct = private.saturating_add(exclusive);
        // Only a lease from the same pool can hand over its charge. Moving bytes out of
        // another pool's lease would strand them there and undercharge this pool.
        let donor = donor.filter(|donor| self.same_pool(donor));
        if slabs.is_empty() {
            let transfer = donor.as_ref().map_or(0, |d| d.bytes.min(direct));
            pool.try_reserve(direct - transfer, self.label)?;
            if let Some(donor) = donor {
                donor.bytes -= transfer;
                donor.exclusive_bytes = donor.exclusive_bytes.min(donor.bytes);
                donor.trim_excess_slack();
            }
            self.bytes = direct;
            self.exclusive_bytes = exclusive;
            return Ok(());
        }

        // Fast path: increment refcounts of already-tracked slabs under shared read locks.
        // The guard gives them back unless the charge commits, also when admission
        // unwinds, as a simulation failure does.
        let (acquired, missing) = pool.try_acquire_existing_slabs(&slabs);
        let acquired = AcquiredSlabs {
            pool,
            keys: acquired,
        };
        if missing.is_empty() {
            let transfer = donor.as_ref().map_or(0, |d| d.bytes.min(direct));
            pool.try_reserve(direct - transfer, self.label)?;
            acquired.commit();
            if let Some(donor) = donor {
                donor.bytes -= transfer;
                donor.exclusive_bytes = donor.exclusive_bytes.min(donor.bytes);
                donor.trim_excess_slack();
            }
            self.bytes = direct;
            self.exclusive_bytes = exclusive;
            self.set_slabs(slabs);
            return Ok(());
        }

        // Slow path: acquire write locks only for shards containing new slabs, in ascending order.
        let mut guards = ShardWriteGuards::lock(pool, missing.iter().map(|&(k, _)| k));
        let new_bytes = missing
            .iter()
            .filter(|(key, _)| !guards.contains(key))
            .fold(direct, |sum, (_, bytes)| sum.saturating_add(*bytes));
        let transfer = donor.as_ref().map_or(0, |d| d.bytes.min(new_bytes));
        // The write guards were taken after `acquired`, so they drop first on an early
        // return or unwind and the rollback can lock the shards again.
        pool.try_reserve(new_bytes - transfer, self.label)?;
        acquired.commit();
        if let Some(donor) = donor {
            donor.bytes -= transfer;
            donor.exclusive_bytes = donor.exclusive_bytes.min(donor.bytes);
            donor.trim_excess_slack();
        }
        for &(key, bytes) in &missing {
            guards.insert_or_inc(key, bytes);
        }
        drop(guards);
        self.bytes = direct;
        self.exclusive_bytes = exclusive;
        self.set_slabs(slabs);
        Ok(())
    }

    /// Promotes exclusive buffer bytes held by this reservation into `pool.slabs` before the
    /// owning batch is shared or exposed alongside this reservation.
    ///
    /// If a lazy interior allocation (such as `SelectivityVector`'s `OnceLock` cache) appeared
    /// after initial charging, reserves the incremental difference before mutating any shard so
    /// either every live slab is promoted or the reservation rolls back untouched.
    pub(crate) fn promote_exclusive_slabs(
        &mut self,
        batch: &RowVector,
    ) -> exn::Result<(), ExecError> {
        if self.exclusive_bytes == 0 {
            return Ok(());
        }
        let Some(pool) = &self.pool else {
            self.exclusive_bytes = 0;
            return Ok(());
        };
        let mut to_promote = SharedSlabs::default();
        batch.visit_allocations(|id, size| {
            let key = (id, size);
            if !self.contains_slab(&key) {
                to_promote.insert(key, size);
            }
        });
        let old_exclusive = self.exclusive_bytes;
        if to_promote.is_empty() {
            self.bytes = self.bytes.saturating_sub(old_exclusive);
            self.exclusive_bytes = 0;
            pool.release(old_exclusive);
            self.trim_excess_slack();
            return Ok(());
        }
        let mut guards = ShardWriteGuards::lock(pool, to_promote.keys().copied());
        let new_slab_bytes = to_promote
            .iter()
            .filter(|(key, _)| !guards.contains(key))
            .fold(0usize, |sum, (_, &bytes)| sum.saturating_add(bytes));
        if new_slab_bytes > old_exclusive {
            pool.try_reserve(new_slab_bytes - old_exclusive, self.label)?;
        }
        let slabs = self
            .slabs
            .get_or_insert_with(|| Box::new(SharedSlabs::default()));
        for (key, bytes) in to_promote {
            guards.insert_or_inc(key, bytes);
            slabs.insert(key, bytes);
        }
        drop(guards);
        self.bytes = self.bytes.saturating_sub(old_exclusive);
        self.exclusive_bytes = 0;
        if old_exclusive > new_slab_bytes {
            pool.release(old_exclusive - new_slab_bytes);
        }
        self.trim_excess_slack();
        Ok(())
    }

    /// Releases private capacity and slab memberships that no longer back live state.
    /// A donated or previously uncharged byte is never reserved again by shrinking.
    pub(crate) fn shrink_to(&mut self, private: usize, mut live_slabs: SharedSlabs) {
        self.shrink(self.bytes.saturating_sub(private));
        live_slabs.retain(|key, _| self.contains_slab(key));
        self.sync_shared_slabs(live_slabs)
            .expect("shrinking a reservation cannot require growth");
    }

    pub(crate) fn clear(&mut self) {
        self.shrink_to(0, SharedSlabs::default());
        self.flush_slack();
    }

    fn same_pool(&self, other: &Self) -> bool {
        self.pool
            .as_ref()
            .zip(other.pool.as_ref())
            .is_some_and(|(a, b)| Arc::ptr_eq(a, b))
    }

    pub fn try_grow(&mut self, additional: usize) -> exn::Result<(), ExecError> {
        if additional == 0 {
            return Ok(());
        }
        if self.pool.is_none() {
            self.bytes = self.bytes.saturating_add(additional);
            return Ok(());
        }
        if additional <= self.slack {
            self.slack -= additional;
            self.bytes = self.bytes.saturating_add(additional);
            return Ok(());
        }
        let shortfall = additional - self.slack;
        let next_bytes = self.bytes.saturating_add(additional);
        let max_q = self
            .pool
            .as_ref()
            .expect("tracked pool")
            .reservation_max_quantum();
        let is_small = max_q > 0 && additional < max_q;
        if is_small {
            self.small_grows = self.small_grows.saturating_add(1);
        }
        let q = if is_small {
            self.active_quantum(next_bytes)
        } else {
            0
        };
        let pool = self.pool.as_ref().expect("tracked pool");
        let added_slack = if q > 0 {
            if let Some(wholesale) = shortfall.checked_add(q)
                && pool.try_reserve(wholesale, self.label).is_ok()
            {
                q
            } else {
                if let Err(err) = pool.try_reserve(shortfall, self.label) {
                    self.flush_slack();
                    return Err(err);
                }
                0
            }
        } else {
            if let Err(err) = pool.try_reserve(shortfall, self.label) {
                self.flush_slack();
                return Err(err);
            }
            0
        };
        self.slack = added_slack;
        self.bytes = next_bytes;
        Ok(())
    }

    /// Moves ownership of an already-charged buffer without reopening a reservation race.
    pub(crate) fn take_charge(
        &mut self,
        donor: &mut Self,
        bytes: usize,
    ) -> exn::Result<(), ExecError> {
        debug_assert!(self.same_pool(donor) || (self.pool.is_none() && donor.pool.is_none()));
        let shared = donor.bytes.min(bytes);
        let mut remaining = bytes - shared;
        let slack_xfer = if self.pool.is_some() {
            donor.slack.min(remaining)
        } else {
            0
        };
        remaining -= slack_xfer;
        self.try_grow(remaining)?;
        donor.bytes -= shared;
        donor.exclusive_bytes = donor.exclusive_bytes.min(donor.bytes);
        donor.slack -= slack_xfer;
        donor.trim_excess_slack();
        self.bytes = self.bytes.saturating_add(shared.saturating_add(slack_xfer));
        Ok(())
    }

    pub fn shrink(&mut self, delta: usize) {
        let release = delta.min(self.bytes);
        if release == 0 {
            return;
        }
        self.bytes -= release;
        self.exclusive_bytes = self.exclusive_bytes.min(self.bytes);
        if self.pool.is_none() {
            return;
        }
        self.slack = self.slack.saturating_add(release);
        self.trim_excess_slack();
    }

    /// Reserves `additional` bytes while atomically verifying that at least `headroom`
    /// free bytes remain in every bounded ancestor pool afterwards, without charging
    /// `headroom` to `reserved_bytes` or inflating `peak_bytes`.
    pub(crate) fn try_grow_with_headroom(
        &mut self,
        additional: usize,
        headroom: usize,
    ) -> exn::Result<(), ExecError> {
        if headroom == 0 || self.pool.is_none() {
            return self.try_grow(additional);
        }
        self.flush_slack();
        let pool = self.pool.as_ref().expect("tracked pool");
        pool.try_reserve_with_headroom(additional, headroom, self.label)?;
        self.bytes = self.bytes.saturating_add(additional);
        Ok(())
    }

    /// Adjusts the held reservation to `target_bytes`, growing or shrinking atomically.
    pub fn try_resize(&mut self, target_bytes: usize) -> exn::Result<(), ExecError> {
        if target_bytes > self.bytes {
            self.try_grow(target_bytes - self.bytes)
        } else if target_bytes < self.bytes {
            self.shrink(self.bytes - target_bytes);
            Ok(())
        } else {
            Ok(())
        }
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        self.clear();
    }
}
