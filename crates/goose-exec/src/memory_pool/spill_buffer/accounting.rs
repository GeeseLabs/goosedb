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

//! Memory-pool batch accounting, off-lock pre-charging, and parallel spill-partition scheduling
//! for [`crate::memory_pool::spill_buffer`].

use std::mem::size_of;
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_vector::RowVector;
use goose_vector::Vector;
use parking_lot::Mutex;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::SharedSlabs;
use crate::memory_pool::spill_buffer::BatchStream;
use crate::memory_pool::spill_buffer::BufferedBatch;

pub enum PartitionResult<T> {
    Complete(BatchStream),
    Retry(T),
}

/// Schedule independent partitions by their estimated working sets. Drivers claim
/// the next partition as they finish. Oversized partitions and unknown reader
/// sizes use the serial path, as do retries that need the full remaining budget.
/// A retry must return its input before committing any output.
pub fn finish_spill_partitions<T: Send + Sync>(
    partitions: Vec<T>,
    drivers: usize,
    pool: Option<&MemoryPool>,
    working_bytes: impl Fn(&T) -> Option<usize>,
    finish: impl Fn(T, bool) -> exn::Result<PartitionResult<T>, ExecError> + Sync,
) -> exn::Result<BatchStream, ExecError> {
    let n = partitions.len();
    let serial = |partition| match finish(partition, false)? {
        PartitionResult::Complete(out) => Ok(out),
        PartitionResult::Retry(_) => Err(exn::Exn::new(ExecError::internal(
            "Serial spill partition requested a retry",
        ))),
    };
    if drivers <= 1 || n <= 1 {
        return Ok(BatchStream::concat(
            partitions
                .into_iter()
                .map(serial)
                .collect::<exn::Result<Vec<_>, _>>()?,
        ));
    }
    let available = || pool.map_or(usize::MAX, |p| p.available_bytes());
    let capacity = |headroom: usize, bytes: usize| (headroom / bytes.max(1)).clamp(1, drivers);
    let headroom = available();
    let mut groups = std::collections::BTreeMap::<usize, Vec<_>>::new();
    for (idx, partition) in partitions.into_iter().enumerate() {
        let bytes = working_bytes(&partition).unwrap_or(usize::MAX);
        // Group similar working sets so small estimate differences do not split
        // otherwise parallel partitions into several singleton groups.
        let workers = capacity(headroom, bytes);
        let workers = 1usize << workers.ilog2();
        groups
            .entry(workers)
            .or_default()
            .push((idx, bytes, Mutex::new(Some(partition))));
    }
    let mut streams: Vec<_> = (0..n).map(|_| None).collect();
    for group in groups.into_values().rev() {
        let largest = group.iter().map(|(_, bytes, _)| *bytes).max().unwrap_or(1);
        let workers = capacity(available(), largest).min(group.len());
        if workers == 1 {
            for (idx, _, partition) in group {
                streams[idx] = Some(serial(
                    partition.into_inner().expect("unclaimed partition"),
                )?);
            }
            continue;
        }
        let results = crate::pool::MorselThreadPool::current().map(group.len(), workers, |i| {
            let part = group[i].2.lock().take().expect("partition claimed once");
            finish(part, true)
        });
        for ((idx, _, _), result) in group.into_iter().zip(results) {
            streams[idx] = Some(match result? {
                PartitionResult::Complete(out) => out,
                PartitionResult::Retry(part) => serial(part)?,
            });
        }
    }
    Ok(BatchStream::concat(streams.into_iter().flatten()))
}

/// Returns `true` when `reservation` satisfies the caller's `requested` pool requirement.
///
/// Passing `requested == None` preserves whatever pool reservation the batch already carries
/// (matching `BatchCursor::read`'s `pool.or_else(|| self.replay_pool.clone())`), so pipeline
/// replay paths that do not migrate pools keep live batches accounted on their source pool.
/// Passing `requested == Some(dst)` requires `reservation` to belong to `dst`.
pub(crate) fn reservation_matches_pool(
    reservation: &MemoryReservation,
    requested: Option<&Arc<MemoryPool>>,
) -> bool {
    match requested {
        None => true,
        Some(dst) => reservation.pool().is_some_and(|src| src.same_budget(dst)),
    }
}

pub(crate) fn classify_batch_allocations(
    batch: &RowVector,
    pool: &MemoryPool,
) -> (usize, SharedSlabs) {
    let mut exclusive = 0usize;
    let mut slabs = SharedSlabs::default();
    batch.visit_allocations_classified(|id, size, is_exclusive| {
        let key = (id, size);
        // Check `has_any_tracked_slabs()` AFTER observing `is_exclusive` (`Arc::strong_count == 1`,
        // Acquire) so any sibling thread that registered `key` in `pool.slabs` and then dropped
        // its `Arc` clone happens-before this check.
        if is_exclusive && (!pool.has_any_tracked_slabs() || !pool.has_tracked_slab(key)) {
            exclusive = exclusive.saturating_add(size);
        } else {
            slabs.insert(key, size);
        }
    });
    (exclusive, slabs)
}

/// Charges an owned batch whose `RowVector` remains encapsulated alongside its `MemoryReservation`
/// so no external caller can clone or re-charge its buffers while `exclusive_bytes` is held.
pub(crate) fn charge_owned_batch_exclusive(
    batch: &RowVector,
    pool: Option<Arc<MemoryPool>>,
    label: &'static str,
    donor: Option<&mut MemoryReservation>,
) -> exn::Result<MemoryReservation, ExecError> {
    let mut reservation = MemoryReservation::new(pool.clone(), label);
    if let Some(pool) = pool.as_deref() {
        let (exclusive, slabs) = classify_batch_allocations(batch, pool);
        reservation.charge_batch_with_exclusive(
            batch_private_bytes(batch),
            exclusive,
            slabs,
            donor,
        )?;
    }
    Ok(reservation)
}

/// Charges a borrowed batch against `pool`, registering all backing slabs in `pool.slabs` so
/// subsequent clones, slices, or concatenations charged against the same pool deduplicate without
/// double-charging.
pub fn charge_batch(
    batch: &RowVector,
    pool: Option<Arc<MemoryPool>>,
    label: &'static str,
    donor: Option<&mut MemoryReservation>,
) -> exn::Result<MemoryReservation, ExecError> {
    let mut reservation = MemoryReservation::new(pool.clone(), label);
    if pool.is_some() {
        let mut slabs = SharedSlabs::default();
        batch.visit_allocations(|id, size| {
            slabs.insert((id, size), size);
        });
        reservation.charge_batch(batch_private_bytes(batch), slabs, donor)?;
    }
    Ok(reservation)
}

/// An owned [`RowVector`] optionally paired with an off-lock pre-charged [`MemoryReservation`].
///
/// Encapsulating `batch` by value guarantees no external clone can be created while an exclusive
/// reservation bypasses `pool.slabs`, until
/// [`crate::memory_pool::spill_buffer::SpillableBatchBuffer::push_precharged`] absorbs it.
pub struct PrechargedBatch {
    pub(crate) batch: RowVector,
    pub(crate) precharged: Option<(usize, MemoryReservation)>,
}

impl PrechargedBatch {
    pub(crate) fn uncharged(batch: RowVector) -> Self {
        Self {
            batch,
            precharged: None,
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn is_precharged(&self) -> bool {
        self.precharged.is_some()
    }

    #[cfg(feature = "test-utils")]
    pub fn exclusive_bytes(&self) -> usize {
        self.precharged
            .as_ref()
            .map_or(0, |(_, res)| res.exclusive_bytes())
    }
}

pub fn try_precharge_batch(
    batch: RowVector,
    pool: Option<Arc<MemoryPool>>,
    label: &'static str,
    allow_spill: bool,
    wave_budget: Option<&std::sync::atomic::AtomicUsize>,
) -> exn::Result<PrechargedBatch, ExecError> {
    if batch.active_rows() == 0 {
        return Ok(PrechargedBatch::uncharged(batch));
    }
    let private = batch_private_bytes(&batch);
    let mut reservation = MemoryReservation::new(pool.clone(), label);
    let mut direct = private;
    if let Some(pool) = pool.as_deref() {
        let (exclusive, slabs) = classify_batch_allocations(&batch, pool);
        direct = private.saturating_add(exclusive);
        if let Some(budget) = wave_budget {
            let est = slabs
                .values()
                .fold(direct, |sum, &size| sum.saturating_add(size));
            let mut rem = budget.load(std::sync::atomic::Ordering::Relaxed);
            loop {
                let Some(next) = rem.checked_sub(est) else {
                    return Ok(PrechargedBatch::uncharged(batch));
                };
                match budget.compare_exchange_weak(
                    rem,
                    next,
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(cur) => rem = cur,
                }
            }
        }
        match reservation.charge_batch_with_exclusive(private, exclusive, slabs, None) {
            Ok(()) => {}
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded && allow_spill => {
                return Ok(PrechargedBatch::uncharged(batch));
            }
            Err(err) => return Err(err),
        }
    }
    Ok(PrechargedBatch {
        batch,
        precharged: Some((direct, reservation)),
    })
}

pub(crate) fn batch_private_bytes(batch: &RowVector) -> usize {
    size_of::<BufferedBatch>()
        .saturating_add(batch.columns.capacity().saturating_mul(size_of::<Vector>()))
}
