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

//! Primary-key cutoff shared by every driver of one global TopN.
//!
//! A driver that retains `fetch` rows publishes the primary key of its worst row. Every row
//! of the global result sorts at or before that value, so a row or a storage split whose
//! best primary key sorts strictly after it cannot reach the result. The published value
//! only ever tightens, and one driver holding `fetch` rows is enough to publish it.

use std::cmp::Ordering;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use goose_ir::ScalarValue;
use goose_ir::SortExpr;
use goose_vector::SplitSortBounds;
use parking_lot::Mutex;

use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::sort::compare_scalars_with_sort;
use crate::operators::sort::scalar_slice_bytes;

/// One published cutoff value with the memory charged for it. Readers share it through an
/// `Arc`, so the charge lasts until the last reader drops its copy, even after a tighter
/// value replaces it.
pub struct PublishedCutoff {
    value: ScalarValue,
    _charge: MemoryReservation,
}

impl PublishedCutoff {
    pub fn value(&self) -> &ScalarValue {
        &self.value
    }
}

pub struct TopNCutoff {
    /// The TopN ordering; the first key is the one published.
    order: Vec<SortExpr>,
    /// Rows equal on the primary key can still differ on a later key.
    ties: bool,
    memory_pool: Option<Arc<MemoryPool>>,
    value: Mutex<Option<Arc<PublishedCutoff>>>,
    /// Incremented on every publication so readers can skip unchanged values.
    version: AtomicU64,
    pruned_splits: AtomicU64,
}

/// The best primary key a split can hold, borrowed from its bounds.
enum Best<'a> {
    Unknown,
    Empty,
    Null,
    Value(&'a ScalarValue),
}

impl TopNCutoff {
    pub fn new(
        order: &[SortExpr],
        fetch: usize,
        memory_pool: Option<Arc<MemoryPool>>,
    ) -> Option<Arc<Self>> {
        (!order.is_empty() && fetch > 0).then(|| {
            Arc::new(Self {
                order: order.to_vec(),
                ties: order.len() > 1,
                memory_pool,
                value: Mutex::new(None),
                version: AtomicU64::new(0),
                pruned_splits: AtomicU64::new(0),
            })
        })
    }

    pub(crate) fn primary(&self) -> &SortExpr {
        &self.order[0]
    }

    pub(crate) fn order(&self) -> &[SortExpr] {
        &self.order
    }

    pub(crate) fn memory_pool(&self) -> Option<&Arc<MemoryPool>> {
        self.memory_pool.as_ref()
    }

    /// Whether a row whose primary key compares as `order` to the cutoff is excluded.
    #[inline]
    pub(crate) fn excludes_order(&self, order: Ordering) -> bool {
        order.is_gt() || (order.is_eq() && !self.ties)
    }

    /// Tighten the cutoff to the worst primary key among `fetch` retained rows. Each value
    /// is charged before it is copied; a value whose charge is refused is not published,
    /// since the cutoff only prunes work.
    pub fn publish(&self, worst: &ScalarValue) {
        let mut slot = self.value.lock();
        if slot
            .as_deref()
            .is_some_and(|current| self.compare(worst, &current.value) != Some(Ordering::Less))
        {
            return;
        }
        let mut charge = MemoryReservation::new(self.memory_pool.clone(), "TopNCutoff");
        if charge
            .try_grow(scalar_slice_bytes(std::slice::from_ref(worst)))
            .is_err()
        {
            return;
        }
        *slot = Some(Arc::new(PublishedCutoff {
            value: worst.clone(),
            _charge: charge,
        }));
        self.version
            .fetch_add(1, std::sync::atomic::Ordering::Release);
    }

    pub fn version(&self) -> u64 {
        self.version.load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn current(&self) -> Option<Arc<PublishedCutoff>> {
        self.value.lock().clone()
    }

    /// Drops the published value once every driver has finished ingesting, so its charge
    /// is released as soon as no driver still holds it and cannot crowd out the final
    /// merge. Nothing is pruned by a retired cutoff.
    pub fn retire(&self) {
        let retired = self.value.lock().take();
        self.version
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        drop(retired);
    }

    /// The best primary key any row of a split can have, borrowed from its bounds.
    fn best<'a>(&self, bounds: Option<&'a SplitSortBounds>) -> Best<'a> {
        let Some(bounds) = bounds else {
            return Best::Unknown;
        };
        let primary = self.primary();
        match &bounds.values {
            _ if bounds.may_contain_nulls && primary.nulls_first => Best::Null,
            Some((min, max)) => Best::Value(if primary.asc { min } else { max }),
            None if bounds.may_contain_nulls => Best::Null,
            None => Best::Empty,
        }
    }

    /// Schedules splits by their best possible primary key, moved out of their bounds.
    /// Splits with unknown bounds come first because they can never be skipped.
    pub fn split_order(&self, bounds: Option<SplitSortBounds>) -> SplitRank {
        let primary = self.primary();
        match bounds {
            None => SplitRank::Unknown,
            Some(bounds) => match bounds.values {
                _ if bounds.may_contain_nulls && primary.nulls_first => {
                    SplitRank::Best(ScalarValue::Null(primary.expr.get_type()))
                }
                Some((min, max)) => SplitRank::Best(if primary.asc { min } else { max }),
                None if bounds.may_contain_nulls => {
                    SplitRank::Best(ScalarValue::Null(primary.expr.get_type()))
                }
                None => SplitRank::Empty,
            },
        }
    }

    pub fn rank_cmp(&self, a: &SplitRank, b: &SplitRank) -> Ordering {
        match (a, b) {
            (SplitRank::Best(x), SplitRank::Best(y)) => {
                self.compare(x, y).unwrap_or(Ordering::Equal)
            }
            _ => a.class().cmp(&b.class()),
        }
    }

    /// Whether no row of a split with these bounds can reach the result. Unknown bounds
    /// return before the published value is read; nothing is copied.
    pub(crate) fn dominates(&self, bounds: Option<&SplitSortBounds>) -> bool {
        let best = self.best(bounds);
        if matches!(best, Best::Unknown) || self.version() == 0 {
            return false;
        }
        let Some(cutoff) = self.current() else {
            return false;
        };
        let cutoff = &cutoff.value;
        let order = match best {
            Best::Unknown => return false,
            Best::Empty => return true,
            Best::Null if cutoff.is_null() => Some(Ordering::Equal),
            Best::Null if self.primary().nulls_first => Some(Ordering::Less),
            Best::Null => Some(Ordering::Greater),
            Best::Value(value) => self.compare(value, cutoff),
        };
        order.is_some_and(|order| self.excludes_order(order))
    }

    /// [`Self::dominates`] for a split ranked by [`Self::split_order`].
    pub(crate) fn dominates_rank(&self, rank: &SplitRank) -> bool {
        if self.version() == 0 {
            return false;
        }
        match rank {
            SplitRank::Unknown => false,
            SplitRank::Empty => true,
            SplitRank::Best(best) => self.current().is_some_and(|cutoff| {
                self.compare(best, &cutoff.value)
                    .is_some_and(|order| self.excludes_order(order))
            }),
        }
    }

    /// [`Self::dominates`], counting each split it skips.
    pub fn excludes_split(&self, bounds: Option<&SplitSortBounds>) -> bool {
        let excluded = self.dominates(bounds);
        if excluded {
            self.pruned_splits
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        excluded
    }

    pub fn pruned_splits(&self) -> u64 {
        self.pruned_splits
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// SQL order of two primary keys, or `None` when their types cannot be compared exactly.
    fn compare(&self, a: &ScalarValue, b: &ScalarValue) -> Option<Ordering> {
        (a.is_null() || b.is_null() || a.data_type() == b.data_type())
            .then(|| compare_scalars_with_sort(a, b, self.primary()))
    }
}

/// Scheduling class of one storage split under a TopN cutoff.
pub enum SplitRank {
    Unknown,
    Best(ScalarValue),
    Empty,
}

impl SplitRank {
    fn class(&self) -> u8 {
        match self {
            Self::Unknown => 0,
            Self::Best(_) => 1,
            Self::Empty => 2,
        }
    }
}
