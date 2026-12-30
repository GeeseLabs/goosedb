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

//! Producer-side shuffle runtime-filter summary allocation and finalization.

use std::sync::Arc;

use crate::distributed::protocol::BucketStat;
use crate::distributed::protocol::KeyRange;
use crate::distributed::protocol::OutgoingExchange;
use crate::distributed::shuffle::DIRECT_BLOOM_MIN_WORDS;
use crate::distributed::shuffle::EXACT_REPLAY_KEYS;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;

pub(crate) struct ShuffleFilterSummary {
    pub(crate) shared_words: Vec<Vec<u64>>,
    pub(crate) membership_words: Vec<usize>,
    pub(crate) observed_keys: Vec<Option<Vec<i64>>>,
    pub(crate) initial_ranges: Vec<(u32, KeyRange)>,
    pub(crate) composite_shared_words: Vec<Vec<u64>>,
    pub(crate) composite_membership_words: Vec<usize>,
    pub(crate) initial_composites: Vec<(Vec<u32>, KeyRange)>,
    _charge: MemoryReservation,
}

impl ShuffleFilterSummary {
    /// Allocates and charges single-key and composite runtime-filter summary buffers once per
    /// producer stage. Declined keys still report min/max bounds and residue masks without words.
    pub(crate) fn allocate(exchange: &OutgoingExchange, pool: &Arc<MemoryPool>) -> Self {
        let mut charge = MemoryReservation::new(Some(pool.clone()), "Shuffle key summary");
        let granted: Vec<usize> = exchange
            .filter_keys
            .iter()
            .map(|&(_, words)| {
                let w = words as usize;
                if w > 0 && charge.try_grow(w * 8).is_ok() {
                    w
                } else {
                    0
                }
            })
            .collect();
        let shared_words: Vec<Vec<u64>> = granted
            .iter()
            .map(|&w| {
                if w > DIRECT_BLOOM_MIN_WORDS {
                    vec![0; w]
                } else {
                    Vec::new()
                }
            })
            .collect();
        let membership_words: Vec<usize> = granted
            .iter()
            .map(|&w| if w > DIRECT_BLOOM_MIN_WORDS { 0 } else { w })
            .collect();
        let observed_keys: Vec<Option<Vec<i64>>> = shared_words
            .iter()
            .map(|words| {
                (!words.is_empty() && charge.try_grow(EXACT_REPLAY_KEYS * 8).is_ok()).then(Vec::new)
            })
            .collect();
        let initial_ranges: Vec<(u32, KeyRange)> = exchange
            .filter_keys
            .iter()
            .map(|&(slot, _)| (slot, KeyRange::default()))
            .collect();
        let composite_granted: Vec<usize> = exchange
            .composite_filter_keys
            .iter()
            .map(|&(_, words)| {
                let w = words as usize;
                if w > 0 && charge.try_grow(w * 8).is_ok() {
                    w
                } else {
                    0
                }
            })
            .collect();
        let composite_shared_words: Vec<Vec<u64>> = composite_granted
            .iter()
            .map(|&w| {
                if w > DIRECT_BLOOM_MIN_WORDS {
                    vec![0; w]
                } else {
                    Vec::new()
                }
            })
            .collect();
        let composite_membership_words: Vec<usize> = composite_granted
            .iter()
            .map(|&w| if w > DIRECT_BLOOM_MIN_WORDS { 0 } else { w })
            .collect();
        let initial_composites: Vec<(Vec<u32>, KeyRange)> = exchange
            .composite_filter_keys
            .iter()
            .map(|(slots, _)| (slots.clone(), KeyRange::default()))
            .collect();

        Self {
            shared_words,
            membership_words,
            observed_keys,
            initial_ranges,
            composite_shared_words,
            composite_membership_words,
            initial_composites,
            _charge: charge,
        }
    }

    pub(crate) fn finalize_into_stats(
        self,
        stats: &mut [BucketStat],
        observed: Vec<Option<Vec<i64>>>,
    ) {
        if let Some(stat) = stats.iter_mut().find(|stat| !stat.key_ranges.is_empty()) {
            for (((_, range), words), keys) in stat
                .key_ranges
                .iter_mut()
                .zip(self.shared_words)
                .zip(observed)
            {
                if !words.is_empty() && range.mask != 0 {
                    if range.typed_bounds.is_tracked() {
                        let bounds = std::mem::take(&mut range.typed_bounds);
                        *range = KeyRange::from_shared_typed(range.mask, words, bounds);
                    } else {
                        *range =
                            KeyRange::from_shared(range.min, range.max, range.mask, words, keys);
                    }
                }
            }
        }
        if let Some(stat) = stats
            .iter_mut()
            .find(|stat| !stat.composite_key_blooms.is_empty())
        {
            for ((_, range), words) in stat
                .composite_key_blooms
                .iter_mut()
                .zip(self.composite_shared_words)
            {
                if !words.is_empty() && range.mask != 0 {
                    *range = KeyRange::from_shared_typed(
                        range.mask,
                        words,
                        crate::distributed::protocol::wire::TypedBounds::Absent,
                    );
                }
            }
        }
    }
}
