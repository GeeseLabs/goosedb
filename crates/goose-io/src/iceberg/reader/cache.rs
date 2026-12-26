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

//! Bounded weak-dedup caches shared across Iceberg footers, `.goose` files, and delete sets.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::hash::Hash;
use std::sync::Arc;
use std::sync::Weak;

/// Bounded FIFO resident cache with `Weak` deduplication for live readers.
///
/// While any caller holds an `Arc<V>`, repeated lookups hit the weak map even after eviction
/// from the bounded resident ring. Eviction is governed by `max_entries` and `max_bytes`.
pub(super) struct BoundedWeakCache<K, V> {
    entries: HashMap<K, Weak<V>>,
    resident: VecDeque<(Arc<V>, usize)>,
    resident_bytes: usize,
    max_entries: usize,
    max_bytes: usize,
}

impl<K: Eq + Hash, V> BoundedWeakCache<K, V> {
    pub(super) fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            entries: HashMap::new(),
            resident: VecDeque::new(),
            resident_bytes: 0,
            max_entries,
            max_bytes,
        }
    }

    pub(super) fn get<Q>(&self, key: &Q) -> Option<Arc<V>>
    where
        K: std::borrow::Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        self.entries.get(key)?.upgrade()
    }

    pub(super) fn live(&self) -> impl Iterator<Item = (&K, Arc<V>)> {
        self.entries
            .iter()
            .filter_map(|(key, value)| Some((key, value.upgrade()?)))
    }

    #[cfg(feature = "test-utils")]
    pub(super) fn live_len(&self) -> usize {
        self.entries
            .values()
            .filter(|weak| weak.strong_count() > 0)
            .count()
    }

    /// Inserts `value` if not already live, pinning it in the resident ring when `bytes <=
    /// max_bytes`.
    pub(super) fn insert(&mut self, key: K, value: Arc<V>, bytes: usize) -> (Arc<V>, bool) {
        if let Some(existing) = self.entries.get(&key).and_then(Weak::upgrade) {
            return (existing, false);
        }
        let sweep_at = self.max_entries.saturating_mul(2).max(64);
        if self.entries.len() >= sweep_at {
            self.entries.retain(|_, weak| weak.strong_count() > 0);
        }
        self.entries.insert(key, Arc::downgrade(&value));
        if self.max_entries > 0 && bytes <= self.max_bytes {
            while !self.resident.is_empty()
                && (self.resident.len() >= self.max_entries
                    || self.resident_bytes.saturating_add(bytes) > self.max_bytes)
            {
                if let Some((_, evicted_bytes)) = self.resident.pop_front() {
                    self.resident_bytes = self.resident_bytes.saturating_sub(evicted_bytes);
                }
            }
            self.resident.push_back((Arc::clone(&value), bytes));
            self.resident_bytes = self.resident_bytes.saturating_add(bytes);
        }
        (value, true)
    }
}
