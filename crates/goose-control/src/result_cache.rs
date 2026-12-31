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

//! Snapshot-keyed bounded memory result cache for deterministic read-only queries.

mod fingerprint;
mod probe;

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::Schema;
use goose_vector::RowVector;
use parking_lot::Mutex;
use serde::Deserialize;
use serde::Serialize;

#[cfg(feature = "test-utils")]
pub use self::fingerprint::plan_fingerprint;
pub(crate) use self::probe::CacheProbe;
pub(crate) use self::probe::CacheProbeContext;
pub(crate) use self::probe::extract_cache_probe;
pub(crate) use self::probe::local_goose_revision;
pub use self::probe::plan_is_deterministic;

pub const DEFAULT_RESULT_CACHE_MAX_BYTES: usize = 64 * 1024 * 1024;
pub const DEFAULT_RESULT_CACHE_MAX_ENTRY_BYTES: usize = 4 * 1024 * 1024;
/// The default budget takes at most this fraction of the coordinator memory limit.
const DEFAULT_MEMORY_LIMIT_DIVISOR: usize = 16;

fn deserialize_byte_size<'de, D>(de: D) -> Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = serde_json::Value::deserialize(de)?;
    let bytes = match value {
        serde_json::Value::Number(n) => n.as_u64(),
        serde_json::Value::String(text) => goose_ir::parse_byte_size(&text).ok(),
        _ => None,
    }
    .ok_or_else(|| {
        serde::de::Error::custom(
            "invalid byte size; expected non-negative integer bytes or a size such as 64MiB",
        )
    })?;
    usize::try_from(bytes).map_err(|_| serde::de::Error::custom("byte size exceeds platform usize"))
}

fn default_serde_enabled() -> bool {
    true
}

fn default_max_bytes() -> usize {
    DEFAULT_RESULT_CACHE_MAX_BYTES
}

fn default_max_entry_bytes() -> usize {
    DEFAULT_RESULT_CACHE_MAX_ENTRY_BYTES
}

/// Configuration for the server-side snapshot-keyed query result cache.
///
/// Defaults to disabled (`enabled: false`) on `ControlPlaneConfig::default()` so callers opt
/// into cross-query result caching explicitly via [`ResultCacheConfig::enabled`] or TOML/JSON
/// configuration (`max_size` / `max_entry_size`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResultCacheConfig {
    #[serde(default = "default_serde_enabled")]
    pub enabled: bool,
    #[serde(
        rename = "max_size",
        default = "default_max_bytes",
        deserialize_with = "deserialize_byte_size"
    )]
    pub max_bytes: usize,
    #[serde(
        rename = "max_entry_size",
        default = "default_max_entry_bytes",
        deserialize_with = "deserialize_byte_size"
    )]
    pub max_entry_bytes: usize,
}

impl Default for ResultCacheConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            max_bytes: DEFAULT_RESULT_CACHE_MAX_BYTES,
            max_entry_bytes: DEFAULT_RESULT_CACHE_MAX_ENTRY_BYTES,
        }
    }
}

impl ResultCacheConfig {
    pub fn enabled() -> Self {
        Self {
            enabled: true,
            ..Self::default()
        }
    }

    pub fn bounded(max_bytes: usize, max_entry_bytes: usize) -> Self {
        Self {
            enabled: max_bytes > 0 && max_entry_bytes > 0,
            max_bytes,
            max_entry_bytes,
        }
    }

    /// Resolves an explicit byte budget, where zero disables the cache. Without one, uses
    /// [`DEFAULT_RESULT_CACHE_MAX_BYTES`] or a sixteenth of `memory_limit`, whichever is smaller.
    pub fn for_server(max_bytes: Option<usize>, memory_limit: Option<usize>) -> Self {
        let max_bytes = max_bytes.unwrap_or_else(|| {
            memory_limit.map_or(DEFAULT_RESULT_CACHE_MAX_BYTES, |limit| {
                DEFAULT_RESULT_CACHE_MAX_BYTES.min(limit / DEFAULT_MEMORY_LIMIT_DIVISOR)
            })
        });
        Self::bounded(
            max_bytes,
            DEFAULT_RESULT_CACHE_MAX_ENTRY_BYTES.min(max_bytes),
        )
    }

    pub fn disabled() -> Self {
        Self {
            enabled: false,
            max_bytes: 0,
            max_entry_bytes: 0,
        }
    }

    pub fn is_active(&self) -> bool {
        self.enabled && self.max_bytes > 0 && self.max_entry_bytes > 0
    }
}

/// Live telemetry counters for the server-side query result cache.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResultCacheStats {
    pub enabled: bool,
    pub hits: u64,
    pub misses: u64,
    pub bypasses: u64,
    pub oversized_skips: u64,
    pub evictions: u64,
    pub entries: usize,
    pub bytes: usize,
    pub max_bytes: usize,
    pub max_entry_bytes: usize,
}

/// Collision-resistant 256-bit key binding tenant, permission domain, session
/// context, normalized query plan, and deterministic table version fingerprints.
///
/// The epoch ties the key to one cache generation. A query that was already running when
/// [`ResultCache::clear`] was called can neither read nor publish an entry afterwards.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ResultCacheKey {
    digest: [u8; 32],
    epoch: u64,
}

impl ResultCacheKey {
    pub(crate) fn new(digest: [u8; 32], epoch: u64) -> Self {
        Self { digest, epoch }
    }
}

/// Immutable cached result payload shared across concurrent readers.
#[derive(Clone, Debug)]
pub struct CachedQueryResult {
    pub schema: Schema,
    pub batches: Vec<RowVector>,
    pub total_rows: usize,
    pub approx_bytes: usize,
    pub referenced_tables: Option<Vec<String>>,
    pub logical_plan: String,
    pub optimized_plan: String,
    pub physical_plan: String,
    pub profile: Option<crate::ProfileNodeDto>,
}

pub(crate) fn entry_approx_bytes(
    batches: &[RowVector],
    schema: &Schema,
    response: &crate::QueryExecutionResponse,
) -> usize {
    let mut bytes = batches_approx_bytes(batches)
        .saturating_add(response.logical_plan.len())
        .saturating_add(response.optimized_plan.len())
        .saturating_add(response.physical_plan.len());
    for field in schema.fields() {
        bytes = bytes
            .saturating_add(size_of_val(field))
            .saturating_add(field.name.len())
            .saturating_add(field.qualifier.as_ref().map_or(0, String::len));
    }
    for table in response.referenced_tables.iter().flatten() {
        bytes = bytes
            .saturating_add(size_of_val(table))
            .saturating_add(table.len());
    }
    if let Some(profile) = &response.profile {
        // Estimate nested operators, stage memory and shuffle diagnostics without a second buffer.
        struct Count(usize);
        impl std::io::Write for Count {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0 = self.0.saturating_add(buf.len());
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut count = Count(bytes);
        return serde_json::to_writer(&mut count, profile).map_or(usize::MAX, |()| count.0);
    }
    bytes
}

struct CacheEntry {
    value: Arc<CachedQueryResult>,
    access_tick: u64,
}

#[derive(Default)]
struct CacheInner {
    entries: HashMap<ResultCacheKey, CacheEntry>,
    lru: BTreeSet<(u64, ResultCacheKey)>,
    epoch: u64,
    tick: u64,
    bytes: usize,
    hits: u64,
    misses: u64,
    bypasses: u64,
    oversized_skips: u64,
    evictions: u64,
}

/// Thread-safe, byte-bounded LRU query result cache.
pub struct ResultCache {
    cfg: ResultCacheConfig,
    inner: Mutex<CacheInner>,
}

impl ResultCache {
    pub fn new(cfg: ResultCacheConfig) -> Self {
        Self {
            cfg,
            inner: Mutex::default(),
        }
    }

    pub fn config(&self) -> &ResultCacheConfig {
        &self.cfg
    }

    pub fn is_active(&self) -> bool {
        self.cfg.is_active()
    }

    pub fn max_entry_bytes(&self) -> usize {
        self.cfg.max_entry_bytes.min(self.cfg.max_bytes)
    }

    pub fn get(&self, key: &ResultCacheKey) -> Option<Arc<CachedQueryResult>> {
        if !self.cfg.is_active() {
            return None;
        }
        let mut inner = self.inner.lock();
        let next_tick = inner.tick.wrapping_add(1);
        if let Some(entry) = inner.entries.get_mut(key) {
            let old_tick = entry.access_tick;
            entry.access_tick = next_tick;
            let value = Arc::clone(&entry.value);
            inner.tick = next_tick;
            inner.lru.remove(&(old_tick, *key));
            inner.lru.insert((next_tick, *key));
            inner.hits = inner.hits.saturating_add(1);
            Some(value)
        } else {
            inner.misses = inner.misses.saturating_add(1);
            None
        }
    }

    pub fn insert(&self, key: ResultCacheKey, value: CachedQueryResult) {
        if !self.cfg.is_active() {
            return;
        }
        let entry_bytes = value.approx_bytes;
        let max_entry = self.max_entry_bytes();
        if entry_bytes > max_entry {
            self.record_oversized_skip();
            return;
        }
        let mut inner = self.inner.lock();
        if key.epoch != inner.epoch {
            return;
        }
        if let Some(existing) = inner.entries.remove(&key) {
            inner.lru.remove(&(existing.access_tick, key));
            inner.bytes = inner.bytes.saturating_sub(existing.value.approx_bytes);
        }
        while inner.bytes.saturating_add(entry_bytes) > self.cfg.max_bytes {
            let Some((_, oldest_key)) = inner.lru.pop_first() else {
                break;
            };
            if let Some(evicted) = inner.entries.remove(&oldest_key) {
                inner.bytes = inner.bytes.saturating_sub(evicted.value.approx_bytes);
                inner.evictions = inner.evictions.saturating_add(1);
            }
        }
        let tick = inner.tick.wrapping_add(1);
        inner.tick = tick;
        inner.bytes = inner.bytes.saturating_add(entry_bytes);
        inner.entries.insert(
            key,
            CacheEntry {
                value: Arc::new(value),
                access_tick: tick,
            },
        );
        inner.lru.insert((tick, key));
    }

    pub(crate) fn record_oversized_skip(&self) {
        let mut inner = self.inner.lock();
        inner.oversized_skips = inner.oversized_skips.saturating_add(1);
    }

    pub fn record_bypass(&self) {
        if !self.cfg.is_active() {
            return;
        }
        let mut inner = self.inner.lock();
        inner.bypasses = inner.bypasses.saturating_add(1);
    }

    /// Drops every entry and invalidates keys computed before this call.
    pub fn clear(&self) {
        let retired = {
            let mut inner = self.inner.lock();
            inner.epoch = inner.epoch.wrapping_add(1);
            inner.lru.clear();
            inner.bytes = 0;
            std::mem::take(&mut inner.entries)
        };
        // Release cached batches without blocking concurrent lookups.
        drop(retired);
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.inner.lock().epoch
    }

    pub fn stats(&self) -> ResultCacheStats {
        let inner = self.inner.lock();
        ResultCacheStats {
            enabled: self.cfg.is_active(),
            hits: inner.hits,
            misses: inner.misses,
            bypasses: inner.bypasses,
            oversized_skips: inner.oversized_skips,
            evictions: inner.evictions,
            entries: inner.entries.len(),
            bytes: inner.bytes,
            max_bytes: self.cfg.max_bytes,
            max_entry_bytes: self.cfg.max_entry_bytes,
        }
    }
}

/// Estimates retained memory footprint of a batch slice for cache accounting.
pub fn batches_approx_bytes(batches: &[RowVector]) -> usize {
    const PER_BATCH_OVERHEAD: usize = 64;
    batches
        .iter()
        .map(|b| b.approx_memory_bytes().max(PER_BATCH_OVERHEAD))
        .fold(PER_BATCH_OVERHEAD, usize::saturating_add)
}
