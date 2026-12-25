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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_io::GooseTableSource;
use goose_io::IcebergTableSource;
use goose_io::MemoryTableSource;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_io::TextTableSource;
use goose_io::credentials::StorageCredentials;
use goose_io::workspace::ViewSpec;
use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use parking_lot::Mutex;
use serde::Deserialize;
use serde::Serialize;

use crate::catalog::CatalogState;
use crate::catalog::Registration;
use crate::catalog_refresh::FileStamp;
use crate::catalog_refresh::location_stamps;
use crate::catalog_refresh::parquet_location_stamps;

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

#[derive(Debug, Clone, PartialEq, Eq)]
enum SourceFingerprint {
    Iceberg {
        location: String,
        metadata_location: Option<String>,
        active_snapshot_id: Option<i64>,
        current_snapshot_id: Option<i64>,
        pinned: Option<i64>,
        format_version: i32,
        metadata: Option<FileStamp>,
    },
    Files {
        kind: &'static str,
        stamps: Vec<FileStamp>,
    },
    Memory {
        name: String,
        revision: String,
        catalog_revision: u64,
        rows: Option<u64>,
        bytes: Option<u64>,
    },
    Sample {
        name: String,
        rows: Option<u64>,
        bytes: Option<u64>,
    },
}

fn hash_str(h: &mut blake3::Hasher, value: &str) {
    h.update(&(value.len() as u64).to_le_bytes());
    h.update(value.as_bytes());
}

fn hash_opt_str(h: &mut blake3::Hasher, value: Option<&str>) {
    match value {
        Some(v) => {
            h.update(&[1]);
            hash_str(h, v);
        }
        None => {
            h.update(&[0]);
        }
    }
}

fn hash_opt_i64(h: &mut blake3::Hasher, value: Option<i64>) {
    match value {
        Some(v) => {
            h.update(&[1]);
            h.update(&v.to_le_bytes());
        }
        None => {
            h.update(&[0]);
        }
    }
}

fn hash_stamp(h: &mut blake3::Hasher, stamp: &FileStamp) {
    hash_str(h, &stamp.0);
    h.update(&stamp.1.to_le_bytes());
    h.update(&stamp.2.to_le_bytes());
}

fn hash_source_fingerprint(h: &mut blake3::Hasher, name: &str, fp: &SourceFingerprint) {
    hash_str(h, name);
    match fp {
        SourceFingerprint::Iceberg {
            location,
            metadata_location,
            active_snapshot_id,
            current_snapshot_id,
            pinned,
            format_version,
            metadata,
        } => {
            h.update(&[1]);
            hash_str(h, location);
            hash_opt_str(h, metadata_location.as_deref());
            hash_opt_i64(h, *active_snapshot_id);
            hash_opt_i64(h, *current_snapshot_id);
            hash_opt_i64(h, *pinned);
            h.update(&format_version.to_le_bytes());
            match metadata {
                Some(stamp) => {
                    h.update(&[1]);
                    hash_stamp(h, stamp);
                }
                None => {
                    h.update(&[0]);
                }
            }
        }
        SourceFingerprint::Files { kind, stamps } => {
            h.update(&[2]);
            hash_str(h, kind);
            h.update(&(stamps.len() as u64).to_le_bytes());
            for stamp in stamps {
                hash_stamp(h, stamp);
            }
        }
        SourceFingerprint::Memory {
            name,
            revision,
            catalog_revision,
            rows,
            bytes,
        } => {
            h.update(&[3]);
            hash_str(h, name);
            hash_str(h, revision);
            h.update(&catalog_revision.to_le_bytes());
            h.update(&rows.unwrap_or(u64::MAX).to_le_bytes());
            h.update(&bytes.unwrap_or(u64::MAX).to_le_bytes());
        }
        SourceFingerprint::Sample { name, rows, bytes } => {
            h.update(&[4]);
            hash_str(h, name);
            h.update(&rows.unwrap_or(u64::MAX).to_le_bytes());
            h.update(&bytes.unwrap_or(u64::MAX).to_le_bytes());
        }
    }
}

/// Scans raw SQL text (skipping comments and quoted literals/identifiers) for
/// volatile functions or clauses that may be folded during SQL binding (such as
/// `NOW()`, `CURRENT_TIMESTAMP`, `CURRENT_DATE`) or evaluated non-deterministically.
pub fn sql_contains_nondeterministic_token(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0;
    while i < len {
        let b = bytes[i];
        // Line comment `-- ...`
        if b == b'-' && i + 1 < len && bytes[i + 1] == b'-' {
            i += 2;
            while i < len && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        // Block comment `/* ... */`
        if b == b'/' && i + 1 < len && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < len && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(len);
            continue;
        }
        // Both strings and quoted identifiers escape the delimiter by doubling it.
        if matches!(b, b'\'' | b'"') {
            i += 1;
            while i < len {
                let current = bytes[i];
                i += 1;
                if current == b {
                    if bytes.get(i) != Some(&b) {
                        break;
                    }
                    i += 1;
                }
            }
            continue;
        }
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            i += 1;
            while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let ident = &sql[start..i];
            if is_nondeterministic_sql_keyword(ident) {
                return true;
            }
            continue;
        }
        i += 1;
    }
    false
}

fn is_nondeterministic_sql_keyword(ident: &str) -> bool {
    [
        "NOW",
        "CURRENT_TIMESTAMP",
        "CURRENT_DATE",
        "CURRENT_TIME",
        "LOCALTIMESTAMP",
        "LOCALTIME",
        "RANDOM",
        "UUID",
        "UUID_V7",
        "CURRENT_USER",
        "SESSION_USER",
        "TABLESAMPLE",
        "SAMPLE_PRIORITY",
    ]
    .iter()
    .any(|kw| ident.eq_ignore_ascii_case(kw))
}

/// Whether `sql`, or any workspace view it reaches through other views, names a volatile
/// function. Binding folds such calls into literals, so the plan alone cannot show them.
fn reaches_volatile_sql(sql: &str, views: &BTreeMap<String, ViewSpec>) -> bool {
    let mut pending = vec![sql];
    let mut seen = BTreeSet::new();
    while let Some(text) = pending.pop() {
        if sql_contains_nondeterministic_token(text) {
            return true;
        }
        let text = text.to_ascii_lowercase();
        for (name, view) in views {
            if text.contains(&name.to_ascii_lowercase()) && seen.insert(name) {
                pending.push(&view.sql);
            }
        }
    }
    false
}

fn expr_is_deterministic(expr: &Expr) -> bool {
    !expr.any_expr(&mut |node| match node {
        Expr::ScalarFunction { func, .. } => {
            matches!(
                func,
                ScalarFunc::Uuid
                    | ScalarFunc::UuidV7
                    | ScalarFunc::Random
                    | ScalarFunc::SamplePriority
            ) || (!func.is_deterministic() && *func != ScalarFunc::Unnest)
        }
        Expr::ScalarSubquery(sub)
        | Expr::Exists { subquery: sub, .. }
        | Expr::InSubquery { subquery: sub, .. } => !plan_is_deterministic(sub),
        _ => false,
    })
}

/// Returns `true` when every expression in `plan` (including nested subqueries and CTEs) is
/// deterministic.
pub fn plan_is_deterministic(plan: &LogicalPlan) -> bool {
    let mut deterministic = true;
    let _ = plan.try_visit(&mut |node| -> Result<(), ()> {
        let ok = match node {
            LogicalPlan::TableScan(scan) => scan.filters.iter().all(expr_is_deterministic),
            LogicalPlan::Filter { predicate, .. } => expr_is_deterministic(predicate),
            LogicalPlan::Project { exprs, .. } => exprs.iter().all(expr_is_deterministic),
            LogicalPlan::Aggregate {
                group_exprs,
                aggr_exprs,
                ..
            } => {
                group_exprs.iter().all(expr_is_deterministic)
                    && aggr_exprs.iter().all(expr_is_deterministic)
            }
            LogicalPlan::Join { condition, .. } => {
                condition.as_ref().is_none_or(expr_is_deterministic)
            }
            LogicalPlan::Sort { exprs, .. } => exprs.iter().all(|s| expr_is_deterministic(&s.expr)),
            LogicalPlan::Window { window_exprs, .. } => window_exprs.iter().all(|w| {
                w.args.iter().all(expr_is_deterministic)
                    && w.partition_by.iter().all(expr_is_deterministic)
                    && w.order_by.iter().all(|s| expr_is_deterministic(&s.expr))
                    && w.filter.as_deref().is_none_or(expr_is_deterministic)
            }),
            LogicalPlan::Unnest {
                outer_on, exprs, ..
            } => {
                outer_on.as_ref().is_none_or(expr_is_deterministic)
                    && exprs.iter().all(expr_is_deterministic)
            }
            LogicalPlan::WithCtes { ctes, .. } => {
                ctes.iter().all(|cte| plan_is_deterministic(&cte.plan))
            }
            LogicalPlan::CteRef { .. }
            | LogicalPlan::Limit { .. }
            | LogicalPlan::Union { .. }
            | LogicalPlan::Values { .. } => true,
        };
        if !ok {
            deterministic = false;
            return Err(());
        }
        Ok(())
    });
    deterministic
}

fn source_credentials(
    state: &CatalogState,
    table_name: &str,
    source: &dyn TableSource,
) -> StorageCredentials {
    if let Some(rec) = state.table_record(table_name) {
        let creds = rec.storage_credentials();
        if !creds.is_empty() {
            return creds.with_location_policy(state.session.location_policy().clone());
        }
    }
    StorageCredentials::from_wire_entries(source.storage_credentials_wire())
        .unwrap_or_default()
        .with_location_policy(state.session.location_policy().clone())
}

#[derive(Clone)]
enum SourceProbe {
    Iceberg {
        location: String,
        metadata_location: Option<String>,
        active_snapshot_id: Option<i64>,
        current_snapshot_id: Option<i64>,
        pinned: Option<i64>,
        format_version: i32,
        metadata: Option<FileStamp>,
    },
    ParquetReady {
        stamps: Vec<FileStamp>,
    },
    ParquetPending {
        keys: Vec<String>,
        creds: StorageCredentials,
    },
    TextPending {
        keys: Vec<String>,
        registered_location: Option<String>,
        creds: StorageCredentials,
    },
    GoosePending {
        revision: Option<String>,
        keys: Vec<String>,
        registered_location: Option<String>,
        creds: StorageCredentials,
    },
    Memory {
        name: String,
        revision: String,
        catalog_revision: u64,
        rows: Option<u64>,
        bytes: Option<u64>,
    },
    Sample {
        name: String,
        rows: Option<u64>,
        bytes: Option<u64>,
    },
}

fn discover_local_goose_files(dir: &Path) -> std::io::Result<Vec<PathBuf>> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if name.to_string_lossy().starts_with('.') {
                continue;
            }
            let path = entry.path();
            let ft = entry.file_type()?;
            if ft.is_dir() {
                walk(&path, out)?;
            } else if ft.is_file()
                && path
                    .extension()
                    .and_then(|ext| ext.to_str())
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("goose"))
            {
                out.push(path);
            }
        }
        Ok(())
    }
    let mut files = Vec::new();
    walk(dir, &mut files)?;
    files.sort();
    Ok(files)
}

fn goose_revision(stamps: &[FileStamp]) -> String {
    let mut hash = blake3::Hasher::new();
    for stamp in stamps {
        hash_stamp(&mut hash, stamp);
    }
    hash.finalize().to_hex().to_string()
}

pub(crate) fn local_goose_revision(location: &str) -> Option<String> {
    if goose_io::is_remote_uri(location) || goose_io::contains_glob(location) {
        return None;
    }
    let path = goose_io::local_path_from_location(location).ok()?;
    let paths = if path.is_dir() {
        discover_local_goose_files(&path).ok()?
    } else {
        vec![path]
    };
    let paths: Vec<PathBuf> = paths.iter().map(|p| normalize_local_path(p)).collect();
    let stamps = crate::catalog_refresh::parquet_stamps(&paths).ok()?;
    Some(goose_revision(&stamps))
}

fn normalize_local_path(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

fn extract_source_probe(
    table_name: &str,
    source: &Arc<dyn TableSource>,
    state: &CatalogState,
) -> Option<SourceProbe> {
    let any = source.as_any();
    let matches_catalog = state
        .session
        .catalog()
        .get(table_name)
        .is_some_and(|registered| Arc::ptr_eq(registered, source));
    let reg_stamp = matches_catalog
        .then(|| state.registrations.get(table_name))
        .flatten();
    if let Some(iceberg) = any.downcast_ref::<IcebergTableSource>() {
        let (pinned, metadata) = match reg_stamp.map(|s| &s.registration) {
            Some(Registration::Iceberg {
                pinned, metadata, ..
            }) => (*pinned, metadata.clone()),
            _ => (None, None),
        };
        let active_snapshot_id = iceberg.active_snapshot_id();
        let metadata_location = iceberg.metadata_location().map(str::to_owned);
        if active_snapshot_id.is_none() && metadata_location.is_none() && metadata.is_none() {
            return None;
        }
        return Some(SourceProbe::Iceberg {
            location: iceberg.table_location().to_owned(),
            metadata_location,
            active_snapshot_id,
            current_snapshot_id: iceberg.current_snapshot_id(),
            pinned,
            format_version: iceberg.format_version(),
            metadata,
        });
    }
    if let Some(pq) = any.downcast_ref::<ParquetTableSource>() {
        if let Some(Registration::Parquet {
            files: Some(stamps),
            ..
        }) = reg_stamp.map(|s| &s.registration)
            && !stamps.is_empty()
        {
            return Some(SourceProbe::ParquetReady {
                stamps: stamps.clone(),
            });
        }
        let keys = pq.keys();
        if keys.is_empty() {
            return None;
        }
        let creds = source_credentials(state, table_name, source.as_ref());
        return Some(SourceProbe::ParquetPending {
            keys: keys.to_vec(),
            creds,
        });
    }
    if let Some(text) = any.downcast_ref::<TextTableSource>() {
        let keys = text.keys();
        // Only cache explicit single-file text sources; bypass multi-file/glob/directory datasets.
        if keys.len() != 1 || goose_io::contains_glob(&keys[0]) {
            return None;
        }
        let registered_location = reg_stamp.map(|s| s.location.clone()).or_else(|| {
            state
                .session
                .registered_table_location(table_name)
                .map(str::to_owned)
        });
        if registered_location
            .as_deref()
            .is_some_and(|loc| goose_io::contains_glob(loc) || loc.ends_with('/'))
        {
            return None;
        }
        let creds = source_credentials(state, table_name, source.as_ref());
        return Some(SourceProbe::TextPending {
            keys: keys.to_vec(),
            registered_location,
            creds,
        });
    }
    if let Some(goose) = any.downcast_ref::<GooseTableSource>() {
        let keys = goose.keys();
        if keys.is_empty() || keys.iter().any(|k| goose_io::contains_glob(k)) {
            return None;
        }
        let registered_location = reg_stamp.map(|s| s.location.clone()).or_else(|| {
            state
                .session
                .registered_table_location(table_name)
                .map(str::to_owned)
        });
        if registered_location
            .as_deref()
            .is_some_and(goose_io::contains_glob)
        {
            return None;
        }
        let creds = source_credentials(state, table_name, source.as_ref());
        return Some(SourceProbe::GoosePending {
            revision: reg_stamp.map(|stamp| stamp.revision.clone()),
            keys: keys.to_vec(),
            registered_location,
            creds,
        });
    }
    if any.is::<MemoryTableSource>() {
        // Bypass virtual/metadata scans and unregistered per-job or ad-hoc memory sources.
        if table_name
            .get(.."information_schema.".len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("information_schema."))
            || table_name.starts_with("goose_scan://")
        {
            return None;
        }
        let stamp = reg_stamp?;
        if stamp.revision.is_empty() {
            return None;
        }
        return Some(SourceProbe::Memory {
            name: table_name.to_owned(),
            revision: stamp.revision.clone(),
            catalog_revision: state.memory_epoch,
            rows: source
                .estimated_row_count()
                .map(goose_ir::stats::Estimate::costing_value),
            bytes: source.estimated_size_bytes(),
        });
    }
    if any.is::<goose_sample::SampleTableSource>() || any.is::<goose_sample::SampleMetadataSource>()
    {
        return Some(SourceProbe::Sample {
            name: table_name.to_owned(),
            rows: source
                .estimated_row_count()
                .map(goose_ir::stats::Estimate::costing_value),
            bytes: source.estimated_size_bytes(),
        });
    }
    None
}

fn resolve_source_probe(probe: SourceProbe) -> Option<SourceFingerprint> {
    match probe {
        SourceProbe::Iceberg {
            location,
            metadata_location,
            active_snapshot_id,
            current_snapshot_id,
            pinned,
            format_version,
            metadata,
        } => Some(SourceFingerprint::Iceberg {
            location,
            metadata_location,
            active_snapshot_id,
            current_snapshot_id,
            pinned,
            format_version,
            metadata,
        }),
        SourceProbe::ParquetReady { stamps } => Some(SourceFingerprint::Files {
            kind: "parquet",
            stamps,
        }),
        SourceProbe::ParquetPending { keys, creds } => {
            let stamps = parquet_location_stamps(&keys, &creds).ok().flatten()?;
            if stamps.is_empty() {
                return None;
            }
            Some(SourceFingerprint::Files {
                kind: "parquet",
                stamps,
            })
        }
        SourceProbe::TextPending {
            keys,
            registered_location,
            creds,
        } => {
            if let Some(loc) = registered_location.as_deref() {
                if goose_io::is_remote_uri(loc) {
                    if !goose_io::same_storage_location(loc, &keys[0]) {
                        return None;
                    }
                } else {
                    let path = goose_io::local_path_from_location(loc).ok()?;
                    if path.is_dir() {
                        return None;
                    }
                }
            } else if !goose_io::is_remote_uri(&keys[0]) {
                let path = goose_io::local_path_from_location(&keys[0]).ok()?;
                if path.is_dir() {
                    return None;
                }
            }
            let stamps = location_stamps(&keys, |first| {
                goose_io::open_store_for_location(first, creds.clone())
                    .map_err(crate::ControlError::from_io)
            })
            .ok()
            .flatten()?;
            if stamps.is_empty() {
                return None;
            }
            Some(SourceFingerprint::Files {
                kind: "text",
                stamps,
            })
        }
        SourceProbe::GoosePending {
            revision,
            keys,
            registered_location,
            creds,
        } => {
            if let Some(loc) = registered_location.as_deref() {
                if goose_io::is_remote_uri(loc) {
                    if keys.len() != 1 || !goose_io::same_storage_location(loc, &keys[0]) {
                        return None;
                    }
                } else {
                    let path = goose_io::local_path_from_location(loc).ok()?;
                    if path.is_dir() {
                        let discovered = discover_local_goose_files(&path).ok()?;
                        if discovered.is_empty() || discovered.len() != keys.len() {
                            return None;
                        }
                        let mut live_norm: Vec<PathBuf> =
                            discovered.iter().map(|p| normalize_local_path(p)).collect();
                        live_norm.sort();
                        let mut bound_norm: Vec<PathBuf> = keys
                            .iter()
                            .map(|k| {
                                goose_io::local_path_from_location(k)
                                    .ok()
                                    .map(|p| normalize_local_path(&p))
                            })
                            .collect::<Option<Vec<_>>>()?;
                        bound_norm.sort();
                        if live_norm != bound_norm {
                            return None;
                        }
                        let stamps = crate::catalog_refresh::parquet_stamps(&live_norm).ok()?;
                        if revision? != goose_revision(&stamps) {
                            return None;
                        }
                        return Some(SourceFingerprint::Files {
                            kind: "goose",
                            stamps,
                        });
                    }
                    if keys.len() != 1 {
                        return None;
                    }
                }
            } else {
                if keys.len() != 1 {
                    return None;
                }
                if !goose_io::is_remote_uri(&keys[0]) {
                    let path = goose_io::local_path_from_location(&keys[0]).ok()?;
                    if path.is_dir() {
                        return None;
                    }
                }
            }
            let stamps = location_stamps(&keys, |first| {
                goose_io::open_store_for_location(first, creds.clone())
                    .map_err(crate::ControlError::from_io)
            })
            .ok()
            .flatten()?;
            if stamps.is_empty()
                || (!goose_io::is_remote_uri(&keys[0]) && revision? != goose_revision(&stamps))
            {
                return None;
            }
            Some(SourceFingerprint::Files {
                kind: "goose",
                stamps,
            })
        }
        SourceProbe::Memory {
            name,
            revision,
            catalog_revision,
            rows,
            bytes,
        } => Some(SourceFingerprint::Memory {
            name,
            revision,
            catalog_revision,
            rows,
            bytes,
        }),
        SourceProbe::Sample { name, rows, bytes } => {
            Some(SourceFingerprint::Sample { name, rows, bytes })
        }
    }
}

pub(crate) struct CacheProbeContext<'a> {
    pub epoch: u64,
    pub sql: &'a str,
    pub plan: &'a LogicalPlan,
    pub out_schema: &'a Schema,
    pub tenant_id: &'a str,
    pub principal: &'a goose_io::auth::Principal,
    pub caller: Option<&'a goose_io::auth::CallerIdentity>,
    pub access_policy: Option<Arc<crate::CatalogAccessPolicy>>,
    pub has_custom_authorizer: bool,
    pub state: &'a CatalogState,
    pub catalog_snapshot: &'a HashMap<String, Arc<dyn TableSource>>,
}

/// Lock-free snapshot of cache-key inputs captured while holding the catalog read lock.
/// All filesystem/object-store stamp probes execute inside [`CacheProbe::compute_key`]
/// after releasing the catalog lock.
#[derive(Clone)]
pub(crate) struct CacheProbe {
    epoch: u64,
    tenant_id: String,
    principal_subject: String,
    principal_scopes: Vec<String>,
    principal_roles: Vec<String>,
    caller_debug: Option<String>,
    location_policy: goose_io::LocationPolicy,
    access_policy: Option<Arc<crate::CatalogAccessPolicy>>,
    database: Option<String>,
    namespace: Option<String>,
    workspace_digest: Option<String>,
    stage_execution_mode: String,
    out_schema: Schema,
    plan: LogicalPlan,
    sources: Vec<(String, SourceProbe)>,
}

struct PlanNormalizer<'a> {
    fingerprint: &'a mut blake3::Hasher,
    col_ids: HashMap<ColumnId, ColumnId>,
    next_col: u32,
    cte_ids: HashMap<u64, u64>,
    next_cte: u64,
}

impl<'a> PlanNormalizer<'a> {
    fn new(fingerprint: &'a mut blake3::Hasher) -> Self {
        Self {
            fingerprint,
            col_ids: HashMap::new(),
            next_col: 1,
            cte_ids: HashMap::new(),
            next_cte: 1,
        }
    }

    fn map_col(&mut self, id: ColumnId) -> ColumnId {
        if !id.is_bound() {
            return ColumnId::UNBOUND;
        }
        *self.col_ids.entry(id).or_insert_with(|| {
            let assigned = ColumnId(self.next_col);
            self.next_col = self.next_col.saturating_add(1);
            assigned
        })
    }

    fn map_cte(&mut self, id: u64) -> u64 {
        *self.cte_ids.entry(id).or_insert_with(|| {
            let assigned = self.next_cte;
            self.next_cte = self.next_cte.saturating_add(1);
            assigned
        })
    }

    fn normalize_schema(&mut self, schema: &mut Schema) {
        let fields = schema
            .fields()
            .iter()
            .map(|f| {
                let mut cloned = f.clone();
                cloned.id = self.map_col(cloned.id);
                cloned
            })
            .collect();
        *schema = Schema::new(fields);
    }

    fn hash_literal(&mut self, value: &ScalarValue) {
        // Debug renders variants as JSON. The binary encoding retains nested type tags.
        if let ScalarValue::Variant(value) = value {
            let bytes = value.as_bytes();
            self.fingerprint.update(&(bytes.len() as u64).to_le_bytes());
            self.fingerprint.update(bytes);
        }
    }

    fn normalize_expr(&mut self, expr: &mut Expr) {
        match expr {
            Expr::OuterColumn { id, .. } | Expr::Column { id, .. } => {
                *id = self.map_col(*id);
            }
            Expr::Literal(value) => self.hash_literal(value),
            Expr::ScalarSubquery(sub) | Expr::Exists { subquery: sub, .. } => {
                self.normalize_plan(sub);
            }
            Expr::InSubquery { expr, subquery, .. } => {
                self.normalize_expr(expr);
                self.normalize_plan(subquery);
            }
            Expr::BinaryExpr { left, right, .. } => {
                self.normalize_expr(left);
                self.normalize_expr(right);
            }
            Expr::UnaryExpr { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::TryCast { expr, .. }
            | Expr::Try(expr)
            | Expr::IsNull(expr)
            | Expr::IsNotNull(expr) => {
                self.normalize_expr(expr);
            }
            Expr::Aggregate {
                args,
                order_by,
                filter,
                ..
            } => {
                for arg in args {
                    self.normalize_expr(arg);
                }
                for sort in order_by {
                    self.normalize_expr(&mut sort.expr);
                }
                if let Some(f) = filter {
                    self.normalize_expr(f);
                }
            }
            Expr::ScalarFunction { args, .. } => {
                for arg in args {
                    self.normalize_expr(arg);
                }
            }
            Expr::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                if let Some(op) = operand {
                    self.normalize_expr(op);
                }
                for (w, t) in when_then {
                    self.normalize_expr(w);
                    self.normalize_expr(t);
                }
                if let Some(el) = else_expr {
                    self.normalize_expr(el);
                }
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                self.normalize_expr(expr);
                self.normalize_expr(low);
                self.normalize_expr(high);
            }
            Expr::InList { expr, list, .. } => {
                self.normalize_expr(expr);
                for item in list {
                    self.normalize_expr(item);
                }
            }
        }
    }

    fn normalize_plan(&mut self, plan: &mut LogicalPlan) {
        match plan {
            LogicalPlan::TableScan(scan) => {
                self.normalize_schema(&mut scan.schema);
                for f in &mut scan.filters {
                    self.normalize_expr(f);
                }
            }
            LogicalPlan::Filter { input, predicate } => {
                self.normalize_plan(input);
                self.normalize_expr(predicate);
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                self.normalize_plan(input);
                for e in exprs {
                    self.normalize_expr(e);
                }
                self.normalize_schema(schema);
            }
            LogicalPlan::Aggregate {
                input,
                group_exprs,
                aggr_exprs,
                schema,
                ..
            } => {
                self.normalize_plan(input);
                for e in group_exprs {
                    self.normalize_expr(e);
                }
                for e in aggr_exprs {
                    self.normalize_expr(e);
                }
                self.normalize_schema(schema);
            }
            LogicalPlan::Join {
                left,
                right,
                condition,
                schema,
                ..
            } => {
                self.normalize_plan(left);
                self.normalize_plan(right);
                if let Some(cond) = condition {
                    self.normalize_expr(cond);
                }
                self.normalize_schema(schema);
            }
            LogicalPlan::Sort { input, exprs } => {
                self.normalize_plan(input);
                for s in exprs {
                    self.normalize_expr(&mut s.expr);
                }
            }
            LogicalPlan::Limit { input, .. } => {
                self.normalize_plan(input);
            }
            LogicalPlan::Union { inputs, schema } => {
                for input in inputs {
                    self.normalize_plan(input);
                }
                self.normalize_schema(schema);
            }
            LogicalPlan::Values { schema, rows } => {
                self.normalize_schema(schema);
                for value in rows.iter().flatten() {
                    self.hash_literal(value);
                }
            }
            LogicalPlan::Window {
                input,
                window_exprs,
                schema,
                ..
            } => {
                self.normalize_plan(input);
                for w in window_exprs {
                    for arg in &mut w.args {
                        self.normalize_expr(arg);
                    }
                    for p in &mut w.partition_by {
                        self.normalize_expr(p);
                    }
                    for o in &mut w.order_by {
                        self.normalize_expr(&mut o.expr);
                    }
                    if let Some(f) = &mut w.filter {
                        self.normalize_expr(f);
                    }
                }
                self.normalize_schema(schema);
            }
            LogicalPlan::Unnest {
                outer_on,
                input,
                exprs,
                fields,
            } => {
                self.normalize_plan(input);
                for e in exprs {
                    self.normalize_expr(e);
                }
                if let Some(cond) = outer_on {
                    self.normalize_expr(cond);
                }
                for f in fields {
                    f.id = self.map_col(f.id);
                }
            }
            LogicalPlan::WithCtes { ctes, body } => {
                for cte in ctes {
                    cte.id = self.map_cte(cte.id);
                    self.normalize_plan(&mut cte.plan);
                }
                self.normalize_plan(body);
            }
            LogicalPlan::CteRef { id, schema } => {
                *id = self.map_cte(*id);
                self.normalize_schema(schema);
            }
        }
    }
}

fn hash_schema_semantic(h: &mut blake3::Hasher, schema: &Schema) {
    h.update(&(schema.fields().len() as u64).to_le_bytes());
    for field in schema.fields() {
        hash_str(h, &field.name);
        hash_str(h, &format!("{:?}", field.data_type));
        h.update(&[u8::from(field.nullable)]);
    }
}

fn hash_location_policy(h: &mut blake3::Hasher, policy: &goose_io::LocationPolicy) {
    match &policy.local {
        goose_io::LocalPathPolicy::Unrestricted => {
            h.update(&[0]);
        }
        goose_io::LocalPathPolicy::Confined { roots } => {
            h.update(&[1]);
            let mut root_strs: Vec<String> = roots
                .iter()
                .map(|p| p.to_string_lossy().into_owned())
                .collect();
            root_strs.sort();
            root_strs.dedup();
            h.update(&(root_strs.len() as u64).to_le_bytes());
            for root in root_strs {
                hash_str(h, &root);
            }
        }
    }
    hash_str(h, &format!("{:?}", policy.http));
    let mut denied_local: Vec<String> = policy
        .denied_local_roots()
        .iter()
        .map(|p| p.to_string_lossy().into_owned())
        .collect();
    denied_local.sort();
    denied_local.dedup();
    h.update(&(denied_local.len() as u64).to_le_bytes());
    for root in denied_local {
        hash_str(h, &root);
    }
    let mut denied_remote = policy.denied_remote_prefixes().to_vec();
    denied_remote.sort();
    denied_remote.dedup();
    h.update(&(denied_remote.len() as u64).to_le_bytes());
    for prefix in denied_remote {
        hash_str(h, &prefix);
    }
}

fn hash_access_policy(h: &mut blake3::Hasher, policy: Option<&crate::CatalogAccessPolicy>) {
    match policy {
        None => {
            h.update(&[0]);
        }
        Some(policy) => {
            h.update(&[1, u8::from(policy.default_deny)]);
            h.update(&(policy.catalogs.len() as u64).to_le_bytes());
            for (name, rule) in &policy.catalogs {
                hash_str(h, name);
                h.update(&[u8::from(rule.public)]);
                let mut allow: Vec<&str> = rule.allow_roles.iter().map(String::as_str).collect();
                allow.sort_unstable();
                allow.dedup();
                h.update(&(allow.len() as u64).to_le_bytes());
                for r in allow {
                    hash_str(h, r);
                }
                let mut write: Vec<&str> = rule.write_roles.iter().map(String::as_str).collect();
                write.sort_unstable();
                write.dedup();
                h.update(&(write.len() as u64).to_le_bytes());
                for r in write {
                    hash_str(h, r);
                }
            }
        }
    }
}

/// Phase 1 (lock-held, zero I/O): validates determinism and captures lightweight
/// metadata needed to compute a cache key after releasing the catalog read lock.
pub(crate) fn extract_cache_probe(ctx: &CacheProbeContext<'_>) -> Option<CacheProbe> {
    if ctx.has_custom_authorizer {
        return None;
    }
    if reaches_volatile_sql(ctx.sql, &ctx.state.session.workspace().views) {
        return None;
    }
    if !plan_is_deterministic(ctx.plan) {
        return None;
    }
    let table_names = ctx.plan.referenced_tables();
    let mut sources = Vec::with_capacity(table_names.len());
    for name in table_names {
        let source = ctx.catalog_snapshot.get(&name)?;
        let probe = extract_source_probe(&name, source, ctx.state)?;
        sources.push((name, probe));
    }

    let mut principal_scopes: Vec<String> = ctx.principal.scopes.iter().cloned().collect();
    principal_scopes.sort();
    principal_scopes.dedup();
    let mut principal_roles: Vec<String> = ctx.principal.roles.clone();
    principal_roles.sort();
    principal_roles.dedup();

    let runtime = ctx.state.session.runtime_context();
    Some(CacheProbe {
        epoch: ctx.epoch,
        tenant_id: ctx.tenant_id.to_owned(),
        principal_subject: ctx.principal.subject.clone(),
        principal_scopes,
        principal_roles,
        caller_debug: ctx.caller.map(|c| format!("{c:?}")),
        location_policy: ctx.state.session.location_policy().clone(),
        access_policy: ctx.access_policy.clone(),
        database: runtime.database().map(str::to_owned),
        namespace: runtime.namespace().map(str::to_owned),
        workspace_digest: ctx.state.session.workspace_digest().map(str::to_owned),
        stage_execution_mode: format!("{:?}", ctx.state.session.config().stage_execution_mode),
        out_schema: ctx.out_schema.clone(),
        plan: ctx.plan.clone(),
        sources,
    })
}

impl CacheProbe {
    /// Phase 2 (lock-free): resolves any pending filesystem/object-store stamps
    /// and hashes all identity, policy, session, plan, and source fingerprints.
    pub(crate) fn compute_key(self) -> Option<ResultCacheKey> {
        let mut source_fps = Vec::with_capacity(self.sources.len());
        for (name, probe) in self.sources {
            let fp = resolve_source_probe(probe)?;
            source_fps.push((name, fp));
        }

        let mut hasher = blake3::Hasher::new();
        hash_str(&mut hasher, "goosedb-result-cache-v2");
        // 1. Tenant, principal & policy domain
        hash_str(&mut hasher, &self.tenant_id);
        hash_str(&mut hasher, &self.principal_subject);
        hasher.update(&(self.principal_scopes.len() as u64).to_le_bytes());
        for scope in &self.principal_scopes {
            hash_str(&mut hasher, scope);
        }
        hasher.update(&(self.principal_roles.len() as u64).to_le_bytes());
        for role in &self.principal_roles {
            hash_str(&mut hasher, role);
        }
        hash_opt_str(&mut hasher, self.caller_debug.as_deref());
        hash_location_policy(&mut hasher, &self.location_policy);
        hash_access_policy(&mut hasher, self.access_policy.as_deref());
        // 2. Current catalog / schema & session execution context
        hash_opt_str(&mut hasher, self.database.as_deref());
        hash_opt_str(&mut hasher, self.namespace.as_deref());
        hash_opt_str(&mut hasher, self.workspace_digest.as_deref());
        hash_str(&mut hasher, &self.stage_execution_mode);
        // 3. Normalized output schema & alpha-normalized logical plan fingerprint
        hash_schema_semantic(&mut hasher, &self.out_schema);
        let mut normalized_plan = self.plan;
        PlanNormalizer::new(&mut hasher).normalize_plan(&mut normalized_plan);
        hash_str(&mut hasher, &format!("{normalized_plan:?}"));
        // 4. Deterministic referenced source version fingerprints
        hasher.update(&(source_fps.len() as u64).to_le_bytes());
        for (name, fp) in &source_fps {
            hash_source_fingerprint(&mut hasher, name, fp);
        }
        Some(ResultCacheKey {
            digest: *hasher.finalize().as_bytes(),
            epoch: self.epoch,
        })
    }
}
