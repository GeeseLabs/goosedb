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

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

use goose_io::GooseTableSource;
use goose_io::IcebergTableSource;
use goose_io::MemoryTableSource;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_io::TextTableSource;
use goose_io::credentials::StorageCredentials;
use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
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
pub const DEFAULT_RESULT_CACHE_MAX_ENTRY_BYTES: usize = 8 * 1024 * 1024;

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
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ResultCacheKey([u8; 32]);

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

struct CacheEntry {
    value: Arc<CachedQueryResult>,
    access_tick: u64,
}

#[derive(Default)]
struct CacheInner {
    entries: HashMap<ResultCacheKey, CacheEntry>,
    lru: BTreeSet<(u64, ResultCacheKey)>,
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
        let mut inner = self.inner.lock();
        if entry_bytes > max_entry || entry_bytes > self.cfg.max_bytes {
            inner.oversized_skips = inner.oversized_skips.saturating_add(1);
            return;
        }
        if let Some(existing) = inner.entries.remove(&key) {
            inner.lru.remove(&(existing.access_tick, key));
            inner.bytes = inner.bytes.saturating_sub(existing.value.approx_bytes);
        }
        while inner.bytes.saturating_add(entry_bytes) > self.cfg.max_bytes {
            let Some((oldest_tick, oldest_key)) = inner.lru.pop_first() else {
                break;
            };
            let _ = oldest_tick;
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

    pub fn record_bypass(&self) {
        if !self.cfg.is_active() {
            return;
        }
        let mut inner = self.inner.lock();
        inner.bypasses = inner.bypasses.saturating_add(1);
    }

    pub fn clear(&self) {
        let mut inner = self.inner.lock();
        inner.entries.clear();
        inner.lru.clear();
        inner.bytes = 0;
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
        snapshot_id: Option<i64>,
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
            snapshot_id,
            format_version,
            metadata,
        } => {
            h.update(&[1]);
            hash_str(h, location);
            match snapshot_id {
                Some(id) => {
                    h.update(&[1]);
                    h.update(&id.to_le_bytes());
                }
                None => {
                    h.update(&[0]);
                }
            }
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
        // Single-quoted string literal `'...'`
        if b == b'\'' {
            i += 1;
            while i < len {
                if bytes[i] == b'\'' {
                    if i + 1 < len && bytes[i + 1] == b'\'' {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            continue;
        }
        // Double-quoted identifier `"..."`
        if b == b'"' {
            i += 1;
            while i < len {
                if bytes[i] == b'"' {
                    if i + 1 < len && bytes[i + 1] == b'"' {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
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
        _ => false,
    })
}

/// Returns `true` when every expression in `plan` is deterministic.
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
            LogicalPlan::WithCtes { .. }
            | LogicalPlan::CteRef { .. }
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

fn stamp_source(
    table_name: &str,
    source: &Arc<dyn TableSource>,
    state: &CatalogState,
) -> Option<SourceFingerprint> {
    let any = source.as_any();
    if let Some(iceberg) = any.downcast_ref::<IcebergTableSource>() {
        let metadata = state
            .table_record(table_name)
            .and_then(|r| match r.registration {
                Registration::Iceberg { metadata, .. } => metadata,
                _ => None,
            });
        return Some(SourceFingerprint::Iceberg {
            location: iceberg.table_location().to_owned(),
            snapshot_id: iceberg.current_snapshot_id(),
            format_version: iceberg.format_version(),
            metadata,
        });
    }
    if let Some(pq) = any.downcast_ref::<ParquetTableSource>() {
        if let Some(rec) = state.table_record(table_name)
            && let Registration::Parquet {
                files: Some(stamps),
                ..
            } = rec.registration
            && !stamps.is_empty()
        {
            return Some(SourceFingerprint::Files {
                kind: "parquet",
                stamps,
            });
        }
        let keys = pq.keys();
        if keys.is_empty() {
            return None;
        }
        let creds = source_credentials(state, table_name, source.as_ref());
        let stamps = parquet_location_stamps(keys, &creds).ok().flatten()?;
        if stamps.is_empty() {
            return None;
        }
        return Some(SourceFingerprint::Files {
            kind: "parquet",
            stamps,
        });
    }
    if let Some(text) = any.downcast_ref::<TextTableSource>() {
        let keys = text.keys();
        if keys.is_empty() {
            return None;
        }
        let creds = source_credentials(state, table_name, source.as_ref());
        let stamps = location_stamps(keys, |first| {
            goose_io::open_store_for_location(first, creds.clone())
                .map_err(crate::ControlError::from_io)
        })
        .ok()
        .flatten()?;
        if stamps.is_empty() {
            return None;
        }
        return Some(SourceFingerprint::Files {
            kind: "text",
            stamps,
        });
    }
    if let Some(goose) = any.downcast_ref::<GooseTableSource>() {
        let keys = goose.keys();
        if keys.is_empty() {
            return None;
        }
        let creds = source_credentials(state, table_name, source.as_ref());
        let stamps = location_stamps(keys, |first| {
            goose_io::open_store_for_location(first, creds.clone())
                .map_err(crate::ControlError::from_io)
        })
        .ok()
        .flatten()?;
        if stamps.is_empty() {
            return None;
        }
        return Some(SourceFingerprint::Files {
            kind: "goose",
            stamps,
        });
    }
    if any.is::<MemoryTableSource>() {
        let revision = state
            .table_record(table_name)
            .map(|r| r.fingerprint_revision())
            .unwrap_or_default();
        return Some(SourceFingerprint::Memory {
            name: table_name.to_owned(),
            revision,
            catalog_revision: state.memory_epoch,
            rows: source
                .estimated_row_count()
                .map(goose_ir::stats::Estimate::costing_value),
            bytes: source.estimated_size_bytes(),
        });
    }
    if any.is::<goose_sample::SampleTableSource>() || any.is::<goose_sample::SampleMetadataSource>()
    {
        return Some(SourceFingerprint::Sample {
            name: table_name.to_owned(),
            rows: source
                .estimated_row_count()
                .map(goose_ir::stats::Estimate::costing_value),
            bytes: source.estimated_size_bytes(),
        });
    }
    None
}

pub(crate) struct CacheKeyContext<'a> {
    pub sql: &'a str,
    pub plan: &'a LogicalPlan,
    pub out_schema: &'a Schema,
    pub tenant_id: &'a str,
    pub principal: &'a goose_io::auth::Principal,
    pub caller: Option<&'a goose_io::auth::CallerIdentity>,
    pub state: &'a CatalogState,
    pub catalog_snapshot: &'a HashMap<String, Arc<dyn TableSource>>,
}

struct PlanNormalizer {
    col_ids: HashMap<ColumnId, ColumnId>,
    next_col: u32,
    cte_ids: HashMap<u64, u64>,
    next_cte: u64,
}

impl PlanNormalizer {
    fn new() -> Self {
        Self {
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
                cloned.id = cloned.id.map(|id| self.map_col(id));
                cloned
            })
            .collect();
        *schema = Schema::new(fields);
    }

    fn normalize_expr(&mut self, expr: &mut Expr) {
        match expr {
            Expr::OuterColumn { id, .. } | Expr::Column { id, .. } => {
                *id = self.map_col(*id);
            }
            Expr::Literal(_) => {}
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
            LogicalPlan::Values { schema, .. } => {
                self.normalize_schema(schema);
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
                    f.id = f.id.map(|id| self.map_col(id));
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

/// Computes a deterministic cache key if the query and all referenced sources are
/// cache-eligible. Returns `None` when the query contains non-deterministic
/// functions/clauses or references any source lacking a deterministic version fingerprint.
pub(crate) fn compute_cache_key(ctx: &CacheKeyContext<'_>) -> Option<ResultCacheKey> {
    if sql_contains_nondeterministic_token(ctx.sql) {
        return None;
    }
    for (view_name, view_spec) in &ctx.state.session.workspace().views {
        if ctx
            .sql
            .to_ascii_lowercase()
            .contains(&view_name.to_ascii_lowercase())
            && sql_contains_nondeterministic_token(&view_spec.sql)
        {
            return None;
        }
    }
    if !plan_is_deterministic(ctx.plan) {
        return None;
    }
    let mut table_names = ctx.plan.referenced_tables();
    table_names.sort();
    table_names.dedup();
    let mut source_fps = Vec::with_capacity(table_names.len());
    for name in &table_names {
        let source = ctx.catalog_snapshot.get(name)?;
        let fp = stamp_source(name, source, ctx.state)?;
        source_fps.push((name.as_str(), fp));
    }

    let mut hasher = blake3::Hasher::new();
    hash_str(&mut hasher, "goosedb-result-cache-v1");
    // 1. Tenant & permission domain
    hash_str(&mut hasher, ctx.tenant_id);
    hash_str(&mut hasher, &ctx.principal.subject);
    let mut scopes: Vec<&str> = ctx.principal.scopes.iter().map(String::as_str).collect();
    scopes.sort_unstable();
    hasher.update(&(scopes.len() as u64).to_le_bytes());
    for scope in scopes {
        hash_str(&mut hasher, scope);
    }
    if let Some(caller) = ctx.caller {
        hasher.update(&[1]);
        hash_str(&mut hasher, &format!("{caller:?}"));
    } else {
        hasher.update(&[0]);
    }
    // 2. Current catalog / schema & session execution context
    let runtime = ctx.state.session.runtime_context();
    hash_opt_str(&mut hasher, runtime.database());
    hash_opt_str(&mut hasher, runtime.namespace());
    hash_opt_str(&mut hasher, ctx.state.session.workspace_digest());
    hash_str(
        &mut hasher,
        &format!("{:?}", ctx.state.session.config().stage_execution_mode),
    );
    // 3. Normalized output schema & alpha-normalized logical plan fingerprint
    hash_schema_semantic(&mut hasher, ctx.out_schema);
    let mut normalized_plan = ctx.plan.clone();
    PlanNormalizer::new().normalize_plan(&mut normalized_plan);
    hash_str(&mut hasher, &format!("{normalized_plan:?}"));
    // 4. Deterministic referenced source version fingerprints
    hasher.update(&(source_fps.len() as u64).to_le_bytes());
    for (name, fp) in &source_fps {
        hash_source_fingerprint(&mut hasher, name, fp);
    }
    Some(ResultCacheKey(*hasher.finalize().as_bytes()))
}
