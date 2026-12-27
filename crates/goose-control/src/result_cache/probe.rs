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

//! Determinism checks and catalog source probes for result-cache key computation.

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
use goose_ir::LogicalPlan;
use goose_ir::Schema;

use super::fingerprint::hash_stamp;
use crate::catalog::CatalogState;
use crate::catalog::Registration;
use crate::catalog_refresh::FileStamp;
use crate::catalog_refresh::location_stamps;
use crate::catalog_refresh::parquet_location_stamps;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum SourceFingerprint {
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

/// Returns `true` when every expression in `plan` (including nested subqueries, window
/// expressions, join keys, and CTEs) has `Volatility::Immutable`.
pub fn plan_is_deterministic(plan: &LogicalPlan) -> bool {
    matches!(plan.volatility(), goose_ir::Volatility::Immutable)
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
pub(super) enum SourceProbe {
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

pub(super) fn resolve_source_probe(probe: SourceProbe) -> Option<SourceFingerprint> {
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
    pub(super) epoch: u64,
    pub(super) tenant_id: String,
    pub(super) principal_subject: String,
    pub(super) principal_scopes: Vec<String>,
    pub(super) principal_roles: Vec<String>,
    pub(super) caller_fingerprint: Option<[u8; 32]>,
    pub(super) location_policy: goose_io::LocationPolicy,
    pub(super) access_policy: Option<Arc<crate::CatalogAccessPolicy>>,
    pub(super) database: Option<String>,
    pub(super) namespace: Option<String>,
    pub(super) workspace_digest: Option<String>,
    pub(super) stage_execution_mode: String,
    pub(super) max_recursion_iterations: u64,
    pub(super) memory_limit_bytes: Option<usize>,
    pub(super) out_schema: Schema,
    pub(super) plan: LogicalPlan,
    pub(super) sources: Vec<(String, SourceProbe)>,
}

fn source_uses_delegated_auth(table_name: &str, state: &CatalogState) -> bool {
    if let Some((true, uris)) = crate::planning::extract_goose_scan_uris(table_name)
        && uris
            .iter()
            .any(|uri| !uri.starts_with("goose_scan://") && source_uses_delegated_auth(uri, state))
    {
        return true;
    }
    if state
        .session
        .runtime_mount_for_table(table_name)
        .is_some_and(|(mount, _, _)| mount.is_delegated())
    {
        return true;
    }
    let workspace = state.session.workspace();
    workspace
        .tables
        .get(table_name)
        .and_then(|table| table.auth.as_deref())
        .and_then(|auth| workspace.auth.get(auth))
        .is_some_and(|auth| {
            matches!(
                auth,
                goose_io::workspace::AuthSpec::Passthrough { .. }
                    | goose_io::workspace::AuthSpec::OidcSts { .. }
            )
        })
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
        if source_uses_delegated_auth(&name, ctx.state) {
            return None;
        }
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
    let config = ctx.state.session.config();
    Some(CacheProbe {
        epoch: ctx.epoch,
        tenant_id: ctx.tenant_id.to_owned(),
        principal_subject: ctx.principal.subject.clone(),
        principal_scopes,
        principal_roles,
        caller_fingerprint: ctx
            .caller
            .map(goose_io::auth::CallerIdentity::cache_fingerprint),
        location_policy: ctx.state.session.location_policy().clone(),
        access_policy: ctx.access_policy.clone(),
        database: runtime.database().map(str::to_owned),
        namespace: runtime.namespace().map(str::to_owned),
        workspace_digest: ctx.state.session.workspace_digest().map(str::to_owned),
        stage_execution_mode: format!("{:?}", config.stage_execution_mode),
        max_recursion_iterations: config.max_recursion_iterations,
        memory_limit_bytes: config.memory_limit_bytes,
        out_schema: ctx.out_schema.clone(),
        plan: ctx.plan.clone(),
        sources,
    })
}
