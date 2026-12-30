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

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use fastant::Instant;
use goose_ir::WriteOriginWire;

use crate::IoError;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::iceberg::compact::Attempt;
use crate::iceberg::compact::CatalogTableTarget;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::ExpireSnapshotsReport;
use crate::iceberg::compact::OrphanFilesReport;
use crate::iceberg::compact::maintain_guard::validate_snapshot_gc_transition;
use crate::iceberg::compact::retry_overtaken;
use crate::iceberg::compact::validate_maintenance_layout;
use crate::iceberg::compact::validate_maintenance_version;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::manifest::check_manifest_entry_count;
use crate::iceberg::manifest::parse_manifest_file_bytes;
use crate::iceberg::manifest::parse_manifest_list_bytes;
use crate::iceberg::manifest::read_manifest_file;
use crate::iceberg::manifest::read_manifest_list;
use crate::iceberg::manifest::read_remote_manifests;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::iceberg::metadata::resolve_iceberg_path_with_location;
use crate::iceberg::writer::current_timestamp_ms;
use crate::iceberg::writer::write_metadata_and_hint;
use crate::iceberg::writer::write_remote_metadata_and_hint;
use crate::object_store::ObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::sink::lock_sink_target;

struct PreparedExpiration {
    keep_ids: HashSet<i64>,
    kept_snapshots: Vec<IcebergSnapshot>,
    expired_snapshots: Vec<IcebergSnapshot>,
}

fn check_gc_enabled(metadata: &IcebergTableMetadata) -> exn::Result<(), IoError> {
    if metadata
        .properties
        .get("gc.enabled")
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("false"))
    {
        exn::bail!(IoError::invalid_sql(
            "Iceberg garbage collection is disabled by gc.enabled=false"
        ));
    }
    Ok(())
}

fn prepare_snapshot_expiration(
    metadata: &mut IcebergTableMetadata,
    retain_count: usize,
    older_than_ms: Option<i64>,
) -> exn::Result<Option<PreparedExpiration>, IoError> {
    let keep_ids = retained_snapshot_ids(metadata, retain_count, older_than_ms)?;
    let mut kept_snapshots = Vec::new();
    let mut expired_snapshots = Vec::new();
    for snap in metadata.snapshots.drain(..) {
        if keep_ids.contains(&snap.snapshot_id) {
            kept_snapshots.push(snap);
        } else {
            expired_snapshots.push(snap);
        }
    }
    if expired_snapshots.is_empty() {
        metadata.snapshots = kept_snapshots;
        return Ok(None);
    }
    Ok(Some(PreparedExpiration {
        keep_ids,
        kept_snapshots,
        expired_snapshots,
    }))
}

fn apply_expiration_to_metadata(
    metadata: &mut IcebergTableMetadata,
    kept_snapshots: Vec<IcebergSnapshot>,
    keep_ids: &HashSet<i64>,
) {
    metadata.snapshots = kept_snapshots;
    metadata.last_updated_ms = current_timestamp_ms();
    if let Some(log_arr) = metadata
        .extra
        .get_mut("snapshot-log")
        .and_then(|v| v.as_array_mut())
        // An AS OF lookup must never cross a gap in the snapshot history.
        && let Some(gap) = log_arr.iter().rposition(|entry| {
            entry
                .get("snapshot-id")
                .and_then(|v| v.as_i64())
                .is_none_or(|sid| !keep_ids.contains(&sid))
        })
    {
        log_arr.drain(..=gap);
    }
}

fn protected_metadata_uris(
    metadata: &IcebergTableMetadata,
) -> exn::Result<Vec<(&'static str, String)>, IoError> {
    let mut out = Vec::new();
    for (key, path_key) in [
        ("metadata-log", "metadata-file"),
        ("statistics", "statistics-path"),
        ("partition-statistics", "statistics-path"),
    ] {
        if let Some(list) = metadata.extra.get(key) {
            for entry in list
                .as_array()
                .ok_or_else(|| IoError::invalid_sql(format!("Invalid {key}")))?
            {
                let uri = entry
                    .get(path_key)
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| IoError::invalid_sql(format!("Invalid {key} entry")))?;
                out.push((key, uri.to_owned()));
            }
        }
    }
    Ok(out)
}

/// Expires old Iceberg snapshots while always preserving the current snapshot, all branch/tag
/// `refs`, the most recent `retain_last.max(1)` snapshots, and any snapshot newer than
/// `older_than_ms`. Unreferenced files belonging only to expired snapshots are safely deleted.
///
/// Runs as an ad-hoc writer, so a table owned by a manager rejects it.
pub fn expire_snapshots(
    table_dir: &Path,
    retain_last: usize,
    older_than_ms: Option<i64>,
) -> exn::Result<ExpireSnapshotsReport, IoError> {
    expire_snapshots_local(
        table_dir,
        retain_last,
        older_than_ms,
        &WriteOriginWire::Adhoc,
    )
}

fn expire_snapshots_local(
    table_dir: &Path,
    retain_last: usize,
    older_than_ms: Option<i64>,
    origin: &WriteOriginWire,
) -> exn::Result<ExpireSnapshotsReport, IoError> {
    let _lock = lock_sink_target(table_dir)?;
    let backend = CompactBackend::Local(table_dir.to_path_buf());
    expire_snapshots_with_backend(&backend, retain_last, older_than_ms, origin)
}

/// Expires old snapshots for either a local path or a remote Iceberg location as `origin`.
pub fn expire_snapshots_location(
    location: &str,
    retain_last: usize,
    older_than_ms: Option<i64>,
    credentials: &StorageCredentials,
    origin: &WriteOriginWire,
) -> exn::Result<ExpireSnapshotsReport, IoError> {
    if !is_remote_uri(location) {
        let local = local_path_from_location(location)?;
        return expire_snapshots_local(&local, retain_last, older_than_ms, origin);
    }

    let backend = CompactBackend::from_location(location, credentials)?;
    expire_snapshots_with_backend(&backend, retain_last, older_than_ms, origin)
}

/// Expires old snapshots for a table managed by an Iceberg catalog as `origin`.
pub fn expire_snapshots_catalog(
    location: &str,
    target: impl Into<CatalogTableTarget>,
    retain_last: usize,
    older_than_ms: Option<i64>,
    credentials: &StorageCredentials,
    origin: &WriteOriginWire,
) -> exn::Result<ExpireSnapshotsReport, IoError> {
    let backend = CompactBackend::from_catalog(location, target.into(), credentials)?;
    expire_snapshots_with_backend(&backend, retain_last, older_than_ms, origin)
}

fn expire_snapshots_with_backend(
    backend: &CompactBackend,
    retain_last: usize,
    older_than_ms: Option<i64>,
    origin: &WriteOriginWire,
) -> exn::Result<ExpireSnapshotsReport, IoError> {
    let t0 = Instant::now();
    // Each attempt selects snapshots again, so it keeps references other writers added.
    retry_overtaken(|| expire_snapshots_once(backend, retain_last, older_than_ms, origin, t0))
}

fn expire_snapshots_once(
    backend: &CompactBackend,
    retain_last: usize,
    older_than_ms: Option<i64>,
    origin: &WriteOriginWire,
    t0: Instant,
) -> exn::Result<Attempt<ExpireSnapshotsReport>, IoError> {
    let mut loaded_table = backend.load_for_write("No Iceberg table found", origin)?;
    let metadata = &mut loaded_table.metadata;
    check_gc_enabled(metadata)?;
    let snapshots_before = metadata.snapshots.len();
    let retain_count = retain_last.max(1);
    if snapshots_before <= retain_count {
        return Ok(Attempt::Done(ExpireSnapshotsReport {
            snapshots_before,
            snapshots_after: snapshots_before,
            snapshots_expired: 0,
            files_deleted: 0,
            bytes_freed: 0,
            wall_ms: t0.elapsed().as_secs_f64() * 1000.0,
        }));
    }

    let before_meta = metadata.clone();
    let Some(prep) = prepare_snapshot_expiration(metadata, retain_count, older_than_ms)? else {
        return Ok(Attempt::Done(ExpireSnapshotsReport {
            snapshots_before,
            snapshots_after: snapshots_before,
            snapshots_expired: 0,
            files_deleted: 0,
            bytes_freed: 0,
            wall_ms: t0.elapsed().as_secs_f64() * 1000.0,
        }));
    };

    let expired_count = prep.expired_snapshots.len();
    let next_ver = loaded_table
        .prev_ver
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg metadata version overflow"))?;

    match backend {
        CompactBackend::Local(table_dir) => {
            let mut kept_files = collect_snapshot_referenced_files(
                table_dir,
                &metadata.location,
                &prep.kept_snapshots,
                None,
            )?;
            protect_local_metadata_files(table_dir, metadata, &mut kept_files)?;
            let expired_files = collect_snapshot_referenced_files(
                table_dir,
                &metadata.location,
                &prep.expired_snapshots,
                Some(&kept_files),
            )?;

            apply_expiration_to_metadata(metadata, prep.kept_snapshots, &prep.keep_ids);
            let canon_root = table_dir.canonicalize().map_err(|e| {
                IoError::internal(format!(
                    "Failed to canonicalize {}: {e}",
                    table_dir.display()
                ))
            })?;
            let delete_files: HashSet<PathBuf> = expired_files
                .into_iter()
                .filter(|path| !kept_files.contains(path) && path.starts_with(&canon_root))
                .collect();
            validate_snapshot_gc_transition(&before_meta, metadata, &kept_files, &delete_files)?;
            write_metadata_and_hint(
                &table_dir.join("metadata"),
                next_ver,
                metadata,
                Some((loaded_table.prev_meta_ts, loaded_table.prev_meta_uri)),
            )?;

            let mut files_deleted = 0usize;
            let mut bytes_freed = 0u64;
            for path in delete_files {
                let sz = match std::fs::metadata(&path) {
                    Ok(md) if md.is_file() => md.len(),
                    Ok(_) => continue,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => {
                        return Err(exn::Exn::new(IoError::auth_required(format!(
                            "Failed to stat expired file {}: {e}",
                            path.display()
                        ))));
                    }
                };
                match std::fs::remove_file(&path) {
                    Ok(()) => {
                        files_deleted += 1;
                        bytes_freed = bytes_freed.saturating_add(sz);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => {
                        return Err(exn::Exn::new(IoError::auth_required(format!(
                            "Failed to delete expired file {}: {e}",
                            path.display()
                        ))));
                    }
                }
            }

            Ok(Attempt::Done(ExpireSnapshotsReport {
                snapshots_before,
                snapshots_after: metadata.snapshots.len(),
                snapshots_expired: expired_count,
                files_deleted,
                bytes_freed,
                wall_ms: t0.elapsed().as_secs_f64() * 1000.0,
            }))
        }
        CompactBackend::Remote {
            store, obj_store, ..
        } => {
            let mut kept_keys = collect_remote_snapshot_keys(
                obj_store,
                &metadata.location,
                &prep.kept_snapshots,
                None,
            )?;
            protect_remote_metadata_files(metadata, &mut kept_keys)?;
            let expired_keys = collect_remote_snapshot_keys(
                obj_store,
                &metadata.location,
                &prep.expired_snapshots,
                Some(&kept_keys),
            )?;

            apply_expiration_to_metadata(metadata, prep.kept_snapshots, &prep.keep_ids);
            let canonical = object_key(&metadata.location)?;
            let prefix = format!("{}/", canonical.trim_end_matches('/'));
            let delete_keys: HashSet<String> = expired_keys
                .into_iter()
                .filter(|key| !kept_keys.contains(key) && key.starts_with(&prefix))
                .collect();
            validate_snapshot_gc_transition(&before_meta, metadata, &kept_keys, &delete_keys)?;
            if let Some(base) = &loaded_table.catalog_base {
                let prior = Some((loaded_table.prev_meta_ts, loaded_table.prev_meta_uri));
                match base.publish(metadata, prior, origin) {
                    Err(err)
                        if backend.is_rest() && err.code == goose_ir::ErrorCode::CasConflict =>
                    {
                        return Ok(Attempt::Overtaken(err));
                    }
                    published => published?,
                }
            } else {
                write_remote_metadata_and_hint(
                    store,
                    &metadata.location,
                    metadata,
                    next_ver,
                    Some((loaded_table.prev_meta_ts, loaded_table.prev_meta_uri)),
                    None,
                )?;
            }

            let mut files_deleted = 0usize;
            let mut bytes_freed = 0u64;
            for key in delete_keys {
                let obj = Arc::clone(obj_store);
                let k1 = key.clone();
                let sz = crate::run_io(async move { obj.file_len(&k1).await }).unwrap_or(0);
                let st = Arc::clone(store);
                let k2 = key.clone();
                if crate::run_io(async move { st.delete_object(&k2).await }).is_ok() {
                    files_deleted += 1;
                    bytes_freed = bytes_freed.saturating_add(sz);
                }
            }

            Ok(Attempt::Done(ExpireSnapshotsReport {
                snapshots_before,
                snapshots_after: metadata.snapshots.len(),
                snapshots_expired: expired_count,
                files_deleted,
                bytes_freed,
                wall_ms: t0.elapsed().as_secs_f64() * 1000.0,
            }))
        }
    }
}

/// Identifies (and unless `dry_run` is true, deletes) unreferenced orphan files under
/// `table_dir/data` and `table_dir/metadata` older than the age `older_than_ms` (default 72 hours,
/// minimum 24 hours).
///
/// Runs as an ad-hoc writer, so a table owned by a manager rejects it.
pub fn remove_orphan_files(
    table_dir: &Path,
    older_than_ms: Option<i64>,
    dry_run: bool,
) -> exn::Result<OrphanFilesReport, IoError> {
    remove_orphan_files_local(table_dir, older_than_ms, dry_run, &WriteOriginWire::Adhoc)
}

pub fn orphan_cutoff_ms(age: Option<i64>, origin: &WriteOriginWire) -> exn::Result<i64, IoError> {
    let age = age.unwrap_or(259_200_000);
    if age < 86_400_000 && origin != &WriteOriginWire::Override {
        exn::bail!(IoError::invalid_sql(
            "Orphan retention requires at least 24 hours"
        ))
    }
    Ok(current_timestamp_ms().saturating_sub(age))
}

fn remove_orphan_files_local(
    table_dir: &Path,
    older_than_ms: Option<i64>,
    dry_run: bool,
    origin: &WriteOriginWire,
) -> exn::Result<OrphanFilesReport, IoError> {
    let backend = CompactBackend::Local(table_dir.to_path_buf());
    remove_orphan_files_with_backend(&backend, older_than_ms, dry_run, origin)
}

/// Removes unreferenced orphan files for either a local path or a remote Iceberg location as
/// `origin`.
pub fn remove_orphan_files_location(
    location: &str,
    older_than_ms: Option<i64>,
    dry_run: bool,
    credentials: &StorageCredentials,
    origin: &WriteOriginWire,
) -> exn::Result<OrphanFilesReport, IoError> {
    if !is_remote_uri(location) {
        let local = local_path_from_location(location)?;
        return remove_orphan_files_local(&local, older_than_ms, dry_run, origin);
    }

    let backend = CompactBackend::from_location(location, credentials)?;
    remove_orphan_files_with_backend(&backend, older_than_ms, dry_run, origin)
}

/// Removes unreferenced orphan files for a table managed by an Iceberg catalog as `origin`.
pub fn remove_orphan_files_catalog(
    location: &str,
    target: impl Into<CatalogTableTarget>,
    older_than_ms: Option<i64>,
    dry_run: bool,
    credentials: &StorageCredentials,
    origin: &WriteOriginWire,
) -> exn::Result<OrphanFilesReport, IoError> {
    let backend = CompactBackend::from_catalog(location, target.into(), credentials)?;
    remove_orphan_files_with_backend(&backend, older_than_ms, dry_run, origin)
}

fn remove_orphan_files_with_backend(
    backend: &CompactBackend,
    older_than_ms: Option<i64>,
    dry_run: bool,
    origin: &WriteOriginWire,
) -> exn::Result<OrphanFilesReport, IoError> {
    let cutoff_ms = orphan_cutoff_ms(older_than_ms, origin)?;
    let t0 = Instant::now();
    let (orphan_paths, orphan_files_deleted, bytes_reclaimed) = match backend {
        CompactBackend::Local(table_dir) => {
            remove_orphan_files_local_inner(table_dir, cutoff_ms, dry_run, origin)?
        }
        CompactBackend::Remote { .. } => {
            remove_orphan_files_remote_inner(backend, cutoff_ms, dry_run, origin)?
        }
    };
    Ok(OrphanFilesReport {
        dry_run,
        orphan_files_found: orphan_paths.len(),
        orphan_files_deleted,
        bytes_reclaimed,
        orphan_paths,
        wall_ms: t0.elapsed().as_secs_f64() * 1000.0,
    })
}

fn remove_orphan_files_local_inner(
    table_dir: &Path,
    cutoff_ms: i64,
    dry_run: bool,
    origin: &WriteOriginWire,
) -> exn::Result<(Vec<String>, usize, u64), IoError> {
    let _lock = lock_sink_target(table_dir)?;
    validate_maintenance_layout(table_dir)?;
    let Some((_, active_meta_path, metadata)) =
        crate::iceberg::writer::load_existing_metadata_version(table_dir)?
    else {
        return Err(exn::Exn::new(IoError::internal(format!(
            "No Iceberg table found at {}",
            table_dir.display()
        ))));
    };

    validate_maintenance_version(&metadata)?;
    if !dry_run {
        check_gc_enabled(&metadata)?;
    }
    // A manager may stage files that only its next commit references.
    crate::iceberg::ownership::check_table_write(
        &table_dir.display().to_string(),
        &metadata.properties,
        origin,
    )?;
    let canon_root = table_dir.canonicalize().map_err(|e| {
        IoError::internal(format!(
            "Failed to canonicalize {}: {e}",
            table_dir.display()
        ))
    })?;

    let live_files = local_live_files(table_dir, &active_meta_path, &metadata)?;

    let mut disk_files = Vec::new();
    for sub in ["data", "metadata"] {
        let dir = table_dir.join(sub);
        if dir.symlink_metadata().is_ok_and(|m| m.is_dir()) {
            collect_regular_files_recursive(&dir, &mut disk_files)?;
        }
    }
    disk_files.sort();

    let mut orphan_paths = Vec::new();
    let mut orphan_files_deleted = 0usize;
    let mut bytes_reclaimed = 0u64;

    for path in disk_files {
        let canon = match path.canonicalize() {
            Ok(p) => p,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                return Err(exn::Exn::new(IoError::internal(format!(
                    "Failed to canonicalize candidate orphan {}: {e}",
                    path.display()
                ))));
            }
        };
        if !canon.starts_with(&canon_root) || live_files.contains(&canon) {
            continue;
        }
        let md = match std::fs::metadata(&canon) {
            Ok(md) => md,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                return Err(exn::Exn::new(IoError::internal(format!(
                    "Failed to stat candidate orphan {}: {e}",
                    canon.display()
                ))));
            }
        };
        {
            let mtime_ms = md
                .modified()
                .ok()
                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                .map(|d| d.as_millis() as i64)
                .unwrap_or(i64::MAX);
            if mtime_ms >= cutoff_ms {
                continue;
            }
        }
        let sz = md.len();
        orphan_paths.push(canon.to_string_lossy().into_owned());
        if !dry_run {
            match std::fs::remove_file(&canon) {
                Ok(()) => {
                    orphan_files_deleted += 1;
                    bytes_reclaimed = bytes_reclaimed.saturating_add(sz);
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(exn::Exn::new(IoError::internal(format!(
                        "Failed to delete orphan file {}: {e}",
                        canon.display()
                    ))));
                }
            }
        } else {
            bytes_reclaimed = bytes_reclaimed.saturating_add(sz);
        }
    }

    Ok((orphan_paths, orphan_files_deleted, bytes_reclaimed))
}

fn remove_orphan_files_remote_inner(
    backend: &CompactBackend,
    cutoff: i64,
    dry_run: bool,
    origin: &WriteOriginWire,
) -> exn::Result<(Vec<String>, usize, u64), IoError> {
    let mut head = backend.load_for_write("No Iceberg table found", origin)?;
    let CompactBackend::Remote {
        store, obj_store, ..
    } = backend
    else {
        unreachable!();
    };

    let referenced_keys = |head: &crate::iceberg::compact::LoadedTable| {
        if !dry_run {
            check_gc_enabled(&head.metadata)?;
        }
        remote_live_files(obj_store, head)
    };
    let mut live_keys = referenced_keys(&head)?;
    // Staged files are invisible to the head. Writers taking longer than the retention window
    // need a longer cutoff to protect their earliest uploads until commit.
    let mut all_entries = Vec::new();
    for sub in ["data", "metadata"] {
        let sub_uri = child_uri(&head.metadata.location, sub);
        let st = Arc::clone(store);
        match crate::run_io(async move { st.list_entries(&sub_uri, true).await }) {
            Ok(entries) => all_entries.extend(entries),
            Err(error) if sub == "data" && error.code == goose_ir::ErrorCode::TableNotFound => {}
            Err(error) => return Err(error),
        }
    }

    let mut orphan_paths = Vec::new();
    let mut orphan_files_deleted = 0usize;
    let mut bytes_reclaimed = 0u64;
    let mut last_head_refresh: Option<Instant> = None;
    let root_key = object_key(&head.metadata.location)?;
    for entry in all_entries {
        if entry.is_dir {
            continue;
        }
        let entry_key = if crate::is_remote_uri(&entry.uri) {
            object_key(&entry.uri)?
        } else {
            let local_path = Path::new(&entry.uri);
            if local_path
                .file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with('.'))
                || std::fs::symlink_metadata(local_path)
                    .is_ok_and(|meta| meta.file_type().is_symlink())
            {
                continue;
            }
            let key = object_key(&entry.uri)?;
            if !Path::new(&key).starts_with(&root_key) {
                continue;
            }
            key
        };
        if live_keys.contains(&entry_key)
            || entry
                .last_modified_ms
                .is_none_or(|modified| modified >= cutoff)
        {
            continue;
        }
        if last_head_refresh.is_none_or(|t| t.elapsed() >= std::time::Duration::from_millis(200)) {
            let latest = backend.load_metadata("No Iceberg table found")?;
            last_head_refresh = Some(Instant::now());
            if latest.prev_meta_uri != head.prev_meta_uri {
                live_keys.extend(referenced_keys(&latest)?);
                head = latest;
            }
        }
        if live_keys.contains(&entry_key) {
            continue;
        }
        orphan_paths.push(entry.uri.clone());
        if dry_run {
            bytes_reclaimed = bytes_reclaimed.saturating_add(entry.content_length);
        } else {
            let st = Arc::clone(store);
            let uri = entry.uri;
            if crate::run_io(async move { st.delete_object(&uri).await }).is_ok() {
                orphan_files_deleted += 1;
                bytes_reclaimed = bytes_reclaimed.saturating_add(entry.content_length);
            }
        }
    }

    Ok((orphan_paths, orphan_files_deleted, bytes_reclaimed))
}

fn retained_snapshot_ids(
    metadata: &IcebergTableMetadata,
    retain_count: usize,
    older_than_ms: Option<i64>,
) -> exn::Result<HashSet<i64>, IoError> {
    // Collect protected snapshot IDs: current + all refs + last `retain_count` by timestamp/order.
    let mut keep_ids: HashSet<i64> = HashSet::new();
    if let Some(cur) = metadata.current_snapshot_id {
        keep_ids.insert(cur);
    }
    let by_id: HashMap<_, _> = metadata
        .snapshots
        .iter()
        .map(|s| (s.snapshot_id, s))
        .collect();
    let refs = metadata
        .extra
        .get("refs")
        .map(|v| {
            v.as_object()
                .ok_or_else(|| IoError::invalid_sql("Invalid Iceberg snapshot refs"))
        })
        .transpose()?;
    // An omitted main ref inherits the table retention policy just like an explicit branch.
    let main = metadata
        .current_snapshot_id
        .filter(|&id| id >= 0 && !refs.is_some_and(|r| r.contains_key("main")))
        .map(|id| serde_json::json!({"type": "branch", "snapshot-id": id}));
    for reference in refs
        .into_iter()
        .flat_map(|r| r.values())
        .chain(main.as_ref())
    {
        let id = reference
            .get("snapshot-id")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| IoError::invalid_sql("Invalid snapshot ref ID"))?;
        let mut head = *by_id
            .get(&id)
            .ok_or_else(|| IoError::internal("Snapshot ref points to missing snapshot"))?;
        keep_ids.insert(id);
        if reference.get("type").and_then(|v| v.as_str()) == Some("branch") {
            let read_retention = |key: &str| -> exn::Result<Option<u64>, IoError> {
                if let Some(value) = reference.get(key) {
                    return value.as_u64().map(Some).ok_or_else(|| {
                        exn::Exn::new(IoError::invalid_sql(format!(
                            "Invalid branch retention {key}"
                        )))
                    });
                }
                metadata
                    .properties
                    .get(&format!("history.expire.{key}"))
                    .map(|v| {
                        v.parse::<u64>().map_err(|_| {
                            exn::Exn::new(IoError::invalid_sql(format!(
                                "Invalid table retention {key}"
                            )))
                        })
                    })
                    .transpose()
            };
            let min_count = read_retention("min-snapshots-to-keep")?
                .unwrap_or(0)
                .max(retain_count as u64);
            let cutoff = read_retention("max-snapshot-age-ms")?.map(|age| {
                current_timestamp_ms().saturating_sub(i64::try_from(age).unwrap_or(i64::MAX))
            });
            let mut visited = HashSet::from([id]);
            while let Some(parent) = head.parent_snapshot_id.and_then(|p| by_id.get(&p)) {
                if !visited.insert(parent.snapshot_id) {
                    return Err(exn::Exn::new(IoError::internal(
                        "Cycle in snapshot ancestry",
                    )));
                }
                if visited.len() as u64 <= min_count
                    || cutoff.is_some_and(|c| parent.timestamp_ms >= c)
                {
                    keep_ids.insert(parent.snapshot_id);
                }
                head = parent;
            }
        }
    }
    let mut by_recency: Vec<_> = metadata.snapshots.iter().collect();
    by_recency.sort_by_key(|s| (s.timestamp_ms, s.sequence_number));
    for snap in by_recency.iter().rev().take(retain_count) {
        keep_ids.insert(snap.snapshot_id);
    }
    if let Some(cutoff) = older_than_ms {
        for snap in &metadata.snapshots {
            if snap.timestamp_ms >= cutoff {
                keep_ids.insert(snap.snapshot_id);
            }
        }
    }

    Ok(keep_ids)
}

fn local_live_files(
    table_dir: &Path,
    active_meta_path: &Path,
    metadata: &IcebergTableMetadata,
) -> exn::Result<HashSet<PathBuf>, IoError> {
    let mut live_files = collect_snapshot_referenced_files(
        table_dir,
        &metadata.location,
        &metadata.snapshots,
        None,
    )?;
    let active_meta_canon = active_meta_path.canonicalize().map_err(|e| {
        IoError::data_corruption(format!(
            "Failed to canonicalize active metadata {}: {e}",
            active_meta_path.display()
        ))
    })?;
    live_files.insert(active_meta_canon);
    let hint = table_dir.join("metadata/version-hint.text");
    match hint.canonicalize() {
        Ok(p) => {
            live_files.insert(p);
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => {
            return Err(exn::Exn::new(IoError::internal(format!(
                "Failed to canonicalize version hint {}: {e}",
                hint.display()
            ))));
        }
    }
    protect_local_metadata_files(table_dir, metadata, &mut live_files)?;

    Ok(live_files)
}

fn remote_live_files(
    obj_store: &Arc<dyn ObjectStore>,
    head: &crate::iceberg::compact::LoadedTable,
) -> exn::Result<HashSet<String>, IoError> {
    let metadata = &head.metadata;
    let mut keys =
        collect_remote_snapshot_keys(obj_store, &metadata.location, &metadata.snapshots, None)?;
    keys.insert(object_key(&head.prev_meta_uri)?);
    keys.insert(object_key(&child_uri(
        &metadata.location,
        "metadata/version-hint.text",
    ))?);
    protect_remote_metadata_files(metadata, &mut keys)?;
    Ok(keys)
}

/// Only files reachable from this table's metadata can belong to a directory purge.
pub(crate) fn purge_files(
    location: &str,
    credentials: &StorageCredentials,
) -> exn::Result<HashSet<String>, IoError> {
    let backend = CompactBackend::from_location(location, credentials)?;
    let head = backend.load_metadata("No Iceberg table found")?;
    if !crate::same_storage_location(location, &head.metadata.location) {
        exn::bail!(IoError::invalid_sql(
            "Iceberg metadata points at a different table root"
        ));
    }
    match backend {
        CompactBackend::Remote { obj_store, .. } => remote_live_files(&obj_store, &head),
        CompactBackend::Local(root) => {
            let active = local_path_from_location(&head.prev_meta_uri)?;
            local_live_files(&root, &active, &head.metadata)?
                .into_iter()
                .map(|path| {
                    path.to_str()
                        .map(|s| s.replace(std::path::MAIN_SEPARATOR, "/"))
                        .ok_or_else(|| IoError::invalid_sql("Invalid Iceberg file path").into())
                })
                .collect()
        }
    }
}

fn protect_local_metadata_files(
    table_dir: &Path,
    metadata: &IcebergTableMetadata,
    live: &mut HashSet<PathBuf>,
) -> exn::Result<(), IoError> {
    for (key, uri) in protected_metadata_uris(metadata)? {
        let path = resolve_iceberg_path_with_location(table_dir, Some(&metadata.location), &uri);
        match path.canonicalize() {
            Ok(canonical) => {
                live.insert(canonical);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && key == "metadata-log" => {}
            Err(e) => {
                return Err(exn::Exn::new(IoError::internal(format!(
                    "Could not resolve {}: {e}",
                    path.display()
                ))));
            }
        }
    }
    Ok(())
}

fn protect_remote_metadata_files(
    metadata: &IcebergTableMetadata,
    keys: &mut HashSet<String>,
) -> exn::Result<(), IoError> {
    for (_, raw_uri) in protected_metadata_uris(metadata)? {
        let uri = resolve_iceberg_location(Path::new(""), Some(&metadata.location), &raw_uri);
        if crate::is_remote_uri(&metadata.location) && !crate::is_remote_uri(&uri) {
            exn::bail!(IoError::access_denied(
                "Remote Iceberg table metadata cannot reference a local path"
            ));
        }
        keys.insert(object_key(&uri)?);
    }
    Ok(())
}

fn collect_snapshot_referenced_files(
    table_dir: &Path,
    table_location: &str,
    snapshots: &[IcebergSnapshot],
    retained: Option<&HashSet<PathBuf>>,
) -> exn::Result<HashSet<PathBuf>, IoError> {
    let mut files = HashSet::new();
    let root = table_dir
        .canonicalize()
        .map_err(|e| IoError::internal(e.to_string()))?;
    let resolve =
        |raw: &str| resolve_iceberg_path_with_location(table_dir, Some(table_location), raw);
    let mut track = |path: &Path| -> exn::Result<bool, IoError> {
        let canonical = path
            .canonicalize()
            .map_err(|e| IoError::internal(format!("Could not resolve {}: {e}", path.display())))?;
        let relative = path
            .strip_prefix(table_dir)
            .or_else(|_| path.strip_prefix(&root))
            .ok();
        if retained.is_some_and(|kept| kept.contains(&canonical)) {
            return Ok(false);
        }
        if retained.is_none() {
            files.insert(canonical);
        } else if let Some(rel) = relative
            && (rel.starts_with("data") || rel.starts_with("metadata"))
            && root.join(rel) == canonical
        {
            let md = path.symlink_metadata().map_err(|e| {
                IoError::internal(format!("Failed to stat {}: {e}", path.display()))
            })?;
            if md.is_file() {
                files.insert(canonical);
            }
        }
        Ok(true)
    };
    let mut lists = HashSet::new();
    let mut manifests: HashMap<PathBuf, Vec<ManifestListEntry>> = HashMap::new();
    for snap in snapshots {
        if !snap.manifest_list.is_empty() {
            lists.insert(resolve(&snap.manifest_list));
        }
    }
    for path in lists {
        if !track(&path)? {
            continue;
        }
        for manifest in read_manifest_list(&path)? {
            manifests
                .entry(resolve(&manifest.manifest_path))
                .or_default()
                .push(manifest);
        }
    }
    for (path, list_entries) in manifests {
        if !track(&path)? {
            continue;
        }
        let actual_len = std::fs::metadata(&path)
            .map_err(|e| {
                IoError::data_corruption(format!("Iceberg manifest {}: {e}", path.display()))
            })?
            .len();
        let label = path.display().to_string();
        for m in &list_entries {
            if m.manifest_length > 0 && actual_len != m.manifest_length as u64 {
                exn::bail!(IoError::data_corruption(format!(
                    "Iceberg manifest {label} is {actual_len} bytes, but the manifest list records {}",
                    m.manifest_length
                )));
            }
        }
        let entries = read_manifest_file(&path)?;
        for m in &list_entries {
            check_manifest_entry_count(&label, m, &entries)?;
        }
        for entry in entries {
            match entry.status {
                0 | 1 => {
                    track(&resolve(&entry.data_file.file_path))?;
                }
                2 => {}
                _ => {
                    return Err(exn::Exn::new(IoError::data_corruption(
                        "Invalid Iceberg manifest entry status during maintenance",
                    )));
                }
            }
        }
    }
    Ok(files)
}

fn collect_remote_snapshot_keys(
    store: &Arc<dyn ObjectStore>,
    table_location: &str,
    snapshots: &[IcebergSnapshot],
    retained: Option<&HashSet<String>>,
) -> exn::Result<HashSet<String>, IoError> {
    // Expiration has already walked every manifest reachable from a retained snapshot.
    let pending = |keys: &HashSet<String>| -> exn::Result<Vec<String>, IoError> {
        let mut out = Vec::new();
        for key in keys {
            if let Some(kept) = retained
                && kept.contains(&object_key(key)?)
            {
                continue;
            }
            out.push(key.clone());
        }
        Ok(out)
    };
    let resolve = |raw: &str| resolve_iceberg_location(Path::new(""), Some(table_location), raw);
    let lists: HashSet<_> = snapshots
        .iter()
        .filter(|s| !s.manifest_list.is_empty())
        .map(|s| resolve(&s.manifest_list))
        .collect();
    // Deduplicate as lists decode so shared history never accumulates in memory.
    let manifests: parking_lot::Mutex<HashMap<String, Vec<ManifestListEntry>>> =
        parking_lot::Mutex::new(HashMap::new());
    read_remote_manifests(store, pending(&lists)?, |bytes, key| {
        let list = parse_manifest_list_bytes(bytes, key)?;
        let mut guard = manifests.lock();
        for m in list {
            guard.entry(resolve(&m.manifest_path)).or_default().push(m);
        }
        Ok(())
    })?;
    let manifests = manifests.into_inner();
    let manifest_keys: HashSet<String> = manifests.keys().cloned().collect();
    let keys = parking_lot::Mutex::new(lists);
    read_remote_manifests(store, pending(&manifest_keys)?, |bytes, key| {
        let list_entries = manifests.get(key);
        if let Some(list_entries) = list_entries {
            for m in list_entries {
                if m.manifest_length > 0 && bytes.len() as u64 != m.manifest_length as u64 {
                    exn::bail!(IoError::data_corruption(format!(
                        "Iceberg manifest {key} is {} bytes, but the manifest list records {}",
                        bytes.len(),
                        m.manifest_length
                    )));
                }
            }
        }
        let entries = parse_manifest_file_bytes(bytes, key)?;
        if let Some(list_entries) = list_entries {
            for m in list_entries {
                check_manifest_entry_count(key, m, &entries)?;
            }
        }
        let mut out = keys.lock();
        for e in entries {
            match e.status {
                0 | 1 => {
                    out.insert(resolve(&e.data_file.file_path));
                }
                2 => {}
                _ => {
                    exn::bail!(IoError::data_corruption(
                        "Invalid Iceberg manifest entry status during maintenance"
                    ));
                }
            }
        }
        Ok(())
    })?;
    keys.into_inner()
        .into_iter()
        .chain(manifest_keys)
        .map(|key| object_key(&key))
        .collect()
}

fn collect_regular_files_recursive(dir: &Path, out: &mut Vec<PathBuf>) -> exn::Result<(), IoError> {
    for entry in std::fs::read_dir(dir)
        .map_err(|e| IoError::internal(format!("Failed to read dir {}: {e}", dir.display())))?
    {
        let entry = entry.map_err(|e| IoError::internal(e.to_string()))?;
        let name = entry.file_name();
        if name.to_string_lossy().starts_with('.') {
            continue;
        }
        let path = entry.path();
        let ft = entry
            .file_type()
            .map_err(|e| IoError::internal(e.to_string()))?;
        if ft.is_dir() {
            collect_regular_files_recursive(&path, out)?;
        } else if ft.is_file() {
            out.push(path);
        }
    }
    Ok(())
}

/// Local listings return absolute paths even when manifests use file URIs.
fn object_key(uri: &str) -> exn::Result<String, IoError> {
    if crate::is_remote_uri(uri) {
        crate::canonicalize_remote_uri(uri)
    } else {
        let path = crate::local_path_from_location(uri)?;
        if path
            .components()
            .any(|comp| matches!(comp, std::path::Component::ParentDir))
        {
            exn::bail!(IoError::invalid_sql(
                "Expected a canonical local Iceberg object path"
            ))
        }
        let resolved = crate::LocalPathPolicy::resolve_path(&path)?;
        Ok(resolved.to_string_lossy().into_owned())
    }
}
