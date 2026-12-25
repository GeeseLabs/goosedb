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

//! Apache Iceberg v3 row-level DML commit engine (`DELETE`, `UPDATE`, `MERGE`).
//!
//! Atomically commits row deletions (via Iceberg v3 Puffin Deletion Vectors or zero-byte
//! full-file drops) in a single snapshot anchored to `base_snapshot_id`.

mod cow;
mod staged;

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use goose_ir::ScalarValue;
use goose_ir::WriteOriginWire;
use roaring::RoaringTreemap;

use self::cow::CowRewriteCtx;
use self::cow::rewrite_file_cow;
use self::staged::StagedIngestCtx;
use self::staged::ingest_staged_file;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::iceberg::compact::Attempt;
use crate::iceberg::compact::CatalogTableTarget;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::FileRefKey;
use crate::iceberg::compact::ManifestFileNaming;
use crate::iceberg::compact::ManifestWriteGuard;
use crate::iceberg::compact::SnapshotManifestWriteCtx;
use crate::iceberg::compact::SnapshotVersionIds;
use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::compact::assign_compaction_manifest_row_ids;
use crate::iceberg::compact::partition_specs_map;
use crate::iceberg::compact::retry_overtaken;
use crate::iceberg::compact::validate_maintenance_layout;
use crate::iceberg::compact::write_snapshot_manifests;
use crate::iceberg::deletion_vector::encode_puffin_deletion_vectors_to_bytes;
use crate::iceberg::deletion_vector::read_puffin_deletion_vector;
use crate::iceberg::deletion_vector::read_puffin_deletion_vector_from_store;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::iceberg::reader::eq_delete_applies;
use crate::iceberg::reader::pos_delete_applies;
use crate::iceberg::writer::IcebergStagedFile;
use crate::local_io::AdmittedFile;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::sink::ensure_directories;
use crate::sink::lock_sink_target;
use crate::sink::new_run_id;

/// Default delete-density threshold (`20%`) at or above which an affected data file switches
/// from a sparse MoR Puffin Deletion Vector to a streaming CoW Parquet rewrite.
pub const DEFAULT_COW_REWRITE_RATIO: f64 = 0.20;

/// Policy governing adaptive MoR Puffin DV vs CoW Parquet rewrite decisions during row-level DML.
#[derive(Debug, Clone, Copy)]
pub struct IcebergDmlPolicy {
    pub cow_rewrite_ratio: f64,
}

impl Default for IcebergDmlPolicy {
    fn default() -> Self {
        Self {
            cow_rewrite_ratio: DEFAULT_COW_REWRITE_RATIO,
        }
    }
}

/// Isolation level governing concurrent snapshot rebasing during Iceberg DML commits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DmlConflictPolicy {
    /// Default Iceberg `SERIALIZABLE` isolation: fail closed with `CasConflict` whenever
    /// any concurrent snapshot committed past `base_snapshot_id` (preventing predicate
    /// phantoms and write skew on `DELETE`/`UPDATE`/`MERGE`).
    #[default]
    Serializable,
    /// Explicit Iceberg `SNAPSHOT` isolation: allow rebasing over intervening pure `append`
    /// snapshots that preserve schema, partition spec, and target data files without adding
    /// or removing any delete files.
    Snapshot,
}

/// Atomic row-level Iceberg DML commit request anchored to `base_snapshot_id`.
#[derive(Debug, Clone)]
pub struct IcebergDmlRequest {
    pub base_snapshot_id: i64,
    /// Optional partition spec ID observed when planning the DML (e.g. when staging
    /// `added_files`). If set, any change to `metadata.default_spec_id` fails closed with
    /// `CasConflict`.
    pub base_spec_id: Option<i32>,
    /// Map of manifest `file_path` -> 0-based row positions to delete in that file.
    pub deleted_positions: BTreeMap<String, Vec<u64>>,
    /// Optional newly staged data files (from `UPDATE` or `MERGE`) committed in the same snapshot.
    pub added_files: Vec<IcebergStagedFile>,
    pub policy: IcebergDmlPolicy,
    pub conflict_policy: DmlConflictPolicy,
    pub write_origin: WriteOriginWire,
}

impl IcebergDmlRequest {
    pub fn new(base_snapshot_id: i64) -> Self {
        Self {
            base_snapshot_id,
            base_spec_id: None,
            deleted_positions: BTreeMap::new(),
            added_files: Vec::new(),
            policy: IcebergDmlPolicy::default(),
            conflict_policy: DmlConflictPolicy::Serializable,
            write_origin: WriteOriginWire::Adhoc,
        }
    }
}

/// Summary of an atomic row-level Iceberg DML commit.
#[derive(Debug, Clone)]
pub struct IcebergDmlReport {
    pub committed: bool,
    pub base_snapshot_id: i64,
    pub new_snapshot_id: Option<i64>,
    pub deleted_rows: u64,
    pub inserted_rows: u64,
    pub dv_files_written: usize,
    pub cow_files_rewritten: usize,
    pub files_removed: usize,
}

/// Atomically commits row-level deletes and optional staged data files to a local or remote
/// Iceberg table.
pub fn commit_iceberg_dml_location(
    location: &str,
    request: IcebergDmlRequest,
    credentials: &StorageCredentials,
) -> exn::Result<IcebergDmlReport, IoError> {
    if !is_remote_uri(location) {
        let local = local_path_from_location(location)?;
        credentials
            .location_policy()
            .check_concrete_read_path(&local.to_string_lossy())?;
        credentials
            .location_policy()
            .check_write_path(&local.to_string_lossy())?;
        let _lock = lock_sink_target(&local)?;
        validate_maintenance_layout(&local)?;
        return commit_with_backend(&CompactBackend::Local(local), request, credentials);
    }
    let canonical = crate::canonicalize_remote_uri(location)?;
    let backend = CompactBackend::from_location(&canonical, credentials)?;
    commit_with_backend(&backend, request, credentials)
}

/// Atomically commits row-level deletes and optional staged data files to a catalog-managed
/// Iceberg table.
pub fn commit_iceberg_dml_catalog(
    location: &str,
    target: impl Into<CatalogTableTarget>,
    request: IcebergDmlRequest,
    credentials: &StorageCredentials,
) -> exn::Result<IcebergDmlReport, IoError> {
    let backend = CompactBackend::from_catalog(location, target.into(), credentials)?;
    commit_with_backend(&backend, request, credentials)
}

fn is_puffin_dv(entry: &ManifestEntry) -> bool {
    entry.data_file.content == 1
        && (entry.data_file.file_format.eq_ignore_ascii_case("PUFFIN")
            || entry.data_file.content_offset.is_some())
}

/// Verifies that every snapshot strictly between `base_snapshot_id` and `current_snapshot_id`
/// is a disjoint pure `append` on the unchanged schema, returning `(base_sequence_number,
/// intervening_snapshot_ids)`. Fails closed with `CasConflict` on any non-append operation,
/// delete-file mutation, schema change, missing ancestor, or cycle.
fn validate_dml_rebase_over_appends(
    metadata: &IcebergTableMetadata,
    base_snapshot_id: i64,
) -> exn::Result<(i64, HashSet<i64>), IoError> {
    const FORBIDDEN_NONZERO_SUMMARY_KEYS: &[&str] = &[
        "deleted-data-files",
        "added-delete-files",
        "removed-delete-files",
        "added-position-delete-files",
        "removed-position-delete-files",
        "added-equality-delete-files",
        "removed-equality-delete-files",
        "added-dvs",
        "removed-dvs",
        "added-position-deletes",
        "removed-position-deletes",
        "added-equality-deletes",
        "removed-equality-deletes",
    ];
    let Some(current_id) = metadata.current_snapshot_id else {
        exn::bail!(IoError::cas_conflict(format!(
            "Iceberg DML conflict: expected snapshot {base_snapshot_id}, found None"
        )));
    };
    let Some(base_snap) = metadata
        .snapshots
        .iter()
        .find(|s| s.snapshot_id == base_snapshot_id)
    else {
        exn::bail!(IoError::cas_conflict(format!(
            "Iceberg DML conflict: base snapshot {base_snapshot_id} is no longer retained (head {current_id})"
        )));
    };
    if base_snap.schema_id != Some(metadata.current_schema_id) {
        exn::bail!(IoError::cas_conflict(format!(
            "Iceberg DML conflict: schema evolved since base snapshot {base_snapshot_id}"
        )));
    }
    let summary_zero = |snap: &IcebergSnapshot, key: &str| {
        snap.summary
            .get(key)
            .is_none_or(|raw| raw.parse::<u64>() == Ok(0))
    };
    let mut intervening = HashSet::new();
    let mut cursor = Some(current_id);
    while let Some(snap_id) = cursor {
        if snap_id == base_snapshot_id {
            return Ok((base_snap.sequence_number, intervening));
        }
        if !intervening.insert(snap_id) {
            exn::bail!(IoError::cas_conflict(
                "Iceberg DML conflict: cycle detected in snapshot lineage"
            ));
        }
        let Some(snap) = metadata.snapshots.iter().find(|s| s.snapshot_id == snap_id) else {
            exn::bail!(IoError::cas_conflict(format!(
                "Iceberg DML conflict: ancestor snapshot {snap_id} missing from metadata"
            )));
        };
        let is_pure_append = snap.summary.get("operation").map(String::as_str) == Some("append")
            && FORBIDDEN_NONZERO_SUMMARY_KEYS
                .iter()
                .all(|key| summary_zero(snap, key))
            && snap.schema_id == base_snap.schema_id;
        if !is_pure_append {
            exn::bail!(IoError::cas_conflict(format!(
                "Iceberg DML conflict: concurrent snapshot {snap_id} is not a disjoint append \
                 (base {base_snapshot_id}, head {current_id})"
            )));
        }
        cursor = snap.parent_snapshot_id;
    }
    exn::bail!(IoError::cas_conflict(format!(
        "Iceberg DML conflict: base snapshot {base_snapshot_id} is not an ancestor of head {current_id}"
    )))
}

fn manifest_eligible_for_retention(m: &ManifestListEntry, is_v3: bool) -> bool {
    let counts_valid = m.added_files_count >= 0
        && m.existing_files_count >= 0
        && m.deleted_files_count >= 0
        && m.added_rows_count.is_some_and(|n| n >= 0)
        && m.existing_rows_count.is_some_and(|n| n >= 0)
        && m.deleted_rows_count >= 0
        && (m.added_files_count > 0 || m.existing_files_count > 0);
    let v3_row_id_ready = !is_v3 || (m.first_row_id.is_some() == (m.content == 0));
    matches!(m.content, 0 | 1) && m.manifest_length > 0 && counts_valid && v3_row_id_ready
}

fn commit_with_backend(
    backend: &CompactBackend,
    request: IcebergDmlRequest,
    credentials: &StorageCredentials,
) -> exn::Result<IcebergDmlReport, IoError> {
    if !request.policy.cow_rewrite_ratio.is_finite()
        || !(0.0..=1.0).contains(&request.policy.cow_rewrite_ratio)
    {
        exn::bail!(IoError::invalid_sql(
            "Iceberg DML cow_rewrite_ratio must be finite and within [0.0, 1.0]"
        ));
    }
    let worker_remote_uris: Vec<String> = request
        .added_files
        .iter()
        .filter_map(|s| s.remote_uri.clone())
        .collect();
    let retain_worker_uploads = || {
        crate::IoGlobalContext::current()
            .retain_uncertain_uploads(worker_remote_uris.iter().map(String::as_str));
    };

    retry_overtaken(|| commit_once(backend, &request, credentials)).inspect_err(|err| {
        if matches!(
            err.code,
            goose_ir::ErrorCode::CasConflict | goose_ir::ErrorCode::CommitUnknown
        ) {
            retain_worker_uploads();
        }
    })
}

fn commit_once(
    backend: &CompactBackend,
    request: &IcebergDmlRequest,
    credentials: &StorageCredentials,
) -> exn::Result<Attempt<IcebergDmlReport>, IoError> {
    let mut loaded_table =
        backend.load_for_write("No Iceberg table found", &request.write_origin)?;
    if let Some(expected_spec_id) = request.base_spec_id
        && loaded_table.metadata.default_spec_id != expected_spec_id
    {
        exn::bail!(IoError::cas_conflict(format!(
            "Iceberg DML conflict: default partition spec evolved from {expected_spec_id} to {}",
            loaded_table.metadata.default_spec_id
        )));
    }
    let rebase_ctx = if loaded_table.metadata.current_snapshot_id != Some(request.base_snapshot_id)
    {
        match request.conflict_policy {
            DmlConflictPolicy::Serializable => {
                exn::bail!(IoError::cas_conflict(format!(
                    "Iceberg DML conflict: expected snapshot {}, found {:?} (Serializable isolation)",
                    request.base_snapshot_id, loaded_table.metadata.current_snapshot_id
                )));
            }
            DmlConflictPolicy::Snapshot => {
                if !request.added_files.is_empty()
                    && request.base_spec_id.is_none()
                    && loaded_table.metadata.partition_specs.len() > 1
                {
                    exn::bail!(IoError::cas_conflict(
                        "Iceberg DML conflict: cannot rebase staged added_files across evolved partition specs without base_spec_id"
                    ));
                }
                Some(validate_dml_rebase_over_appends(
                    &loaded_table.metadata,
                    request.base_snapshot_id,
                )?)
            }
        }
    } else {
        None
    };
    let metadata = &mut loaded_table.metadata;
    let prev_snap = metadata
        .resolve_snapshot(None)?
        .ok_or_else(|| IoError::internal("Head snapshot missing during DML commit"))?
        .clone();
    let active_schema = metadata.current_schema()?.clone();
    let (ir_schema, _) = iceberg_schema_to_ir(&active_schema)?;
    let partition_specs = partition_specs_map(metadata);
    let loaded = backend.load_snapshot_entries(metadata, &prev_snap)?;
    if let Some((base_seq, ref intervening_snaps)) = rebase_ctx {
        let bad_manifest = loaded.manifests.iter().any(|m| {
            intervening_snaps.contains(&m.added_snapshot_id)
                && (m.content != 0 || m.deleted_files_count != 0 || m.deleted_rows_count != 0)
        });
        let new_delete_entries = loaded.deletes.iter().any(|d| {
            d.effective_seq > base_seq
                || d.entry
                    .snapshot_id
                    .is_some_and(|sid| intervening_snaps.contains(&sid))
        });
        if bad_manifest || new_delete_entries {
            exn::bail!(IoError::cas_conflict(
                "Iceberg DML conflict: concurrent snapshot modified delete manifests, legacy mixed manifests, or removed files"
            ));
        }
    }
    let ids = SnapshotVersionIds::allocate(metadata, loaded_table.prev_ver)?;
    backend.normalize_local_location(metadata)?;
    let base_uri = metadata.location.clone();
    if let CompactBackend::Local(dir) = backend {
        ensure_directories(dir, Path::new("data"))?;
        ensure_directories(dir, Path::new("metadata"))?;
    }
    let commit_id = new_run_id();
    // Caller-owned `staged.remote_uri`s stay out of attempt-scoped `RemoteCommitArtifacts` so
    // unvalidated URIs or overtaken stale replays cannot delete external or already-live objects.
    let mut guard = match backend {
        CompactBackend::Local(dir) => ManifestWriteGuard::local(dir),
        CompactBackend::Remote { store, .. } => ManifestWriteGuard::remote(
            Arc::clone(store),
            RemoteCommitArtifacts::new(Arc::clone(store)),
            loaded_table.catalog_base,
        ),
    };

    let mut requested_by_key: HashMap<FileRefKey, RoaringTreemap> = HashMap::new();
    for (raw, positions) in &request.deleted_positions {
        if !positions.is_empty() {
            requested_by_key
                .entry(backend.file_key(&base_uri, raw))
                .or_default()
                .extend(positions.iter().copied());
        }
    }
    let live_keys: HashSet<FileRefKey> = loaded
        .data
        .iter()
        .map(|d| backend.file_key(&base_uri, &d.entry.data_file.file_path))
        .collect();
    if requested_by_key.keys().any(|k| !live_keys.contains(k)) {
        exn::bail!(IoError::cas_conflict(
            "Iceberg DML target data file is not live in base snapshot"
        ));
    }
    if let Some((base_seq, ref intervening_snaps)) = rebase_ctx
        && loaded.data.iter().any(|d| {
            let key = backend.file_key(&base_uri, &d.entry.data_file.file_path);
            requested_by_key.contains_key(&key)
                && (d.effective_seq > base_seq
                    || d.entry
                        .snapshot_id
                        .is_some_and(|sid| intervening_snaps.contains(&sid)))
        })
    {
        exn::bail!(IoError::cas_conflict(
            "Iceberg DML target data file was modified by a concurrent snapshot"
        ));
    }

    let mut dirty_manifests: HashSet<usize> = loaded
        .manifests
        .iter()
        .enumerate()
        .filter_map(|(idx, m)| (!manifest_eligible_for_retention(m, ids.is_v3)).then_some(idx))
        .collect();
    for del in &loaded.deletes {
        if del.legacy_mixed_manifest
            && let Some(idx) = del.source_manifest
        {
            dirty_manifests.insert(idx);
        }
    }

    let mut all_data = Vec::with_capacity(loaded.data.len());
    let mut added_data = Vec::new();
    let mut dropped_data_keys = HashSet::new();
    let mut replaced_dv_keys = HashSet::new();
    let mut pending_dvs = Vec::new();
    let (mut deleted_rows, mut deleted_data_files, mut cow_files_rewritten, mut files_removed) =
        (0u64, 0usize, 0usize, 0usize);
    let mut cow_seq = 0usize;

    for mut item in loaded.data {
        let key = backend.file_key(&base_uri, &item.entry.data_file.file_path);
        let Some(req_pos) = requested_by_key.remove(&key) else {
            item.entry.status = 0;
            all_data.push(item);
            continue;
        };
        let record_count = u64::try_from(item.entry.data_file.record_count)
            .map_err(|_| IoError::data_corruption("Negative Iceberg data file record count"))?;
        if req_pos.max().is_some_and(|p| p >= record_count) {
            exn::bail!(IoError::invalid_sql(
                "Iceberg DML delete position exceeds data file row count"
            ));
        }

        let (existing_dv, has_non_dv) = load_existing_dv(
            backend,
            &base_uri,
            &key,
            &item,
            record_count,
            &loaded.deletes,
            &partition_specs,
        )?;
        let merged = &existing_dv | &req_pos;
        let newly_deleted = merged.len() - existing_dv.len();
        if !has_non_dv && newly_deleted == 0 {
            item.entry.status = 0;
            all_data.push(item);
            continue;
        }
        let ratio = if record_count == 0 {
            1.0
        } else {
            merged.len() as f64 / record_count as f64
        };
        if !has_non_dv && merged.len() == record_count {
            if let Some(idx) = item.source_manifest {
                dirty_manifests.insert(idx);
            }
            dropped_data_keys.insert(key);
            deleted_data_files += 1;
            files_removed += 1;
            deleted_rows = deleted_rows
                .checked_add(newly_deleted)
                .ok_or_else(|| IoError::overflow("Iceberg deleted row count overflow"))?;
        } else if !ids.is_v3 || has_non_dv || ratio >= request.policy.cow_rewrite_ratio {
            let (rewritten, live_deleted) = rewrite_file_cow(
                &CowRewriteCtx {
                    backend,
                    metadata,
                    active_schema: &active_schema,
                    ir_schema: &ir_schema,
                    base_snapshot_id: prev_snap.snapshot_id,
                    base_uri: &base_uri,
                    next_snap: ids.next_snap,
                    next_seq: ids.next_seq,
                    commit_id: &commit_id,
                    credentials,
                },
                &item,
                &req_pos,
                has_non_dv,
                cow_seq,
                &mut guard,
            )?;
            cow_seq += 1;
            if live_deleted == 0 {
                item.entry.status = 0;
                all_data.push(item);
                continue;
            }
            if let Some(idx) = item.source_manifest {
                dirty_manifests.insert(idx);
            }
            dropped_data_keys.insert(key);
            deleted_data_files += 1;
            deleted_rows = deleted_rows
                .checked_add(live_deleted)
                .ok_or_else(|| IoError::overflow("Iceberg deleted row count overflow"))?;
            if let Some(new_entry) = rewritten {
                cow_files_rewritten += 1;
                added_data.push(new_entry);
            } else {
                files_removed += 1;
            }
        } else {
            pending_dvs.push((
                item.entry.data_file.file_path.clone(),
                merged.iter().collect::<Vec<_>>(),
                item.spec_id,
                item.entry.data_file.partition.clone(),
            ));
            replaced_dv_keys.insert(key);
            deleted_rows = deleted_rows
                .checked_add(newly_deleted)
                .ok_or_else(|| IoError::overflow("Iceberg deleted row count overflow"))?;
            item.entry.status = 0;
            all_data.push(item);
        }
    }

    let ingest_ctx = StagedIngestCtx {
        backend,
        base_uri: &base_uri,
        ir_schema: &ir_schema,
        active_schema: &active_schema,
        spec_id: metadata.default_spec_id,
        part_spec: partition_specs.get(&metadata.default_spec_id),
        next_snap: ids.next_snap,
        next_seq: ids.next_seq,
        commit_id: &commit_id,
        live_keys: &live_keys,
    };
    let mut seen_remote_uris = HashSet::new();
    let mut inserted_rows = 0u64;
    for (idx, staged) in request.added_files.iter().enumerate() {
        if let Some(entry) =
            ingest_staged_file(&ingest_ctx, idx, staged, &mut seen_remote_uris, &mut guard)?
        {
            let rows = u64::try_from(entry.entry.data_file.record_count)
                .map_err(|_| IoError::data_corruption("Negative staged record count"))?;
            inserted_rows = inserted_rows
                .checked_add(rows)
                .ok_or_else(|| IoError::overflow("Iceberg inserted row count overflow"))?;
            added_data.push(entry);
        }
    }

    if deleted_rows == 0 && added_data.is_empty() && deleted_data_files == 0 {
        return Ok(Attempt::Done(IcebergDmlReport {
            committed: false,
            base_snapshot_id: request.base_snapshot_id,
            new_snapshot_id: None,
            deleted_rows: 0,
            inserted_rows: 0,
            dv_files_written: 0,
            cow_files_rewritten: 0,
            files_removed: 0,
        }));
    }

    let sum_i64 = |iter: &mut dyn Iterator<Item = i64>, label: &str| -> exn::Result<i64, IoError> {
        let mut acc = 0i64;
        for n in iter {
            acc = acc
                .checked_add(n)
                .ok_or_else(|| exn::Exn::new(IoError::overflow(label)))?;
        }
        Ok(acc)
    };
    let pure_delete = added_data.is_empty();
    let added_data_files = added_data.len();
    let added_records = sum_i64(
        &mut added_data.iter().map(|d| d.entry.data_file.record_count),
        "Iceberg snapshot added-records overflow",
    )?;
    let added_bytes = sum_i64(
        &mut added_data
            .iter()
            .map(|d| d.entry.data_file.file_size_in_bytes),
        "Iceberg snapshot added-files-size overflow",
    )?;
    all_data.extend(added_data);

    let delete_files_before = loaded.deletes.len();
    let mut surviving_deletes = retain_live_deletes(
        backend,
        &base_uri,
        loaded.deletes,
        &dropped_data_keys,
        &replaced_dv_keys,
        &all_data,
        &partition_specs,
        &mut dirty_manifests,
    );
    let removed_delete_files = delete_files_before.saturating_sub(surviving_deletes.len());
    let (dv_files_written, added_delete_entries) = write_pending_dvs(
        backend,
        &base_uri,
        &ids,
        &commit_id,
        pending_dvs,
        &mut surviving_deletes,
        &mut guard,
    )?;

    let bytes_after = backend.data_file_bytes(&base_uri, &mut all_data)?;
    let total_records = sum_i64(
        &mut all_data.iter().map(|d| d.entry.data_file.record_count),
        "Iceberg snapshot total-records overflow",
    )?;
    let total_pos_deletes = sum_i64(
        &mut surviving_deletes
            .iter()
            .filter(|d| d.entry.data_file.content == 1)
            .map(|d| d.entry.data_file.record_count),
        "Iceberg snapshot total-position-deletes overflow",
    )?;
    let total_eq_deletes = sum_i64(
        &mut surviving_deletes
            .iter()
            .filter(|d| d.entry.data_file.content == 2)
            .map(|d| d.entry.data_file.record_count),
        "Iceberg snapshot total-equality-deletes overflow",
    )?;

    let snapshot_first_row_id = ids.is_v3.then_some(metadata.next_row_id.unwrap_or(0));
    let retained_manifests: Vec<ManifestListEntry> = loaded
        .manifests
        .into_iter()
        .enumerate()
        .filter_map(|(idx, m)| (!dirty_manifests.contains(&idx)).then_some(m))
        .collect();
    let rewrite_data: Vec<TrackedManifestEntry> = all_data
        .iter()
        .filter(|d| {
            d.source_manifest
                .is_none_or(|idx| dirty_manifests.contains(&idx))
        })
        .cloned()
        .collect();
    let rewrite_deletes: Vec<TrackedManifestEntry> = surviving_deletes
        .iter()
        .filter(|d| {
            d.source_manifest
                .is_none_or(|idx| dirty_manifests.contains(&idx))
        })
        .cloned()
        .collect();
    let manifest_ctx = SnapshotManifestWriteCtx {
        base_uri: &base_uri,
        active_schema: &active_schema,
        all_schemas: &metadata.schemas,
        partition_specs: &partition_specs,
        next_snap: ids.next_snap,
        next_seq: ids.next_seq,
        commit_id: &commit_id,
        eff_ver: ids.eff_ver,
        max_entries_per_manifest: None,
        naming: ManifestFileNaming::DataOrDeletes,
    };
    let written_manifests =
        write_snapshot_manifests(&manifest_ctx, &rewrite_data, &rewrite_deletes, &mut guard)?;
    let (new_manifests, allocated_rows) = assign_compaction_manifest_row_ids(
        written_manifests,
        &mut metadata.next_row_id,
        ids.is_v3,
    )?;
    let mut manifests = retained_manifests;
    manifests.extend(new_manifests);
    let ml_rel = format!(
        "metadata/snap-{}-{commit_id}-manifest-list.avro",
        ids.next_snap
    );
    let ml_uri = guard.write_manifest_list(
        &base_uri,
        &ml_rel,
        &manifests,
        &ids,
        Some(prev_snap.snapshot_id),
    )?;

    let operation = if pure_delete {
        "delete"
    } else if deleted_data_files == 0 && added_delete_entries == 0 && removed_delete_files == 0 {
        "append"
    } else {
        "overwrite"
    };
    let summary = HashMap::from([
        ("operation".to_owned(), operation.to_owned()),
        ("added-data-files".to_owned(), added_data_files.to_string()),
        (
            "deleted-data-files".to_owned(),
            deleted_data_files.to_string(),
        ),
        (
            "added-delete-files".to_owned(),
            added_delete_entries.to_string(),
        ),
        (
            "removed-delete-files".to_owned(),
            removed_delete_files.to_string(),
        ),
        ("added-records".to_owned(), added_records.to_string()),
        ("added-files-size".to_owned(), added_bytes.to_string()),
        ("total-data-files".to_owned(), all_data.len().to_string()),
        ("total-records".to_owned(), total_records.to_string()),
        ("total-files-size".to_owned(), bytes_after.to_string()),
        (
            "total-delete-files".to_owned(),
            surviving_deletes.len().to_string(),
        ),
        (
            "total-position-deletes".to_owned(),
            total_pos_deletes.to_string(),
        ),
        (
            "total-equality-deletes".to_owned(),
            total_eq_deletes.to_string(),
        ),
    ]);
    metadata.last_sequence_number = ids.next_seq;
    metadata.last_updated_ms = ids.now_ms;
    metadata.current_snapshot_id = Some(ids.next_snap);
    metadata.snapshots.push(IcebergSnapshot {
        snapshot_id: ids.next_snap,
        parent_snapshot_id: Some(prev_snap.snapshot_id),
        sequence_number: ids.next_seq,
        timestamp_ms: ids.now_ms,
        manifest_list: ml_uri,
        schema_id: Some(active_schema.schema_id),
        summary,
        first_row_id: snapshot_first_row_id,
        added_rows: allocated_rows,
    });

    match guard.commit_metadata(
        metadata,
        ids.next_ver,
        Some((loaded_table.prev_meta_ts, loaded_table.prev_meta_uri)),
        &request.write_origin,
    )? {
        Attempt::Done(()) => Ok(Attempt::Done(IcebergDmlReport {
            committed: true,
            base_snapshot_id: request.base_snapshot_id,
            new_snapshot_id: Some(ids.next_snap),
            deleted_rows,
            inserted_rows,
            dv_files_written,
            cow_files_rewritten,
            files_removed,
        })),
        Attempt::Overtaken(err) => Ok(Attempt::Overtaken(err)),
    }
}

fn load_existing_dv(
    backend: &CompactBackend,
    base_uri: &str,
    key: &FileRefKey,
    item: &TrackedManifestEntry,
    record_count: u64,
    deletes: &[TrackedManifestEntry],
    partition_specs: &HashMap<i32, PartitionSpec>,
) -> exn::Result<(RoaringTreemap, bool), IoError> {
    let data_tf = item.as_tracked_file();
    let mut existing_dvs = Vec::new();
    let mut has_non_dv = false;
    for del in deletes {
        let del_tf = del.as_tracked_file();
        match del.entry.data_file.content {
            1 if pos_delete_applies(&del_tf, &data_tf) => {
                if is_puffin_dv(&del.entry) {
                    let rf = del
                        .entry
                        .data_file
                        .referenced_data_file
                        .as_deref()
                        .ok_or_else(|| {
                            IoError::data_corruption("Deletion vector lacks a referenced data file")
                        })?;
                    if backend.file_key(base_uri, rf) == *key {
                        existing_dvs.push(del);
                    }
                } else {
                    let applies = del
                        .entry
                        .data_file
                        .referenced_data_file
                        .as_deref()
                        .is_none_or(|rf| backend.file_key(base_uri, rf) == *key);
                    if applies {
                        has_non_dv = true;
                    }
                }
            }
            2 if eq_delete_applies(&del_tf, &data_tf, partition_specs) => has_non_dv = true,
            _ => {}
        }
    }
    if existing_dvs.len() > 1 {
        exn::bail!(IoError::data_corruption(
            "More than one Puffin deletion vector applies to a data file"
        ));
    }
    let bitmap = if let Some(dv) = existing_dvs.first() {
        let df = &dv.entry.data_file;
        let offset = df
            .content_offset
            .ok_or_else(|| IoError::data_corruption("Deletion vector lacks offset"))?;
        let size = df
            .content_size_in_bytes
            .ok_or_else(|| IoError::data_corruption("Deletion vector lacks size"))?;
        let dv_key = backend.resolve_key(base_uri, &df.file_path)?;
        let decoded = match backend.store_ref() {
            Some(store) => read_puffin_deletion_vector_from_store(store, &dv_key, offset, size)?,
            None => read_puffin_deletion_vector(Path::new(&dv_key), offset, size)?,
        };
        if u64::try_from(df.record_count) != Ok(decoded.len())
            || decoded.max().is_some_and(|max_pos| max_pos >= record_count)
        {
            exn::bail!(IoError::data_corruption(
                "Deletion vector cardinality or row positions do not match its manifest or data file"
            ));
        }
        decoded
    } else {
        RoaringTreemap::new()
    };
    Ok((bitmap, has_non_dv))
}

#[expect(
    clippy::too_many_arguments,
    reason = "Retains surviving delete entries while marking any manifest that lost a delete entry dirty"
)]
fn retain_live_deletes(
    backend: &CompactBackend,
    base_uri: &str,
    deletes: Vec<TrackedManifestEntry>,
    dropped_data: &HashSet<FileRefKey>,
    replaced_dvs: &HashSet<FileRefKey>,
    all_data: &[TrackedManifestEntry],
    partition_specs: &HashMap<i32, PartitionSpec>,
    dirty_manifests: &mut HashSet<usize>,
) -> Vec<TrackedManifestEntry> {
    let live_data: Vec<_> = all_data
        .iter()
        .map(|d| {
            (
                backend.file_key(base_uri, &d.entry.data_file.file_path),
                d.as_tracked_file(),
            )
        })
        .collect();
    deletes
        .into_iter()
        .filter_map(|mut del| {
            let del_tf = del.as_tracked_file();
            let keep = match del.entry.data_file.content {
                1 => match &del.entry.data_file.referenced_data_file {
                    Some(rf) => {
                        let rk = backend.file_key(base_uri, rf);
                        !(dropped_data.contains(&rk)
                            || (is_puffin_dv(&del.entry) && replaced_dvs.contains(&rk)))
                            && live_data
                                .iter()
                                .any(|(dk, d_tf)| *dk == rk && pos_delete_applies(&del_tf, d_tf))
                    }
                    None => live_data
                        .iter()
                        .any(|(_, d_tf)| pos_delete_applies(&del_tf, d_tf)),
                },
                2 => live_data
                    .iter()
                    .any(|(_, d_tf)| eq_delete_applies(&del_tf, d_tf, partition_specs)),
                _ => true,
            };
            if keep {
                del.entry.status = 0;
                Some(del)
            } else {
                if let Some(idx) = del.source_manifest {
                    dirty_manifests.insert(idx);
                }
                None
            }
        })
        .collect()
}

type PendingDv = (String, Vec<u64>, i32, HashMap<String, Option<ScalarValue>>);

fn write_pending_dvs(
    backend: &CompactBackend,
    base_uri: &str,
    ids: &SnapshotVersionIds,
    commit_id: &str,
    pending: Vec<PendingDv>,
    surviving_deletes: &mut Vec<TrackedManifestEntry>,
    guard: &mut ManifestWriteGuard<'_>,
) -> exn::Result<(usize, usize), IoError> {
    if pending.is_empty() {
        return Ok((0, 0));
    }
    let pairs: Vec<(String, Vec<u64>)> = pending
        .iter()
        .map(|(fp, pos, _, _)| (fp.clone(), pos.clone()))
        .collect();
    let (bytes, written) = encode_puffin_deletion_vectors_to_bytes(&pairs)?;
    let puffin_len = i64::try_from(bytes.len())
        .map_err(|_| IoError::overflow("Puffin DV file size overflow"))?;
    let rel = format!("data/dv-{}-{commit_id}.puffin", ids.next_snap);
    let uri = child_uri(base_uri, &rel);
    match backend {
        CompactBackend::Local(dir) => {
            let abs = dir.join(&rel);
            guard.track_local_path(abs.clone());
            AdmittedFile::replace_file(&abs, &bytes).map_err(|e| {
                IoError::data_corruption(format!(
                    "Failed to write Puffin DV {}: {e}",
                    abs.display()
                ))
            })?;
        }
        CompactBackend::Remote { store, .. } => {
            let st = Arc::clone(store);
            let dst = uri.clone();
            guard.track_remote_uri(uri.clone());
            crate::run_io(async move { st.write_all(&dst, bytes).await })?;
        }
    }
    let count = written.len();
    for ((_, _, spec_id, partition), dv) in pending.into_iter().zip(written) {
        surviving_deletes.push(TrackedManifestEntry {
            spec_id,
            effective_seq: ids.next_seq,
            legacy_mixed_manifest: false,
            source_manifest: None,
            entry: ManifestEntry {
                status: 1,
                snapshot_id: Some(ids.next_snap),
                sequence_number: Some(ids.next_seq),
                file_sequence_number: Some(ids.next_seq),
                first_row_id: None,
                data_file: DataFileEntry {
                    content: 1,
                    file_path: uri.clone(),
                    file_format: "PUFFIN".to_owned(),
                    partition,
                    record_count: i64::try_from(dv.cardinality)
                        .map_err(|_| IoError::overflow("DV cardinality overflow"))?,
                    file_size_in_bytes: puffin_len,
                    column_sizes: HashMap::new(),
                    value_counts: HashMap::new(),
                    null_value_counts: HashMap::new(),
                    nan_value_counts: HashMap::new(),
                    lower_bounds: HashMap::new(),
                    upper_bounds: HashMap::new(),
                    split_offsets: Vec::new(),
                    equality_ids: Vec::new(),
                    referenced_data_file: Some(dv.referenced_data_file),
                    content_offset: Some(dv.content_offset),
                    content_size_in_bytes: Some(dv.content_size_in_bytes),
                },
            },
        });
    }
    Ok((1, count))
}
