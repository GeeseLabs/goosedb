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
pub(crate) mod occ_rebase;
mod staged;

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use goose_iceberg_spec::puffin;
use goose_ir::ScalarValue;
use goose_ir::WriteOriginWire;
use roaring::RoaringTreemap;

use self::cow::CowRewriteCtx;
use self::occ_rebase::missing_targets_replaced_solely_by_pure_replace;
use self::occ_rebase::validate_dml_rebase_chain;
use self::occ_rebase::validate_dml_rebase_disjointness;
pub use self::staged::DmlStagingMetadata;
pub use self::staged::StagedDmlFiles;
pub use self::staged::StagedDmlGuard;
use self::staged::StagedIngestCtx;
use self::staged::ingest_staged_file;
pub use self::staged::stage_dml_batches_to_parquet;
pub use self::staged::stage_dml_batches_with_row_ids;
use crate::IoError;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::iceberg::compact::Attempt;
use crate::iceberg::compact::CatalogTableTarget;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::FileRefKey;
use crate::iceberg::compact::LoadedSnapshotEntries;
use crate::iceberg::compact::ManifestFileNaming;
use crate::iceberg::compact::ManifestWriteGuard;
use crate::iceberg::compact::SnapshotFileIndex;
use crate::iceberg::compact::SnapshotManifestWriteCtx;
use crate::iceberg::compact::SnapshotVersionIds;
use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::compact::assign_compaction_manifest_row_ids;
use crate::iceberg::compact::partition_specs_map;
use crate::iceberg::compact::retry_overtaken;
use crate::iceberg::compact::validate_maintenance_layout;
use crate::iceberg::compact::write_snapshot_manifests;
use crate::iceberg::deletion_vector::read_puffin_deletion_vector_from_store_with_budget;
use crate::iceberg::deletion_vector::read_puffin_deletion_vector_with_budget;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::manifest::ManifestListEntry;
use crate::iceberg::manifest::check_manifest_entry_count;
use crate::iceberg::manifest::map_manifest_files_with_schemas;
use crate::iceberg::manifest::resolve_file_row_ids;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::iceberg::metadata::snapshot_counter;
use crate::iceberg::reader::IcebergTableSource;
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
pub(crate) const DEFAULT_COW_REWRITE_RATIO: f64 = 0.20;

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
    /// Default Iceberg `SERIALIZABLE` isolation: transparently rebases over disjoint
    /// physical `replace` snapshots (`OPTIMIZE` / compaction, which introduce zero logical row
    /// changes), while failing closed with `CasConflict` on any intervening data-mutating
    /// snapshot (`append`, `delete`, `overwrite`).
    #[default]
    Serializable,
    /// Iceberg `SNAPSHOT` isolation: allows rebasing over intervening pure `append` and
    /// disjoint `replace` snapshots that preserve schema, partition spec, and target data files
    /// without introducing new delete files.
    Snapshot,
    /// Row-disjoint OCC isolation: allows rebasing over concurrent `append`, `replace`,
    /// `delete`, and `overwrite` snapshots (including Puffin Deletion Vectors) as long as
    /// schema/spec are unchanged, every target data file remains live and unmodified, and any
    /// intervening deletes on a target data file are Puffin Deletion Vectors touching strictly
    /// disjoint row positions (`delta_dv ∩ req_pos == ∅`).
    Disjoint,
}

/// Atomic row-level Iceberg DML commit request anchored to `base_snapshot_id`.
#[derive(Debug, Clone)]
pub struct IcebergDmlRequest {
    pub base_snapshot_id: i64,
    /// Optional schema ID observed when planning the DML. If set, any concurrent `ALTER TABLE`
    /// that changed `metadata.current_schema_id` (even without advancing `current_snapshot_id`)
    /// fails closed with `CasConflict`.
    pub base_schema_id: Option<i32>,
    /// Optional partition spec ID observed when planning the DML (e.g. when staging
    /// `added_files`). If set, any change to `metadata.default_spec_id` fails closed with
    /// `CasConflict`.
    pub base_spec_id: Option<i32>,
    /// Map of manifest `file_path` -> 0-based row positions to delete in that file.
    pub deleted_positions: BTreeMap<String, Vec<u64>>,
    /// Optional newly staged data files (from `UPDATE` or `MERGE`) committed in the same snapshot.
    pub added_files: Vec<IcebergStagedFile>,
    /// Optional logical affected-row count to persist in snapshot summary for idempotent replays
    /// (for example `MERGE` statements whose deleted + updated + inserted count differs from
    /// physical `deleted_rows` / `inserted_rows`).
    pub affected_rows: Option<u64>,
    pub policy: IcebergDmlPolicy,
    pub conflict_policy: DmlConflictPolicy,
    pub write_origin: WriteOriginWire,
}

impl IcebergDmlRequest {
    pub fn new(base_snapshot_id: i64) -> Self {
        Self {
            base_snapshot_id,
            base_schema_id: None,
            base_spec_id: None,
            deleted_positions: BTreeMap::new(),
            added_files: Vec::new(),
            affected_rows: None,
            policy: IcebergDmlPolicy::default(),
            conflict_policy: DmlConflictPolicy::Serializable,
            write_origin: WriteOriginWire::Adhoc,
        }
    }
}

type Scope<'a> = dyn Fn(usize, &(dyn Fn(usize) + Sync)) + Sync + 'a;

#[derive(Default)]
pub(crate) struct Execution<'a> {
    memory: Option<&'a goose_vector::SinkMemoryReservations>,
    parallel: Option<(usize, &'a Scope<'a>)>,
}

/// A locator consumer owns each bitmap through all publication attempts.
#[derive(Default)]
pub struct DmlPositions {
    idempotency_key: Option<String>,
    raw: HashMap<String, (RoaringTreemap, u64)>,
    keyed: HashMap<FileRefKey, RoaringTreemap>,
    bytes: usize,
    reservation: Option<goose_vector::SinkMemoryReservation>,
    pinned: Option<(String, i64, LoadedSnapshotEntries)>,
}

impl IcebergDmlRequest {
    pub fn positions(memory: &goose_vector::SinkMemoryReservations) -> DmlPositions {
        DmlPositions {
            reservation: Some((memory.create)()),
            ..Default::default()
        }
    }
}

impl DmlPositions {
    pub fn set_idempotency_key(&mut self, key: Option<String>) {
        self.idempotency_key = key;
    }

    /// Populate the locator reader and keep the original commit fields (which
    /// the reader discards) from the same manifest decode. Only the unchanged
    /// metadata version can reuse them at publication.
    pub fn pin(&mut self, source: &IcebergTableSource) -> exn::Result<(), IoError> {
        let (Some(location), Some(snapshot)) =
            (source.metadata_location(), source.active_snapshot_id())
        else {
            return Ok(());
        };
        let manifests = &source.manifest_list;
        let keys = manifests
            .iter()
            .map(|m| source.resolve_checked_location(&m.manifest_path))
            .collect::<exn::Result<_, IoError>>()?;
        let decoded =
            map_manifest_files_with_schemas(source.object_store(), keys, &source.all_schemas, Ok)?;
        let mut data = Vec::new();
        let mut deletes = Vec::new();
        for (i, (m, mut entries)) in manifests.iter().zip(decoded).enumerate() {
            checkpoint()?;
            check_manifest_entry_count(&m.manifest_path, m, &entries)?;
            resolve_file_row_ids(&mut entries, m.content, m.first_row_id)?;
            source.build_parsed_manifest(i, entries.clone())?;
            for mut entry in entries.into_iter().filter(|e| e.status != 2) {
                let seq = if entry.status == 1 {
                    entry.snapshot_id.get_or_insert(m.added_snapshot_id);
                    entry.file_sequence_number.get_or_insert(m.sequence_number);
                    m.sequence_number
                } else {
                    0
                };
                let effective_seq = *entry.sequence_number.get_or_insert(seq);
                let target = if entry.data_file.content == 0 {
                    &mut data
                } else {
                    &mut deletes
                };
                target.push(TrackedManifestEntry {
                    entry,
                    effective_seq,
                    spec_id: m.partition_spec_id,
                    legacy_mixed_manifest: m.content == 0,
                    source_manifest: Some(i),
                });
            }
        }
        self.pinned = Some((
            location.to_owned(),
            snapshot,
            LoadedSnapshotEntries {
                data,
                deletes,
                manifests: manifests.clone(),
                manifest_count: manifests.len(),
            },
        ));
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.raw.is_empty()
    }

    pub fn insert(&mut self, path: &str, pos: u64) -> exn::Result<bool, IoError> {
        let reserve = self
            .reservation
            .as_mut()
            .ok_or_else(|| IoError::internal("Missing streaming DML reservation"))?;
        let (bitmap, last) = if let Some(entry) = self.raw.get_mut(path) {
            entry
        } else {
            self.bytes = self.bytes.saturating_add(512 + path.len());
            reserve(self.bytes)?;
            self.raw
                .entry(path.to_owned())
                .or_insert_with(|| (RoaringTreemap::new(), u64::MAX))
        };
        // Reserve a dense 2^16-bit container before its first insertion.
        // Sequential positions need no range lookup within a container.
        let start = pos & !0xffff;
        if *last != start {
            if bitmap.range_cardinality(start..=(start | 0xffff)) == 0 {
                self.bytes = self.bytes.saturating_add(8192 + 128);
                reserve(self.bytes)?;
            }
            *last = start;
        }
        Ok(bitmap.insert(pos))
    }

    pub fn commit(
        self,
        request: IcebergDmlRequest,
        location: &str,
        catalog: Option<CatalogTableTarget>,
        credentials: &StorageCredentials,
        memory: &goose_vector::SinkMemoryReservations,
        parallel: (usize, &Scope<'_>),
    ) -> exn::Result<IcebergDmlReport, IoError> {
        commit(
            location,
            catalog,
            request,
            credentials,
            self,
            Execution {
                memory: Some(memory),
                parallel: Some(parallel),
            },
        )
    }
}

fn checkpoint() -> exn::Result<(), IoError> {
    if goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
        exn::bail!(IoError::new(
            goose_ir::ErrorCode::Timeout,
            "Iceberg DML timed out"
        ));
    }
    if goose_vector::ScanByteBudget::current()
        .read_cancellation()
        .is_some_and(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
    {
        exn::bail!(IoError::new(
            goose_ir::ErrorCode::Cancelled,
            "Iceberg DML cancelled"
        ));
    }
    Ok(())
}

/// Summary of an atomic row-level Iceberg DML commit.
#[derive(Debug, Clone)]
pub struct IcebergDmlReport {
    pub committed: bool,
    pub base_snapshot_id: i64,
    pub new_snapshot_id: Option<i64>,
    pub deleted_rows: u64,
    pub inserted_rows: u64,
    pub affected_rows: Option<u64>,
    pub dv_files_written: usize,
    pub cow_files_rewritten: usize,
    pub files_removed: usize,
}

impl IcebergDmlReport {
    /// Scans recent snapshots for an existing commit carrying `idempotency_key` and returns
    /// `(deleted_rows, inserted_rows, affected_rows)` for idempotent DML replay.
    pub fn idempotent_counts(
        snapshots: &[IcebergSnapshot],
        idempotency_key: &str,
    ) -> Option<(u64, u64, Option<u64>)> {
        let start = snapshots
            .len()
            .saturating_sub(crate::iceberg::writer::prepare::MAX_IDEMPOTENCY_HISTORY_SCAN);
        let snapshot = snapshots[start..].iter().find(|snap| {
            snap.summary
                .get(goose_iceberg_spec::SUMMARY_IDEMPOTENCY_KEY)
                .is_some_and(|existing| existing == idempotency_key)
        })?;
        let deleted_rows = snapshot
            .summary
            .get("goose.deleted_rows")
            .and_then(|n| n.parse().ok())
            .unwrap_or_default();
        let inserted_rows = snapshot
            .summary
            .get("goose.inserted_rows")
            .or_else(|| snapshot.summary.get("added-records"))
            .and_then(|n| n.parse().ok())
            .unwrap_or_default();
        let affected_rows = snapshot
            .summary
            .get("goose.affected_rows")
            .and_then(|n| n.parse().ok());
        Some((deleted_rows, inserted_rows, affected_rows))
    }
}

/// Atomically commits row-level deletes and optional staged data files to a local or remote
/// Iceberg table.
pub fn commit_iceberg_dml_location(
    location: &str,
    request: IcebergDmlRequest,
    credentials: &StorageCredentials,
) -> exn::Result<IcebergDmlReport, IoError> {
    commit(
        location,
        None,
        request,
        credentials,
        DmlPositions::default(),
        Execution::default(),
    )
}

fn commit(
    location: &str,
    catalog: Option<CatalogTableTarget>,
    request: IcebergDmlRequest,
    credentials: &StorageCredentials,
    positions: DmlPositions,
    execution: Execution<'_>,
) -> exn::Result<IcebergDmlReport, IoError> {
    let io = crate::object_store::default_io();
    if let Some(target) = catalog {
        let backend =
            CompactBackend::from_catalog_in(Arc::clone(&io), location, target, credentials)?;
        return commit_with_backend(&io, &backend, request, credentials, positions, execution);
    }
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
        return commit_with_backend(
            &io,
            &CompactBackend::Local(local),
            request,
            credentials,
            positions,
            execution,
        );
    }
    let canonical = crate::canonicalize_remote_uri(location)?;
    let backend = CompactBackend::from_location_in(Arc::clone(&io), &canonical, credentials)?;
    commit_with_backend(&io, &backend, request, credentials, positions, execution)
}

/// Atomically commits row-level deletes and optional staged data files to a catalog-managed
/// Iceberg table.
pub fn commit_iceberg_dml_catalog(
    location: &str,
    target: impl Into<CatalogTableTarget>,
    request: IcebergDmlRequest,
    credentials: &StorageCredentials,
) -> exn::Result<IcebergDmlReport, IoError> {
    commit(
        location,
        Some(target.into()),
        request,
        credentials,
        DmlPositions::default(),
        Execution::default(),
    )
}

#[derive(Debug)]
struct PhysicalReplaceConflict;

impl std::fmt::Display for PhysicalReplaceConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("A concurrent physical replace compacted the target data file")
    }
}

impl std::error::Error for PhysicalReplaceConflict {}

/// Only a missing target after an unbroken chain of physical rewrites permits a full DML retry.
pub fn is_retryable_physical_replace_conflict(err: &exn::Exn<IoError>) -> bool {
    err.code == goose_ir::ErrorCode::CasConflict
        && err
            .frame()
            .children()
            .iter()
            .any(|cause| cause.error().is::<PhysicalReplaceConflict>())
}

pub(crate) fn is_puffin_dv(entry: &ManifestEntry) -> bool {
    crate::iceberg::health::is_puffin_dv_entry(entry)
}

fn manifest_eligible_for_retention(m: &ManifestListEntry, is_v3: bool) -> bool {
    let counts_valid = m.added_files_count.is_some_and(|n| n >= 0)
        && m.existing_files_count.is_some_and(|n| n >= 0)
        && m.deleted_files_count.is_some_and(|n| n >= 0)
        && m.added_rows_count.is_some_and(|n| n >= 0)
        && m.existing_rows_count.is_some_and(|n| n >= 0)
        && m.deleted_rows_count.is_some_and(|n| n >= 0)
        && (m.added_files_count.is_some_and(|n| n > 0)
            || m.existing_files_count.is_some_and(|n| n > 0));
    let v3_row_id_ready = !is_v3 || (m.first_row_id.is_some() == (m.content == 0));
    matches!(m.content, 0 | 1) && m.manifest_length > 0 && counts_valid && v3_row_id_ready
}

fn commit_with_backend(
    io: &crate::IoGlobalContext,
    backend: &CompactBackend,
    request: IcebergDmlRequest,
    credentials: &StorageCredentials,
    mut positions: DmlPositions,
    execution: Execution<'_>,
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
        io.retain_uncertain_uploads(worker_remote_uris.iter().map(String::as_str));
    };

    retry_overtaken(|| commit_once(backend, &request, credentials, &mut positions, &execution))
        .inspect_err(|err| {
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
    positions: &mut DmlPositions,
    execution: &Execution<'_>,
) -> exn::Result<Attempt<IcebergDmlReport>, IoError> {
    checkpoint()?;
    let mut loaded_table =
        backend.load_for_write("No Iceberg table found", &request.write_origin)?;
    if let Some(key) = &positions.idempotency_key
        && let Some(snapshot) =
            crate::iceberg::writer::prepare::find_idempotent_snapshot(&loaded_table.metadata, key)
    {
        return Ok(Attempt::Done(IcebergDmlReport {
            committed: true,
            base_snapshot_id: request.base_snapshot_id,
            new_snapshot_id: Some(snapshot.snapshot_id),
            deleted_rows: snapshot
                .summary
                .get("goose.deleted_rows")
                .and_then(|n| n.parse().ok())
                .unwrap_or_default(),
            inserted_rows: snapshot
                .summary
                .get("goose.inserted_rows")
                .and_then(|n| n.parse().ok())
                .unwrap_or_default(),
            affected_rows: snapshot
                .summary
                .get("goose.affected_rows")
                .and_then(|n| n.parse().ok()),
            dv_files_written: 0,
            cow_files_rewritten: 0,
            files_removed: 0,
        }));
    }
    if let Some(expected_schema_id) = request.base_schema_id
        && loaded_table.metadata.current_schema_id != expected_schema_id
    {
        exn::bail!(IoError::cas_conflict(format!(
            "Iceberg DML conflict: table schema evolved from {expected_schema_id} to {}",
            loaded_table.metadata.current_schema_id
        )));
    }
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
        if !request.added_files.is_empty()
            && request.base_spec_id.is_none()
            && loaded_table.metadata.partition_specs.len() > 1
        {
            exn::bail!(IoError::cas_conflict(
                "Iceberg DML conflict: cannot rebase staged added_files across evolved partition specs without base_spec_id"
            ));
        }
        Some(validate_dml_rebase_chain(
            &loaded_table.metadata,
            request.base_snapshot_id,
            request.base_schema_id,
            request.conflict_policy,
        )?)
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
    let loaded = match positions.pinned.take() {
        Some((uri, snapshot, mut entries))
            if snapshot == prev_snap.snapshot_id
                && crate::same_storage_location(&uri, &loaded_table.prev_meta_uri) =>
        {
            entries.normalize_partitions(metadata, &partition_specs)?;
            entries
        }
        _ => backend.load_snapshot_entries(metadata, &prev_snap)?,
    };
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
        CompactBackend::Remote { io, store, .. } => ManifestWriteGuard::remote_in(
            Arc::clone(io),
            Arc::clone(store),
            RemoteCommitArtifacts::new(Arc::clone(store)),
            loaded_table.catalog_base,
        ),
    };

    let index = SnapshotFileIndex::new(backend, metadata, loaded)?;
    let loaded = &index.entries;
    let requested_by_key = &mut positions.keyed;
    for (raw, (bitmap, _)) in positions.raw.drain() {
        requested_by_key
            .entry(backend.file_key(&base_uri, &raw))
            .and_modify(|current| *current |= &bitmap)
            .or_insert(bitmap);
    }
    for (raw, positions) in &request.deleted_positions {
        if !positions.is_empty() {
            requested_by_key
                .entry(backend.file_key(&base_uri, raw))
                .or_default()
                .extend(positions.iter().copied());
        }
    }
    let missing_keys: Vec<FileRefKey> = requested_by_key
        .keys()
        .filter(|k| !index.files.contains_key(*k))
        .cloned()
        .collect();
    if !missing_keys.is_empty() {
        if let Some(ref rebase) = rebase_ctx
            && missing_targets_replaced_solely_by_pure_replace(
                rebase,
                metadata,
                backend,
                &base_uri,
                loaded,
                requested_by_key,
                &missing_keys,
                &partition_specs,
            )?
        {
            let conflict = IoError::cas_conflict(
                "Iceberg DML conflict: target data file was compacted by a concurrent physical replace",
            );
            return Err(exn::Exn::new(PhysicalReplaceConflict).raise(conflict));
        }
        exn::bail!(IoError::cas_conflict(
            "Iceberg DML target data file is not live in base snapshot"
        ));
    }
    if let Some(ref rebase) = rebase_ctx {
        validate_dml_rebase_disjointness(
            rebase,
            metadata,
            backend,
            &base_uri,
            loaded,
            requested_by_key,
            &partition_specs,
        )?;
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

    let mut jobs = Vec::new();
    let mut added_data = Vec::new();
    let mut dropped_data_keys = HashSet::new();
    let mut replaced_dv_keys = HashSet::new();
    let mut pending_dvs = Vec::new();
    let mut dv_memory = execution.memory.map(|m| (m.create)());
    let mut dv_bytes = 0usize;
    let (mut deleted_rows, mut deleted_data_files, mut cow_files_rewritten, mut files_removed) =
        (0u64, 0usize, 0usize, 0usize);

    for item in &loaded.data {
        checkpoint()?;
        let key = backend.file_key(&base_uri, &item.entry.data_file.file_path);
        let Some(req_pos) = requested_by_key.get(&key) else {
            continue;
        };
        let record_count = u64::try_from(item.entry.data_file.record_count)
            .map_err(|_| IoError::data_corruption("Negative Iceberg data file record count"))?;
        if req_pos.max().is_some_and(|p| p >= record_count) {
            exn::bail!(IoError::invalid_sql(
                "Iceberg DML delete position exceeds data file row count"
            ));
        }

        let (existing_dv, has_non_dv) = existing_dv_from(
            backend,
            &base_uri,
            record_count,
            index.applicable(&key).map(|i| &loaded.deletes[i]),
        )?;
        let merged_len = existing_dv.union_len(req_pos);
        let newly_deleted = merged_len - existing_dv.len();
        if !has_non_dv && newly_deleted == 0 {
            continue;
        }
        let ratio = if record_count == 0 {
            1.0
        } else {
            merged_len as f64 / record_count as f64
        };
        if !has_non_dv && merged_len == record_count {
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
            jobs.push((key, req_pos));
        } else {
            // Reserve the merged bitmap and serialized Puffin payload. Keep
            // the request unchanged in case publication must be retried.
            if let Some(reserve) = &mut dv_memory {
                let size = req_pos
                    .serialized_size()
                    .saturating_add(existing_dv.serialized_size());
                dv_bytes = dv_bytes
                    .saturating_add(size.saturating_mul(4))
                    .saturating_add(1024);
                reserve(dv_bytes)?;
            }
            pending_dvs.push((
                item.entry.data_file.file_path.clone(),
                existing_dv | req_pos,
                item.spec_id,
                item.entry.data_file.partition.clone(),
            ));
            replaced_dv_keys.insert(key);
            deleted_rows = deleted_rows
                .checked_add(newly_deleted)
                .ok_or_else(|| IoError::overflow("Iceberg deleted row count overflow"))?;
        }
    }

    let ctx = CowRewriteCtx {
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
        index: &index,
        execution,
    };
    let results = cow::rewrite_files(&ctx, &jobs, &mut guard)?;
    for ((key, _), (rewritten, live_deleted)) in jobs.into_iter().zip(results) {
        if live_deleted == 0 {
            continue;
        }
        let item = &loaded.data[index.files[&key]];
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
    }
    let mut loaded = index.entries;
    loaded.data.retain_mut(|item| {
        item.entry.status = 0;
        !dropped_data_keys.contains(&backend.file_key(&base_uri, &item.entry.data_file.file_path))
    });
    let mut all_data = loaded.data;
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
        live_keys: &index.files,
    };
    let mut seen_remote_uris = HashSet::new();
    let mut inserted_rows = 0u64;
    for (idx, staged) in request.added_files.iter().enumerate() {
        checkpoint()?;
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
            affected_rows: Some(0),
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
        &DeleteRetentionContext {
            backend,
            base_uri: &base_uri,
            dropped_data: &dropped_data_keys,
            replaced_dvs: &replaced_dv_keys,
            all_data: &all_data,
            partition_specs: &partition_specs,
        },
        loaded.deletes,
        Some(&mut dirty_manifests),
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
    let mut summary = goose_iceberg_spec::Summary::from([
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
    if let Some(key) = &positions.idempotency_key {
        let affected_rows = request.affected_rows.unwrap_or(if inserted_rows > 0 {
            inserted_rows
        } else {
            deleted_rows
        });
        summary.insert(
            goose_iceberg_spec::SUMMARY_IDEMPOTENCY_KEY.into(),
            key.clone(),
        );
        summary.insert("goose.deleted_rows".into(), deleted_rows.to_string());
        summary.insert("goose.inserted_rows".into(), inserted_rows.to_string());
        summary.insert("goose.affected_rows".into(), affected_rows.to_string());
    }
    crate::iceberg::health::compute_physical_health_tracked(
        metadata,
        &all_data,
        &surviving_deletes,
    )
    .write_to_summary(&mut summary);
    metadata.last_sequence_number = ids.next_seq;
    metadata.last_updated_ms = ids.now_ms;
    metadata.current_snapshot_id = Some(ids.next_snap);
    metadata.snapshots.push(IcebergSnapshot {
        snapshot_id: ids.next_snap,
        parent_snapshot_id: Some(prev_snap.snapshot_id),
        sequence_number: snapshot_counter(ids.next_seq)?,
        timestamp_ms: ids.now_ms,
        manifest_list: ml_uri,
        schema_id: Some(active_schema.schema_id),
        summary,
        first_row_id: snapshot_first_row_id.map(snapshot_counter).transpose()?,
        added_rows: allocated_rows.map(snapshot_counter).transpose()?,
    });

    checkpoint()?;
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
            affected_rows: request.affected_rows,
            dv_files_written,
            cow_files_rewritten,
            files_removed,
        })),
        Attempt::Overtaken(err) => Ok(Attempt::Overtaken(err)),
    }
}

pub(crate) fn load_existing_dv(
    backend: &CompactBackend,
    base_uri: &str,
    key: &FileRefKey,
    item: &TrackedManifestEntry,
    record_count: u64,
    deletes: &[TrackedManifestEntry],
    partition_specs: &HashMap<i32, PartitionSpec>,
) -> exn::Result<(RoaringTreemap, bool), IoError> {
    let data = item.as_tracked_file();
    existing_dv_from(
        backend,
        base_uri,
        record_count,
        deletes.iter().filter(|del| {
            let tracked = del.as_tracked_file();
            match tracked.file.content {
                1 => {
                    pos_delete_applies(&tracked, &data)
                        && tracked
                            .file
                            .referenced_data_file
                            .as_deref()
                            .is_none_or(|path| backend.file_key(base_uri, path) == *key)
                }
                2 => eq_delete_applies(&tracked, &data, partition_specs),
                _ => false,
            }
        }),
    )
}

fn existing_dv_from<'a>(
    backend: &CompactBackend,
    base_uri: &str,
    record_count: u64,
    deletes: impl Iterator<Item = &'a TrackedManifestEntry>,
) -> exn::Result<(RoaringTreemap, bool), IoError> {
    let mut existing_dvs = Vec::new();
    let mut has_non_dv = false;
    for del in deletes {
        if is_puffin_dv(&del.entry) {
            if del.entry.data_file.referenced_data_file.is_none() {
                exn::bail!(IoError::data_corruption(
                    "Deletion vector lacks a referenced data file"
                ));
            }
            existing_dvs.push(del);
        } else {
            has_non_dv = true;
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
        let decoded = match backend {
            CompactBackend::Remote { io, obj_store, .. } => {
                read_puffin_deletion_vector_from_store_with_budget(
                    obj_store,
                    &dv_key,
                    offset,
                    size,
                    &io.read_budget(),
                )?
            }
            CompactBackend::Local(_) => read_puffin_deletion_vector_with_budget(
                Path::new(&dv_key),
                offset,
                size,
                &goose_vector::eval_memory::ReadBudget::current_for_host(
                    &crate::object_store::default_host(),
                ),
            )?,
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

pub(crate) struct DeleteRetentionContext<'a> {
    pub(crate) backend: &'a CompactBackend,
    pub(crate) base_uri: &'a str,
    pub(crate) dropped_data: &'a HashSet<FileRefKey>,
    pub(crate) replaced_dvs: &'a HashSet<FileRefKey>,
    pub(crate) all_data: &'a [TrackedManifestEntry],
    pub(crate) partition_specs: &'a HashMap<i32, PartitionSpec>,
}

pub(crate) fn retain_live_deletes(
    ctx: &DeleteRetentionContext<'_>,
    deletes: Vec<TrackedManifestEntry>,
    mut dirty_manifests: Option<&mut HashSet<usize>>,
) -> Vec<TrackedManifestEntry> {
    let live_data: Vec<_> = ctx
        .all_data
        .iter()
        .map(|d| {
            (
                ctx.backend
                    .file_key(ctx.base_uri, &d.entry.data_file.file_path),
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
                        let rk = ctx.backend.file_key(ctx.base_uri, rf);
                        !(ctx.dropped_data.contains(&rk)
                            || (is_puffin_dv(&del.entry) && ctx.replaced_dvs.contains(&rk)))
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
                    .any(|(_, d_tf)| eq_delete_applies(&del_tf, d_tf, ctx.partition_specs)),
                _ => true,
            };
            if keep {
                del.entry.status = 0;
                Some(del)
            } else {
                if let (Some(idx), Some(dirty)) =
                    (del.source_manifest, dirty_manifests.as_deref_mut())
                {
                    dirty.insert(idx);
                }
                None
            }
        })
        .collect()
}

type PendingDv = (
    String,
    RoaringTreemap,
    i32,
    HashMap<String, Option<ScalarValue>>,
);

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
    let mut vectors = puffin::Vectors::new();
    let mut files = Vec::with_capacity(pending.len());
    for (path, bitmap, spec, partition) in pending {
        files.push((path.clone(), bitmap.len(), spec, partition));
        vectors.insert(path, bitmap);
    }
    let bytes = puffin::write_puffin(&vectors)
        .map_err(|e| IoError::data_corruption(format!("Failed to encode Puffin DV file: {e}")))?;
    let mut written = HashMap::new();
    for mut blob in puffin::puffin_blobs(&bytes)
        .map_err(|e| IoError::data_corruption(format!("Failed to index Puffin DV file: {e}")))?
    {
        let path = blob
            .properties
            .remove("referenced-data-file")
            .ok_or_else(|| IoError::data_corruption("Missing Puffin DV reference"))?;
        written.insert(path, (blob.offset, blob.length));
    }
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
            crate::object_store::run_io_on(
                &store.host,
                async move { st.write_all(&dst, bytes).await },
            )?;
        }
    }
    let count = written.len();
    for (path, cardinality, spec_id, partition) in files {
        let (offset, length) = written
            .remove(&path)
            .ok_or_else(|| IoError::data_corruption("Missing Puffin DV blob"))?;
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
                    record_count: i64::try_from(cardinality)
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
                    referenced_data_file: Some(path),
                    content_offset: Some(offset as i64),
                    content_size_in_bytes: Some(length as i64),
                },
            },
        });
    }
    Ok((1, count))
}
