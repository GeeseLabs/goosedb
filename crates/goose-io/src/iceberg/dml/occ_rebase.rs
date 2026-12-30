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

//! Optimistic concurrency control (OCC) rebase validation for row-level Iceberg DML commits.
//!
//! Proves snapshot-chain and file-level disjointness so concurrent background `OPTIMIZE`
//! (`replace`) and disjoint row-level DML / Puffin Deletion Vector commits rebase cleanly
//! without risking write skew or lost deletes.

use std::collections::HashMap;
use std::collections::HashSet;

use roaring::RoaringTreemap;

use crate::IoError;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::FileRefKey;
use crate::iceberg::compact::LoadedSnapshotEntries;
use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::dml::DmlConflictPolicy;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionSpec;

const APPEND_FORBIDDEN_NONZERO_KEYS: &[&str] = &[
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

const REPLACE_FORBIDDEN_ADDED_DELETE_KEYS: &[&str] = &[
    "added-delete-files",
    "added-position-delete-files",
    "added-equality-delete-files",
    "added-dvs",
    "added-position-deletes",
    "added-equality-deletes",
];

/// Validated intervening snapshot lineage between a DML request's `base_snapshot_id` and the
/// current table head.
pub(crate) struct RebaseContext {
    pub(crate) base_snapshot_id: i64,
    pub(crate) base_seq: i64,
    pub(crate) intervening_snaps: HashSet<i64>,
    pub(crate) intervening_ordered: Vec<i64>,
    pub(crate) allow_intervening_deletes: bool,
    pub(crate) all_intervening_pure_replace: bool,
}

fn summary_zero(snap: &IcebergSnapshot, key: &str) -> bool {
    snap.summary
        .get(key)
        .is_none_or(|raw| raw.parse::<u64>() == Ok(0))
}

fn is_pure_append(snap: &IcebergSnapshot) -> bool {
    snap.summary.get("operation").map(String::as_str) == Some("append")
        && APPEND_FORBIDDEN_NONZERO_KEYS
            .iter()
            .all(|key| summary_zero(snap, key))
}

pub(crate) fn is_pure_replace(snap: &IcebergSnapshot) -> bool {
    snap.summary.get("operation").map(String::as_str) == Some("replace")
        && REPLACE_FORBIDDEN_ADDED_DELETE_KEYS
            .iter()
            .all(|key| summary_zero(snap, key))
}

fn is_disjoint_dml_op(snap: &IcebergSnapshot) -> bool {
    matches!(
        snap.summary.get("operation").map(String::as_str),
        Some("append" | "replace" | "delete" | "overwrite")
    )
}

/// Validates that every intervening snapshot strictly between `base_snapshot_id` and
/// `metadata.current_snapshot_id` satisfies `policy` on an unchanged schema.
pub(crate) fn validate_dml_rebase_chain(
    metadata: &IcebergTableMetadata,
    base_snapshot_id: i64,
    base_schema_id: Option<i32>,
    policy: DmlConflictPolicy,
) -> exn::Result<RebaseContext, IoError> {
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
    let expected_schema_id = base_schema_id.or(base_snap.schema_id);
    if expected_schema_id != Some(metadata.current_schema_id) {
        exn::bail!(IoError::cas_conflict(format!(
            "Iceberg DML conflict: schema evolved since base snapshot {base_snapshot_id}"
        )));
    }

    let mut intervening = HashSet::new();
    let mut intervening_ordered = Vec::new();
    let mut all_intervening_pure_replace = true;
    let mut cursor = Some(current_id);
    while let Some(snap_id) = cursor {
        if snap_id == base_snapshot_id {
            intervening_ordered.reverse();
            return Ok(RebaseContext {
                base_snapshot_id,
                base_seq: base_snap.sequence_number as i64,
                intervening_snaps: intervening,
                intervening_ordered,
                allow_intervening_deletes: policy == DmlConflictPolicy::Disjoint,
                all_intervening_pure_replace,
            });
        }
        if !intervening.insert(snap_id) {
            exn::bail!(IoError::cas_conflict(format!(
                "Iceberg DML conflict: cyclic snapshot lineage at {snap_id}"
            )));
        }
        intervening_ordered.push(snap_id);
        let Some(snap) = metadata.snapshots.iter().find(|s| s.snapshot_id == snap_id) else {
            exn::bail!(IoError::cas_conflict(format!(
                "Iceberg DML conflict: ancestor snapshot {snap_id} missing from metadata"
            )));
        };
        if snap.schema_id != expected_schema_id {
            exn::bail!(IoError::cas_conflict(format!(
                "Iceberg DML conflict: schema evolved in concurrent snapshot {snap_id}"
            )));
        }
        all_intervening_pure_replace &= is_pure_replace(snap);
        let allowed = match policy {
            DmlConflictPolicy::Serializable => is_pure_replace(snap),
            DmlConflictPolicy::Snapshot => is_pure_append(snap) || is_pure_replace(snap),
            DmlConflictPolicy::Disjoint => is_disjoint_dml_op(snap),
        };
        if !allowed {
            let op = snap
                .summary
                .get("operation")
                .map_or("unknown", String::as_str);
            exn::bail!(IoError::cas_conflict(format!(
                "Iceberg DML conflict: concurrent {op} snapshot {snap_id} cannot rebase under {policy:?} isolation (base {base_snapshot_id}, head {current_id})"
            )));
        }
        cursor = snap.parent_snapshot_id;
    }

    exn::bail!(IoError::cas_conflict(format!(
        "Iceberg DML conflict: base snapshot {base_snapshot_id} is not an ancestor of head {current_id}"
    )))
}

/// Proves that every targeted data file in `requested_by_key` remains live and untouched in the
/// head snapshot and that any intervening deletes affecting a targeted data file are strictly
/// disjoint Puffin deletion vectors (`delta_dv ∩ req_pos == ∅`) under
/// `DmlConflictPolicy::Disjoint`.
pub(crate) fn validate_dml_rebase_disjointness(
    ctx: &RebaseContext,
    metadata: &IcebergTableMetadata,
    backend: &CompactBackend,
    base_uri: &str,
    loaded: &LoadedSnapshotEntries,
    requested_by_key: &HashMap<FileRefKey, RoaringTreemap>,
    partition_specs: &HashMap<i32, PartitionSpec>,
) -> exn::Result<(), IoError> {
    let intervening_deletes: Vec<TrackedManifestEntry> = loaded
        .deletes
        .iter()
        .filter(|d| {
            d.effective_seq > ctx.base_seq
                || d.entry
                    .snapshot_id
                    .is_some_and(|sid| ctx.intervening_snaps.contains(&sid))
        })
        .cloned()
        .collect();

    if !ctx.allow_intervening_deletes && !intervening_deletes.is_empty() {
        exn::bail!(IoError::cas_conflict(
            "Iceberg DML conflict: concurrent snapshot introduced delete files"
        ));
    }

    let mut base_loaded: Option<LoadedSnapshotEntries> = None;

    for data in &loaded.data {
        let key = backend.file_key(base_uri, &data.entry.data_file.file_path);
        let Some(req_pos) = requested_by_key.get(&key) else {
            continue;
        };
        if data.effective_seq > ctx.base_seq
            || data
                .entry
                .snapshot_id
                .is_some_and(|sid| ctx.intervening_snaps.contains(&sid))
        {
            exn::bail!(IoError::cas_conflict(
                "Iceberg DML target data file was modified by a concurrent snapshot"
            ));
        }
        if intervening_deletes.is_empty() {
            continue;
        }
        let applicable_intervening: Vec<&TrackedManifestEntry> = intervening_deletes
            .iter()
            .filter(|del| {
                backend.data_file_has_applicable_deletes(
                    base_uri,
                    data,
                    std::slice::from_ref(*del),
                    partition_specs,
                )
            })
            .collect();
        if applicable_intervening.is_empty() {
            continue;
        }
        let all_target_dvs = applicable_intervening.iter().all(|del| {
            crate::iceberg::dml::is_puffin_dv(&del.entry)
                && del
                    .entry
                    .data_file
                    .referenced_data_file
                    .as_deref()
                    .is_some_and(|rf| backend.file_key(base_uri, rf) == key)
        });
        if !all_target_dvs {
            exn::bail!(IoError::cas_conflict(
                "Iceberg DML conflict: concurrent snapshot added a non-DV delete file affecting a target data file"
            ));
        }
        let record_count = u64::try_from(data.entry.data_file.record_count)
            .map_err(|_| IoError::data_corruption("Negative Iceberg data file record count"))?;
        let (dv_head, head_has_non_dv) = crate::iceberg::dml::load_existing_dv(
            backend,
            base_uri,
            &key,
            data,
            record_count,
            &loaded.deletes,
            partition_specs,
        )?;
        if head_has_non_dv {
            exn::bail!(IoError::cas_conflict(
                "Iceberg DML conflict: target data file has non-DV delete files alongside concurrent Puffin DV"
            ));
        }
        let base_entries = match base_loaded.as_ref() {
            Some(entries) => entries,
            None => {
                let base_snap = metadata
                    .snapshots
                    .iter()
                    .find(|s| s.snapshot_id == ctx.base_snapshot_id)
                    .ok_or_else(|| {
                        IoError::cas_conflict(format!(
                            "Iceberg DML conflict: base snapshot {} is no longer retained",
                            ctx.base_snapshot_id
                        ))
                    })?;
                let entries = backend.load_snapshot_entries(metadata, base_snap)?;
                base_loaded.insert(entries)
            }
        };
        let (dv_base, _) = crate::iceberg::dml::load_existing_dv(
            backend,
            base_uri,
            &key,
            data,
            record_count,
            &base_entries.deletes,
            partition_specs,
        )?;
        let delta_dv = &dv_head - &dv_base;
        if !(&delta_dv & req_pos).is_empty() {
            exn::bail!(IoError::cas_conflict(
                "Iceberg DML conflict: concurrent Puffin DV modified overlapping row position(s) in target data file"
            ));
        }
    }

    Ok(())
}

/// Proves that every missing targeted data file was live in `base_snapshot_id`, was never
/// removed or targeted by any intervening non-replace (`delete` / `overwrite`) snapshot, and
/// was replaced solely by pure-physical `replace` (`OPTIMIZE`) compaction, while any remaining
/// still-live targeted data files also satisfy disjointness.
#[expect(
    clippy::too_many_arguments,
    reason = "mirrors validate_dml_rebase_disjointness inputs plus the missing target key set"
)]
pub(crate) fn missing_targets_replaced_solely_by_pure_replace(
    ctx: &RebaseContext,
    metadata: &IcebergTableMetadata,
    backend: &CompactBackend,
    base_uri: &str,
    loaded: &LoadedSnapshotEntries,
    requested_by_key: &HashMap<FileRefKey, RoaringTreemap>,
    missing_keys: &[FileRefKey],
    partition_specs: &HashMap<i32, PartitionSpec>,
) -> exn::Result<bool, IoError> {
    if missing_keys.is_empty() {
        return Ok(false);
    }
    let Some(base_snap) = metadata
        .snapshots
        .iter()
        .find(|s| s.snapshot_id == ctx.base_snapshot_id)
    else {
        return Ok(false);
    };
    let base_entries = backend.load_snapshot_entries(metadata, base_snap)?;
    let mut base_missing: HashMap<FileRefKey, TrackedManifestEntry> =
        HashMap::with_capacity(missing_keys.len());
    let missing_set: HashSet<&FileRefKey> = missing_keys.iter().collect();
    for data in base_entries.data {
        let key = backend.file_key(base_uri, &data.entry.data_file.file_path);
        if missing_set.contains(&key) {
            base_missing.insert(key, data);
        }
    }
    if base_missing.len() != missing_set.len() {
        return Ok(false);
    }

    if !ctx.all_intervening_pure_replace {
        let snap_by_id: HashMap<i64, &IcebergSnapshot> = metadata
            .snapshots
            .iter()
            .map(|s| (s.snapshot_id, s))
            .collect();
        let mut still_live: HashSet<FileRefKey> = missing_keys.iter().cloned().collect();
        let mut saw_pure_replace = false;
        for &snap_id in &ctx.intervening_ordered {
            let Some(&snap) = snap_by_id.get(&snap_id) else {
                return Ok(false);
            };
            if is_pure_append(snap) {
                continue;
            }
            let snap_entries = backend.load_snapshot_entries(metadata, snap)?;
            let snap_live: HashSet<FileRefKey> = snap_entries
                .data
                .iter()
                .map(|d| backend.file_key(base_uri, &d.entry.data_file.file_path))
                .collect();
            let removed_here: Vec<FileRefKey> = still_live
                .iter()
                .filter(|k| !snap_live.contains(*k))
                .cloned()
                .collect();
            if is_pure_replace(snap) {
                if !removed_here.is_empty() {
                    saw_pure_replace = true;
                    for k in removed_here {
                        still_live.remove(&k);
                    }
                }
                continue;
            }
            // Any intervening non-replace (`delete` / `overwrite`) snapshot must neither remove
            // nor apply new deletes to any still-live target file.
            if !removed_here.is_empty() {
                return Ok(false);
            }
            let snap_new_deletes: Vec<TrackedManifestEntry> = snap_entries
                .deletes
                .into_iter()
                .filter(|d| {
                    d.entry.snapshot_id == Some(snap.snapshot_id)
                        || d.effective_seq == snap.sequence_number as i64
                })
                .collect();
            if !snap_new_deletes.is_empty() {
                for k in &still_live {
                    if let Some(data) = base_missing.get(k)
                        && backend.data_file_has_applicable_deletes(
                            base_uri,
                            data,
                            &snap_new_deletes,
                            partition_specs,
                        )
                    {
                        return Ok(false);
                    }
                }
            }
        }
        if !saw_pure_replace || !still_live.is_empty() {
            return Ok(false);
        }
    }

    // Any other targeted files still live in head must also pass disjointness validation.
    let live_targets: HashMap<FileRefKey, RoaringTreemap> = requested_by_key
        .iter()
        .filter(|(k, _)| !missing_set.contains(k))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    Ok(live_targets.is_empty()
        || validate_dml_rebase_disjointness(
            ctx,
            metadata,
            backend,
            base_uri,
            loaded,
            &live_targets,
            partition_specs,
        )
        .is_ok())
}
