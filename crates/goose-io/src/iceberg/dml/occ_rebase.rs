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

use super::DmlConflictPolicy;
use crate::error::IoError;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::FileRefKey;
use crate::iceberg::compact::LoadedSnapshotEntries;
use crate::iceberg::compact::TrackedManifestEntry;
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
pub(super) struct RebaseContext {
    pub(super) base_seq: i64,
    pub(super) intervening_snaps: HashSet<i64>,
    pub(super) allow_intervening_deletes: bool,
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

fn is_pure_replace(snap: &IcebergSnapshot) -> bool {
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
pub(super) fn validate_dml_rebase_chain(
    metadata: &IcebergTableMetadata,
    base_snapshot_id: i64,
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
    if base_snap.schema_id != Some(metadata.current_schema_id) {
        exn::bail!(IoError::cas_conflict(format!(
            "Iceberg DML conflict: schema evolved since base snapshot {base_snapshot_id}"
        )));
    }

    let mut intervening = HashSet::new();
    let mut cursor = Some(current_id);
    while let Some(snap_id) = cursor {
        if snap_id == base_snapshot_id {
            return Ok(RebaseContext {
                base_seq: base_snap.sequence_number,
                intervening_snaps: intervening,
                allow_intervening_deletes: policy == DmlConflictPolicy::Disjoint,
            });
        }
        if !intervening.insert(snap_id) {
            exn::bail!(IoError::cas_conflict(format!(
                "Iceberg DML conflict: cyclic snapshot lineage at {snap_id}"
            )));
        }
        let Some(snap) = metadata.snapshots.iter().find(|s| s.snapshot_id == snap_id) else {
            exn::bail!(IoError::cas_conflict(format!(
                "Iceberg DML conflict: ancestor snapshot {snap_id} missing from metadata"
            )));
        };
        if snap.schema_id != base_snap.schema_id {
            exn::bail!(IoError::cas_conflict(format!(
                "Iceberg DML conflict: schema evolved in concurrent snapshot {snap_id}"
            )));
        }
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
/// head snapshot and that no intervening delete file applies to any targeted data file.
pub(super) fn validate_dml_rebase_disjointness(
    ctx: &RebaseContext,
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

    for data in &loaded.data {
        let key = backend.file_key(base_uri, &data.entry.data_file.file_path);
        if !requested_by_key.contains_key(&key) {
            continue;
        }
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
        if !intervening_deletes.is_empty()
            && backend.data_file_has_applicable_deletes(
                base_uri,
                data,
                &intervening_deletes,
                partition_specs,
            )
        {
            exn::bail!(IoError::cas_conflict(
                "Iceberg DML conflict: concurrent snapshot added a delete file affecting a target data file"
            ));
        }
    }

    Ok(())
}
