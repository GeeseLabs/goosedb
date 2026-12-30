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

//! Manifest staging, v3 row-ID allocation checks, and snapshot attachment for Iceberg clones.

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::iceberg::clone::locations::validate_local_snapshot_manifest_paths;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::ManifestFileNaming;
use crate::iceberg::compact::ManifestWriteGuard;
use crate::iceberg::compact::SnapshotManifestWriteCtx;
use crate::iceberg::compact::SnapshotVersionIds;
use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::compact::assign_compaction_manifest_row_ids;
use crate::iceberg::compact::partition_specs_map;
use crate::iceberg::compact::write_snapshot_manifests;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::path_to_file_uri;
use crate::iceberg::metadata::resolve_checked_iceberg_location;
use crate::iceberg::metadata::resolve_iceberg_path_with_location;
use crate::iceberg::metadata::snapshot_counter;
use crate::iceberg::writer::allocate_snapshot_id;
use crate::opendal_store::is_remote_uri;
use crate::sink::new_run_id;

fn is_puffin_dv(entry: &ManifestEntry) -> bool {
    entry.data_file.content == 1
        && (entry.data_file.file_format.eq_ignore_ascii_case("PUFFIN")
            || entry.data_file.content_offset.is_some())
}

/// Live and historical file paths observed on an existing destination table before `replace: true`
/// so shared live files preserve their original `EXISTING` allocation and dropped historical
/// data files are never silently reintroduced with conflicting v3 row IDs.
#[derive(Default)]
pub(crate) struct PrevDestinationFiles {
    live_by_path: HashMap<(String, Option<i64>), TrackedManifestEntry>,
    dropped_data_paths: HashSet<String>,
}

pub(crate) fn load_prev_destination_files(
    prev: &IcebergTableMetadata,
    dst_backend: &CompactBackend,
    dst_local_dir: Option<&Path>,
    dst_credentials: &StorageCredentials,
) -> exn::Result<PrevDestinationFiles, IoError> {
    let mut state = PrevDestinationFiles::default();
    let Some(cur_id) = prev.current_snapshot_id else {
        return Ok(state);
    };
    let normalize_entry_path = |raw: &str| -> exn::Result<String, IoError> {
        if is_remote_uri(raw) {
            let canon = crate::canonicalize_remote_uri(raw)?;
            dst_credentials.location_policy().check_read_path(&canon)?;
            return Ok(canon);
        }
        if let Some(dir) = dst_local_dir {
            let abs = resolve_iceberg_path_with_location(dir, Some(&prev.location), raw);
            path_to_file_uri(&abs)
        } else {
            resolve_checked_iceberg_location(
                Path::new(""),
                Some(&prev.location),
                raw,
                dst_credentials.location_policy(),
            )
        }
    };
    if let Some(cur_snap) = prev.snapshots.iter().find(|s| s.snapshot_id == cur_id) {
        if let Some(dir) = dst_local_dir {
            validate_local_snapshot_manifest_paths(
                dir,
                prev,
                cur_snap,
                dst_credentials.location_policy(),
            )?;
        }
        let entries = dst_backend.load_snapshot_entries(prev, cur_snap)?;
        for item in entries.data.into_iter().chain(entries.deletes) {
            let norm = normalize_entry_path(&item.entry.data_file.file_path)?;
            let offset = item.entry.data_file.content_offset;
            state.live_by_path.insert((norm, offset), item);
        }
    }
    for snap in &prev.snapshots {
        if snap.snapshot_id == cur_id {
            continue;
        }
        if let Some(dir) = dst_local_dir {
            validate_local_snapshot_manifest_paths(
                dir,
                prev,
                snap,
                dst_credentials.location_policy(),
            )?;
        }
        let entries = dst_backend.load_snapshot_entries(prev, snap)?;
        for item in entries.data {
            let norm = normalize_entry_path(&item.entry.data_file.file_path)?;
            let offset = item.entry.data_file.content_offset;
            if !state.live_by_path.contains_key(&(norm.clone(), offset)) {
                state.dropped_data_paths.insert(norm);
            }
        }
    }
    Ok(state)
}

pub(crate) struct CloneSnapshotInput<'a> {
    pub(crate) src_meta: &'a IcebergTableMetadata,
    pub(crate) src_snap: Option<&'a IcebergSnapshot>,
    pub(crate) data_items: &'a [TrackedManifestEntry],
    pub(crate) delete_items: &'a [TrackedManifestEntry],
    pub(crate) spec_id_remap: &'a HashMap<i32, i32>,
    pub(crate) existing_dst: Option<&'a IcebergTableMetadata>,
    pub(crate) prev_files: &'a PrevDestinationFiles,
    pub(crate) next_ver: u64,
    pub(crate) now_ms: i64,
}

fn prepare_cloned_snapshot_entries(
    items: &[TrackedManifestEntry],
    spec_id_remap: &HashMap<i32, i32>,
    prev_files: &PrevDestinationFiles,
    dst_snap_id: i64,
    dst_seq: i64,
    is_v3: bool,
) -> exn::Result<Vec<TrackedManifestEntry>, IoError> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        if is_v3 && item.entry.data_file.content == 1 && !is_puffin_dv(&item.entry) {
            exn::bail!(IoError::invalid_sql(
                "Cannot zero-copy clone Iceberg v3 table with legacy Parquet position delete files; run OPTIMIZE first"
            ));
        }
        let path = &item.entry.data_file.file_path;
        if item.entry.data_file.content == 0 && prev_files.dropped_data_paths.contains(path) {
            exn::bail!(IoError::invalid_sql(
                "Cannot replace table via CLONE when reintroducing a previously dropped data file; DROP TABLE and re-clone instead"
            ));
        }
        let mut cloned = item.clone();
        if let Some(prev_live) = prev_files
            .live_by_path
            .get(&(path.clone(), item.entry.data_file.content_offset))
        {
            // File is already live in the replaced table's current snapshot: retain its exact
            // EXISTING metadata and v3 row allocation to preserve AllocationHistory invariants.
            cloned.spec_id = prev_live.spec_id;
            cloned.effective_seq = prev_live.effective_seq;
            cloned.entry.status = 0;
            cloned.entry.snapshot_id = prev_live.entry.snapshot_id;
            cloned.entry.sequence_number = prev_live
                .entry
                .sequence_number
                .or(Some(prev_live.effective_seq));
            cloned.entry.file_sequence_number = prev_live
                .entry
                .file_sequence_number
                .or(Some(prev_live.effective_seq));
            cloned.entry.first_row_id = prev_live.entry.first_row_id;
        } else {
            cloned.spec_id = spec_id_remap
                .get(&item.spec_id)
                .copied()
                .unwrap_or(item.spec_id);
            cloned.entry.status = 1;
            cloned.entry.snapshot_id = Some(dst_snap_id);
            cloned.entry.sequence_number = Some(item.effective_seq);
            cloned.entry.file_sequence_number = Some(dst_seq);
            if is_v3 && cloned.entry.data_file.content == 0 {
                cloned.entry.first_row_id = None;
            }
        }
        out.push(cloned);
    }
    Ok(out)
}

pub(crate) fn attach_cloned_snapshot(
    dst_meta: &mut IcebergTableMetadata,
    input: &CloneSnapshotInput<'_>,
    guard: &mut ManifestWriteGuard<'_>,
) -> exn::Result<(i64, u64), IoError> {
    let CloneSnapshotInput {
        src_meta,
        src_snap,
        data_items,
        delete_items,
        spec_id_remap,
        existing_dst,
        prev_files,
        next_ver,
        now_ms,
    } = *input;
    let dst_snap_id = allocate_snapshot_id(existing_dst, None)?;
    let parent_snapshot_id = existing_dst.and_then(|m| m.current_snapshot_id);
    let base_seq = dst_meta
        .last_sequence_number
        .max(src_meta.last_sequence_number)
        .max(src_snap.map_or(0, |s| s.sequence_number as i64));
    let dst_seq = base_seq
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg sequence number overflow"))?;
    let eff_ver = dst_meta.format_version as u8;
    let is_v3 = eff_ver >= 3;
    let commit_id = new_run_id();
    let active_schema = dst_meta.current_schema()?.clone();
    let specs_map = partition_specs_map(dst_meta);

    let staged_data = prepare_cloned_snapshot_entries(
        data_items,
        spec_id_remap,
        prev_files,
        dst_snap_id,
        dst_seq,
        is_v3,
    )?;
    let staged_deletes = prepare_cloned_snapshot_entries(
        delete_items,
        spec_id_remap,
        prev_files,
        dst_snap_id,
        dst_seq,
        is_v3,
    )?;

    let ctx = SnapshotManifestWriteCtx {
        base_uri: &dst_meta.location,
        active_schema: &active_schema,
        all_schemas: &dst_meta.schemas,
        partition_specs: &specs_map,
        next_snap: dst_snap_id,
        next_seq: dst_seq,
        commit_id: &commit_id,
        eff_ver,
        max_entries_per_manifest: None,
        naming: ManifestFileNaming::DataOrDeletes,
    };
    let written = write_snapshot_manifests(&ctx, &staged_data, &staged_deletes, guard)?;
    let first_row_id_before = dst_meta.next_row_id;
    let (manifest_entries, assigned_rows) =
        assign_compaction_manifest_row_ids(written, &mut dst_meta.next_row_id, is_v3)?;

    let ids = SnapshotVersionIds {
        next_snap: dst_snap_id,
        next_seq: dst_seq,
        next_ver,
        eff_ver,
        is_v3,
        now_ms,
    };
    let ml_rel = format!("metadata/snap-{dst_snap_id}-1-{commit_id}.avro");
    let ml_uri = guard.write_manifest_list(
        &dst_meta.location,
        &ml_rel,
        &manifest_entries,
        &ids,
        parent_snapshot_id,
    )?;

    let total_records = staged_data.iter().try_fold(0u64, |acc, item| {
        let count = u64::try_from(item.entry.data_file.record_count).map_err(|_| {
            IoError::data_corruption("Negative Iceberg manifest entry record count")
        })?;
        acc.checked_add(count)
            .ok_or_else(|| IoError::overflow("Iceberg cloned row count overflow"))
    })?;
    let total_data_bytes = staged_data.iter().try_fold(0u64, |acc, item| {
        let sz = u64::try_from(item.entry.data_file.file_size_in_bytes)
            .map_err(|_| IoError::data_corruption("Negative Iceberg manifest entry file size"))?;
        acc.checked_add(sz)
            .ok_or_else(|| IoError::overflow("Iceberg cloned file size overflow"))
    })?;
    let added_data_files = staged_data.iter().filter(|i| i.entry.status == 1).count();
    let added_records = staged_data
        .iter()
        .filter(|i| i.entry.status == 1)
        .try_fold(0u64, |acc, item| {
            let count = u64::try_from(item.entry.data_file.record_count).map_err(|_| {
                IoError::data_corruption("Negative Iceberg manifest entry record count")
            })?;
            acc.checked_add(count)
                .ok_or_else(|| IoError::overflow("Iceberg cloned row count overflow"))
        })?;
    let mut total_pos_deletes = 0u64;
    let mut total_eq_deletes = 0u64;
    for item in &staged_deletes {
        let count = u64::try_from(item.entry.data_file.record_count)
            .map_err(|_| IoError::data_corruption("Negative Iceberg delete entry record count"))?;
        match item.entry.data_file.content {
            1 => {
                total_pos_deletes = total_pos_deletes
                    .checked_add(count)
                    .ok_or_else(|| IoError::overflow("Iceberg cloned position delete overflow"))?;
            }
            2 => {
                total_eq_deletes = total_eq_deletes
                    .checked_add(count)
                    .ok_or_else(|| IoError::overflow("Iceberg cloned equality delete overflow"))?;
            }
            _ => {}
        }
    }

    let mut summary = goose_iceberg_spec::Summary::new();
    let op = if parent_snapshot_id.is_some() {
        "overwrite"
    } else {
        "append"
    };
    summary.insert("operation".to_owned(), op.to_owned());
    summary.insert("added-data-files".to_owned(), added_data_files.to_string());
    summary.insert("added-records".to_owned(), added_records.to_string());
    summary.insert("total-data-files".to_owned(), staged_data.len().to_string());
    summary.insert(
        "total-delete-files".to_owned(),
        staged_deletes.len().to_string(),
    );
    summary.insert("total-records".to_owned(), total_records.to_string());
    summary.insert("total-files-size".to_owned(), total_data_bytes.to_string());
    if total_pos_deletes > 0 {
        summary.insert(
            "total-position-deletes".to_owned(),
            total_pos_deletes.to_string(),
        );
    }
    if total_eq_deletes > 0 {
        summary.insert(
            "total-equality-deletes".to_owned(),
            total_eq_deletes.to_string(),
        );
    }
    crate::iceberg::health::compute_physical_health_tracked(
        dst_meta,
        &staged_data,
        &staged_deletes,
    )
    .write_to_summary(&mut summary);

    dst_meta.last_sequence_number = dst_seq;
    dst_meta.current_snapshot_id = Some(dst_snap_id);
    dst_meta.snapshots.push(IcebergSnapshot {
        snapshot_id: dst_snap_id,
        parent_snapshot_id,
        sequence_number: snapshot_counter(dst_seq)?,
        timestamp_ms: now_ms,
        manifest_list: ml_uri,
        schema_id: Some(dst_meta.current_schema_id),
        summary,
        first_row_id: is_v3
            .then_some(first_row_id_before.unwrap_or(0))
            .map(snapshot_counter)
            .transpose()?,
        added_rows: is_v3
            .then_some(assigned_rows.unwrap_or(0))
            .map(snapshot_counter)
            .transpose()?,
    });
    let mut refs = dst_meta
        .extra
        .get("refs")
        .and_then(serde_json::Value::as_object)
        .cloned()
        .unwrap_or_default();
    refs.insert(
        "main".to_owned(),
        serde_json::json!({
            "snapshot-id": dst_snap_id,
            "type": "branch",
        }),
    );
    dst_meta
        .extra
        .insert("refs".to_owned(), serde_json::Value::Object(refs));
    let mut snap_log = dst_meta
        .extra
        .get("snapshot-log")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_default();
    snap_log.push(serde_json::json!({
        "timestamp-ms": now_ms,
        "snapshot-id": dst_snap_id,
    }));
    dst_meta.extra.insert(
        "snapshot-log".to_owned(),
        serde_json::Value::Array(snap_log),
    );
    Ok((dst_snap_id, total_records))
}
