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

//! Zero-copy Apache Iceberg table clone (`CREATE [OR REPLACE] TABLE dst CLONE src [AT (...)]`).
//!
//! Clones share immutable source data and delete files by canonical URI without copying any
//! Parquet, Goose, or Puffin bytes, while publishing an independent table UUID, metadata chain,
//! manifest list, and manifests under the destination table so subsequent mutations on either
//! table never affect the other.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_ir::WriteOriginWire;
use goose_ir::plan::IcebergCatalogWrite;

use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::iceberg::catalog_commit::CatalogCommit;
use crate::iceberg::compact::CatalogTableTarget;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::ManifestFileNaming;
use crate::iceberg::compact::ManifestWriteGuard;
use crate::iceberg::compact::SnapshotManifestWriteCtx;
use crate::iceberg::compact::SnapshotVersionIds;
use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::compact::assign_compaction_manifest_row_ids;
use crate::iceberg::compact::partition_specs_map;
use crate::iceberg::compact::write_snapshot_manifests;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergSnapshotSelector;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::metadata::path_to_file_uri;
use crate::iceberg::metadata::resolve_checked_iceberg_location;
use crate::iceberg::metadata::resolve_iceberg_path_with_location;
use crate::iceberg::ownership::check_table_write;
use crate::iceberg::writer::allocate_snapshot_id;
use crate::iceberg::writer::current_timestamp_ms;
use crate::iceberg::writer::load_existing_metadata_version;
use crate::iceberg::writer::new_table_uuid;
use crate::iceberg::writer::serialize_iceberg_metadata_json;
use crate::iceberg::writer::write_metadata_and_hint;
use crate::iceberg::writer::write_remote_metadata_and_hint;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::opendal_store::redact_uri;
use crate::sink::ensure_directories;
use crate::sink::lock_sink_target;
use crate::sink::new_run_id;

/// Request describing a zero-copy Apache Iceberg table clone.
#[derive(Debug, Clone)]
pub struct IcebergCloneRequest {
    /// Snapshot selector on the source table (`Current`, `SnapshotId`, `TimestampMs`, `Branch`,
    /// `Tag`).
    pub selector: IcebergSnapshotSelector,
    /// When true (`CREATE OR REPLACE TABLE`), atomically replaces an existing destination table.
    pub replace: bool,
    /// Writer identity checked against any existing destination table's `goose.managed_by` fence.
    pub write_origin: WriteOriginWire,
    /// Optional catalog target for publishing the destination table.
    pub target_catalog: Option<IcebergCatalogWrite>,
}

impl Default for IcebergCloneRequest {
    fn default() -> Self {
        Self {
            selector: IcebergSnapshotSelector::Current,
            replace: false,
            write_origin: WriteOriginWire::Adhoc,
            target_catalog: None,
        }
    }
}

/// Summary of a completed zero-copy Apache Iceberg table clone.
#[derive(Debug, Clone)]
pub struct IcebergCloneReport {
    pub metadata_location: String,
    pub source_snapshot_id: Option<i64>,
    pub target_snapshot_id: Option<i64>,
    pub cloned_data_files: usize,
    pub cloned_delete_files: usize,
    pub cloned_rows: u64,
}

fn validate_clone_source_read_policy(
    src_location: &str,
    src_credentials: &StorageCredentials,
) -> exn::Result<(), IoError> {
    if is_remote_uri(src_location) {
        let canonical = crate::canonicalize_remote_uri(src_location)?;
        src_credentials
            .location_policy()
            .check_read_path(&canonical)?;
    } else {
        let local = local_path_from_location(src_location)?;
        src_credentials
            .location_policy()
            .check_concrete_read_path(&local.to_string_lossy())?;
    }
    Ok(())
}

fn validate_clone_dest_write_policy(
    dst_location: &str,
    dst_credentials: &StorageCredentials,
) -> exn::Result<(), IoError> {
    if is_remote_uri(dst_location) {
        let canonical = crate::canonicalize_remote_uri(dst_location)?;
        dst_credentials
            .location_policy()
            .check_write_path(&canonical)?;
    } else {
        let local = local_path_from_location(dst_location)?;
        if local.exists() {
            dst_credentials
                .location_policy()
                .check_concrete_read_path(&local.to_string_lossy())?;
            dst_credentials
                .location_policy()
                .check_write_path(&local.join("metadata").to_string_lossy())?;
        } else {
            dst_credentials
                .location_policy()
                .check_write_path(&local.to_string_lossy())?;
        }
    }
    Ok(())
}

fn canonicalize_cloned_uri(
    src_backend: &CompactBackend,
    src_table_location: &str,
    raw: &str,
    src_credentials: &StorageCredentials,
    dst_credentials: &StorageCredentials,
) -> exn::Result<String, IoError> {
    let resolved = match src_backend {
        CompactBackend::Local(src_dir) => {
            let abs = resolve_iceberg_path_with_location(src_dir, Some(src_table_location), raw);
            let abs_str = abs.to_string_lossy();
            src_credentials
                .location_policy()
                .check_concrete_read_path(&abs_str)?;
            dst_credentials
                .location_policy()
                .check_concrete_read_path(&abs_str)?;
            path_to_file_uri(&abs)?
        }
        CompactBackend::Remote { .. } => {
            let uri = resolve_checked_iceberg_location(
                Path::new(""),
                Some(src_table_location),
                raw,
                src_credentials.location_policy(),
            )?;
            dst_credentials
                .location_policy()
                .check_concrete_read_path(&uri)?;
            uri
        }
    };
    Ok(resolved)
}

fn canonicalize_cloned_entries(
    items: Vec<TrackedManifestEntry>,
    src_backend: &CompactBackend,
    src_table_location: &str,
    src_credentials: &StorageCredentials,
    dst_credentials: &StorageCredentials,
) -> exn::Result<Vec<TrackedManifestEntry>, IoError> {
    let mut out = Vec::with_capacity(items.len());
    for mut item in items {
        item.entry.data_file.file_path = canonicalize_cloned_uri(
            src_backend,
            src_table_location,
            &item.entry.data_file.file_path,
            src_credentials,
            dst_credentials,
        )?;
        if let Some(ref_fp) = item.entry.data_file.referenced_data_file.take() {
            item.entry.data_file.referenced_data_file = Some(canonicalize_cloned_uri(
                src_backend,
                src_table_location,
                &ref_fp,
                src_credentials,
                dst_credentials,
            )?);
        }
        item.entry.status = 0;
        item.entry.sequence_number = Some(item.effective_seq);
        item.entry.file_sequence_number = Some(
            item.entry
                .file_sequence_number
                .unwrap_or(item.effective_seq),
        );
        out.push(item);
    }
    Ok(out)
}

fn build_cloned_properties(
    src_props: &HashMap<String, String>,
    write_origin: &WriteOriginWire,
) -> HashMap<String, String> {
    let mut props = src_props.clone();
    props.remove(MANAGED_BY_PROPERTY);
    if let WriteOriginWire::Managed(owner) = write_origin {
        props.insert(MANAGED_BY_PROPERTY.to_owned(), owner.clone());
    }
    props
}

fn build_cloned_metadata_skeleton(
    src_meta: &IcebergTableMetadata,
    active_schema_id: i32,
    dst_uri: String,
    dst_table_uuid: String,
    now_ms: i64,
    write_origin: &WriteOriginWire,
) -> IcebergTableMetadata {
    let mut extra = HashMap::new();
    for key in ["last-partition-id", "sort-orders", "default-sort-order-id"] {
        if let Some(val) = src_meta.extra.get(key) {
            extra.insert(key.to_owned(), val.clone());
        }
    }
    extra.insert("refs".to_owned(), serde_json::json!({}));
    extra.insert("snapshot-log".to_owned(), serde_json::json!([]));

    IcebergTableMetadata {
        format_version: src_meta.format_version,
        table_uuid: dst_table_uuid,
        location: dst_uri,
        last_sequence_number: 0,
        last_updated_ms: now_ms,
        last_column_id: src_meta.last_column_id,
        current_schema_id: active_schema_id,
        schemas: src_meta.schemas.clone(),
        default_spec_id: src_meta.default_spec_id,
        partition_specs: src_meta.partition_specs.clone(),
        properties: build_cloned_properties(&src_meta.properties, write_origin),
        current_snapshot_id: None,
        snapshots: Vec::new(),
        next_row_id: if src_meta.format_version >= 3 {
            Some(src_meta.next_row_id.unwrap_or(0))
        } else {
            None
        },
        extra,
    }
}

struct CloneSnapshotInput<'a> {
    src_meta: &'a IcebergTableMetadata,
    src_snap: &'a IcebergSnapshot,
    data_items: &'a [TrackedManifestEntry],
    delete_items: &'a [TrackedManifestEntry],
    existing_dst: Option<&'a IcebergTableMetadata>,
    next_ver: u64,
    now_ms: i64,
}

fn attach_cloned_snapshot(
    dst_meta: &mut IcebergTableMetadata,
    input: &CloneSnapshotInput<'_>,
    guard: &mut ManifestWriteGuard<'_>,
) -> exn::Result<(i64, u64), IoError> {
    let CloneSnapshotInput {
        src_meta,
        src_snap,
        data_items,
        delete_items,
        existing_dst,
        next_ver,
        now_ms,
    } = *input;
    let dst_snap_id = allocate_snapshot_id(existing_dst, None)?;
    let dst_seq = src_meta
        .last_sequence_number
        .max(src_snap.sequence_number)
        .max(1);
    let eff_ver = dst_meta.format_version as u8;
    let is_v3 = eff_ver >= 3;
    let commit_id = new_run_id();
    let active_schema = dst_meta.current_schema()?.clone();
    let specs_map = partition_specs_map(dst_meta);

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
    let written = write_snapshot_manifests(&ctx, data_items, delete_items, guard)?;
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
    let ml_uri =
        guard.write_manifest_list(&dst_meta.location, &ml_rel, &manifest_entries, &ids, None)?;

    let total_records = data_items.iter().try_fold(0u64, |acc, item| {
        let count = u64::try_from(item.entry.data_file.record_count).map_err(|_| {
            IoError::data_corruption("Negative Iceberg manifest entry record count")
        })?;
        acc.checked_add(count)
            .ok_or_else(|| IoError::overflow("Iceberg cloned row count overflow"))
    })?;
    let total_data_bytes = data_items.iter().try_fold(0u64, |acc, item| {
        let sz = u64::try_from(item.entry.data_file.file_size_in_bytes)
            .map_err(|_| IoError::data_corruption("Negative Iceberg manifest entry file size"))?;
        acc.checked_add(sz)
            .ok_or_else(|| IoError::overflow("Iceberg cloned file size overflow"))
    })?;
    let total_delete_records = delete_items.iter().try_fold(0u64, |acc, item| {
        let count = u64::try_from(item.entry.data_file.record_count)
            .map_err(|_| IoError::data_corruption("Negative Iceberg delete entry record count"))?;
        acc.checked_add(count)
            .ok_or_else(|| IoError::overflow("Iceberg cloned delete count overflow"))
    })?;

    let mut summary = HashMap::new();
    summary.insert("operation".to_owned(), "append".to_owned());
    summary.insert("total-data-files".to_owned(), data_items.len().to_string());
    summary.insert(
        "total-delete-files".to_owned(),
        delete_items.len().to_string(),
    );
    summary.insert("total-records".to_owned(), total_records.to_string());
    summary.insert("total-files-size".to_owned(), total_data_bytes.to_string());
    if total_delete_records > 0 {
        summary.insert(
            "total-position-deletes".to_owned(),
            total_delete_records.to_string(),
        );
    }

    dst_meta.last_sequence_number = dst_seq;
    dst_meta.current_snapshot_id = Some(dst_snap_id);
    dst_meta.snapshots.push(IcebergSnapshot {
        snapshot_id: dst_snap_id,
        parent_snapshot_id: None,
        sequence_number: dst_seq,
        timestamp_ms: now_ms,
        manifest_list: ml_uri,
        schema_id: Some(dst_meta.current_schema_id),
        summary,
        first_row_id: is_v3.then_some(first_row_id_before.unwrap_or(0)),
        added_rows: is_v3.then_some(assigned_rows.unwrap_or(0)),
    });
    dst_meta.extra.insert(
        "refs".to_owned(),
        serde_json::json!({
            "main": {
                "snapshot-id": dst_snap_id,
                "type": "branch",
            }
        }),
    );
    dst_meta.extra.insert(
        "snapshot-log".to_owned(),
        serde_json::json!([{
            "timestamp-ms": now_ms,
            "snapshot-id": dst_snap_id,
        }]),
    );
    Ok((dst_snap_id, total_records))
}

struct DestinationVersion {
    next_ver: u64,
    prior_log: Option<(i64, String)>,
    existing_meta: Option<IcebergTableMetadata>,
}

fn check_existing_destination(
    existing: Option<(u64, String, IcebergTableMetadata)>,
    replace: bool,
    write_origin: &WriteOriginWire,
    label: &str,
) -> exn::Result<DestinationVersion, IoError> {
    let Some((prev_ver, prev_uri, prev_meta)) = existing else {
        return Ok(DestinationVersion {
            next_ver: 1,
            prior_log: None,
            existing_meta: None,
        });
    };
    if !replace {
        exn::bail!(IoError::invalid_sql(format!(
            "Destination Iceberg table '{label}' already exists; use CREATE OR REPLACE TABLE ... CLONE"
        )));
    }
    check_table_write(label, &prev_meta.properties, write_origin)?;
    let next_ver = prev_ver
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg metadata version overflow"))?;
    Ok(DestinationVersion {
        next_ver,
        prior_log: Some((prev_meta.last_updated_ms, prev_uri)),
        existing_meta: Some(prev_meta),
    })
}

/// Performs a zero-copy Apache Iceberg table clone from `src_location` (at `request.selector`)
/// to `dst_location`.
pub fn clone_iceberg_table(
    src_location: &str,
    src_catalog: Option<CatalogTableTarget>,
    src_credentials: &StorageCredentials,
    dst_location: &str,
    dst_credentials: &StorageCredentials,
    request: IcebergCloneRequest,
) -> exn::Result<IcebergCloneReport, IoError> {
    if crate::same_storage_location(src_location, dst_location) {
        exn::bail!(IoError::invalid_sql(
            "Cannot clone an Iceberg table onto itself"
        ));
    }
    let src_remote = is_remote_uri(src_location);
    let dst_remote = is_remote_uri(dst_location);
    if dst_remote && !src_remote {
        exn::bail!(IoError::access_denied(
            "Remote Iceberg clone cannot reference local source files"
        ));
    }

    validate_clone_source_read_policy(src_location, src_credentials)?;
    validate_clone_dest_write_policy(dst_location, dst_credentials)?;

    let src_backend = match src_catalog {
        Some(target) => CompactBackend::from_catalog(src_location, target, src_credentials)?,
        None => {
            if src_remote {
                let canonical = crate::canonicalize_remote_uri(src_location)?;
                CompactBackend::from_location(&canonical, src_credentials)?
            } else {
                CompactBackend::from_location(src_location, src_credentials)?
            }
        }
    };
    let loaded_src = src_backend.load_metadata("No source Iceberg table found")?;
    let src_meta = loaded_src.metadata;
    if !(2..=3).contains(&src_meta.format_version) {
        exn::bail!(IoError::invalid_sql(format!(
            "Iceberg CLONE requires format version 2 or 3, found v{}",
            src_meta.format_version
        )));
    }
    let src_snap = src_meta.resolve_selector(request.selector)?.cloned();
    let active_schema_id = src_snap
        .as_ref()
        .and_then(|s| s.schema_id)
        .unwrap_or(src_meta.current_schema_id);
    let _ = src_meta
        .schemas
        .iter()
        .find(|s| s.schema_id == active_schema_id)
        .ok_or_else(|| {
            IoError::data_corruption(format!(
                "Source Iceberg snapshot references unknown schema {active_schema_id}"
            ))
        })?;

    let (data_items, delete_items) = if let Some(ref snap) = src_snap {
        let entries = src_backend.load_snapshot_entries(&src_meta, snap)?;
        let data = canonicalize_cloned_entries(
            entries.data,
            &src_backend,
            &src_meta.location,
            src_credentials,
            dst_credentials,
        )?;
        let deletes = canonicalize_cloned_entries(
            entries.deletes,
            &src_backend,
            &src_meta.location,
            src_credentials,
            dst_credentials,
        )?;
        (data, deletes)
    } else {
        (Vec::new(), Vec::new())
    };

    let cloned_data_files = data_items.len();
    let cloned_delete_files = delete_items.len();
    let now_ms = current_timestamp_ms();
    let dst_label = redact_uri(dst_location);

    if let Some(target) = &request.target_catalog {
        let catalog = CatalogCommit::open(target, dst_location, dst_credentials)?
            .with_write_origin(&request.write_origin);
        let DestinationVersion {
            next_ver,
            prior_log,
            existing_meta,
        } = check_existing_destination(
            catalog.existing()?,
            request.replace,
            &request.write_origin,
            &dst_label,
        )?;
        let dst_uri = if dst_remote {
            dst_location.trim_end_matches('/').to_owned()
        } else {
            path_to_file_uri(&local_path_from_location(dst_location)?)?
        };
        let table_uuid = existing_meta
            .as_ref()
            .filter(|m| !m.table_uuid.is_empty())
            .map_or_else(new_table_uuid, |m| m.table_uuid.clone());
        let mut dst_meta = build_cloned_metadata_skeleton(
            &src_meta,
            active_schema_id,
            dst_uri,
            table_uuid,
            now_ms,
            &request.write_origin,
        );
        let (target_snapshot_id, cloned_rows, meta_loc) = if dst_remote {
            let store = Arc::new(OpenDalObjectStore::from_uri(
                &dst_meta.location,
                dst_credentials.clone(),
            )?);
            let mut guard =
                ManifestWriteGuard::remote(store.clone(), RemoteCommitArtifacts::new(store), None);
            let (snap_id, rows) = if let Some(ref snap) = src_snap {
                let input = CloneSnapshotInput {
                    src_meta: &src_meta,
                    src_snap: snap,
                    data_items: &data_items,
                    delete_items: &delete_items,
                    existing_dst: existing_meta.as_ref(),
                    next_ver,
                    now_ms,
                };
                let (sid, r) = attach_cloned_snapshot(&mut dst_meta, &input, &mut guard)?;
                (Some(sid), r)
            } else {
                (None, 0)
            };
            let bytes = serialize_iceberg_metadata_json(&dst_meta, prior_log)?;
            let published = catalog.publish(bytes)?;
            if let ManifestWriteGuard::Remote {
                ref mut artifacts, ..
            } = guard
            {
                artifacts.keys.clear();
            }
            (snap_id, rows, published)
        } else {
            let dst_dir = local_path_from_location(dst_location)?;
            if next_ver == 1 {
                ensure_directories(&dst_dir, Path::new("data"))?;
                ensure_directories(&dst_dir, Path::new("metadata"))?;
            }
            let mut guard = ManifestWriteGuard::local(&dst_dir);
            let (snap_id, rows) = if let Some(ref snap) = src_snap {
                let input = CloneSnapshotInput {
                    src_meta: &src_meta,
                    src_snap: snap,
                    data_items: &data_items,
                    delete_items: &delete_items,
                    existing_dst: existing_meta.as_ref(),
                    next_ver,
                    now_ms,
                };
                let (sid, r) = attach_cloned_snapshot(&mut dst_meta, &input, &mut guard)?;
                (Some(sid), r)
            } else {
                (None, 0)
            };
            if let ManifestWriteGuard::Local {
                ref artifacts,
                table_dir,
            } = guard
            {
                artifacts.sync(table_dir)?;
            }
            let bytes = serialize_iceberg_metadata_json(&dst_meta, prior_log)?;
            let published = catalog.publish(bytes)?;
            if let ManifestWriteGuard::Local {
                ref mut artifacts, ..
            } = guard
            {
                artifacts.paths.clear();
            }
            (snap_id, rows, published)
        };
        return Ok(IcebergCloneReport {
            metadata_location: meta_loc,
            source_snapshot_id: src_snap.map(|s| s.snapshot_id),
            target_snapshot_id,
            cloned_data_files,
            cloned_delete_files,
            cloned_rows,
        });
    }

    if !dst_remote {
        let dst_dir = local_path_from_location(dst_location)?;
        let _lock = lock_sink_target(&dst_dir)?;
        let existing = match load_existing_metadata_version(&dst_dir)? {
            Some((ver, path, meta)) => Some((ver, path_to_file_uri(&path)?, meta)),
            None => None,
        };
        let DestinationVersion {
            next_ver,
            prior_log,
            existing_meta,
        } = check_existing_destination(
            existing,
            request.replace,
            &request.write_origin,
            &dst_label,
        )?;
        if next_ver == 1 {
            ensure_directories(&dst_dir, Path::new("data"))?;
            ensure_directories(&dst_dir, Path::new("metadata"))?;
        }
        let dst_uri = path_to_file_uri(&dst_dir)?;
        let table_uuid = existing_meta
            .as_ref()
            .filter(|m| !m.table_uuid.is_empty())
            .map_or_else(new_table_uuid, |m| m.table_uuid.clone());
        let mut dst_meta = build_cloned_metadata_skeleton(
            &src_meta,
            active_schema_id,
            dst_uri,
            table_uuid,
            now_ms,
            &request.write_origin,
        );
        let mut guard = ManifestWriteGuard::local(&dst_dir);
        let (target_snapshot_id, cloned_rows) = if let Some(ref snap) = src_snap {
            let input = CloneSnapshotInput {
                src_meta: &src_meta,
                src_snap: snap,
                data_items: &data_items,
                delete_items: &delete_items,
                existing_dst: existing_meta.as_ref(),
                next_ver,
                now_ms,
            };
            let (sid, r) = attach_cloned_snapshot(&mut dst_meta, &input, &mut guard)?;
            (Some(sid), r)
        } else {
            (None, 0)
        };
        if let ManifestWriteGuard::Local {
            ref artifacts,
            table_dir,
        } = guard
        {
            artifacts.sync(table_dir)?;
        }
        write_metadata_and_hint(&dst_dir.join("metadata"), next_ver, &dst_meta, prior_log)?;
        if let ManifestWriteGuard::Local {
            ref mut artifacts, ..
        } = guard
        {
            artifacts.paths.clear();
        }
        let meta_path = dst_dir
            .join("metadata")
            .join(format!("v{next_ver}.metadata.json"));
        return Ok(IcebergCloneReport {
            metadata_location: meta_path.to_string_lossy().into_owned(),
            source_snapshot_id: src_snap.map(|s| s.snapshot_id),
            target_snapshot_id,
            cloned_data_files,
            cloned_delete_files,
            cloned_rows,
        });
    }

    let canonical_dst = crate::canonicalize_remote_uri(dst_location)?;
    let store = Arc::new(OpenDalObjectStore::from_uri(
        &canonical_dst,
        dst_credentials.clone(),
    )?);
    let existing = find_latest_metadata_location_in_store(&store, &canonical_dst)?;
    let DestinationVersion {
        next_ver,
        prior_log,
        existing_meta,
    } = check_existing_destination(existing, request.replace, &request.write_origin, &dst_label)?;
    let table_uuid = existing_meta
        .as_ref()
        .filter(|m| !m.table_uuid.is_empty())
        .map_or_else(new_table_uuid, |m| m.table_uuid.clone());
    let mut dst_meta = build_cloned_metadata_skeleton(
        &src_meta,
        active_schema_id,
        canonical_dst.trim_end_matches('/').to_owned(),
        table_uuid,
        now_ms,
        &request.write_origin,
    );
    let mut guard = ManifestWriteGuard::remote(
        store.clone(),
        RemoteCommitArtifacts::new(store.clone()),
        None,
    );
    let (target_snapshot_id, cloned_rows) = if let Some(ref snap) = src_snap {
        let input = CloneSnapshotInput {
            src_meta: &src_meta,
            src_snap: snap,
            data_items: &data_items,
            delete_items: &delete_items,
            existing_dst: existing_meta.as_ref(),
            next_ver,
            now_ms,
        };
        let (sid, r) = attach_cloned_snapshot(&mut dst_meta, &input, &mut guard)?;
        (Some(sid), r)
    } else {
        (None, 0)
    };
    let ManifestWriteGuard::Remote {
        ref mut artifacts, ..
    } = guard
    else {
        unreachable!("remote clone uses remote manifest guard");
    };
    let published = write_remote_metadata_and_hint(
        &store,
        &dst_meta.location,
        &dst_meta,
        next_ver,
        prior_log,
        Some(artifacts),
    )?;
    Ok(IcebergCloneReport {
        metadata_location: published,
        source_snapshot_id: src_snap.map(|s| s.snapshot_id),
        target_snapshot_id,
        cloned_data_files,
        cloned_delete_files,
        cloned_rows,
    })
}
