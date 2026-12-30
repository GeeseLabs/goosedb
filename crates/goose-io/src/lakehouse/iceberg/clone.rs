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

mod locations;
mod metadata_layout;
mod snapshot;

use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::WriteOriginWire;
use goose_ir::plan::IcebergCatalogWrite;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::iceberg::catalog::CatalogCommit;
use crate::iceberg::clone::locations::DestinationVersion;
use crate::iceberg::clone::locations::canonicalize_cloned_entries;
use crate::iceberg::clone::locations::check_existing_destination;
use crate::iceberg::clone::locations::load_local_metadata_checked;
use crate::iceberg::clone::locations::pin_clone_source;
use crate::iceberg::clone::locations::publish_via_catalog_guarded;
use crate::iceberg::clone::locations::reject_overlapping_locations;
use crate::iceberg::clone::locations::validate_clone_dest_write_policy;
use crate::iceberg::clone::locations::validate_clone_source_read_policy;
use crate::iceberg::clone::locations::validate_local_snapshot_manifest_paths;
use crate::iceberg::clone::metadata_layout::ClonedMetadataBuildInput;
use crate::iceberg::clone::metadata_layout::ClonedMetadataLayout;
use crate::iceberg::clone::metadata_layout::build_cloned_metadata_skeleton;
use crate::iceberg::clone::metadata_layout::required_spec_ids;
use crate::iceberg::clone::metadata_layout::select_active_default_spec_id;
use crate::iceberg::clone::snapshot::CloneSnapshotInput;
use crate::iceberg::clone::snapshot::PrevDestinationFiles;
use crate::iceberg::clone::snapshot::attach_cloned_snapshot;
use crate::iceberg::clone::snapshot::load_prev_destination_files;
use crate::iceberg::compact::CatalogTableTarget;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::ManifestWriteGuard;
use crate::iceberg::compact::validate_maintenance_layout;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergSnapshotSelector;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::metadata::path_to_file_uri;
use crate::iceberg::writer::current_timestamp_ms;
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

/// Performs a zero-copy Apache Iceberg table clone from `src_location` (at `request.selector`)
/// to `dst_location`. Sharing files requires permission to write the source retention tag.
/// A read-only source fails before destination publication.
pub fn clone_iceberg_table(
    src_location: &str,
    src_catalog: Option<CatalogTableTarget>,
    src_credentials: &StorageCredentials,
    dst_location: &str,
    dst_credentials: &StorageCredentials,
    request: IcebergCloneRequest,
) -> exn::Result<IcebergCloneReport, IoError> {
    let src_remote = is_remote_uri(src_location);
    let dst_remote = is_remote_uri(dst_location);
    if dst_remote && !src_remote {
        exn::bail!(IoError::access_denied(
            "Remote Iceberg clone cannot reference local source files"
        ));
    }
    reject_overlapping_locations(src_location, dst_location)?;

    validate_clone_source_read_policy(src_location, src_credentials)?;
    validate_clone_dest_write_policy(dst_location, dst_credentials)?;
    crate::validate_dataset_ancestors(dst_location, dst_credentials)?;

    let (src_backend, src_meta, src_local_dir): (
        CompactBackend,
        IcebergTableMetadata,
        Option<PathBuf>,
    ) = match src_catalog {
        Some(target) => {
            let backend = CompactBackend::from_catalog(src_location, target, src_credentials)?;
            let loaded = backend.load_metadata("No source Iceberg table found")?;
            let local_dir = if !is_remote_uri(&loaded.metadata.location) {
                let dir = local_path_from_location(&loaded.metadata.location)?;
                src_credentials
                    .location_policy()
                    .check_concrete_read_path(&dir.to_string_lossy())?;
                Some(dir)
            } else {
                None
            };
            (backend, loaded.metadata, local_dir)
        }
        None if src_remote => {
            let canonical = crate::canonicalize_remote_uri(src_location)?;
            let backend = CompactBackend::from_location(&canonical, src_credentials)?;
            let loaded = backend.load_metadata("No source Iceberg table found")?;
            // A registered source may select an older metadata file. CAS against the table root.
            let backend =
                if canonical.ends_with(".json") && is_remote_uri(&loaded.metadata.location) {
                    CompactBackend::from_location(&loaded.metadata.location, src_credentials)?
                } else {
                    backend
                };
            (backend, loaded.metadata, None)
        }
        None => {
            let local_src = local_path_from_location(src_location)?;
            let Some((_, _, meta)) =
                load_local_metadata_checked(&local_src, src_credentials.location_policy(), true)?
            else {
                exn::bail!(IoError::table_not_found("No source Iceberg table found"));
            };
            if is_remote_uri(&meta.location) {
                exn::bail!(IoError::access_denied(
                    "Local source Iceberg metadata cannot reference a remote table location"
                ));
            }
            let meta_local_dir = local_path_from_location(&meta.location)?;
            src_credentials
                .location_policy()
                .check_concrete_read_path(&meta_local_dir.to_string_lossy())?;
            let backend_dir = if local_src.is_file() {
                meta_local_dir
            } else {
                local_src
            };
            (
                CompactBackend::Local(backend_dir.clone()),
                meta,
                Some(backend_dir),
            )
        }
    };

    let src_meta_is_remote = is_remote_uri(&src_meta.location);
    if src_remote && !src_meta_is_remote {
        exn::bail!(IoError::access_denied(
            "Remote source Iceberg metadata cannot reference a local table location"
        ));
    }
    if dst_remote && !src_meta_is_remote {
        exn::bail!(IoError::access_denied(
            "Remote Iceberg clone cannot reference local source files"
        ));
    }
    reject_overlapping_locations(&src_meta.location, dst_location)?;

    if !(2..=3).contains(&src_meta.format_version) {
        exn::bail!(IoError::invalid_sql(format!(
            "Iceberg CLONE requires format version 2 or 3, found v{}",
            src_meta.format_version
        )));
    }
    let is_current = matches!(request.selector, IcebergSnapshotSelector::Current);
    let src_snap = src_meta.resolve_selector(request.selector)?.cloned();
    let active_schema_id = if is_current {
        src_meta.current_schema_id
    } else {
        src_snap
            .as_ref()
            .and_then(|s| s.schema_id)
            .unwrap_or(src_meta.current_schema_id)
    };
    let active_schema = src_meta
        .schemas
        .iter()
        .find(|s| s.schema_id == active_schema_id)
        .ok_or_else(|| {
            IoError::data_corruption(format!(
                "Source Iceberg snapshot references unknown schema {active_schema_id}"
            ))
        })?
        .clone();

    let (data_items, delete_items) = if let Some(ref snap) = src_snap {
        if let Some(ref local_dir) = src_local_dir {
            validate_local_snapshot_manifest_paths(
                local_dir,
                &src_meta,
                snap,
                src_credentials.location_policy(),
            )?;
        }
        let mut clone_schemas: Vec<IcebergSchema> = src_meta
            .schemas
            .iter()
            .filter(|s| s.schema_id <= active_schema.schema_id)
            .cloned()
            .collect();
        if !clone_schemas
            .iter()
            .any(|s| s.schema_id == active_schema.schema_id)
        {
            clone_schemas.push(active_schema.clone());
        }
        let entries = src_backend.load_snapshot_entries_with_schema(
            &src_meta,
            snap,
            &active_schema,
            &clone_schemas,
        )?;
        let data = canonicalize_cloned_entries(
            entries.data,
            src_local_dir.as_deref(),
            &src_meta.location,
            dst_remote,
            src_credentials,
            dst_credentials,
        )?;
        let deletes = canonicalize_cloned_entries(
            entries.deletes,
            src_local_dir.as_deref(),
            &src_meta.location,
            dst_remote,
            src_credentials,
            dst_credentials,
        )?;
        (data, deletes)
    } else {
        (Vec::new(), Vec::new())
    };

    let active_default_spec_id =
        select_active_default_spec_id(&src_meta, &active_schema, &data_items);
    let used_spec_ids = required_spec_ids(active_default_spec_id, &data_items, &delete_items);
    let cloned_data_files = data_items.len();
    let cloned_delete_files = delete_items.len();
    let now_ms = current_timestamp_ms();
    let dst_label = redact_uri(dst_location);

    let shared = src_snap
        .as_ref()
        .filter(|_| cloned_data_files != 0 || cloned_delete_files != 0);
    let mut lock_paths = Vec::new();
    if shared.is_some() {
        let policy = src_credentials.location_policy();
        policy.check_write_path(&src_meta.location)?;
        if let CompactBackend::Local(dir) = &src_backend {
            policy.check_write_path(&dir.to_string_lossy())?;
            policy.check_write_path(&dir.join("metadata").to_string_lossy())?;
            lock_paths.push(crate::LocalPathPolicy::resolve_path(dir)?);
        }
    }
    if !dst_remote {
        lock_paths.push(crate::LocalPathPolicy::resolve_path(
            &local_path_from_location(dst_location)?,
        )?);
    }
    // Opposite-direction local clones must acquire the two table locks in the same order.
    lock_paths.sort();
    let _locks = lock_paths
        .iter()
        .map(|path| lock_sink_target(path))
        .collect::<exn::Result<Vec<_>, IoError>>()?;
    let pin_source = |dst: &IcebergTableMetadata| {
        if let Some(snapshot) = shared {
            pin_clone_source(
                &src_backend,
                &src_meta,
                snapshot,
                &dst.table_uuid,
                &request.write_origin,
            )?;
        }
        Ok::<_, exn::Exn<IoError>>(())
    };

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
            crate::canonicalize_remote_uri(dst_location)?
                .trim_end_matches('/')
                .to_owned()
        } else {
            path_to_file_uri(&local_path_from_location(dst_location)?)?
        };
        let ClonedMetadataLayout {
            metadata: mut dst_meta,
            spec_id_remap,
        } = build_cloned_metadata_skeleton(ClonedMetadataBuildInput {
            src_meta: &src_meta,
            active_schema: &active_schema,
            active_default_spec_id,
            used_spec_ids: &used_spec_ids,
            existing_dst: existing_meta.as_ref(),
            dst_uri,
            now_ms,
            write_origin: &request.write_origin,
        })?;
        if let CatalogCommit::Rest(rest) = &catalog
            && let Some(uuid) = rest.staged_uuid()
        {
            dst_meta.table_uuid = uuid.to_owned();
        }
        let (target_snapshot_id, cloned_rows, meta_loc) = if dst_remote {
            let store = Arc::new(OpenDalObjectStore::from_uri(
                &dst_meta.location,
                dst_credentials.clone(),
            )?);
            let prev_files = if let Some(ref prev) = existing_meta {
                let dst_backend =
                    CompactBackend::from_location(&dst_meta.location, dst_credentials)?;
                load_prev_destination_files(prev, &dst_backend, None, dst_credentials)?
            } else {
                PrevDestinationFiles::default()
            };
            let mut guard =
                ManifestWriteGuard::remote(store.clone(), RemoteCommitArtifacts::new(store), None);
            let (snap_id, rows) = if src_snap.is_some()
                || existing_meta
                    .as_ref()
                    .and_then(|m| m.current_snapshot_id)
                    .is_some()
            {
                let input = CloneSnapshotInput {
                    src_meta: &src_meta,
                    src_snap: src_snap.as_ref(),
                    data_items: &data_items,
                    delete_items: &delete_items,
                    spec_id_remap: &spec_id_remap,
                    existing_dst: existing_meta.as_ref(),
                    prev_files: &prev_files,
                    next_ver,
                    now_ms,
                };
                let (sid, r) = attach_cloned_snapshot(&mut dst_meta, &input, &mut guard)?;
                (Some(sid), r)
            } else {
                (None, 0)
            };
            let bytes = serialize_iceberg_metadata_json(&dst_meta, prior_log)?;
            pin_source(&dst_meta)?;
            let published = publish_via_catalog_guarded(&catalog, bytes, snap_id, &mut guard)?;
            (snap_id, rows, published)
        } else {
            let dst_dir = local_path_from_location(dst_location)?;
            ensure_directories(&dst_dir, Path::new("data"))?;
            ensure_directories(&dst_dir, Path::new("metadata"))?;
            if next_ver > 1 {
                validate_maintenance_layout(&dst_dir)?;
            }
            let prev_files = if let Some(ref prev) = existing_meta {
                let dst_backend = CompactBackend::Local(dst_dir.clone());
                load_prev_destination_files(prev, &dst_backend, Some(&dst_dir), dst_credentials)?
            } else {
                PrevDestinationFiles::default()
            };
            let mut guard = ManifestWriteGuard::local(&dst_dir);
            let (snap_id, rows) = if src_snap.is_some()
                || existing_meta
                    .as_ref()
                    .and_then(|m| m.current_snapshot_id)
                    .is_some()
            {
                let input = CloneSnapshotInput {
                    src_meta: &src_meta,
                    src_snap: src_snap.as_ref(),
                    data_items: &data_items,
                    delete_items: &delete_items,
                    spec_id_remap: &spec_id_remap,
                    existing_dst: existing_meta.as_ref(),
                    prev_files: &prev_files,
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
            pin_source(&dst_meta)?;
            let published = publish_via_catalog_guarded(&catalog, bytes, snap_id, &mut guard)?;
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
        let existing = if dst_dir.exists() {
            load_local_metadata_checked(&dst_dir, dst_credentials.location_policy(), false)?
                .map(|(ver, path, meta)| {
                    Ok::<_, exn::Exn<IoError>>((ver, path_to_file_uri(&path)?, meta))
                })
                .transpose()?
        } else {
            None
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
        ensure_directories(&dst_dir, Path::new("data"))?;
        ensure_directories(&dst_dir, Path::new("metadata"))?;
        if next_ver > 1 {
            validate_maintenance_layout(&dst_dir)?;
        }
        let dst_uri = path_to_file_uri(&dst_dir)?;
        let ClonedMetadataLayout {
            metadata: mut dst_meta,
            spec_id_remap,
        } = build_cloned_metadata_skeleton(ClonedMetadataBuildInput {
            src_meta: &src_meta,
            active_schema: &active_schema,
            active_default_spec_id,
            used_spec_ids: &used_spec_ids,
            existing_dst: existing_meta.as_ref(),
            dst_uri,
            now_ms,
            write_origin: &request.write_origin,
        })?;
        let prev_files = if let Some(ref prev) = existing_meta {
            let dst_backend = CompactBackend::Local(dst_dir.clone());
            load_prev_destination_files(prev, &dst_backend, Some(&dst_dir), dst_credentials)?
        } else {
            PrevDestinationFiles::default()
        };
        let mut guard = ManifestWriteGuard::local(&dst_dir);
        let (target_snapshot_id, cloned_rows) = if src_snap.is_some()
            || existing_meta
                .as_ref()
                .and_then(|m| m.current_snapshot_id)
                .is_some()
        {
            let input = CloneSnapshotInput {
                src_meta: &src_meta,
                src_snap: src_snap.as_ref(),
                data_items: &data_items,
                delete_items: &delete_items,
                spec_id_remap: &spec_id_remap,
                existing_dst: existing_meta.as_ref(),
                prev_files: &prev_files,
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
        pin_source(&dst_meta)?;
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
    let ClonedMetadataLayout {
        metadata: mut dst_meta,
        spec_id_remap,
    } = build_cloned_metadata_skeleton(ClonedMetadataBuildInput {
        src_meta: &src_meta,
        active_schema: &active_schema,
        active_default_spec_id,
        used_spec_ids: &used_spec_ids,
        existing_dst: existing_meta.as_ref(),
        dst_uri: canonical_dst.trim_end_matches('/').to_owned(),
        now_ms,
        write_origin: &request.write_origin,
    })?;
    let prev_files = if let Some(ref prev) = existing_meta {
        let dst_backend = CompactBackend::from_location(&dst_meta.location, dst_credentials)?;
        load_prev_destination_files(prev, &dst_backend, None, dst_credentials)?
    } else {
        PrevDestinationFiles::default()
    };
    let mut guard = ManifestWriteGuard::remote(
        store.clone(),
        RemoteCommitArtifacts::new(store.clone()),
        None,
    );
    let (target_snapshot_id, cloned_rows) = if src_snap.is_some()
        || existing_meta
            .as_ref()
            .and_then(|m| m.current_snapshot_id)
            .is_some()
    {
        let input = CloneSnapshotInput {
            src_meta: &src_meta,
            src_snap: src_snap.as_ref(),
            data_items: &data_items,
            delete_items: &delete_items,
            spec_id_remap: &spec_id_remap,
            existing_dst: existing_meta.as_ref(),
            prev_files: &prev_files,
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
    pin_source(&dst_meta)?;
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
