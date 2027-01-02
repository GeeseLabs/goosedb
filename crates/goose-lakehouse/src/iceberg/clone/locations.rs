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

//! Location overlap checks, read/write policy checks, URI canonicalization, and source pinning.

use std::path::Path;
use std::path::PathBuf;

use goose_ir::WriteOriginWire;

use crate::IoError;
use crate::LocationPolicy;
use crate::credentials::StorageCredentials;
use crate::iceberg::catalog::CatalogCommit;
use crate::iceberg::compact::Attempt;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::ManifestWriteGuard;
use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::compact::retry_overtaken;
use crate::iceberg::manifest::read_manifest_list_at;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::discover_local_metadata_checked;
use crate::iceberg::metadata::path_to_file_uri;
use crate::iceberg::metadata::resolve_checked_iceberg_location;
use crate::iceberg::metadata::resolve_iceberg_path_with_location;
use crate::iceberg::ownership::check_table_write;
use crate::iceberg::writer::current_timestamp_ms;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::sink::outcome::CommitOutcome;

fn canonicalize_local_for_overlap(path: &Path) -> exn::Result<String, IoError> {
    let abs = crate::absolute_local_path(&path.to_string_lossy())?;
    let mut cur = abs.as_path();
    let mut tail = Vec::new();
    let base = loop {
        if cur.exists() {
            break std::fs::canonicalize(cur).map_err(|e| crate::local_access_error(cur, e))?;
        }
        let Some(name) = cur.file_name() else {
            break cur.to_path_buf();
        };
        tail.push(name.to_os_string());
        let Some(parent) = cur.parent() else {
            break cur.to_path_buf();
        };
        cur = parent;
    };
    let mut resolved = base;
    for part in tail.into_iter().rev() {
        resolved.push(part);
    }
    Ok(resolved.to_string_lossy().trim_end_matches('/').to_owned())
}

fn normalize_location_for_overlap(location: &str) -> exn::Result<String, IoError> {
    if is_remote_uri(location) {
        let canonical = crate::canonicalize_remote_uri(location)?;
        Ok(canonical.trim_end_matches('/').to_owned())
    } else {
        let local = local_path_from_location(location)?;
        canonicalize_local_for_overlap(&local)
    }
}

fn locations_overlap(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    a.strip_prefix(b).is_some_and(|rest| rest.starts_with('/'))
        || b.strip_prefix(a).is_some_and(|rest| rest.starts_with('/'))
}

pub(crate) fn reject_overlapping_locations(src: &str, dst: &str) -> exn::Result<(), IoError> {
    if crate::same_storage_location(src, dst) {
        exn::bail!(IoError::invalid_sql(
            "Cannot clone an Iceberg table onto itself"
        ));
    }
    if is_remote_uri(src) == is_remote_uri(dst) {
        let src_norm = normalize_location_for_overlap(src)?;
        let dst_norm = normalize_location_for_overlap(dst)?;
        if locations_overlap(&src_norm, &dst_norm) {
            exn::bail!(IoError::invalid_sql(
                "Cannot clone an Iceberg table onto itself or an overlapping ancestor/descendant path"
            ));
        }
    }
    Ok(())
}

pub(crate) fn validate_clone_source_read_policy(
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

pub(crate) fn validate_clone_dest_write_policy(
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
        if local
            .symlink_metadata()
            .is_ok_and(|meta| meta.file_type().is_symlink())
        {
            exn::bail!(IoError::access_denied(
                "Destination Iceberg clone location cannot be a symlink"
            ));
        }
        dst_credentials
            .location_policy()
            .check_write_path(&local.to_string_lossy())?;
    }
    Ok(())
}

pub(crate) fn load_local_metadata_checked(
    local_dir: &Path,
    policy: &LocationPolicy,
    allow_file_path: bool,
) -> exn::Result<Option<(u64, PathBuf, IcebergTableMetadata)>, IoError> {
    policy.check_concrete_read_path(&local_dir.to_string_lossy())?;
    if allow_file_path && local_dir.is_file() {
        let meta = IcebergTableMetadata::load_from_file(local_dir)?;
        return Ok(Some((0, local_dir.to_path_buf(), meta)));
    }
    let meta_dir = local_dir.join("metadata");
    if meta_dir.symlink_metadata().is_err() {
        return Ok(None);
    }
    policy.check_concrete_read_path(&meta_dir.to_string_lossy())?;
    let hint_path = meta_dir.join("version-hint.text");
    if hint_path.symlink_metadata().is_ok() {
        policy.check_concrete_read_path(&hint_path.to_string_lossy())?;
    }
    let Some((ver, meta_path)) = discover_local_metadata_checked(&meta_dir, &policy.local)? else {
        return Ok(None);
    };
    policy.check_concrete_read_path(&meta_path.to_string_lossy())?;
    let meta = IcebergTableMetadata::load_from_file(&meta_path)?;
    Ok(Some((ver, meta_path, meta)))
}

pub(crate) fn validate_local_snapshot_manifest_paths(
    src_dir: &Path,
    src_meta: &IcebergTableMetadata,
    snap: &IcebergSnapshot,
    policy: &LocationPolicy,
) -> exn::Result<(), IoError> {
    let ml_resolved = resolve_checked_iceberg_location(
        src_dir,
        Some(&src_meta.location),
        &snap.manifest_list,
        policy,
    )?;
    let mlist = read_manifest_list_at(None, &ml_resolved)?;
    for entry in &mlist {
        let _ = resolve_checked_iceberg_location(
            src_dir,
            Some(&src_meta.location),
            &entry.manifest_path,
            policy,
        )?;
    }
    Ok(())
}

fn canonicalize_cloned_uri(
    src_local_dir: Option<&Path>,
    src_table_location: &str,
    dst_remote: bool,
    raw: &str,
    src_credentials: &StorageCredentials,
    dst_credentials: &StorageCredentials,
) -> exn::Result<String, IoError> {
    let resolved = if let Some(src_dir) = src_local_dir {
        if dst_remote {
            exn::bail!(IoError::access_denied(
                "Remote Iceberg clone cannot reference local source files"
            ));
        }
        let abs = resolve_iceberg_path_with_location(src_dir, Some(src_table_location), raw);
        let abs_str = abs.to_string_lossy();
        src_credentials
            .location_policy()
            .check_concrete_read_path(&abs_str)?;
        dst_credentials
            .location_policy()
            .check_concrete_read_path(&abs_str)?;
        path_to_file_uri(&abs)?
    } else {
        let uri = resolve_checked_iceberg_location(
            Path::new(""),
            Some(src_table_location),
            raw,
            src_credentials.location_policy(),
        )?;
        if dst_remote && !is_remote_uri(&uri) {
            exn::bail!(IoError::access_denied(
                "Remote Iceberg clone cannot reference local source files"
            ));
        }
        dst_credentials
            .location_policy()
            .check_concrete_read_path(&uri)?;
        uri
    };
    Ok(resolved)
}

pub(crate) fn canonicalize_cloned_entries(
    items: Vec<TrackedManifestEntry>,
    src_local_dir: Option<&Path>,
    src_table_location: &str,
    dst_remote: bool,
    src_credentials: &StorageCredentials,
    dst_credentials: &StorageCredentials,
) -> exn::Result<Vec<TrackedManifestEntry>, IoError> {
    let mut out = Vec::with_capacity(items.len());
    for mut item in items {
        item.entry.data_file.file_path = canonicalize_cloned_uri(
            src_local_dir,
            src_table_location,
            dst_remote,
            &item.entry.data_file.file_path,
            src_credentials,
            dst_credentials,
        )?;
        if let Some(ref_fp) = item.entry.data_file.referenced_data_file.take() {
            item.entry.data_file.referenced_data_file = Some(canonicalize_cloned_uri(
                src_local_dir,
                src_table_location,
                dst_remote,
                &ref_fp,
                src_credentials,
                dst_credentials,
            )?);
        }
        out.push(item);
    }
    Ok(out)
}

pub(crate) struct DestinationVersion {
    pub(crate) next_ver: u64,
    pub(crate) prior_log: Option<(i64, String)>,
    pub(crate) existing_meta: Option<IcebergTableMetadata>,
}

pub(crate) fn check_existing_destination(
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

/// Publishes the clone. `guard` deletes the manifests only when the catalog provably did not
/// commit them.
pub(crate) fn publish_via_catalog_guarded(
    catalog: &CatalogCommit,
    bytes: Vec<u8>,
    snapshot_id: Option<i64>,
    guard: &mut ManifestWriteGuard<'_>,
) -> exn::Result<String, IoError> {
    let outcome = catalog.publish_outcome(bytes, snapshot_id);
    if matches!(outcome, CommitOutcome::NotCommitted(_)) {
        return outcome.into_result();
    }
    match guard {
        ManifestWriteGuard::Local { artifacts, .. } => artifacts.paths.clear(),
        ManifestWriteGuard::Remote { io, artifacts, .. } => {
            if matches!(outcome, CommitOutcome::Unknown(_)) {
                io.retain_uncertain_uploads(artifacts.keys.iter().map(String::as_str));
            }
            artifacts.keys.clear();
        }
    }
    outcome.into_result()
}

/// Publish the pin before exposing destination metadata. Replacement preserves destination
/// history, so the previous pin must also survive a failed or ambiguous destination commit.
pub(crate) fn pin_clone_source(
    backend: &CompactBackend,
    source: &IcebergTableMetadata,
    snapshot: &IcebergSnapshot,
    destination_uuid: &str,
    origin: &WriteOriginWire,
) -> exn::Result<(), IoError> {
    let name = format!("goose-clone-{destination_uuid}");
    let id = snapshot.snapshot_id;
    let tag = serde_json::json!({"type": "tag", "snapshot-id": id, "max-ref-age-ms": i64::MAX});
    retry_overtaken(|| {
        let mut head = backend.load_for_write("No source Iceberg table found", origin)?;
        let meta = &mut head.metadata;
        if meta.table_uuid != source.table_uuid
            || !crate::same_storage_location(&meta.location, &source.location)
            || !meta
                .snapshots
                .iter()
                .any(|s| s.snapshot_id == id && s.manifest_list == snapshot.manifest_list)
        {
            exn::bail!(IoError::cas_conflict(
                "Iceberg clone source changed or snapshot expired"
            ));
        }
        let refs = meta
            .extra
            .entry("refs".into())
            .or_insert_with(|| serde_json::json!({}))
            .as_object_mut()
            .ok_or_else(|| IoError::data_corruption("Invalid Iceberg snapshot refs"))?;
        if let Some(old) = refs.get(&name) {
            if old == &tag {
                return Ok(Attempt::Done(()));
            }
            let old_id = old["snapshot-id"]
                .as_i64()
                .filter(|_| old["type"] == "tag")
                .ok_or_else(|| IoError::cas_conflict("Iceberg clone pin name already in use"))?;
            if old_id != id {
                let history = format!("{name}-{old_id}");
                if refs.contains_key(&history) {
                    exn::bail!(IoError::cas_conflict(
                        "Iceberg clone history tag already in use"
                    ));
                }
                refs.insert(history, old.clone());
            }
        }
        let history = format!("{name}-{id}");
        if refs.get(&history) == Some(&tag) {
            refs.remove(&history);
        }
        refs.insert(name.clone(), tag.clone());
        meta.last_updated_ms = current_timestamp_ms().max(head.prev_meta_ts);
        let next = head
            .prev_ver
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Iceberg metadata version overflow"))?;
        let guard = match backend {
            CompactBackend::Local(dir) => ManifestWriteGuard::local(dir),
            CompactBackend::Remote { io, store, .. } => ManifestWriteGuard::remote_in(
                std::sync::Arc::clone(io),
                store.clone(),
                RemoteCommitArtifacts::new(store.clone()),
                head.catalog_base,
            ),
        };
        guard.commit_metadata(
            meta,
            next,
            Some((head.prev_meta_ts, head.prev_meta_uri)),
            origin,
        )
    })
}
