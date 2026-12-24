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

//! Durable local artifacts and atomic publication of metadata files, locally and remotely.

use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::time::UNIX_EPOCH;

use crate::child_uri;
use crate::error::IoError;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::discover_local_metadata;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::redact_uri;
use crate::sink::new_run_id;

#[derive(Default)]
pub struct CommitArtifacts {
    pub paths: Vec<PathBuf>,
}

impl CommitArtifacts {
    /// Flushes every artifact and its directory entry to stable storage, so metadata
    /// published afterwards never references a file a crash could lose.
    ///
    /// Artifacts under `table_dir` may sit in directories created by this commit
    /// (`data/snap-*/k=v/`), so every directory between an artifact and `table_dir`
    /// is synced as well: each sync persists the entry of the level below it.
    pub fn sync(&self, table_dir: &Path) -> exn::Result<(), IoError> {
        let mut dirs = HashSet::new();
        for path in &self.paths {
            crate::local_io::sync_file(path).map_err(|e| crate::local_access_error(path, e))?;
            let mut entry = path.as_path();
            while let Some(dir) = entry.parent().filter(|p| !p.as_os_str().is_empty()) {
                if !dirs.insert(dir) {
                    break;
                }
                crate::local_io::sync_parent_dir(entry)
                    .map_err(|e| crate::local_access_error(dir, e))?;
                if dir == table_dir || !dir.starts_with(table_dir) {
                    break;
                }
                entry = dir;
            }
        }
        Ok(())
    }
}

impl Drop for CommitArtifacts {
    fn drop(&mut self) {
        for path in self.paths.iter().rev() {
            let _ = std::fs::remove_file(path);
        }
    }
}

pub fn load_existing_metadata_version(
    table_dir: &Path,
) -> exn::Result<Option<(u64, PathBuf, IcebergTableMetadata)>, IoError> {
    let meta_dir = table_dir.join("metadata");
    let Some((ver, path)) = discover_local_metadata(&meta_dir)? else {
        return Ok(None);
    };
    let meta = IcebergTableMetadata::load_from_file(&path)?;
    Ok(Some((ver, path, meta)))
}

/// Only called when creating metadata. Existing table orders survive later writes.
pub(super) fn set_new_sort_order(
    metadata: &mut IcebergTableMetadata,
    keys: &[goose_ir::SinkSortField],
) -> exn::Result<(), IoError> {
    if keys.is_empty() {
        return Ok(());
    }
    let schema = metadata.current_schema()?;
    let mut fields = Vec::with_capacity(keys.len());
    for key in keys {
        let field = schema
            .fields
            .iter()
            .find(|f| f.name == key.name)
            .ok_or_else(|| {
                IoError::invalid_sql(format!("Unknown Iceberg sort column '{}'", key.name))
            })?;
        fields.push(serde_json::json!({
            "source-id": field.id,
            "transform": "identity",
            "direction": if key.asc {"asc"} else {"desc"},
            "null-order": if key.nulls_first {"nulls-first"} else {"nulls-last"},
        }));
    }
    let mut orders = metadata
        .extra
        .get("sort-orders")
        .and_then(serde_json::Value::as_array)
        .cloned()
        .unwrap_or_else(|| vec![serde_json::json!({"order-id": 0, "fields": []})]);
    orders.push(serde_json::json!({"order-id":1,"fields":fields}));
    metadata
        .extra
        .insert("sort-orders".into(), serde_json::Value::Array(orders));
    metadata
        .extra
        .insert("default-sort-order-id".into(), serde_json::json!(1));
    Ok(())
}

pub(crate) fn serialize_iceberg_metadata_json(
    metadata: &IcebergTableMetadata,
    prior_meta_log: Option<(i64, String)>,
) -> exn::Result<Vec<u8>, IoError> {
    let mut json = serde_json::to_value(metadata)
        .map_err(|e| IoError::data_corruption(format!("Cannot serialize Iceberg metadata: {e}")))?;
    let fields = json
        .as_object_mut()
        .expect("Iceberg metadata serializes as an object");
    fields
        .entry("sort-orders")
        .or_insert_with(|| serde_json::json!([{"order-id": 0, "fields": []}]));
    fields
        .entry("default-sort-order-id")
        .or_insert_with(|| serde_json::json!(0));
    fields
        .entry("statistics")
        .or_insert_with(|| serde_json::json!([]));
    fields
        .entry("partition-statistics")
        .or_insert_with(|| serde_json::json!([]));
    let last_partition_id = metadata.last_partition_id()?;
    fields.insert(
        "last-partition-id".into(),
        serde_json::json!(last_partition_id),
    );

    let refs_obj = fields
        .entry("refs")
        .or_insert_with(|| serde_json::json!({}));
    if let Some(id) = metadata.current_snapshot_id.filter(|id| *id >= 0) {
        if let Some(refs_map) = refs_obj.as_object_mut() {
            let main_entry = refs_map
                .entry("main")
                .or_insert_with(|| serde_json::json!({"snapshot-id": id, "type": "branch"}));
            if let Some(main_map) = main_entry.as_object_mut() {
                main_map.insert("snapshot-id".into(), serde_json::json!(id));
                main_map
                    .entry("type")
                    .or_insert_with(|| serde_json::json!("branch"));
            }
        }
        let snap_log = fields
            .entry("snapshot-log")
            .or_insert_with(|| serde_json::json!([]));
        if let Some(arr) = snap_log.as_array_mut() {
            let already_tail = arr
                .last()
                .and_then(|v| v.get("snapshot-id"))
                .and_then(serde_json::Value::as_i64)
                == Some(id);
            if !already_tail {
                arr.push(serde_json::json!({
                    "timestamp-ms": metadata.last_updated_ms,
                    "snapshot-id": id,
                }));
            }
        }
    } else {
        if let Some(refs) = refs_obj.as_object_mut() {
            refs.remove("main");
        }
        fields
            .entry("snapshot-log")
            .or_insert_with(|| serde_json::json!([]));
    }

    let meta_log = fields
        .entry("metadata-log")
        .or_insert_with(|| serde_json::json!([]));
    if let Some(arr) = meta_log.as_array_mut() {
        if let Some((prev_ts, prev_uri)) = prior_meta_log {
            arr.push(serde_json::json!({
                "timestamp-ms": prev_ts,
                "metadata-file": prev_uri,
            }));
        }
        const DEFAULT_PREVIOUS_VERSIONS_MAX: usize = 100;
        let max_entries = metadata
            .properties
            .get("write.metadata.previous-versions-max")
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(DEFAULT_PREVIOUS_VERSIONS_MAX);
        if arr.len() > max_entries {
            let excess = arr.len() - max_entries;
            arr.drain(..excess);
        }
    }

    serde_json::to_vec_pretty(&json).map_err(|e| {
        exn::Exn::new(IoError::data_corruption(format!(
            "Failed to serialize metadata: {e}"
        )))
    })
}

pub fn write_metadata_and_hint(
    meta_dir: &Path,
    version: u64,
    metadata: &IcebergTableMetadata,
    prior_meta_log: Option<(i64, String)>,
) -> exn::Result<(), IoError> {
    let meta_json = serialize_iceberg_metadata_json(metadata, prior_meta_log)?;
    let meta_path = meta_dir.join(format!("v{version}.metadata.json"));
    let run = new_run_id();
    let meta_tmp = meta_dir.join(format!(".metadata-{run}.tmp"));
    let hint_path = meta_dir.join("version-hint.text");
    let hint_tmp = meta_dir.join(format!(".version-hint-{run}.tmp"));
    let _pending = CommitArtifacts {
        paths: vec![meta_tmp.clone(), hint_tmp.clone()],
    };
    crate::local_io::AdmittedFile::write_file(&meta_tmp, meta_json)
        .map_err(|e| IoError::internal(format!("Failed to write {}: {e}", meta_tmp.display())))?;
    crate::local_io::AdmittedFile::write_file(&hint_tmp, version.to_string())
        .map_err(|e| IoError::internal(format!("Failed to write {}: {e}", hint_tmp.display())))?;
    // Make the staged entries durable before the link and rename publish them.
    crate::local_io::sync_parent_dir(&meta_tmp)
        .map_err(|e| crate::local_access_error(&meta_tmp, e))?;
    let device = crate::local_io::Device::for_parent(&meta_path)
        .map_err(|e| crate::local_access_error(&meta_path, e))?;
    let _publish = device.acquire(0)?;
    std::fs::hard_link(&meta_tmp, &meta_path).map_err(|e| {
        IoError::internal(format!("Failed to publish {}: {e}", meta_path.display()))
    })?;
    // Readers discover numbered metadata directly. The link committed the snapshot.
    let _ = std::fs::rename(&hint_tmp, &hint_path);
    // Persist the new metadata entry and hint. The commit is already visible here, so a failed
    // directory sync is not reported: callers would otherwise delete the files it references.
    // Every referenced file is durable, so a crash can at worst roll back to the prior version.
    let _ = crate::local_io::sync_parent_dir(&hint_path);
    Ok(())
}

pub fn move_file(src: &Path, dst: &Path) -> exn::Result<(), IoError> {
    let device =
        crate::local_io::Device::for_parent(dst).map_err(|e| crate::local_access_error(dst, e))?;
    let _publish = device.acquire(0)?;
    std::fs::rename(src, dst).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to move {} to {}: {e}",
            src.display(),
            dst.display()
        )))
    })
}

pub(crate) fn current_timestamp_ms() -> i64 {
    goose_ir::GlobalContext::current()
        .now_system_time()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(1_700_000_000_000)
}

/// Outcome of publishing table metadata, as confirmed by reading it back when the response
/// alone does not settle it.
pub(crate) enum RemoteMetadataPublish {
    Committed,
    DefiniteConflict(exn::Exn<IoError>),
    DefiniteNotCommitted(exn::Exn<IoError>),
    Ambiguous(exn::Exn<IoError>),
}

pub(super) fn publish_remote_metadata_cas(
    store: &OpenDalObjectStore,
    meta_uri: &str,
    meta_bytes: Vec<u8>,
) -> RemoteMetadataPublish {
    let meta_bytes = bytes::Bytes::from(meta_bytes);
    let write_res = {
        let store = store.clone();
        let meta_uri = meta_uri.to_owned();
        let meta_bytes = meta_bytes.clone();
        crate::run_io(async move { store.write_if_not_exists(&meta_uri, meta_bytes).await })
    };
    let Err(error) = write_res else {
        return RemoteMetadataPublish::Committed;
    };

    let read_res = {
        let store = store.clone();
        let meta_uri = meta_uri.to_owned();
        crate::object_store::run_cleanup_io(async move { store.read_all(&meta_uri).await })
    };
    match read_res {
        Ok(current) if current == meta_bytes => RemoteMetadataPublish::Committed,
        Ok(_) => {
            let error = if error.code == goose_ir::ErrorCode::CasConflict {
                error
            } else {
                error.raise(IoError::cas_conflict(format!(
                    "Iceberg metadata was published by another writer at '{}'",
                    redact_uri(meta_uri),
                )))
            };
            RemoteMetadataPublish::DefiniteConflict(error)
        }
        Err(read_error)
            if read_error.code == goose_ir::ErrorCode::TableNotFound
                && is_definite_publish_rejection(error.code) =>
        {
            RemoteMetadataPublish::DefiniteNotCommitted(error)
        }
        Err(read_error) => {
            log::warn!(
                "Could not verify Iceberg metadata at '{}' after a failed publish ({}); retaining uploaded files",
                redact_uri(meta_uri),
                read_error.code,
            );
            RemoteMetadataPublish::Ambiguous(error)
        }
    }
}

pub(crate) fn is_definite_publish_rejection(code: goose_ir::ErrorCode) -> bool {
    // A missing read-back proves absence after a definitive rejection. After a timeout
    // or transport fault, the request can still reach the origin after that read.
    matches!(
        code,
        goose_ir::ErrorCode::CasConflict
            | goose_ir::ErrorCode::AccessDenied
            | goose_ir::ErrorCode::AuthRequired
            | goose_ir::ErrorCode::Expired
            | goose_ir::ErrorCode::InvalidSql
            | goose_ir::ErrorCode::TableNotFound
    )
}

pub(super) fn write_remote_version_hint(
    store: &OpenDalObjectStore,
    publish_root: &str,
    version: u64,
) {
    let hint_uri = child_uri(publish_root, "metadata/version-hint.text");
    let store = store.clone();
    let payload = version.to_string().into_bytes();
    let _ = crate::run_io(async move { store.write_all(&hint_uri, payload).await });
}

pub(crate) fn write_remote_metadata_and_hint(
    store: &OpenDalObjectStore,
    publish_root: &str,
    metadata: &IcebergTableMetadata,
    version: u64,
    prior_meta_log: Option<(i64, String)>,
    mut artifacts: Option<&mut RemoteCommitArtifacts>,
) -> exn::Result<String, IoError> {
    let meta_bytes = serialize_iceberg_metadata_json(metadata, prior_meta_log)?;
    let meta_uri = child_uri(publish_root, &format!("metadata/v{version}.metadata.json"));
    let keys = artifacts
        .as_mut()
        .map(|guard| std::mem::take(&mut guard.keys));
    match publish_remote_metadata_cas(store, &meta_uri, meta_bytes) {
        RemoteMetadataPublish::Committed => {}
        RemoteMetadataPublish::DefiniteConflict(error)
        | RemoteMetadataPublish::DefiniteNotCommitted(error) => {
            if let Some((guard, keys)) = artifacts.zip(keys) {
                guard.keys = keys;
            }
            return Err(error);
        }
        RemoteMetadataPublish::Ambiguous(error) => {
            crate::IoGlobalContext::current()
                .retain_uncertain_uploads(keys.iter().flatten().map(String::as_str));
            let snapshot_note = metadata
                .current_snapshot_id
                .map_or_else(String::new, |id| format!(" for snapshot_id={id}"));
            let detail = error.message.clone();
            return Err(error.raise(IoError::commit_unknown(format!(
                "Iceberg commit outcome unknown{snapshot_note} at '{}': {detail}",
                redact_uri(&meta_uri)
            ))));
        }
    }
    write_remote_version_hint(store, publish_root, version);
    Ok(meta_uri)
}

pub(super) fn local_file_len(path: &Path) -> exn::Result<i64, IoError> {
    Ok(std::fs::metadata(path)
        .map_err(|e| IoError::internal(format!("Failed to stat {}: {e}", path.display())))?
        .len() as i64)
}
