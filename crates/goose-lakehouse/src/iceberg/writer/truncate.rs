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

//! O(1) metadata-only empty overwrite snapshot commits for `TRUNCATE TABLE`.

use std::path::Path;
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::SinkOptions;

use crate::IoError;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::iceberg::catalog::CatalogCommit;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::metadata::path_to_file_uri;
use crate::iceberg::rest_table::MAX_COMMIT_ATTEMPTS;
use crate::iceberg::rest_table::commit_backoff;
use crate::iceberg::writer::IcebergCommitMode;
use crate::iceberg::writer::IcebergCommitResult;
use crate::iceberg::writer::IcebergTableWriter;
use crate::iceberg::writer::allocate_snapshot_id;
use crate::iceberg::writer::prepare::PreparedCommitState;
use crate::iceberg::writer::prepare::SnapshotTotals;
use crate::iceberg::writer::prepare::check_write_origin;
use crate::iceberg::writer::prepare::find_idempotent_snapshot;
use crate::iceberg::writer::prepare::idempotent_commit_result;
use crate::iceberg::writer::prepare::upgrade_table_format;
use crate::iceberg::writer::prepare::validate_expected_snapshot_id;
use crate::iceberg::writer::publish::CommitArtifacts;
use crate::iceberg::writer::publish::current_timestamp_ms;
use crate::iceberg::writer::publish::current_timestamp_ms_for_host;
use crate::iceberg::writer::publish::load_existing_metadata_version;
use crate::iceberg::writer::publish::serialize_iceberg_metadata_json;
use crate::iceberg::writer::publish::write_metadata_and_hint;
use crate::iceberg::writer::publish::write_remote_metadata_and_hint_in;
use crate::iceberg::writer::snapshot::build_snapshot_artifacts;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::sink::ensure_directories;
use crate::sink::lock::new_run_id_for_host;
use crate::sink::lock_sink_target;
use crate::sink::new_run_id;
use crate::sink::outcome::CommitOutcome;

impl IcebergTableWriter {
    /// Commits an O(1) metadata-only empty overwrite snapshot against an existing Iceberg table,
    /// preserving its exact schema, partition spec, sort order, and properties while enforcing
    /// `WriteOrigin` governance.
    pub fn truncate_table(
        location: &str,
        options: &SinkOptions,
        credentials: &StorageCredentials,
    ) -> exn::Result<IcebergCommitResult, IoError> {
        let missing = || IoError::table_not_found("The Iceberg table to truncate does not exist");
        let (host, io) = crate::object_store::default_host_and_io();

        if let Some(target) = &options.iceberg_catalog {
            let store_uri = if is_remote_uri(location) {
                location.trim_end_matches('/').to_owned()
            } else {
                path_to_file_uri(&local_path_from_location(location)?)?
            };
            let store = Arc::new(OpenDalObjectStore::from_uri_for_host(
                Arc::clone(&host),
                &store_uri,
                credentials.clone(),
            )?);
            let mut commit = CatalogCommit::open_altered(target, location, credentials)?
                .with_write_origin(&options.write_origin);
            let mut retry_id = None;
            for attempt in 0..MAX_COMMIT_ATTEMPTS {
                let (version, prev_uri, prev_meta) = commit.existing()?.ok_or_else(missing)?;
                if let Some(replayed) =
                    check_idempotent_truncate(version, &prev_meta, &store_uri, options)?
                {
                    return Ok(replayed);
                }
                let now_ms = current_timestamp_ms_for_host(&host);
                let state = prepare_truncate_state(
                    (version, prev_uri, prev_meta),
                    retry_id,
                    &store_uri,
                    false,
                    options,
                    now_ms,
                )?;
                let prior_log = state.prior_meta_log_entry.clone();
                let meta_loc = state.metadata.location.clone();
                let attempt_id = new_run_id_for_host(&host);
                let commit_summary_props = options.effective_commit_properties();
                let mut attempt_artifacts = RemoteCommitArtifacts::new(Arc::clone(&store));
                let (metadata, result) = build_snapshot_artifacts(
                    state,
                    &attempt_id,
                    Vec::new(),
                    Vec::new(),
                    &commit_summary_props,
                    |rel, bytes| {
                        write_remote_blob(&store, &meta_loc, rel, bytes, &mut attempt_artifacts)
                    },
                )?;
                let meta_bytes = serialize_iceberg_metadata_json(&metadata, prior_log)?;
                let attempts = std::mem::take(&mut attempt_artifacts.keys);
                match commit.publish_outcome(meta_bytes, Some(result.snapshot_id)) {
                    CommitOutcome::Committed(_) => return Ok(result),
                    CommitOutcome::NotCommitted(err)
                        if err.code == ErrorCode::CasConflict
                            && attempt + 1 < MAX_COMMIT_ATTEMPTS =>
                    {
                        attempt_artifacts.keys = attempts;
                        drop(attempt_artifacts);
                        commit_backoff(attempt)?;
                        commit.reload_altered()?;
                        retry_id = Some(result.snapshot_id);
                    }
                    CommitOutcome::NotCommitted(err) => {
                        attempt_artifacts.keys = attempts;
                        return Err(err);
                    }
                    CommitOutcome::Unknown(err) => {
                        io.retain_uncertain_uploads(attempts.iter().map(String::as_str));
                        return Err(err);
                    }
                }
            }
            unreachable!("final attempt returns outcome");
        }

        if !is_remote_uri(location) {
            let table_dir = local_path_from_location(location)?;
            let _lock = lock_sink_target(&table_dir)?;
            let (version, path, prev_meta) =
                load_existing_metadata_version(&table_dir)?.ok_or_else(missing)?;
            let table_uri = path_to_file_uri(&table_dir)?;
            if let Some(replayed) =
                check_idempotent_truncate(version, &prev_meta, &table_uri, options)?
            {
                return Ok(replayed);
            }
            let prev_uri = path_to_file_uri(&path)?;
            let now_ms = current_timestamp_ms();
            let state = prepare_truncate_state(
                (version, prev_uri, prev_meta),
                None,
                &table_uri,
                true,
                options,
                now_ms,
            )?;
            ensure_directories(&table_dir, Path::new("metadata"))?;
            let prior_log = state.prior_meta_log_entry.clone();
            let next_ver = state.next_version;
            let commit_id = new_run_id();
            let commit_summary_props = options.effective_commit_properties();
            let mut artifacts = CommitArtifacts::default();
            let (metadata, result) = build_snapshot_artifacts(
                state,
                &commit_id,
                Vec::new(),
                Vec::new(),
                &commit_summary_props,
                |rel, bytes| {
                    let abs = table_dir.join(rel);
                    if let Some(parent) = abs.parent() {
                        std::fs::create_dir_all(parent).map_err(|e| {
                            IoError::data_corruption(format!(
                                "Failed to create {}: {e}",
                                parent.display()
                            ))
                        })?;
                    }
                    artifacts.paths.push(abs.clone());
                    let len = bytes.len() as i64;
                    crate::local_io::AdmittedFile::write_file(&abs, bytes).map_err(|e| {
                        exn::Exn::new(IoError::data_corruption(format!(
                            "Failed to write {}: {e}",
                            abs.display()
                        )))
                    })?;
                    Ok(len)
                },
            )?;
            artifacts.sync(&table_dir)?;
            write_metadata_and_hint(&table_dir.join("metadata"), next_ver, &metadata, prior_log)?;
            artifacts.paths.clear();
            return Ok(result);
        }

        let base_uri = location.trim_end_matches('/');
        let store = Arc::new(OpenDalObjectStore::from_uri_for_host(
            Arc::clone(&host),
            base_uri,
            credentials.clone(),
        )?);
        let mut retry_id = None;
        for attempt in 0..MAX_COMMIT_ATTEMPTS {
            let (version, prev_uri, prev_meta) =
                find_latest_metadata_location_in_store(&store, base_uri)?.ok_or_else(missing)?;
            if let Some(replayed) =
                check_idempotent_truncate(version, &prev_meta, base_uri, options)?
            {
                return Ok(replayed);
            }
            let now_ms = current_timestamp_ms_for_host(&host);
            let state = prepare_truncate_state(
                (version, prev_uri, prev_meta),
                retry_id,
                base_uri,
                false,
                options,
                now_ms,
            )?;
            let prior_log = state.prior_meta_log_entry.clone();
            let next_ver = state.next_version;
            let meta_loc = state.metadata.location.clone();
            let attempt_id = new_run_id_for_host(&host);
            let commit_summary_props = options.effective_commit_properties();
            let mut attempt_artifacts = RemoteCommitArtifacts::new(Arc::clone(&store));
            let (metadata, result) = build_snapshot_artifacts(
                state,
                &attempt_id,
                Vec::new(),
                Vec::new(),
                &commit_summary_props,
                |rel, bytes| {
                    write_remote_blob(&store, &meta_loc, rel, bytes, &mut attempt_artifacts)
                },
            )?;
            match write_remote_metadata_and_hint_in(
                &io,
                &store,
                &meta_loc,
                &metadata,
                next_ver,
                prior_log,
                Some(&mut attempt_artifacts),
            ) {
                Ok(_) => return Ok(result),
                Err(err)
                    if err.code == ErrorCode::CasConflict && attempt + 1 < MAX_COMMIT_ATTEMPTS =>
                {
                    drop(attempt_artifacts);
                    commit_backoff(attempt)?;
                    retry_id = Some(result.snapshot_id);
                }
                Err(err) => return Err(err),
            }
        }
        unreachable!("final attempt returns outcome")
    }
}

fn check_idempotent_truncate(
    version: u64,
    prev_meta: &IcebergTableMetadata,
    table_uri: &str,
    options: &SinkOptions,
) -> exn::Result<Option<IcebergCommitResult>, IoError> {
    let Some(idempotency_key) = options.idempotency_key() else {
        return Ok(None);
    };
    check_write_origin(Some(prev_meta), table_uri, options)?;
    Ok(find_idempotent_snapshot(prev_meta, idempotency_key)
        .map(|snap| idempotent_commit_result(version, prev_meta, snap)))
}

fn prepare_truncate_state(
    (version_floor, prev_meta_uri, prev_meta): (u64, String, IcebergTableMetadata),
    retry_id: Option<i64>,
    table_uri: &str,
    force_file_uri_location: bool,
    options: &SinkOptions,
    now_ms: i64,
) -> exn::Result<PreparedCommitState, IoError> {
    check_write_origin(Some(&prev_meta), table_uri, options)?;
    validate_expected_snapshot_id(Some(&prev_meta), options.expected_version)?;
    let next_snapshot_id = allocate_snapshot_id(Some(&prev_meta), retry_id)?;
    let active_schema = prev_meta.current_schema()?.clone();
    let active_part_spec = prev_meta.active_partition_spec()?.cloned();
    let next_seq = prev_meta
        .last_sequence_number
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg sequence number overflow"))?;
    let next_version = version_floor
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg metadata version overflow"))?;
    let parent_snapshot_id = prev_meta.current_snapshot_id.filter(|&id| id >= 0);
    let prev_meta_ts = prev_meta.last_updated_ms;
    let mut updated = prev_meta;
    if force_file_uri_location && !updated.location.starts_with("file://") {
        updated.location = table_uri.to_owned();
    }
    let effective_format_version = upgrade_table_format(&mut updated, 2);
    Ok(PreparedCommitState {
        metadata: updated,
        mode: IcebergCommitMode::Overwrite,
        now_ms: prev_meta_ts.max(now_ms),
        effective_format_version,
        next_version,
        next_snapshot_id,
        next_seq,
        parent_snapshot_id,
        active_schema,
        active_part_spec,
        existing_entries: Vec::new(),
        prior_manifests: Vec::new(),
        prior_meta_log_entry: Some((prev_meta_ts, prev_meta_uri)),
        prior_totals: SnapshotTotals::EMPTY,
    })
}

fn write_remote_blob(
    store: &Arc<OpenDalObjectStore>,
    meta_loc: &str,
    rel: &str,
    bytes: Vec<u8>,
    artifacts: &mut RemoteCommitArtifacts,
) -> exn::Result<i64, IoError> {
    let uri = child_uri(meta_loc, rel);
    let len = bytes.len() as i64;
    artifacts.push(uri.clone());
    let store = Arc::clone(store);
    let host = Arc::clone(&store.host);
    crate::object_store::run_io_on(&host, async move { store.write_all(&uri, bytes).await })?;
    Ok(len)
}
