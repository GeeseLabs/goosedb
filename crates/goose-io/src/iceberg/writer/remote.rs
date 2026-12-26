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

//! Commits of staged Parquet files to a table location. Local paths take the local commit;
//! object-storage tables publish metadata with a conditional write and bounded retries.

use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::Schema;
use goose_ir::SinkOptions;

use super::IcebergCommitMode;
use super::IcebergCommitResult;
use super::IcebergStagedFile;
use super::IcebergTableWriter;
use super::commit::validate_claimed_row_count;
use super::commit::validate_distinct_staged_files;
use super::commit::validate_format_version;
use super::prepare::CommitStorageTarget;
use super::prepare::CommitWriteSpec;
use super::prepare::prepare_commit_state;
use super::publish::RemoteMetadataPublish;
use super::publish::current_timestamp_ms;
use super::publish::publish_remote_metadata_cas;
use super::publish::serialize_iceberg_metadata_json;
use super::publish::write_remote_version_hint;
use super::snapshot::PreparedStagedEntry;
use super::snapshot::build_snapshot_artifacts;
use super::stats::compute_data_file_stats;
use super::stats::validate_precomputed_footer_stats;
use crate::IoError;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::iceberg::catalog::CatalogCommit;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::rest_table::MAX_COMMIT_ATTEMPTS;
use crate::iceberg::rest_table::commit_backoff;
use crate::iceberg::s3_cas_catalog::ConflictOutcome;
use crate::object_store::ObjectStore;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::opendal_store::redact_uri;
use crate::sink::SinkWriteMode;
use crate::sink::lock_sink_target;
use crate::sink::new_run_id;

/// Maximum optimistic CAS retry attempts for concurrent remote Iceberg `Append` commits.
const MAX_REMOTE_CAS_ATTEMPTS: usize = 3;

impl IcebergTableWriter {
    /// Atomically commits staged local Parquet files to a local path OR remote object-storage
    /// Iceberg location (`s3://`, `gs://`, `az://`).
    ///
    /// For remote URIs, Parquet data files, Avro manifests, and the manifest list are uploaded via
    /// `OpenDalObjectStore::write_all`, and `metadata/v{next}.metadata.json` is published
    /// atomically via `OpenDalObjectStore::write_if_not_exists`. On `Append`, bounded optimistic
    /// CAS retries handle concurrent writers (`<= 3` attempts without a catalog, `<= 5` with
    /// one); uncommitted remote objects are cleaned up on failure.
    pub fn commit_parquet_files_location(
        location: &str,
        schema: &Schema,
        partition_by: &[String],
        staged_files: &[IcebergStagedFile],
        write_mode: SinkWriteMode,
        requested_format_version: u8,
        credentials: &StorageCredentials,
    ) -> exn::Result<IcebergCommitResult, IoError> {
        Self::commit_parquet_files_location_with_options(
            location,
            schema,
            partition_by,
            staged_files,
            write_mode,
            &SinkOptions::default().with_format_version(requested_format_version),
            credentials,
        )
    }

    /// Atomically commits staged data files to a local path or remote object-storage Iceberg
    /// location with full [`SinkOptions`] (including optimistic CAS
    /// `iceberg_expected_snapshot` and custom `iceberg_summary_properties`).
    pub fn commit_parquet_files_location_with_options(
        location: &str,
        schema: &Schema,
        partition_by: &[String],
        staged_files: &[IcebergStagedFile],
        write_mode: SinkWriteMode,
        options: &SinkOptions,
        credentials: &StorageCredentials,
    ) -> exn::Result<IcebergCommitResult, IoError> {
        if !is_remote_uri(location) {
            let table_dir = local_path_from_location(location)?;
            let _lock = lock_sink_target(&table_dir)?;
            return Self::commit_parquet_files_locked(
                &table_dir,
                schema,
                partition_by,
                staged_files,
                write_mode,
                options,
                credentials,
            );
        }

        Self::commit_uploaded_files(
            location,
            schema,
            partition_by,
            staged_files,
            write_mode,
            options,
            credentials,
        )
    }

    /// Commits staged files through the object store at `location`: a remote table, or a
    /// table of a REST catalog on any storage.
    pub(super) fn commit_uploaded_files(
        location: &str,
        schema: &Schema,
        partition_by: &[String],
        staged_files: &[IcebergStagedFile],
        write_mode: SinkWriteMode,
        options: &SinkOptions,
        credentials: &StorageCredentials,
    ) -> exn::Result<IcebergCommitResult, IoError> {
        let (mode, error_if_exists) = commit_mode(write_mode);
        validate_format_version(options.effective_iceberg_format_version())?;
        let staged_fallback_fmt = staged_files
            .first()
            .map(|f| crate::iceberg::metadata::IcebergDataFormat::of_path(&f.relative_name));
        let deferred_remote_format_check = if options
            .format_options
            .contains_key(crate::iceberg::metadata::WRITE_FORMAT_DEFAULT)
            || staged_fallback_fmt.is_some()
        {
            crate::iceberg::metadata::validate_iceberg_write_options(
                options,
                schema,
                staged_fallback_fmt,
            )?;
            None
        } else {
            // Validate before touching the remote store: only defer when Parquet rejects an option
            // that `.goose` accepts (e.g. a `.goose`-only encoding on an existing `.goose` table).
            match crate::iceberg::metadata::validate_iceberg_write_options(
                options,
                schema,
                Some(crate::iceberg::metadata::IcebergDataFormat::Parquet),
            ) {
                Ok(()) => None,
                Err(pq_err) => {
                    if crate::iceberg::metadata::validate_iceberg_write_options(
                        options,
                        schema,
                        Some(crate::iceberg::metadata::IcebergDataFormat::Goose),
                    )
                    .is_err()
                    {
                        return Err(pq_err);
                    }
                    Some(pq_err)
                }
            }
        };
        validate_distinct_staged_files(staged_files)?;

        if staged_files
            .iter()
            .any(|file| file.remote_uri.is_some() && file.precomputed_stats.is_none())
        {
            exn::bail!(IoError::internal(
                "Remote Iceberg worker file is missing precomputed footer statistics"
            ));
        }

        let base_uri = location.trim_end_matches('/').to_owned();
        let store = Arc::new(OpenDalObjectStore::from_uri(
            &base_uri,
            credentials.clone(),
        )?);
        let obj_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;

        let worker_uris = || {
            staged_files
                .iter()
                .filter_map(|file| file.remote_uri.as_deref())
        };
        // An append adds rows to whatever the table holds. Other writes replace the state
        // their statement was bound to.
        let rebase =
            mode == IcebergCommitMode::Append && options.iceberg_expected_snapshot.is_unchecked();
        let mut catalog = options
            .iceberg_catalog
            .as_deref()
            .map(|target| {
                CatalogCommit::open_with(target, &base_uri, credentials, rebase)
                    .map(|catalog| catalog.with_write_origin(&options.write_origin))
            })
            .transpose()?;
        if let Some(pq_err) = deferred_remote_format_check {
            let existing_fmt = match &catalog {
                Some(cat) => cat
                    .existing()?
                    .map(|(_, _, meta)| meta.write_data_format())
                    .transpose()?,
                None => find_latest_metadata_location_in_store(&store, &base_uri)?
                    .map(|(_, _, meta)| meta.write_data_format())
                    .transpose()?,
            };
            if existing_fmt != Some(crate::iceberg::metadata::IcebergDataFormat::Goose) {
                return Err(pq_err);
            }
        }
        if catalog.is_none()
            && error_if_exists
            && find_latest_metadata_location_in_store(&store, &base_uri)?.is_some()
        {
            // A replay can refer to worker files that the existing table already publishes.
            crate::IoGlobalContext::current().retain_uncertain_uploads(worker_uris());
            return Err(exn::Exn::new(IoError::cas_conflict(format!(
                "Iceberg table already exists at '{}'",
                redact_uri(&base_uri)
            ))));
        }

        let mut uploaded_data_artifacts = RemoteCommitArtifacts::new(Arc::clone(&store));
        let mut uploaded = None;
        let max_attempts = match &catalog {
            None if rebase => MAX_REMOTE_CAS_ATTEMPTS,
            Some(_) if rebase => MAX_COMMIT_ATTEMPTS,
            _ => 1,
        };

        let mut retry_id = None;
        for attempt in 0..max_attempts {
            let mut attempt_artifacts = RemoteCommitArtifacts::new(Arc::clone(&store));
            // Create-only commits use the absent state validated before adoption. The
            // conditional write still rejects a concurrent creator of version 1.
            let existing = if let Some(catalog) = &catalog {
                catalog.existing()?
            } else if error_if_exists {
                None
            } else {
                find_latest_metadata_location_in_store(&store, &base_uri)?
            };
            let now_ms = current_timestamp_ms();
            let state = prepare_commit_state(
                existing,
                retry_id,
                CommitStorageTarget {
                    store: Some(&obj_store),
                    table_dir: Path::new(""),
                    table_uri: &base_uri,
                    force_file_uri_location: false,
                },
                CommitWriteSpec {
                    schema,
                    partition_by,
                    mode,
                    options,
                    now_ms,
                },
            )
            .inspect_err(|_| {
                if options.iceberg_expected_snapshot.is_checked() {
                    crate::IoGlobalContext::current().retain_uncertain_uploads(worker_uris());
                }
            })?;

            // Adopt worker files only after checking ownership and the base snapshot.
            // A stale replay may refer to already published objects. Reuse uploads on retries.
            let (uploaded_files, committed_files) = match &uploaded {
                Some(files) => files,
                None => {
                    let files = upload_staged_files(
                        &store,
                        &base_uri,
                        staged_files,
                        &mut uploaded_data_artifacts,
                    )?;
                    if matches!(&catalog, Some(CatalogCommit::S3Cas(commit)) if commit.is_stale()) {
                        retain_worker_files(worker_uris(), &mut uploaded_data_artifacts.keys);
                    }
                    uploaded.insert(files)
                }
            };
            let prepared = prepare_uploaded_entries(uploaded_files, schema, &state.active_schema)?;

            let attempt_id = new_run_id();
            let prior_log = state.prior_meta_log_entry.clone();
            let next_ver = state.next_version;
            let meta_loc = state.metadata.location.clone();
            let (metadata, result) = build_snapshot_artifacts(
                state,
                &attempt_id,
                prepared,
                committed_files.clone(),
                &options.iceberg_summary_properties,
                |rel, bytes| {
                    let uri = child_uri(&meta_loc, rel);
                    let len = bytes.len() as i64;
                    let store = store.clone();
                    let uri_for_write = uri.clone();
                    // A failed upload may still have stored the object.
                    attempt_artifacts.push(uri);
                    crate::run_io(async move { store.write_all(&uri_for_write, bytes).await })?;
                    Ok(len)
                },
            )?;

            let meta_bytes = serialize_iceberg_metadata_json(&metadata, prior_log)?;
            if let Some(CatalogCommit::S3Cas(commit)) = &mut catalog {
                // Published metadata can reference these objects. Keep cleanup disarmed until
                // the catalog shows that this attempt did not commit.
                let attempts = std::mem::take(&mut attempt_artifacts.keys);
                let mut uploads = std::mem::take(&mut uploaded_data_artifacts.keys);
                let Err(err) = commit.publish(meta_bytes) else {
                    return Ok(result);
                };
                let outcome = match err.code {
                    goose_ir::ErrorCode::CasConflict => commit.conflict_outcome(result.snapshot_id),
                    goose_ir::ErrorCode::CommitUnknown => ConflictOutcome::Unknown,
                    // The pointer did not move, so nothing refers to the files of this attempt.
                    _ => {
                        attempt_artifacts.keys = attempts;
                        retain_worker_files(worker_uris(), &mut uploads);
                        uploaded_data_artifacts.keys = uploads;
                        return Err(err);
                    }
                };
                match outcome {
                    ConflictOutcome::Landed => return Ok(result),
                    ConflictOutcome::NotCommitted => {
                        attempt_artifacts.keys = attempts;
                        if rebase && attempt + 1 < max_attempts {
                            // The next attempt references the same data files.
                            let rebased = commit_backoff(attempt).and_then(|()| commit.reload());
                            if rebased.is_ok() {
                                uploaded_data_artifacts.keys = uploads;
                                retry_id = Some(result.snapshot_id);
                                continue;
                            }
                            retain_worker_files(worker_uris(), &mut uploads);
                            uploaded_data_artifacts.keys = uploads;
                            return Err(rebased.unwrap_err());
                        }
                        retain_worker_files(worker_uris(), &mut uploads);
                        uploaded_data_artifacts.keys = uploads;
                        if rebase {
                            return Err(err.raise(IoError::cas_conflict(format!(
                                "Iceberg append to '{}' lost {max_attempts} commit attempts to \
                                 concurrent writers",
                                redact_uri(&base_uri)
                            ))));
                        }
                        return Err(err);
                    }
                    ConflictOutcome::Unknown => {}
                }
                crate::IoGlobalContext::current().retain_uncertain_uploads(worker_uris());
                if err.code == goose_ir::ErrorCode::CommitUnknown {
                    let detail = err.message.clone();
                    return Err(err.raise(IoError::commit_unknown(format!(
                        "Iceberg catalog commit outcome unknown for snapshot_id={}: {detail}",
                        result.snapshot_id
                    ))));
                }
                return Err(err);
            }
            let meta_uri = child_uri(
                &metadata.location,
                &format!("metadata/v{next_ver}.metadata.json"),
            );
            // A response can be lost after the conditional write takes effect. Keep cleanup
            // disarmed until the observed metadata proves this attempt did not commit.
            let attempts = std::mem::take(&mut attempt_artifacts.keys);
            let mut uploads = std::mem::take(&mut uploaded_data_artifacts.keys);
            let outcome = match &catalog {
                Some(CatalogCommit::Rest(catalog)) => catalog.publish_attempt(&meta_bytes),
                _ => publish_remote_metadata_cas(&store, &meta_uri, meta_bytes),
            };
            match outcome {
                RemoteMetadataPublish::Committed => {
                    if catalog.is_none() {
                        write_remote_version_hint(&store, &metadata.location, next_ver);
                    }
                    return Ok(result);
                }
                RemoteMetadataPublish::DefiniteConflict(error) => {
                    attempt_artifacts.keys = attempts;
                    if error_if_exists || options.iceberg_expected_snapshot.is_checked() {
                        retain_worker_files(worker_uris(), &mut uploads);
                    }
                    uploaded_data_artifacts.keys = uploads;
                    if mode == IcebergCommitMode::Append && attempt + 1 < max_attempts {
                        retry_id = Some(result.snapshot_id);
                        if let Some(CatalogCommit::Rest(catalog)) = &mut catalog {
                            commit_backoff(attempt)?;
                            catalog.reload()?;
                        }
                        continue;
                    }
                    return Err(error);
                }
                RemoteMetadataPublish::DefiniteNotCommitted(error) => {
                    attempt_artifacts.keys = attempts;
                    uploaded_data_artifacts.keys = uploads;
                    return Err(error);
                }
                RemoteMetadataPublish::Ambiguous(error) => {
                    crate::IoGlobalContext::current()
                        .retain_uncertain_uploads(uploads.iter().map(String::as_str));
                    let detail = error.message.clone();
                    return Err(error.raise(IoError::commit_unknown(format!(
                        "Iceberg commit outcome unknown for snapshot_id={} at '{}': {detail}",
                        result.snapshot_id,
                        redact_uri(&meta_uri)
                    ))));
                }
            }
        }

        Err(exn::Exn::new(IoError::cas_conflict(format!(
            "Remote Iceberg append to '{}' exceeded {max_attempts} CAS retry attempts",
            redact_uri(&base_uri)
        ))))
    }
}

/// Drops worker files from the cleanup list `uploads`. A stale replay may refer to files that
/// the table already publishes.
fn retain_worker_files<'a>(workers: impl Iterator<Item = &'a str>, uploads: &mut Vec<String>) {
    let workers = workers.collect::<HashSet<_>>();
    crate::IoGlobalContext::current().retain_uncertain_uploads(workers.iter().copied());
    uploads.retain(|uri| !workers.contains(uri.as_str()));
}

/// The snapshot operation of a write mode, and whether the table must not exist yet.
fn commit_mode(write_mode: SinkWriteMode) -> (IcebergCommitMode, bool) {
    match write_mode {
        SinkWriteMode::Append => (IcebergCommitMode::Append, false),
        SinkWriteMode::Overwrite => (IcebergCommitMode::Overwrite, false),
        SinkWriteMode::ErrorIfExists => (IcebergCommitMode::Overwrite, true),
    }
}

/// A staged data file stored under the remote table location.
struct UploadedStagedFile<'a> {
    data_uri: String,
    file_len: i64,
    staged: &'a IcebergStagedFile,
}

/// Uploads each local staged file under one commit prefix and adopts files that workers
/// already uploaded inside the table location. Every stored URI is recorded in `artifacts`,
/// which removes them unless the caller disarms it after publishing.
fn upload_staged_files<'a>(
    store: &OpenDalObjectStore,
    base_uri: &str,
    staged_files: &'a [IcebergStagedFile],
    artifacts: &mut RemoteCommitArtifacts,
) -> exn::Result<(Vec<UploadedStagedFile<'a>>, Vec<PathBuf>), IoError> {
    let upload_id = new_run_id();
    let mut uploaded_files = Vec::with_capacity(staged_files.len());
    let mut committed_files = Vec::with_capacity(staged_files.len());
    let prefix = format!("{base_uri}/");
    for sf in staged_files {
        if let Some(ref existing_uri) = sf.remote_uri {
            if !existing_uri.starts_with(&prefix) {
                return Err(exn::Exn::new(IoError::internal(
                    "Worker remote Iceberg data file URI is outside the target table location",
                )));
            }
            let file_len = i64::try_from(sf.bytes_written)
                .map_err(|_| IoError::overflow("Iceberg data file byte size overflow"))?;
            artifacts.push(existing_uri.clone());
            committed_files.push(PathBuf::from(existing_uri));
            uploaded_files.push(UploadedStagedFile {
                data_uri: existing_uri.clone(),
                file_len,
                staged: sf,
            });
            continue;
        }
        let bytes = crate::local_io::AdmittedFile::read_file(&sf.staged_path).map_err(|e| {
            IoError::internal(format!(
                "Failed to read staged Parquet file {}: {e}",
                sf.staged_path.display()
            ))
        })?;
        let file_len = bytes.len() as i64;
        let data_rel = format!("data/commit-{upload_id}/{}", sf.relative_name);
        let data_uri = child_uri(base_uri, &data_rel);
        artifacts.push(data_uri.clone());
        {
            let store = store.clone();
            let uri_for_write = data_uri.clone();
            crate::run_io(async move { store.write_all(&uri_for_write, bytes).await })?;
        }
        committed_files.push(PathBuf::from(&data_uri));
        uploaded_files.push(UploadedStagedFile {
            data_uri,
            file_len,
            staged: sf,
        });
    }
    Ok((uploaded_files, committed_files))
}

/// Resolves the footer statistics of each uploaded file against the schema of the attempt.
/// Worker-computed statistics must reference only fields of `active_schema`.
fn prepare_uploaded_entries<'a>(
    uploaded_files: &[UploadedStagedFile<'a>],
    schema: &Schema,
    active_schema: &IcebergSchema,
) -> exn::Result<Vec<PreparedStagedEntry<'a>>, IoError> {
    let mut prepared = Vec::with_capacity(uploaded_files.len());
    for uf in uploaded_files {
        let footer_stats = match (&uf.staged.remote_uri, &uf.staged.precomputed_stats) {
            (Some(_), Some(pre)) => {
                validate_precomputed_footer_stats(pre, active_schema)?;
                pre.clone()
            }
            _ => compute_data_file_stats(&uf.staged.staged_path, schema, active_schema)?,
        };
        validate_claimed_row_count(uf.staged.rows_written, footer_stats.record_count)?;
        prepared.push(PreparedStagedEntry {
            data_uri: uf.data_uri.clone(),
            file_len: uf.file_len,
            partition_values: &uf.staged.partition_values,
            footer_stats,
        });
    }
    Ok(prepared)
}
