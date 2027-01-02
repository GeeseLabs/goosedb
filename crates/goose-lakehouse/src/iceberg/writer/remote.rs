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

use goose_ir::CommitPrecondition;
use goose_ir::Schema;
use goose_ir::SinkOptions;

use crate::IoError;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::iceberg::catalog::CatalogCommit;
use crate::iceberg::catalog::CatalogRebasePolicy;
use crate::iceberg::manifest::read_manifest_list_at;
use crate::iceberg::manifest::read_snapshot_manifest_at_with_schemas;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::iceberg::reader::normalize_data_file_key;
use crate::iceberg::rest_table::MAX_COMMIT_ATTEMPTS;
use crate::iceberg::rest_table::commit_backoff;
use crate::iceberg::writer::IcebergCommitMode;
use crate::iceberg::writer::IcebergCommitResult;
use crate::iceberg::writer::IcebergStagedFile;
use crate::iceberg::writer::IcebergTableWriter;
use crate::iceberg::writer::commit::validate_claimed_row_count;
use crate::iceberg::writer::commit::validate_distinct_staged_files;
use crate::iceberg::writer::commit::validate_format_version;
use crate::iceberg::writer::prepare::CommitStorageTarget;
use crate::iceberg::writer::prepare::CommitWriteSpec;
use crate::iceberg::writer::prepare::advanced_by_pure_replace;
use crate::iceberg::writer::prepare::check_write_origin;
use crate::iceberg::writer::prepare::find_idempotent_snapshot;
use crate::iceberg::writer::prepare::idempotent_commit_result;
use crate::iceberg::writer::prepare::prepare_commit_state;
use crate::iceberg::writer::prepare::validate_bound_table;
use crate::iceberg::writer::publish::RemoteMetadataPublish;
use crate::iceberg::writer::publish::current_timestamp_ms_for_host;
use crate::iceberg::writer::publish::publish_remote_metadata_cas;
use crate::iceberg::writer::publish::serialize_iceberg_metadata_json;
use crate::iceberg::writer::publish::write_remote_version_hint;
use crate::iceberg::writer::snapshot::PreparedStagedEntry;
use crate::iceberg::writer::snapshot::build_snapshot_artifacts;
use crate::iceberg::writer::stats::compute_data_file_stats;
use crate::iceberg::writer::stats::validate_precomputed_footer_stats;
use crate::object_store::ObjectStore;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::opendal_store::redact_uri;
use crate::sink::SinkWriteMode;
use crate::sink::lock::new_run_id_for_host;
use crate::sink::lock_sink_target;
use crate::sink::outcome::CommitOutcome;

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
    pub(crate) fn commit_uploaded_files(
        location: &str,
        schema: &Schema,
        partition_by: &[String],
        staged_files: &[IcebergStagedFile],
        write_mode: SinkWriteMode,
        options: &SinkOptions,
        credentials: &StorageCredentials,
    ) -> exn::Result<IcebergCommitResult, IoError> {
        let (host, io) = crate::object_store::default_host_and_io();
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
        let rebase = mode == IcebergCommitMode::Append && options.expected_version.is_unchecked();
        let rebase_policy = CatalogRebasePolicy {
            same_layout: rebase,
            expected_snapshot: options.expected_version,
            idempotency_key: options.idempotency_key(),
        };
        let mut catalog = options
            .iceberg_catalog
            .as_deref()
            .map(|target| {
                CatalogCommit::open_with_policy(target, &base_uri, credentials, rebase_policy)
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
            && let Some((existing_ver, _, existing_meta)) =
                find_latest_metadata_location_in_store(&store, &base_uri)?
        {
            if let Some(idempotency_key) = options.idempotency_key() {
                check_write_origin(Some(&existing_meta), &base_uri, options)?;
                validate_bound_table(Some(&existing_meta), options)?;
                if let Some(existing_snap) =
                    find_idempotent_snapshot(&existing_meta, idempotency_key)
                {
                    cleanup_uncommitted_remote_staged(
                        &io,
                        &store,
                        &obj_store,
                        &base_uri,
                        &existing_meta,
                        existing_snap,
                        staged_files,
                    );
                    return Ok(idempotent_commit_result(
                        existing_ver,
                        &existing_meta,
                        existing_snap,
                    ));
                }
            }
            // A replay can refer to worker files that the existing table already publishes.
            io.retain_uncertain_uploads(worker_uris());
            return Err(exn::Exn::new(IoError::cas_conflict(format!(
                "Iceberg table already exists at '{}'",
                redact_uri(&base_uri)
            ))));
        }

        let mut uploaded_data_artifacts = RemoteCommitArtifacts::new(Arc::clone(&store));
        let mut uploaded = None;
        let can_retry_cas = rebase
            || matches!(
                options.expected_version,
                CommitPrecondition::RequireVersion(_)
            );
        let max_attempts = match &catalog {
            None if can_retry_cas => MAX_REMOTE_CAS_ATTEMPTS,
            Some(_) if can_retry_cas => MAX_COMMIT_ATTEMPTS,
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
            if let Some(idempotency_key) = options.idempotency_key()
                && let Some((existing_ver, _, existing_meta)) = &existing
            {
                check_write_origin(Some(existing_meta), &base_uri, options)?;
                validate_bound_table(Some(existing_meta), options)?;
                if let Some(existing_snap) =
                    find_idempotent_snapshot(existing_meta, idempotency_key)
                {
                    if uploaded.is_some() {
                        protect_committed_worker_files(
                            &io,
                            &obj_store,
                            &base_uri,
                            existing_meta,
                            existing_snap,
                            staged_files,
                            &mut uploaded_data_artifacts.keys,
                        );
                        cleanup_uncommitted_local_paths(staged_files);
                    } else {
                        cleanup_uncommitted_remote_staged(
                            &io,
                            &store,
                            &obj_store,
                            &base_uri,
                            existing_meta,
                            existing_snap,
                            staged_files,
                        );
                    }
                    return Ok(idempotent_commit_result(
                        *existing_ver,
                        existing_meta,
                        existing_snap,
                    ));
                }
            }
            let now_ms = current_timestamp_ms_for_host(&host);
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
                if options.expected_version.is_checked() {
                    io.retain_uncertain_uploads(worker_uris());
                }
            })?;

            // Adopt worker files only after checking ownership and the base snapshot.
            // A stale replay may refer to already published objects. Reuse uploads on retries.
            let (uploaded_files, committed_files) = match &uploaded {
                Some(files) => files,
                None => {
                    let files = upload_staged_files(
                        &host,
                        &store,
                        &base_uri,
                        staged_files,
                        &mut uploaded_data_artifacts,
                    )?;
                    if matches!(&catalog, Some(CatalogCommit::S3Cas(commit)) if commit.is_stale()) {
                        retain_worker_files(&io, worker_uris(), &mut uploaded_data_artifacts.keys);
                    }
                    uploaded.insert(files)
                }
            };
            let prepared = prepare_uploaded_entries(uploaded_files, schema, &state.active_schema)?;

            let attempt_id = new_run_id_for_host(&host);
            let attempt_base_snapshot_id = state.parent_snapshot_id;
            let prior_log = state.prior_meta_log_entry.clone();
            let next_ver = state.next_version;
            let meta_loc = state.metadata.location.clone();
            let commit_summary_props = options.effective_commit_properties();
            let (metadata, result) = build_snapshot_artifacts(
                state,
                &attempt_id,
                prepared,
                committed_files.clone(),
                &commit_summary_props,
                |rel, bytes| {
                    let uri = child_uri(&meta_loc, rel);
                    let len = bytes.len() as i64;
                    let store = store.clone();
                    let uri_for_write = uri.clone();
                    // A failed upload may still have stored the object.
                    attempt_artifacts.push(uri);
                    let host = Arc::clone(&store.host);
                    crate::object_store::run_io_on(&host, async move {
                        store.write_all(&uri_for_write, bytes).await
                    })?;
                    Ok(len)
                },
            )?;

            let meta_bytes = serialize_iceberg_metadata_json(&metadata, prior_log)?;
            if let Some(CatalogCommit::S3Cas(commit)) = &mut catalog {
                // Published metadata can reference these objects. Keep cleanup disarmed until
                // the catalog shows that this attempt did not commit.
                let attempts = std::mem::take(&mut attempt_artifacts.keys);
                let mut uploads = std::mem::take(&mut uploaded_data_artifacts.keys);
                let err = match commit.publish_outcome(meta_bytes, Some(result.snapshot_id)) {
                    CommitOutcome::Committed(_) => return Ok(result),
                    CommitOutcome::NotCommitted(err)
                        if err.code != goose_ir::ErrorCode::CasConflict =>
                    {
                        attempt_artifacts.keys = attempts;
                        retain_worker_files(&io, worker_uris(), &mut uploads);
                        uploaded_data_artifacts.keys = uploads;
                        return Err(err);
                    }
                    CommitOutcome::NotCommitted(err) => {
                        let ctx = IdempotentConflictCtx {
                            io: &io,
                            s3_cas: Some(commit),
                            rest: None,
                            store: &store,
                            obj_store: &obj_store,
                            base_uri: &base_uri,
                            options,
                            staged_files,
                            attempt_snapshot_id: result.snapshot_id,
                        };
                        match try_resolve_idempotent_after_conflict(&ctx, &mut uploads)? {
                            PostConflictIdempotency::ThisAttemptLanded => return Ok(result),
                            PostConflictIdempotency::OtherAttemptWon(replayed) => {
                                attempt_artifacts.keys = attempts;
                                uploaded_data_artifacts.keys = uploads;
                                return Ok(replayed);
                            }
                            PostConflictIdempotency::NotMatched => {}
                        }
                        attempt_artifacts.keys = attempts;
                        if attempt + 1 < max_attempts {
                            if rebase {
                                // The next attempt references the same data files.
                                let rebased =
                                    commit_backoff(attempt).and_then(|()| commit.reload());
                                if rebased.is_ok() {
                                    uploaded_data_artifacts.keys = uploads;
                                    retry_id = Some(result.snapshot_id);
                                    continue;
                                }
                                retain_worker_files(&io, worker_uris(), &mut uploads);
                                uploaded_data_artifacts.keys = uploads;
                                return Err(rebased.unwrap_err());
                            }
                            if let CommitPrecondition::RequireVersion(expected_id) =
                                options.expected_version
                            {
                                let reloaded = commit
                                    .reload_if_pure_replace(expected_id, attempt_base_snapshot_id);
                                match reloaded {
                                    Ok(true) => {
                                        if let Err(backoff_err) = commit_backoff(attempt) {
                                            retain_worker_files(&io, worker_uris(), &mut uploads);
                                            uploaded_data_artifacts.keys = uploads;
                                            return Err(backoff_err);
                                        }
                                        uploaded_data_artifacts.keys = uploads;
                                        retry_id = Some(result.snapshot_id);
                                        continue;
                                    }
                                    Ok(false) => {}
                                    Err(reload_err) => {
                                        retain_worker_files(&io, worker_uris(), &mut uploads);
                                        uploaded_data_artifacts.keys = uploads;
                                        return Err(reload_err);
                                    }
                                }
                            }
                        }
                        retain_worker_files(&io, worker_uris(), &mut uploads);
                        uploaded_data_artifacts.keys = uploads;
                        if options.expected_version.is_checked()
                            && let Ok(latest) = commit.load_latest_existing()
                        {
                            crate::iceberg::writer::prepare::validate_expected_snapshot_id(
                                latest.as_ref().map(|(_, _, meta)| meta),
                                options.expected_version,
                            )?;
                        }
                        if rebase {
                            return Err(err.raise(IoError::cas_conflict(format!(
                                "Iceberg append to '{}' lost {max_attempts} commit attempts to \
                                 concurrent writers",
                                redact_uri(&base_uri)
                            ))));
                        }
                        return Err(err);
                    }
                    CommitOutcome::Unknown(err) => {
                        if err.code == goose_ir::ErrorCode::CasConflict {
                            let ctx = IdempotentConflictCtx {
                                io: &io,
                                s3_cas: Some(commit),
                                rest: None,
                                store: &store,
                                obj_store: &obj_store,
                                base_uri: &base_uri,
                                options,
                                staged_files,
                                attempt_snapshot_id: result.snapshot_id,
                            };
                            if let Ok(resolved) =
                                try_resolve_idempotent_after_conflict(&ctx, &mut uploads)
                            {
                                match resolved {
                                    PostConflictIdempotency::ThisAttemptLanded => {
                                        return Ok(result);
                                    }
                                    PostConflictIdempotency::OtherAttemptWon(replayed) => {
                                        attempt_artifacts.keys = attempts;
                                        uploaded_data_artifacts.keys = uploads;
                                        return Ok(replayed);
                                    }
                                    PostConflictIdempotency::NotMatched => {}
                                }
                            }
                        }
                        err
                    }
                };
                io.retain_uncertain_uploads(worker_uris());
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
                    let rest_commit = match &catalog {
                        Some(CatalogCommit::Rest(rest)) => Some(rest),
                        _ => None,
                    };
                    let ctx = IdempotentConflictCtx {
                        io: &io,
                        s3_cas: None,
                        rest: rest_commit,
                        store: &store,
                        obj_store: &obj_store,
                        base_uri: &base_uri,
                        options,
                        staged_files,
                        attempt_snapshot_id: result.snapshot_id,
                    };
                    match try_resolve_idempotent_after_conflict(&ctx, &mut uploads)? {
                        PostConflictIdempotency::ThisAttemptLanded => return Ok(result),
                        PostConflictIdempotency::OtherAttemptWon(replayed) => {
                            attempt_artifacts.keys = attempts;
                            uploaded_data_artifacts.keys = uploads;
                            return Ok(replayed);
                        }
                        PostConflictIdempotency::NotMatched => {}
                    }
                    attempt_artifacts.keys = attempts;
                    if attempt + 1 < max_attempts {
                        if rebase {
                            uploaded_data_artifacts.keys = uploads;
                            retry_id = Some(result.snapshot_id);
                            if let Some(CatalogCommit::Rest(catalog)) = &mut catalog {
                                commit_backoff(attempt)?;
                                catalog.reload()?;
                            }
                            continue;
                        }
                        if let CommitPrecondition::RequireVersion(expected_id) =
                            options.expected_version
                        {
                            let can_retry_replace = match &mut catalog {
                                Some(CatalogCommit::Rest(rest)) => {
                                    match rest.reload_if_pure_replace(
                                        expected_id,
                                        attempt_base_snapshot_id,
                                    ) {
                                        Ok(true) => {
                                            if let Err(backoff_err) = commit_backoff(attempt) {
                                                retain_worker_files(
                                                    &io,
                                                    worker_uris(),
                                                    &mut uploads,
                                                );
                                                uploaded_data_artifacts.keys = uploads;
                                                return Err(backoff_err);
                                            }
                                            true
                                        }
                                        Ok(false) => false,
                                        Err(reload_err) => {
                                            retain_worker_files(&io, worker_uris(), &mut uploads);
                                            uploaded_data_artifacts.keys = uploads;
                                            return Err(reload_err);
                                        }
                                    }
                                }
                                None => find_latest_metadata_location_in_store(&store, &base_uri)?
                                    .is_some_and(|(_, _, latest_meta)| {
                                        advanced_by_pure_replace(
                                            &latest_meta,
                                            expected_id,
                                            attempt_base_snapshot_id,
                                        )
                                    }),
                                Some(CatalogCommit::S3Cas(_)) => false,
                            };
                            if can_retry_replace {
                                uploaded_data_artifacts.keys = uploads;
                                retry_id = Some(result.snapshot_id);
                                continue;
                            }
                        }
                    }
                    if error_if_exists || options.expected_version.is_checked() {
                        retain_worker_files(&io, worker_uris(), &mut uploads);
                    }
                    uploaded_data_artifacts.keys = uploads;
                    if options.expected_version.is_checked() {
                        let latest = match &catalog {
                            Some(CatalogCommit::Rest(rest)) => rest.load_latest_existing(),
                            None => find_latest_metadata_location_in_store(&store, &base_uri),
                            Some(CatalogCommit::S3Cas(_)) => Ok(None),
                        };
                        if let Ok(latest) = latest {
                            crate::iceberg::writer::prepare::validate_expected_snapshot_id(
                                latest.as_ref().map(|(_, _, meta)| meta),
                                options.expected_version,
                            )?;
                        }
                    }
                    return Err(error);
                }
                RemoteMetadataPublish::DefiniteNotCommitted(error) => {
                    attempt_artifacts.keys = attempts;
                    uploaded_data_artifacts.keys = uploads;
                    return Err(error);
                }
                RemoteMetadataPublish::Ambiguous(error) => {
                    io.retain_uncertain_uploads(uploads.iter().map(String::as_str));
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
fn retain_worker_files<'a>(
    io: &crate::IoGlobalContext,
    workers: impl Iterator<Item = &'a str>,
    uploads: &mut Vec<String>,
) {
    let workers = workers.collect::<HashSet<_>>();
    io.retain_uncertain_uploads(workers.iter().copied());
    uploads.retain(|uri| !workers.contains(uri.as_str()));
}

struct IdempotentConflictCtx<'a> {
    io: &'a crate::IoGlobalContext,
    s3_cas: Option<&'a crate::iceberg::s3_cas_catalog::S3CasCommit>,
    rest: Option<&'a crate::iceberg::rest_table::RestCommit>,
    store: &'a OpenDalObjectStore,
    obj_store: &'a Arc<dyn ObjectStore>,
    base_uri: &'a str,
    options: &'a SinkOptions,
    staged_files: &'a [IcebergStagedFile],
    attempt_snapshot_id: i64,
}

enum PostConflictIdempotency {
    NotMatched,
    /// The reloaded table proves THIS attempt's own snapshot landed; keep cleanup disarmed!
    ThisAttemptLanded,
    /// Another attempt carrying the same `goose.idempotency_key` won and `attempt_snapshot_id` is
    /// confirmed absent from the table; caller may safely delete its own uncommitted artifacts.
    OtherAttemptWon(IcebergCommitResult),
}

fn try_resolve_idempotent_after_conflict(
    ctx: &IdempotentConflictCtx<'_>,
    uploads: &mut Vec<String>,
) -> exn::Result<PostConflictIdempotency, IoError> {
    let Some(idempotency_key) = ctx.options.idempotency_key() else {
        return Ok(PostConflictIdempotency::NotMatched);
    };
    let latest = if let Some(commit) = ctx.s3_cas {
        commit.load_latest_existing()?
    } else if let Some(commit) = ctx.rest {
        commit.load_latest_existing()?
    } else {
        find_latest_metadata_location_in_store(ctx.store, ctx.base_uri)?
    };
    let Some((latest_ver, _, latest_meta)) = latest else {
        return Ok(PostConflictIdempotency::NotMatched);
    };
    check_write_origin(Some(&latest_meta), ctx.base_uri, ctx.options)?;
    validate_bound_table(Some(&latest_meta), ctx.options)?;
    if latest_meta
        .snapshots
        .iter()
        .any(|snap| snap.snapshot_id == ctx.attempt_snapshot_id)
    {
        return Ok(PostConflictIdempotency::ThisAttemptLanded);
    }
    let Some(existing_snap) = find_idempotent_snapshot(&latest_meta, idempotency_key) else {
        return Ok(PostConflictIdempotency::NotMatched);
    };
    protect_committed_worker_files(
        ctx.io,
        ctx.obj_store,
        ctx.base_uri,
        &latest_meta,
        existing_snap,
        ctx.staged_files,
        uploads,
    );
    cleanup_uncommitted_local_paths(ctx.staged_files);
    Ok(PostConflictIdempotency::OtherAttemptWon(
        idempotent_commit_result(latest_ver, &latest_meta, existing_snap),
    ))
}

fn cleanup_uncommitted_local_paths(staged_files: &[IcebergStagedFile]) {
    for sf in staged_files {
        if sf.remote_uri.is_none() && !sf.staged_path.as_os_str().is_empty() {
            let _ = std::fs::remove_file(&sf.staged_path);
        }
    }
}

fn collect_referenced_data_keys(
    obj_store: &Arc<dyn ObjectStore>,
    metadata: &IcebergTableMetadata,
    matched_snap: &IcebergSnapshot,
) -> exn::Result<HashSet<String>, IoError> {
    let mut keys = HashSet::new();
    let mut snap_ids = vec![matched_snap.snapshot_id];
    if let Some(cur_id) = metadata.current_snapshot_id.filter(|&id| id >= 0)
        && cur_id != matched_snap.snapshot_id
    {
        snap_ids.push(cur_id);
    }
    let mut seen_manifests = HashSet::new();
    for snap_id in snap_ids {
        let Some(snap) = metadata
            .snapshots
            .iter()
            .find(|snap| snap.snapshot_id == snap_id)
        else {
            continue;
        };
        let ml_key =
            resolve_iceberg_location(Path::new(""), Some(&metadata.location), &snap.manifest_list);
        let manifests = read_manifest_list_at(Some(obj_store), &ml_key)?;
        for manifest in manifests {
            if manifest.content != 0 || !seen_manifests.insert(manifest.manifest_path.clone()) {
                continue;
            }
            let manifest_key = resolve_iceberg_location(
                Path::new(""),
                Some(&metadata.location),
                &manifest.manifest_path,
            );
            let entries = read_snapshot_manifest_at_with_schemas(
                Some(obj_store),
                &manifest_key,
                &manifest,
                Some(manifest.manifest_length as usize),
                &metadata.schemas,
            )?;
            for entry in entries {
                if entry.status != 2 {
                    keys.insert(normalize_data_file_key(
                        Path::new(""),
                        Some(&metadata.location),
                        &entry.data_file.file_path,
                    ));
                }
            }
        }
    }
    Ok(keys)
}

/// Keeps any worker-uploaded URI that is already referenced by `metadata` out of `uploads` so
/// uncommitted staged files are deleted on drop while committed files are never touched.
fn protect_committed_worker_files(
    io: &crate::IoGlobalContext,
    obj_store: &Arc<dyn ObjectStore>,
    base_uri: &str,
    metadata: &IcebergTableMetadata,
    matched_snap: &IcebergSnapshot,
    staged_files: &[IcebergStagedFile],
    uploads: &mut Vec<String>,
) {
    let worker_uris: Vec<&str> = staged_files
        .iter()
        .filter_map(|sf| sf.remote_uri.as_deref())
        .collect();
    if worker_uris.is_empty() {
        return;
    }
    let Ok(live_keys) = collect_referenced_data_keys(obj_store, metadata, matched_snap) else {
        retain_worker_files(io, worker_uris.into_iter(), uploads);
        return;
    };
    let prefix = format!("{}/", base_uri.trim_end_matches('/'));
    let mut protected = HashSet::new();
    for uri in worker_uris {
        let normalized = normalize_data_file_key(Path::new(""), Some(&metadata.location), uri);
        if !uri.starts_with(&prefix) || live_keys.contains(&normalized) {
            protected.insert(uri);
        }
    }
    if !protected.is_empty() {
        uploads.retain(|uri| !protected.contains(uri.as_str()));
    }
}

/// Cleans up newly staged uncommitted local and remote worker files on an idempotent replay
/// detected before `upload_staged_files`.
fn cleanup_uncommitted_remote_staged(
    io: &crate::IoGlobalContext,
    store: &Arc<OpenDalObjectStore>,
    obj_store: &Arc<dyn ObjectStore>,
    base_uri: &str,
    metadata: &IcebergTableMetadata,
    matched_snap: &IcebergSnapshot,
    staged_files: &[IcebergStagedFile],
) {
    cleanup_uncommitted_local_paths(staged_files);
    let worker_uris: Vec<&str> = staged_files
        .iter()
        .filter_map(|sf| sf.remote_uri.as_deref())
        .collect();
    if worker_uris.is_empty() {
        return;
    }
    let Ok(live_keys) = collect_referenced_data_keys(obj_store, metadata, matched_snap) else {
        io.retain_uncertain_uploads(worker_uris);
        return;
    };
    let prefix = format!("{}/", base_uri.trim_end_matches('/'));
    for uri in worker_uris {
        if !uri.starts_with(&prefix) {
            continue;
        }
        let normalized = normalize_data_file_key(Path::new(""), Some(&metadata.location), uri);
        if live_keys.contains(&normalized) {
            continue;
        }
        let host = Arc::clone(&store.host);
        let store = Arc::clone(store);
        let key = uri.to_owned();
        let _ = crate::object_store::run_cleanup_io_on(&host, async move {
            store.delete_object(&key).await
        });
    }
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
    host: &goose_ir::GlobalContext,
    store: &OpenDalObjectStore,
    base_uri: &str,
    staged_files: &'a [IcebergStagedFile],
    artifacts: &mut RemoteCommitArtifacts,
) -> exn::Result<(Vec<UploadedStagedFile<'a>>, Vec<PathBuf>), IoError> {
    let upload_id = new_run_id_for_host(host);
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
            let host = Arc::clone(&store.host);
            let store = store.clone();
            let uri_for_write = data_uri.clone();
            crate::object_store::run_io_on(&host, async move {
                store.write_all(&uri_for_write, bytes).await
            })?;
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
