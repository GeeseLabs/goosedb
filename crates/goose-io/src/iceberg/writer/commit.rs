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

//! Commits of staged Parquet files to a local table directory, and the input checks every
//! commit shares.

use std::collections::HashSet;
use std::path::Path;

use goose_ir::Schema;
use goose_ir::SinkOptions;

use crate::IoError;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::iceberg::metadata::path_to_file_uri;
use crate::iceberg::writer::IcebergCommitMode;
use crate::iceberg::writer::IcebergCommitResult;
use crate::iceberg::writer::IcebergStagedFile;
use crate::iceberg::writer::IcebergTableWriter;
use crate::iceberg::writer::prepare::CommitStorageTarget;
use crate::iceberg::writer::prepare::CommitWriteSpec;
use crate::iceberg::writer::prepare::check_write_origin;
use crate::iceberg::writer::prepare::find_idempotent_snapshot;
use crate::iceberg::writer::prepare::idempotent_commit_result;
use crate::iceberg::writer::prepare::prepare_commit_state;
use crate::iceberg::writer::prepare::validate_bound_table;
use crate::iceberg::writer::publish::CommitArtifacts;
use crate::iceberg::writer::publish::current_timestamp_ms;
use crate::iceberg::writer::publish::load_existing_metadata_version;
use crate::iceberg::writer::publish::local_file_len;
use crate::iceberg::writer::publish::move_file;
use crate::iceberg::writer::publish::write_metadata_and_hint;
use crate::iceberg::writer::snapshot::PreparedStagedEntry;
use crate::iceberg::writer::snapshot::build_snapshot_artifacts;
use crate::iceberg::writer::stats::compute_data_file_stats;
use crate::sink::SinkWriteMode;
use crate::sink::ensure_directories;
use crate::sink::lock_sink_target;
use crate::sink::new_run_id;
use crate::sink::validate_relative_file;

impl IcebergTableWriter {
    /// Atomically commits pre-written staged Parquet files into an Apache Iceberg v3 (default)
    /// or v2 table.
    pub fn commit_parquet_files(
        table_dir: &Path,
        schema: &Schema,
        partition_by: &[String],
        staged_files: &[IcebergStagedFile],
        mode: IcebergCommitMode,
        requested_format_version: u8,
    ) -> exn::Result<IcebergCommitResult, IoError> {
        let _lock = lock_sink_target(table_dir)?;
        let write_mode = match mode {
            IcebergCommitMode::Append => SinkWriteMode::Append,
            IcebergCommitMode::Overwrite => SinkWriteMode::Overwrite,
        };
        Self::commit_parquet_files_locked(
            table_dir,
            schema,
            partition_by,
            staged_files,
            write_mode,
            &SinkOptions::default().with_format_version(requested_format_version),
            &StorageCredentials::default(),
        )
    }

    /// Atomically commits pre-written staged data files into a local Iceberg table using
    /// caller-supplied [`SinkOptions`] (including optimistic CAS `iceberg_expected_snapshot`
    /// and custom `iceberg_summary_properties`).
    pub fn commit_parquet_files_with_options(
        table_dir: &Path,
        schema: &Schema,
        partition_by: &[String],
        staged_files: &[IcebergStagedFile],
        mode: IcebergCommitMode,
        options: &SinkOptions,
    ) -> exn::Result<IcebergCommitResult, IoError> {
        let _lock = lock_sink_target(table_dir)?;
        let write_mode = match mode {
            IcebergCommitMode::Append => SinkWriteMode::Append,
            IcebergCommitMode::Overwrite => SinkWriteMode::Overwrite,
        };
        Self::commit_parquet_files_locked(
            table_dir,
            schema,
            partition_by,
            staged_files,
            write_mode,
            options,
            &StorageCredentials::default(),
        )
    }

    /// Commits staged files while the caller holds the table's sink lock.
    ///
    /// With [`SinkWriteMode::ErrorIfExists`], an existing table is checked under that lock
    /// and the commit fails with a CAS conflict before any staged file moves.
    pub(crate) fn commit_parquet_files_locked(
        table_dir: &Path,
        schema: &Schema,
        partition_by: &[String],
        staged_files: &[IcebergStagedFile],
        write_mode: SinkWriteMode,
        options: &SinkOptions,
        credentials: &StorageCredentials,
    ) -> exn::Result<IcebergCommitResult, IoError> {
        let table_uri = path_to_file_uri(table_dir)?;
        if options.iceberg_catalog.is_some() {
            // The object store writer rebases and retries conflicting appends without moving
            // staged files.
            return Self::commit_uploaded_files(
                &table_uri,
                schema,
                partition_by,
                staged_files,
                write_mode,
                options,
                credentials,
            );
        }
        let (mode, error_if_exists) = match write_mode {
            SinkWriteMode::Append => (IcebergCommitMode::Append, false),
            SinkWriteMode::Overwrite => (IcebergCommitMode::Overwrite, false),
            SinkWriteMode::ErrorIfExists => (IcebergCommitMode::Overwrite, true),
        };
        validate_format_version(options.effective_iceberg_format_version())?;
        validate_distinct_staged_files(staged_files)?;

        let meta_dir = table_dir.join("metadata");
        let existing_uri = match load_existing_metadata_version(table_dir)? {
            Some((ver, path, meta)) => Some((ver, path_to_file_uri(&path)?, meta)),
            None => None,
        };
        let fallback_fmt = match &existing_uri {
            Some((_, _, meta)) => Some(meta.write_data_format()?),
            None => staged_files
                .first()
                .map(|f| crate::iceberg::metadata::IcebergDataFormat::of_path(&f.relative_name)),
        };
        crate::iceberg::metadata::validate_iceberg_write_options(options, schema, fallback_fmt)?;
        if let Some(idempotency_key) = options.idempotency_key()
            && let Some((existing_ver, _, existing_meta)) = &existing_uri
        {
            check_write_origin(Some(existing_meta), &table_uri, options)?;
            validate_bound_table(Some(existing_meta), options)?;
            if let Some(existing_snap) = find_idempotent_snapshot(existing_meta, idempotency_key) {
                cleanup_uncommitted_local_staged(table_dir, staged_files);
                return Ok(idempotent_commit_result(
                    *existing_ver,
                    existing_meta,
                    existing_snap,
                ));
            }
        }
        if error_if_exists && existing_uri.is_some() {
            return Err(exn::Exn::new(IoError::cas_conflict(format!(
                "Iceberg table already exists at {}",
                table_dir.display()
            ))));
        }
        if existing_uri.is_none()
            && options.iceberg_base_spec.is_none()
            && table_dir.exists()
            && !crate::sink::discover_parquet_files(table_dir)?.is_empty()
        {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Cannot publish a new Iceberg table over an existing Parquet dataset",
            )));
        }
        let now_ms = current_timestamp_ms();
        let state = prepare_commit_state(
            existing_uri,
            None,
            CommitStorageTarget {
                store: None,
                table_dir,
                table_uri: &table_uri,
                force_file_uri_location: true,
            },
            CommitWriteSpec {
                schema,
                partition_by,
                mode,
                options,
                now_ms,
            },
        )?;
        ensure_directories(table_dir, Path::new("data"))?;
        ensure_directories(table_dir, Path::new("metadata"))?;

        let mut artifacts = CommitArtifacts::default();
        let mut preflight = Vec::with_capacity(staged_files.len());
        for sf in staged_files {
            let footer_stats =
                compute_data_file_stats(&sf.staged_path, schema, &state.active_schema)?;
            validate_claimed_row_count(sf.rows_written, footer_stats.record_count)?;
            crate::iceberg::writer::snapshot::validate_staged_partition_map(
                &sf.partition_values,
                &state.active_schema,
                state.active_part_spec.as_ref(),
                Some(&footer_stats),
            )?;
            preflight.push((sf, footer_stats));
        }

        let commit_id = new_run_id();
        let base_uri = state.metadata.location.clone();
        let mut committed_files = Vec::with_capacity(preflight.len());
        let mut prepared = Vec::with_capacity(preflight.len());

        for (sf, footer_stats) in preflight {
            let data_rel = format!(
                "data/snap-{}-{commit_id}/{}",
                state.next_snapshot_id, sf.relative_name
            );
            let dest_abs = table_dir.join(&data_rel);
            let data_uri = child_uri(&base_uri, &data_rel);
            if let Some(parent) = dest_abs.parent() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    IoError::internal(format!("Failed to create {}: {e}", parent.display()))
                })?;
            }
            move_file(&sf.staged_path, &dest_abs)?;
            artifacts.paths.push(dest_abs.clone());
            let file_len = local_file_len(&dest_abs)?;
            committed_files.push(dest_abs);
            prepared.push(PreparedStagedEntry {
                data_uri,
                file_len,
                partition_values: &sf.partition_values,
                footer_stats,
            });
        }

        let prior_log = state.prior_meta_log_entry.clone();
        let next_ver = state.next_version;
        let commit_summary_props = options.effective_commit_properties();
        let (metadata, result) = build_snapshot_artifacts(
            state,
            &commit_id,
            prepared,
            committed_files,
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

        artifacts.sync(table_dir)?;
        write_metadata_and_hint(&meta_dir, next_ver, &metadata, prior_log)?;
        artifacts.paths.clear();
        Ok(result)
    }
}

pub(crate) fn validate_distinct_staged_files(
    staged_files: &[IcebergStagedFile],
) -> exn::Result<(), IoError> {
    let mut seen = HashSet::new();
    for staged in staged_files {
        validate_relative_file(Path::new(&staged.relative_name))?;
        if !seen.insert(&staged.relative_name) {
            return Err(exn::Exn::new(IoError::internal(
                "Duplicate staged Iceberg data path",
            )));
        }
    }
    Ok(())
}

pub(crate) fn validate_claimed_row_count(
    rows_written: u64,
    record_count: i64,
) -> exn::Result<(), IoError> {
    let claimed = i64::try_from(rows_written)
        .map_err(|_| IoError::invalid_sql("Invalid Iceberg staged row count"))?;
    if (claimed != 0 && claimed != record_count) || record_count < 0 {
        return Err(exn::Exn::new(IoError::data_corruption(
            "Iceberg staged row count disagrees with the Parquet footer",
        )));
    }
    Ok(())
}

pub(crate) fn validate_format_version(v: u8) -> exn::Result<(), IoError> {
    if v == 2 || v == 3 {
        Ok(())
    } else {
        Err(exn::Exn::new(IoError::invalid_sql(format!(
            "Unsupported Iceberg format_version {v} (supported: 2, 3)"
        ))))
    }
}

fn cleanup_uncommitted_local_staged(table_dir: &Path, staged_files: &[IcebergStagedFile]) {
    let committed_data_dir = table_dir
        .join("data")
        .canonicalize()
        .unwrap_or_else(|_| table_dir.join("data"));
    for sf in staged_files {
        if sf.staged_path.as_os_str().is_empty() {
            continue;
        }
        let canonical = sf
            .staged_path
            .canonicalize()
            .unwrap_or_else(|_| sf.staged_path.clone());
        if canonical.starts_with(&committed_data_dir) {
            continue;
        }
        let _ = std::fs::remove_file(&sf.staged_path);
    }
}
