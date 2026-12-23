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

use super::IcebergCommitMode;
use super::IcebergCommitResult;
use super::IcebergStagedFile;
use super::IcebergTableWriter;
use super::prepare::prepare_commit_state;
use super::publish::CommitArtifacts;
use super::publish::current_timestamp_ms;
use super::publish::load_existing_metadata_version;
use super::publish::local_file_len;
use super::publish::move_file;
use super::publish::serialize_iceberg_metadata_json;
use super::publish::write_metadata_and_hint;
use super::snapshot::PreparedStagedEntry;
use super::snapshot::build_snapshot_artifacts;
use super::stats::compute_data_file_stats;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::iceberg::metadata::path_to_file_uri;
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
        Self::commit_parquet_files_locked(
            table_dir,
            schema,
            partition_by,
            staged_files,
            mode,
            false,
            &SinkOptions::default().with_format_version(requested_format_version),
            &StorageCredentials::default(),
        )
    }

    /// Atomically commits pre-written staged data files into a local Iceberg table using
    /// caller-supplied [`SinkOptions`] (including optimistic CAS `iceberg_expected_snapshot_id`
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
        Self::commit_parquet_files_locked(
            table_dir,
            schema,
            partition_by,
            staged_files,
            mode,
            false,
            options,
            &StorageCredentials::default(),
        )
    }

    /// Commits staged files while the caller holds the table's sink lock.
    ///
    /// With `error_if_exists`, an existing table is checked under that lock and the
    /// commit fails with a CAS conflict before any staged file moves.
    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors the remote commit entry point plus the create-only flag"
    )]
    pub(crate) fn commit_parquet_files_locked(
        table_dir: &Path,
        schema: &Schema,
        partition_by: &[String],
        staged_files: &[IcebergStagedFile],
        mode: IcebergCommitMode,
        error_if_exists: bool,
        options: &SinkOptions,
        credentials: &StorageCredentials,
    ) -> exn::Result<IcebergCommitResult, IoError> {
        let table_uri = path_to_file_uri(table_dir)?;
        if options
            .iceberg_catalog
            .as_deref()
            .is_some_and(|target| target.kind == goose_ir::plan::IcebergCatalogKind::Rest)
        {
            // The object store writer retries conflicting appends without moving staged files.
            let write_mode = match mode {
                IcebergCommitMode::Append => SinkWriteMode::Append,
                IcebergCommitMode::Overwrite if error_if_exists => SinkWriteMode::ErrorIfExists,
                IcebergCommitMode::Overwrite => SinkWriteMode::Overwrite,
            };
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
        let catalog = options
            .iceberg_catalog
            .as_deref()
            .map(|target| {
                crate::iceberg::catalog_commit::CatalogCommit::open(target, &table_uri, credentials)
                    .map(|catalog| catalog.with_write_origin(&options.write_origin))
            })
            .transpose()?;
        validate_format_version(options.effective_iceberg_format_version())?;
        validate_distinct_staged_files(staged_files)?;

        let meta_dir = table_dir.join("metadata");
        let existing_uri = if let Some(catalog) = &catalog {
            catalog.existing()?
        } else {
            match load_existing_metadata_version(table_dir)? {
                Some((ver, path, meta)) => Some((ver, path_to_file_uri(&path)?, meta)),
                None => None,
            }
        };
        let fallback_fmt = match &existing_uri {
            Some((_, _, meta)) => Some(meta.write_data_format()?),
            None => staged_files
                .first()
                .map(|f| crate::iceberg::metadata::IcebergDataFormat::of_path(&f.relative_name)),
        };
        crate::iceberg::metadata::validate_iceberg_write_options(options, schema, fallback_fmt)?;
        if catalog.is_none() && error_if_exists && existing_uri.is_some() {
            return Err(exn::Exn::new(IoError::cas_conflict(format!(
                "Iceberg table already exists at {}",
                table_dir.display()
            ))));
        }
        if catalog.is_none()
            && existing_uri.is_none()
            && options.iceberg_base_spec_id.is_none()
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
            None,
            table_dir,
            &table_uri,
            true,
            schema,
            partition_by,
            mode,
            options,
            now_ms,
        )?;
        ensure_directories(table_dir, Path::new("data"))?;
        ensure_directories(table_dir, Path::new("metadata"))?;

        let mut artifacts = CommitArtifacts::default();
        let mut preflight = Vec::with_capacity(staged_files.len());
        for sf in staged_files {
            let footer_stats =
                compute_data_file_stats(&sf.staged_path, schema, &state.active_schema)?;
            validate_claimed_row_count(sf.rows_written, footer_stats.record_count)?;
            super::snapshot::validate_staged_partition_map(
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
        let (metadata, result) = build_snapshot_artifacts(
            state,
            mode,
            now_ms,
            &commit_id,
            prepared,
            committed_files,
            &options.iceberg_summary_properties,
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
        if let Some(catalog) = catalog {
            let bytes = serialize_iceberg_metadata_json(&metadata, prior_log)?;
            // Publication may succeed before its response is lost.
            artifacts.paths.clear();
            catalog.publish(bytes)?;
        } else {
            write_metadata_and_hint(&meta_dir, next_ver, &metadata, prior_log)?;
            artifacts.paths.clear();
        }
        Ok(result)
    }
}

pub(super) fn validate_distinct_staged_files(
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

pub(super) fn validate_claimed_row_count(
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

pub(super) fn validate_format_version(v: u8) -> exn::Result<(), IoError> {
    if v == 2 || v == 3 {
        Ok(())
    } else {
        Err(exn::Exn::new(IoError::invalid_sql(format!(
            "Unsupported Iceberg format_version {v} (supported: 2, 3)"
        ))))
    }
}
