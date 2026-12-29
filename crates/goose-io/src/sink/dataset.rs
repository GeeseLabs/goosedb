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

//! Publication rules for single files and directories of independently encoded parts.

use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_ir::Schema;

use super::SinkCommitSummary;
use super::SinkConfig;
use super::SinkFormat;
use super::SinkWriteMode;
use super::StagedDataFile;
use super::lock::RemoteDatasetCommit;
use super::lock::RemoteSingleFileCommit;
use super::lock::commit_local_dir_atomic;
use super::lock::commit_local_single_file;
use super::lock::commit_remote_dataset_files;
use super::lock::commit_remote_single_file;
use super::lock::dir_is_empty;
use super::lock::validate_local_dir_overwrite_target;
use super::text::TextPartWriter;
use crate::IoError;
use crate::ParquetTableSource;
use crate::TableSource;
use crate::adaptive_encoder::AdaptiveParquetWriter;
use crate::adaptive_encoder::ParquetEncodeReport;
use crate::iceberg::metadata::try_is_iceberg_table_dir;
use crate::object_store::ObjectStore;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::redact_uri;

/// Check a destination selected for writing during a multi-table load. Publication
/// repeats these checks against the current inventory or committed native catalog.
pub fn validate_sample_target(
    config: &SinkConfig,
    schema: &Schema,
    expected_rows: u64,
) -> exn::Result<(), IoError> {
    let location = config.target_location();
    config.validate_dataset_target(&location)?;
    super::validate_partition_columns(config, schema)?;
    match config.format {
        SinkFormat::Iceberg => check_iceberg_directory(config, &[], |location| {
            crate::iceberg::writer::preflight_existing_overwrite(
                location,
                &config.credentials,
                schema,
                &config.partition_by,
                &config.iceberg_write_options(),
                expected_rows,
            )
        })?,
        SinkFormat::Parquet | SinkFormat::Goose | SinkFormat::Csv | SinkFormat::Jsonl
            if config.write_mode == SinkWriteMode::Overwrite && !config.is_single_file_target() =>
        {
            if crate::is_remote_uri(&location) {
                let store = OpenDalObjectStore::from_uri(&location, config.credentials.clone())?;
                existing_keys(config, &store, &crate::canonicalize_remote_uri(&location)?)?;
            } else {
                validate_local_dir_overwrite_target(config)?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub(super) fn validate_iceberg_overwrite(
    config: &SinkConfig,
    staged: &[StagedDataFile],
) -> exn::Result<(), IoError> {
    check_iceberg_directory(config, staged, |location| {
        crate::iceberg::writer::resolve_existing_iceberg_write_format(
            location,
            &config.credentials,
            config.iceberg_catalog.as_ref(),
        )
        .map(|format| format.is_some())
    })
}

fn check_iceberg_directory(
    config: &SinkConfig,
    staged: &[StagedDataFile],
    existing: impl FnOnce(&str) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    if config.write_mode != SinkWriteMode::Overwrite {
        return Ok(());
    }
    let location = config.target_location();
    let mut occupied = false;
    crate::location::visit_directory(&location, &config.credentials, |name, dir| {
        if !dir || !matches!(name, "metadata" | "data" | ".goose-compaction") {
            exn::bail!(IoError::cas_conflict(
                "Cannot overwrite Iceberg directory containing unrelated entries"
            ));
        }
        occupied = true;
        Ok(())
    })?;
    // DROP TABLE without PURGE keeps the files of a table. Once the catalog confirms that the
    // name is free, they belong to no table and the new one writes beside them, as CREATE does.
    let creates = config
        .iceberg_catalog
        .as_ref()
        .is_some_and(|bound| bound.base.is_none());
    if !occupied || creates || existing(&location)? {
        return Ok(());
    }
    // Remote workers upload under data/ before the coordinator publishes new metadata.
    if crate::is_remote_uri(&location) && !staged.is_empty() {
        let uploads: BTreeSet<_> = staged
            .iter()
            .filter_map(|file| file.remote_uri.as_deref())
            .collect();
        let store = OpenDalObjectStore::from_uri(&location, config.credentials.clone())?;
        let entries = crate::run_io(async move { store.list_entries(&location, true).await })?;
        if entries
            .iter()
            .all(|entry| entry.is_dir || uploads.contains(entry.uri.as_str()))
        {
            return Ok(());
        }
    }
    exn::bail!(IoError::data_corruption(
        "Cannot overwrite a non-empty directory without Iceberg metadata"
    ))
}

fn existing_keys(
    config: &SinkConfig,
    store: &OpenDalObjectStore,
    target: &str,
) -> exn::Result<Vec<String>, IoError> {
    let st = store.clone();
    let target_c = target.to_owned();
    let entries = match crate::run_io(async move { st.list_entries(&target_c, true).await }) {
        Ok(entries) => entries,
        Err(e) if e.code == ErrorCode::TableNotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let prefix = format!("{}/", target.trim_end_matches('/'));
    let extension = config.part_file_extension();
    let overwrite = config.write_mode == SinkWriteMode::Overwrite;
    let mut keys = Vec::new();
    for entry in entries {
        let relative = entry
            .uri
            .strip_prefix(&prefix)
            .ok_or_else(|| IoError::cas_conflict("Listed object is outside the sink directory"))?;
        let entry_kind =
            crate::dataset_layout::classify_relative_entry(relative, entry.is_dir, extension);
        if overwrite {
            let leaf = relative.rsplit('/').next().unwrap_or(relative);
            if leaf.ends_with("$folder$")
                && !crate::dataset_layout::is_benign_folder_marker(
                    leaf,
                    entry.is_dir,
                    entry.content_length,
                )
            {
                exn::bail!(crate::dataset_layout::destructive_entry_error(
                    crate::dataset_layout::DatasetEntryKind::ForeignUnknown,
                    &redact_uri(&entry.uri)
                ));
            }
            if entry_kind.blocks_destructive_write() {
                exn::bail!(crate::dataset_layout::destructive_entry_error(
                    entry_kind,
                    &redact_uri(&entry.uri)
                ));
            }
            if !entry.is_dir {
                keys.push(entry.uri);
            }
            continue;
        }
        if entry.is_dir {
            continue;
        }
        if relative
            .strip_prefix("metadata/")
            .is_some_and(crate::iceberg::metadata::is_metadata_marker)
        {
            exn::bail!(IoError::cas_conflict(
                "Cannot publish dataset files in an Iceberg table"
            ));
        }
        if !crate::dataset_layout::should_skip_relative_path_on_read(relative, false)
            && crate::location::dataset_filename(relative, extension)
        {
            keys.push(entry.uri);
        }
    }
    Ok(keys)
}

/// Inspects an existing Parquet directory target (local or remote) to reconcile Hive partition
/// routing and `PathOnlyHive` physical column projection before staging or committing parts.
pub(super) fn resolve_parquet_existing_layout(
    config: &SinkConfig,
    schema: &Schema,
) -> exn::Result<Option<crate::dataset_layout::AppendSchemaDecision>, IoError> {
    if config.format != SinkFormat::Parquet || config.is_single_file_target() {
        return Ok(None);
    }
    let location = config.target_location();
    let is_remote = crate::is_remote_uri(&location);
    if !is_remote {
        let path = crate::local_path_from_location(&location)?;
        if !path.is_dir() {
            return Ok(None);
        }
        if discover_parquet_files(&path)?.is_empty() {
            return Ok(None);
        }
    }
    let source = match ParquetTableSource::open_locations(
        "sink_layout_probe",
        vec![location],
        config.credentials.clone(),
    ) {
        Ok(source) => source,
        Err(err) if err.code == ErrorCode::TableNotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    if config.write_mode == SinkWriteMode::Append {
        // Defer incompatible-schema errors to authoritative commit-time validation under the
        // target lock (`commit_local` / `commit_remote`), which cleans up staging atomically.
        return Ok(crate::dataset_layout::validate_append_schema(
            source.schema(),
            source.physical_schema(),
            source.partition_layout(),
            schema,
            &config.partition_by,
            "Parquet",
        )
        .ok());
    }
    if config.write_mode == SinkWriteMode::Overwrite
        && matches!(
            source.partition_layout().encoding,
            Some(
                crate::dataset_layout::PartitionColumnEncoding::PathOnlyHive
                    | crate::dataset_layout::PartitionColumnEncoding::Mixed
            )
        )
        && !config.partition_by.is_empty()
    {
        let non_part =
            crate::dataset_layout::project_non_partition_schema(schema, &config.partition_by);
        return Ok(Some(crate::dataset_layout::AppendSchemaDecision {
            effective_partition_by: config.partition_by.clone(),
            strip_partition_columns_in_file: !non_part.is_empty(),
        }));
    }
    Ok(None)
}

fn validate_existing(
    config: &SinkConfig,
    target: &str,
    keys: &[String],
    schema: &Schema,
) -> exn::Result<(), IoError> {
    if keys.is_empty() {
        return Ok(());
    }
    let parquet = config.format == SinkFormat::Parquet;
    let goose = config.format == SinkFormat::Goose;
    if config.write_mode == SinkWriteMode::ErrorIfExists {
        let kind = if parquet {
            "Parquet"
        } else if goose {
            "Goose"
        } else {
            "output"
        };
        exn::bail!(IoError::cas_conflict(format!(
            "Target remote path '{}' already contains {kind} files",
            redact_uri(target)
        )));
    }
    if (parquet || goose) && config.write_mode == SinkWriteMode::Append {
        if parquet {
            let source = ParquetTableSource::open_locations(
                "sink_append",
                vec![target.to_owned()],
                config.credentials.clone(),
            )?;
            crate::dataset_layout::validate_append_schema(
                source.schema(),
                source.physical_schema(),
                source.partition_layout(),
                schema,
                &config.partition_by,
                "Parquet",
            )?;
        } else {
            let sample = keys
                .iter()
                .max()
                .expect("existing keys are not empty")
                .clone();
            let file =
                crate::goose_db::GooseFile::open_location(&sample, config.credentials.clone())?;
            if !file.schema().same_layout(schema) {
                exn::bail!(IoError::type_mismatch(
                    "Goose APPEND schema does not match the existing remote dataset"
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn prepare_remote(
    config: &SinkConfig,
    schema: &Schema,
    store: &OpenDalObjectStore,
    target: &str,
) -> exn::Result<(), IoError> {
    let parquet = config.format == SinkFormat::Parquet;
    let goose = config.format == SinkFormat::Goose;
    if config.is_single_file_target() {
        if config.write_mode == SinkWriteMode::Append {
            let ext = config.part_file_extension();
            let hint = if parquet || goose {
                " or Iceberg format"
            } else {
                ""
            };
            exn::bail!(IoError::data_corruption(format!(
                "Cannot APPEND to a single .{ext} file; use a directory target{hint}"
            )));
        }
        if config.write_mode == SinkWriteMode::ErrorIfExists && {
            let st = store.clone();
            let t = target.to_owned();
            crate::run_io(async move { st.file_len(&t).await }).is_ok()
        } {
            let label = if parquet {
                "Parquet file"
            } else if goose {
                "Goose file"
            } else {
                "file"
            };
            exn::bail!(IoError::cas_conflict(format!(
                "Target remote {label} already exists: '{}'",
                redact_uri(target)
            )));
        }
    } else {
        validate_existing(
            config,
            target,
            &existing_keys(config, store, target)?,
            schema,
        )?;
    }
    Ok(())
}

fn empty_append(config: &SinkConfig, target_path: PathBuf) -> SinkCommitSummary {
    SinkCommitSummary {
        target_path,
        format: config.format.clone(),
        write_mode: config.write_mode,
        rows_written: 0,
        files_written: 0,
        bytes_written: 0,
        output_files: Vec::new(),
        snapshot_id: None,
        format_version: None,
        encode_reports: Vec::new(),
    }
}

pub(super) fn commit_remote(
    config: &SinkConfig,
    target_location: &str,
    schema: &Schema,
    staged_files: Vec<StagedDataFile>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let canonical = crate::canonicalize_remote_uri(target_location)?;
    let target_location = canonical.as_str();
    let store = Arc::new(OpenDalObjectStore::from_uri(
        target_location,
        config.credentials.clone(),
    )?);
    let trimmed = target_location.trim_end_matches('/');
    let mut remote_artifacts = RemoteCommitArtifacts::new(Arc::clone(&store));
    let mut preuploaded = BTreeSet::new();
    for uri in staged_files.iter().filter_map(|f| f.remote_uri.as_ref()) {
        preuploaded.insert(uri.clone());
        remote_artifacts.push(uri.clone());
    }
    let parquet = config.format == SinkFormat::Parquet;
    let goose = config.format == SinkFormat::Goose;
    let empty_part = || -> exn::Result<(Vec<u8>, Option<ParquetEncodeReport>), IoError> {
        if parquet {
            let writer =
                AdaptiveParquetWriter::new_in_memory(schema, config.encoder.clone(), None)?;
            let (bytes, summary) = writer.finish_to_vec()?;
            Ok((bytes, Some(summary.encode_report)))
        } else if goose {
            let bytes =
                crate::goose_db::empty_goose_file_bytes(schema, &config.goose_write_options())?;
            Ok((bytes, None))
        } else {
            let writer = TextPartWriter::new_in_memory(schema, config)?;
            let (bytes, _, _) = writer.finish_to_vec()?;
            Ok((bytes, None))
        }
    };
    if config.is_single_file_target() {
        return commit_remote_single_file(
            config,
            RemoteSingleFileCommit {
                store: &store,
                target_location,
                trimmed,
                single_label: &format!(".{}", config.part_file_extension()),
                staged_files,
                remote_artifacts,
            },
            || {
                let (bytes, report) = empty_part()?;
                Ok((bytes, report.into_iter().collect()))
            },
        );
    }
    let mut existing_keys = existing_keys(config, &store, trimmed)?;
    existing_keys.retain(|k| !preuploaded.contains(k));
    validate_existing(config, trimmed, &existing_keys, schema)?;
    if (parquet || goose)
        && config.write_mode == SinkWriteMode::Append
        && !existing_keys.is_empty()
        && staged_files.is_empty()
    {
        remote_artifacts.disarm();
        return Ok(empty_append(config, PathBuf::from(trimmed)));
    }
    commit_remote_dataset_files(
        config,
        RemoteDatasetCommit {
            store: &store,
            trimmed,
            staged_files,
            existing_keys,
            remote_artifacts,
            allow_empty_part_on_empty: parquet
                || goose
                || config.write_mode != SinkWriteMode::Append,
            keep_encode_reports: parquet,
        },
        empty_part,
    )
}

fn first_local_goose_file(dir: &Path) -> exn::Result<Option<PathBuf>, IoError> {
    let mut stack = vec![dir.to_path_buf()];
    let mut found: Option<PathBuf> = None;
    while let Some(cur) = stack.pop() {
        let entries = match crate::local_io::read_dir(&cur) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(crate::local_access_error(&cur, e).into()),
        };
        for entry in entries {
            let entry = entry.map_err(|e| crate::local_access_error(&cur, e))?;
            let path = entry.path();
            let ft = entry
                .file_type()
                .map_err(|e| crate::local_access_error(&path, e))?;
            if entry
                .file_name()
                .to_str()
                .is_some_and(|name| crate::dataset_layout::should_skip_on_read(name, ft.is_dir()))
            {
                continue;
            }
            if ft.is_dir() {
                stack.push(path);
            } else if ft.is_file()
                && path
                    .extension()
                    .and_then(|e| e.to_str())
                    .is_some_and(|e| e.eq_ignore_ascii_case("goose"))
                && found.as_ref().is_none_or(|prev| &path > prev)
            {
                found = Some(path);
            }
        }
    }
    Ok(found)
}

pub(super) fn commit_local(
    config: &SinkConfig,
    schema: &Schema,
    staged_files: Vec<StagedDataFile>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let target = &config.target_path;
    let parquet = config.format == SinkFormat::Parquet;
    let goose = config.format == SinkFormat::Goose;
    let empty_part = |path: &Path| -> exn::Result<(u64, Option<ParquetEncodeReport>), IoError> {
        if parquet {
            let summary =
                AdaptiveParquetWriter::new(path, schema, config.encoder.clone())?.finish()?;
            Ok((summary.bytes_written, Some(summary.encode_report)))
        } else if goose {
            let summary = crate::goose_db::GooseFile::write_batches(
                path,
                schema,
                &[],
                config.goose_write_options(),
                SinkWriteMode::Overwrite,
            )?;
            Ok((summary.file_bytes, None))
        } else {
            let (_, _, bytes) = TextPartWriter::new_file(path, schema, config)?.finish_file()?;
            Ok((bytes, None))
        }
    };
    if config.is_single_file_target() {
        return commit_local_single_file(
            config,
            staged_files,
            &format!(".{}", config.part_file_extension()),
            |path| {
                let (bytes, report) = empty_part(path)?;
                Ok((bytes, report.into_iter().collect()))
            },
        );
    }
    if try_is_iceberg_table_dir(target)? {
        exn::bail!(IoError::data_corruption(format!(
            "Cannot publish a dataset directory over an Iceberg table: {}",
            target.display()
        )));
    }
    if config.write_mode == SinkWriteMode::ErrorIfExists
        && target.exists()
        && (target.is_file() || !dir_is_empty(target)?)
    {
        exn::bail!(IoError::cas_conflict(format!(
            "Target path already exists and is non-empty: {}",
            target.display()
        )));
    }
    if target.is_file() {
        let message = if (parquet || goose) && config.write_mode == SinkWriteMode::Append {
            "Cannot APPEND to a non-directory file"
        } else {
            "Target directory path is an existing file"
        };
        exn::bail!(IoError::internal(format!(
            "{message}: {}",
            target.display()
        )));
    }
    if config.write_mode == SinkWriteMode::Overwrite {
        validate_local_dir_overwrite_target(config)?;
    }
    if (parquet || goose) && target.exists() && config.write_mode == SinkWriteMode::Append {
        if parquet {
            let existing = discover_parquet_files(target)?;
            if !existing.is_empty() {
                let source = ParquetTableSource::open_locations(
                    "sink_append",
                    vec![target.to_string_lossy().into_owned()],
                    config.credentials.clone(),
                )?;
                crate::dataset_layout::validate_append_schema(
                    source.schema(),
                    source.physical_schema(),
                    source.partition_layout(),
                    schema,
                    &config.partition_by,
                    "Parquet",
                )?;
                if staged_files.is_empty() {
                    return Ok(empty_append(config, target.clone()));
                }
            }
        } else if let Some(sample) = first_local_goose_file(target)? {
            let file = crate::goose_db::GooseFile::open_location(
                &sample.to_string_lossy(),
                config.credentials.clone(),
            )?;
            if !file.schema().same_layout(schema) {
                exn::bail!(IoError::type_mismatch(
                    "Goose APPEND schema does not match the existing dataset"
                ));
            }
            if staged_files.is_empty() {
                return Ok(empty_append(config, target.clone()));
            }
        }
    }
    commit_local_dir_atomic(
        config,
        staged_files,
        parquet || goose || config.write_mode != SinkWriteMode::Append,
        parquet,
        empty_part,
    )
}

fn collect_local_files_by_extension(
    dir: &Path,
    ext: &str,
    out: &mut Vec<PathBuf>,
) -> exn::Result<(), IoError> {
    let entries = crate::local_io::read_dir(dir).map_err(|e| {
        IoError::internal(format!("Failed to read directory {}: {e}", dir.display()))
    })?;
    for entry in entries {
        let entry = entry.map_err(|e| {
            IoError::internal(format!("Directory entry error in {}: {e}", dir.display()))
        })?;
        let path = entry.path();
        let file_type = entry.file_type().map_err(|e| {
            IoError::internal(format!("Failed to read type of {}: {e}", path.display()))
        })?;
        if entry.file_name().to_str().is_some_and(|name| {
            crate::dataset_layout::should_skip_on_read(name, file_type.is_dir())
        }) {
            continue;
        }
        if file_type.is_dir() {
            collect_local_files_by_extension(&path, ext, out)?;
        } else if file_type.is_file()
            && path
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| crate::dataset_layout::matches_dataset_extension(e, ext))
        {
            out.push(path);
        }
    }
    Ok(())
}

/// Recursively discovers all `.parquet` files under `path` (or returns `[path]` if it is a
/// single `.parquet` file), skipping hidden/staging directories (`.goose-tmp-*`, etc.),
/// in deterministic sorted order.
pub fn discover_parquet_files(path: &Path) -> exn::Result<Vec<PathBuf>, IoError> {
    if !path.exists() {
        return Err(exn::Exn::new(IoError::internal(format!(
            "Path does not exist: {}",
            path.display()
        ))));
    }
    if path.is_file() {
        if path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| crate::dataset_layout::matches_dataset_extension(e, "parquet"))
        {
            return Ok(vec![path.to_path_buf()]);
        }
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "File is not a .parquet file: {}",
            path.display()
        ))));
    }
    let mut files = Vec::new();
    collect_local_files_by_extension(path, "parquet", &mut files)?;
    files.sort();
    Ok(files)
}
