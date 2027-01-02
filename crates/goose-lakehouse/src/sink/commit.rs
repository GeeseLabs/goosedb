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

//! Remote sink preflight, aborted-run cleanup, and atomic commit publication across dataset,
//! custom driver, generic CAS catalog, and Apache Iceberg targets.

use std::collections::BTreeSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkWriteMode;

use crate::IoError;
use crate::child_uri;
use crate::glob_hive::absolute_local_path;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::writer::IcebergTableWriter;
use crate::iceberg::writer::resolve_iceberg_write_layout_location;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::redact_uri;
use crate::sink::DriverSinkOutcome;
use crate::sink::SinkCommitSummary;
use crate::sink::SinkConfig;
use crate::sink::SinkLockToken;
use crate::sink::StagedDataFile;
use crate::sink::catalog;
use crate::sink::dataset;
use crate::sink::hive;
use crate::sink::hive::partition_columns;
use crate::sink::hive::staged_files_to_iceberg;
use crate::sink::lock;
use crate::sink::lock::STAGING_DIR_PREFIX;
use crate::sink::lock::delete_remote_objects;
use crate::sink::lock::dir_is_empty;
use crate::sink::lock::remote_single_file_staging_prefix;
use crate::sink::lock::validate_relative_file;
use crate::sink::lock::validate_sink_run_id;
use crate::sink::lock::validate_staging_dir_location;

/// Pre-validates a remote object-storage sink on the coordinator before launching workers so
/// conflicts and schema mismatches fail fast before any worker uploads objects.
pub fn prepare_remote_sink(config: &SinkConfig, schema: &Schema) -> exn::Result<(), IoError> {
    let (host, io) = crate::object_store::default_host_and_io();
    prepare_remote_sink_in(&host, &io, config, schema)
}

/// Pre-validates a remote object-storage sink bound explicitly to `host` and `io`.
pub fn prepare_remote_sink_in(
    host: &Arc<goose_ir::GlobalContext>,
    io: &Arc<crate::IoGlobalContext>,
    config: &SinkConfig,
    schema: &Schema,
) -> exn::Result<(), IoError> {
    let lh = crate::LakehouseGlobalContext::of(host);
    let target_loc = config.target_location();
    config.check_target_write(&target_loc)?;
    if config.is_custom() {
        let driver = config
            .resolve_custom_driver_in(&lh)?
            .expect("custom sink driver checked");
        validate_partition_columns(config, schema)?;
        if config.is_single_file_target_in(&lh) && !config.partition_by.is_empty() {
            exn::bail!(IoError::invalid_sql(
                "Cannot partition a single-file custom sink"
            ));
        }
        config.validate_dataset_target(&target_loc)?;
        if is_remote_uri(&target_loc) {
            return driver.prepare_remote_sink(config, schema);
        }
        return Ok(());
    }
    config.validate_write_options(schema)?;
    validate_partition_columns(config, schema)?;
    config.validate_dataset_target(&target_loc)?;
    if config.is_single_file_target_in(&lh) && config.write_mode == SinkWriteMode::Append {
        let suffix = if config.format == SinkFormat::Parquet {
            "; use a directory target or Iceberg format"
        } else {
            "; use a directory target"
        };
        exn::bail!(IoError::data_corruption(format!(
            "Cannot APPEND to a single .{} file{suffix}",
            config.part_file_extension()
        )));
    }
    if let Some(cas) = &config.cas_generic_catalog {
        let catalog = crate::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open_for_host(
            Arc::clone(host),
            Arc::clone(io),
            &cas.warehouse,
            config.credentials.clone(),
        )?;
        catalog.preflight_generic_sink(cas, &config.table_properties, &config.write_origin)?;
        catalog.check_no_local_symlinks(&target_loc)?;
        if let Some(next) = config.versioned_target(&lock::new_run_id_for_host(host)) {
            // The write goes to a new directory. Only catalog-owned current files will be removed.
            catalog.check_no_local_symlinks(&next)?;
            if let Some(current) = catalog.load_generic_table(&cas.namespace, &cas.name)? {
                let location = crate::location::StorageLocation::parse(&current.pointer.location)?;
                if crate::iceberg::s3_cas_catalog::pointer_has_managed_location(
                    &current.pointer.properties,
                ) && catalog::catalog_owned_location(cas, location.as_str()).is_some()
                {
                    catalog.check_no_local_symlinks(&current.pointer.location)?;
                    crate::validate_dataset_ancestors(location.as_str(), &config.credentials)?;
                    crate::location::DatasetInventory::validate(
                        location.as_str(),
                        &current.pointer.format,
                        &config.credentials,
                    )?;
                }
            }
            return Ok(());
        }
    }
    if !is_remote_uri(&target_loc) {
        return Ok(());
    }
    if config.is_single_file_target_in(&lh) && !config.partition_by.is_empty() {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Cannot use PARTITION BY with a single {} file target; use a directory path",
            config.part_file_extension()
        ))));
    }
    let trimmed = target_loc.trim_end_matches('/');
    let store = OpenDalObjectStore::from_uri_for_host(
        Arc::clone(host),
        trimmed,
        config.credentials.clone(),
    )?;
    match config.format {
        SinkFormat::Parquet | SinkFormat::Goose | SinkFormat::Jsonl | SinkFormat::Csv => {
            dataset::prepare_remote(config, schema, &store, trimmed)?
        }
        SinkFormat::Iceberg => {
            let write_options = config.iceberg_write_options();
            if config.iceberg_catalog.is_none()
                && config.write_mode == SinkWriteMode::ErrorIfExists
                && let Some((_, _, existing_meta)) =
                    find_latest_metadata_location_in_store(&store, trimmed)?
                && !crate::iceberg::writer::preflight_idempotent_replay(
                    &existing_meta,
                    trimmed,
                    &write_options,
                )?
            {
                return Err(exn::Exn::new(IoError::cas_conflict(format!(
                    "Iceberg table already exists at '{}'",
                    redact_uri(trimmed)
                ))));
            }
            if config.expected_version.is_checked() {
                crate::iceberg::writer::preflight_expected_snapshot_id(
                    trimmed,
                    &store,
                    &write_options,
                    &config.credentials,
                )?;
            }
            if config.write_mode == SinkWriteMode::Append || config.iceberg_base_spec.is_some() {
                resolve_iceberg_write_layout_location(
                    trimmed,
                    schema,
                    config.write_mode,
                    &config.credentials,
                    config.requested_iceberg_data_format()?,
                    &write_options,
                )?;
            }
        }
        SinkFormat::Memory => exn::bail!(IoError::invalid_sql("Memory sink requires a session")),
        SinkFormat::Custom(_) => exn::bail!(IoError::internal("Missing custom sink driver")),
    }
    Ok(())
}

/// Best-effort cleanup of remote staged objects written by workers for an aborted or cancelled
/// sink run before commit.
pub fn cleanup_aborted_remote_sink(config: &SinkConfig, run_id: &str) {
    let (host, io) = crate::object_store::default_host_and_io();
    let lh = crate::LakehouseGlobalContext::of(&host);
    cleanup_aborted_remote_sink_in(&host, &io, &lh, config, run_id);
}

/// Best-effort cleanup of remote staged objects bound explicitly to `host`, `io` and `lh`.
pub fn cleanup_aborted_remote_sink_in(
    host: &Arc<goose_ir::GlobalContext>,
    io: &crate::IoGlobalContext,
    lh: &crate::LakehouseGlobalContext,
    config: &SinkConfig,
    run_id: &str,
) {
    let target_loc = config.write_location(run_id);
    if !is_remote_uri(&target_loc)
        || validate_sink_run_id(run_id).is_err()
        || config
            .credentials
            .location_policy()
            .check_write_path(&target_loc)
            .is_err()
    {
        return;
    }
    if let Ok(Some(driver)) = config.resolve_custom_driver_in(lh) {
        // Cleanup hooks are best-effort and may run while a driver panic unwinds.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            driver.cleanup_aborted_remote_sink(config, run_id);
        }));
    }
    sweep_uncommitted_remote_run_objects(host, io, lh, config, run_id, &BTreeSet::new());
}

pub(crate) fn sweep_uncommitted_remote_run_objects(
    host: &Arc<goose_ir::GlobalContext>,
    io: &crate::IoGlobalContext,
    lh: &crate::LakehouseGlobalContext,
    config: &SinkConfig,
    run_id: &str,
    committed_uris: &BTreeSet<String>,
) {
    let target_loc = config.write_location(run_id);
    if validate_sink_run_id(run_id).is_err()
        || config
            .credentials
            .location_policy()
            .check_write_path(&target_loc)
            .is_err()
    {
        return;
    }
    let Ok(target_loc) = crate::canonicalize_remote_uri(&target_loc) else {
        return;
    };
    let trimmed = target_loc.trim_end_matches('/');
    let part_prefix = format!("part-{run_id}-");
    let (scope, recursive, key_prefix, check_part_name) = match &config.format {
        SinkFormat::Memory => return,
        SinkFormat::Iceberg => {
            let prefix = child_uri(trimmed, &format!("data/staged-{run_id}"));
            if io.take_uncertain_uploads(&prefix) {
                return;
            }
            (prefix.clone(), true, format!("{prefix}/"), false)
        }
        _ if io.has_uncertain_uploads(&catalog::uncertain_run_marker(trimmed, run_id))
            || io.has_uncertain_uploads(trimmed) =>
        {
            return;
        }
        _ if config.is_single_file_target_in(lh) => {
            let Ok(prefix) = remote_single_file_staging_prefix(trimmed, run_id) else {
                return;
            };
            let (parent, _) = prefix
                .rsplit_once('/')
                .expect("staging prefix has a parent");
            (parent.to_owned(), false, prefix, true)
        }
        _ => (trimmed.to_owned(), true, format!("{trimmed}/"), true),
    };
    let Ok(store) = OpenDalObjectStore::from_uri_for_host(
        Arc::clone(host),
        trimmed,
        config.credentials.clone(),
    ) else {
        return;
    };
    let st = store.clone();
    let scope_c = scope.clone();
    let Ok(entries) =
        lock::run_cleanup_for_store(
            &store,
            async move { st.list_entries(&scope_c, recursive).await },
        )
    else {
        return;
    };
    let uncommitted: Vec<String> = entries
        .into_iter()
        .filter(|entry| {
            !entry.is_dir
                && entry.uri.strip_prefix(&key_prefix).is_some_and(|key| {
                    !check_part_name
                        || key
                            .rsplit('/')
                            .next()
                            .is_some_and(|name| matches_sink_run_part(name, &part_prefix))
                })
                && !committed_uris.contains(&entry.uri)
                && config
                    .credentials
                    .location_policy()
                    .check_write_path(&entry.uri)
                    .is_ok()
        })
        .map(|entry| entry.uri)
        .collect();
    let _ = delete_remote_objects(&store, &uncommitted, true);
}

fn matches_sink_run_part(name: &str, part_prefix: &str) -> bool {
    let Some(suffix) = name.strip_prefix(part_prefix) else {
        return false;
    };
    let digits = |value: &str| !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit());
    let Some((worker, rest)) = suffix
        .strip_prefix('w')
        .and_then(crate::dataset_layout::split_writer_shard)
    else {
        return false;
    };
    let Some((driver, file)) = rest.split_once('-') else {
        return false;
    };
    digits(worker)
        && digits(driver)
        && file
            .split_once('.')
            .is_some_and(|(sequence, _)| digits(sequence))
}

/// Atomically commits staged files from all driver shards to `config.target_path`.
///
/// Guarantees staging directories referenced by `outcomes` are cleaned up on both
/// success and error so no `.goose-tmp-*` directories leak on failure.
pub fn commit_sink(
    config: &SinkConfig,
    schema: &Schema,
    outcomes: Vec<DriverSinkOutcome>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let (host, io) = crate::object_store::default_host_and_io();
    commit_sink_in(&host, &io, config, schema, outcomes)
}

/// Atomically commits staged files from all driver shards bound explicitly to `host` and `io`.
pub fn commit_sink_in(
    host: &Arc<goose_ir::GlobalContext>,
    io: &Arc<crate::IoGlobalContext>,
    config: &SinkConfig,
    schema: &Schema,
    outcomes: Vec<DriverSinkOutcome>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let lh = crate::LakehouseGlobalContext::of(host);
    let raw_location = config.target_location();
    let remote = is_remote_uri(&raw_location);
    let mut cleanup = SinkCommitCleanup {
        host,
        io,
        lh: &lh,
        target_location: raw_location.clone(),
        remote,
        published_location: None,
        remote_abort: None,
        staging_dirs: BTreeSet::new(),
    };
    config.check_target_write(&raw_location)?;
    let target_loc = if remote {
        crate::canonicalize_remote_uri(&raw_location)?
    } else {
        raw_location
    };
    cleanup.target_location.clone_from(&target_loc);
    cleanup.staging_dirs = outcomes
        .iter()
        .map(|outcome| &outcome.staging_dir)
        .filter(|dir| validate_staging_dir_location(&target_loc, dir).is_ok())
        .cloned()
        .collect();
    let mut committed_uris = BTreeSet::new();
    if remote {
        committed_uris.extend(outcomes.iter().flat_map(|outcome| {
            outcome
                .staged_files
                .iter()
                .filter_map(|file| file.remote_uri.clone())
        }));
    }
    if !config.is_custom() {
        config.validate_write_options(schema)?;
    }
    let generic = match &config.cas_generic_catalog {
        Some(cas) => {
            let catalog = crate::iceberg::s3_cas_catalog::S3CasCatalogAdapter::open_for_host(
                Arc::clone(host),
                Arc::clone(io),
                &cas.warehouse,
                config.credentials.clone(),
            )?;
            catalog.preflight_generic_sink(cas, &config.table_properties, &config.write_origin)?;
            Some((cas, catalog))
        }
        None => None,
    };
    if remote {
        cleanup.remote_abort = Some(config);
        config.validate_dataset_target(&target_loc)?;
        cleanup.remote_abort = None;
    }
    let summary = if let Some((cas, catalog)) = &generic {
        let sink = catalog::GenericCatalogSink {
            host,
            io,
            lh: &lh,
            config,
            cas,
            catalog,
            schema,
            target: &target_loc,
            run_ids: cleanup
                .staging_dirs
                .iter()
                .filter_map(|dir| staging_run_id(dir).map(str::to_owned))
                .collect(),
        };
        match sink.commit(outcomes) {
            Ok(outcome) => {
                let summary = outcome.into_result()?;
                cleanup.published_location = summary.target_path.to_str().map(str::to_owned);
                summary
            }
            Err(error) => {
                if remote && !IoError::sink_output_published(&error) {
                    cleanup.remote_abort = Some(config);
                }
                return Err(error);
            }
        }
    } else if config.is_custom() {
        cleanup.remote_abort = remote.then_some(config);
        let summary = commit_custom(&lh, config, schema, &target_loc, outcomes)?;
        cleanup.remote_abort = None;
        summary
    } else if remote {
        commit_sink_remote(host, config, &target_loc, schema, outcomes)?
    } else {
        let mut local = config.clone();
        local.target_path = absolute_local_path(&target_loc)?;
        let _lock = lock::lock_dataset_target(&local, &outcomes)?;
        commit_sink_inner(host, &local, &target_loc, schema, outcomes)?
    };
    if remote {
        committed_uris.extend(
            summary
                .output_files
                .iter()
                .filter_map(|path| crate::canonicalize_remote_uri(path.to_str()?).ok()),
        );
        for dir in &cleanup.staging_dirs {
            if let Some(run_id) = staging_run_id(dir) {
                sweep_uncommitted_remote_run_objects(
                    host,
                    io,
                    &lh,
                    config,
                    run_id,
                    &committed_uris,
                );
            }
        }
    }
    Ok(summary.redact_locations())
}

fn staging_run_id(dir: &Path) -> Option<&str> {
    dir.file_name()?.to_str()?.strip_prefix(STAGING_DIR_PREFIX)
}

struct SinkCommitCleanup<'a> {
    host: &'a Arc<goose_ir::GlobalContext>,
    io: &'a crate::IoGlobalContext,
    lh: &'a crate::LakehouseGlobalContext,
    target_location: String,
    remote: bool,
    /// The new directory of a versioned overwrite.
    published_location: Option<String>,
    remote_abort: Option<&'a SinkConfig>,
    staging_dirs: BTreeSet<PathBuf>,
}

impl Drop for SinkCommitCleanup<'_> {
    fn drop(&mut self) {
        for location in std::iter::once(&self.target_location).chain(&self.published_location) {
            if !self.remote {
                crate::location::invalidate_local_snapshots_in(self.io, location);
            }
            crate::caching::invalidate_process_cache_version_in(self.io, location);
            crate::caching::invalidate_process_cache_version_prefix_in(self.io, location);
        }
        for dir in &self.staging_dirs {
            if !self.remote {
                lock::cleanup_staging_dir_in(self.lh, dir);
            }
            if let Some(config) = self.remote_abort
                && let Some(run_id) = staging_run_id(dir)
            {
                cleanup_aborted_remote_sink_in(self.host, self.io, self.lh, config, run_id);
            }
        }
    }
}

pub(crate) fn commit_custom(
    lh: &crate::LakehouseGlobalContext,
    config: &SinkConfig,
    schema: &Schema,
    target_location: &str,
    outcomes: Vec<DriverSinkOutcome>,
) -> exn::Result<SinkCommitSummary, IoError> {
    config
        .credentials
        .location_policy()
        .check_write_path(target_location)?;
    let driver = config
        .resolve_custom_driver_in(lh)?
        .ok_or_else(|| IoError::internal("Missing custom sink driver"))?;
    validate_partition_columns(config, schema)?;
    let mut config = config.clone();
    let guard;
    if is_remote_uri(target_location) {
        config.target_path = PathBuf::from(target_location);
    } else {
        config.target_path = absolute_local_path(target_location)?;
        guard = Arc::new(parking_lot::Mutex::new(lock::lock_dataset_target(
            &config, &outcomes,
        )?));
        config.publication_lock = Some(SinkLockToken(Arc::downgrade(&guard)));
    }
    let files =
        collect_and_validate_staged_files(&config, target_location, target_location, outcomes)?;
    let mut summary = driver.commit_sink(&config, schema, files)?;
    summary.format = config.format;
    Ok(summary)
}

/// Checks that the parts belong to the run staged beside `target_location`. Remote parts must be
/// inside `write_location`, which differs from the target in a versioned overwrite.
pub(crate) fn collect_and_validate_staged_files(
    config: &SinkConfig,
    target_location: &str,
    write_location: &str,
    outcomes: Vec<DriverSinkOutcome>,
) -> exn::Result<Vec<StagedDataFile>, IoError> {
    let remote_target = is_remote_uri(target_location);
    let canonical_target;
    let target_location = if remote_target {
        canonical_target = crate::canonicalize_remote_uri(target_location)?;
        canonical_target.as_str()
    } else {
        target_location
    };
    let canonical_write;
    let write_location = if remote_target {
        canonical_write = crate::canonicalize_remote_uri(write_location)?;
        canonical_write.as_str()
    } else {
        write_location
    };
    let trimmed_target = write_location.trim_end_matches('/');
    let target_prefix = format!("{trimmed_target}/");
    let mut staged_files: Vec<StagedDataFile> = Vec::new();
    let mut seen_paths = BTreeSet::new();
    for outcome in outcomes {
        validate_staging_dir_location(target_location, &outcome.staging_dir)?;
        let staging_id = outcome
            .staging_dir
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_prefix(STAGING_DIR_PREFIX))
            .ok_or_else(|| IoError::invalid_sql("Invalid sink staging directory"))?;
        for sf in outcome.staged_files {
            let rel = Path::new(&sf.relative_path);
            validate_relative_file(rel)?;
            if sf.staged_path != outcome.staging_dir.join(rel)
                || !seen_paths.insert(sf.relative_path.clone())
            {
                return Err(exn::Exn::new(IoError::internal(
                    "Unexpected or duplicate staged sink file path",
                )));
            }
            if remote_target {
                let uri = sf.remote_uri.as_deref().ok_or_else(|| {
                    IoError::internal("Remote sink requires a remote staged object")
                })?;
                let belongs = if config.is_single_file_target() {
                    let staged = remote_single_file_staging_prefix(trimmed_target, staging_id)?;
                    uri.strip_prefix(&staged) == Some(sf.relative_path.as_str())
                        && rel.components().count() == 1
                } else {
                    uri == trimmed_target || uri.starts_with(&target_prefix)
                };
                if !belongs {
                    exn::bail!(IoError::internal(
                        "Remote staged sink URI does not belong to target location"
                    ));
                }
            } else {
                if sf.remote_uri.is_some() {
                    exn::bail!(IoError::invalid_sql(
                        "Local sink requires a local staged file"
                    ));
                }
                let source_root = outcome.staging_dir.canonicalize().map_err(|e| {
                    IoError::internal(format!("Could not resolve sink staging directory: {e}"))
                })?;
                let source = sf.staged_path.canonicalize().map_err(|e| {
                    IoError::internal(format!("Could not resolve staged sink file: {e}"))
                })?;
                if source != source_root.join(rel) || !source.is_file() {
                    return Err(exn::Exn::new(IoError::internal(
                        "Staged sink file must be a regular file in its staging directory",
                    )));
                }
            }
            staged_files.push(sf);
        }
    }
    staged_files.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
    Ok(staged_files)
}

pub(crate) fn validate_partition_columns(
    config: &SinkConfig,
    schema: &Schema,
) -> exn::Result<(), IoError> {
    for col_name in &config.partition_by {
        hive::partition_column(schema, col_name)?;
    }
    Ok(())
}

pub(crate) fn collect_staged_layouts(
    config: &SinkConfig,
    outcomes: &[DriverSinkOutcome],
) -> exn::Result<Vec<crate::dataset_layout::AppendSchemaDecision>, IoError> {
    let requires_staged_layout = !config.is_single_file_target()
        && config.write_mode == SinkWriteMode::Append
        && matches!(
            config.format,
            SinkFormat::Parquet | SinkFormat::Csv | SinkFormat::Jsonl
        );
    let mut staged_layouts = Vec::new();
    for outcome in outcomes {
        if outcome.staged_files.is_empty() {
            continue;
        }
        if let Some(layout) = &outcome.staged_layout {
            staged_layouts.push(layout.clone());
        } else if requires_staged_layout {
            exn::bail!(IoError::cas_conflict(
                "Missing staged layout metadata for directory append"
            ));
        }
    }
    Ok(staged_layouts)
}

/// Writes validated parts of a dataset into `target_location`.
pub(crate) fn publish_dataset(
    host: &Arc<goose_ir::GlobalContext>,
    config: &SinkConfig,
    target_location: &str,
    schema: &Schema,
    staged_files: Vec<StagedDataFile>,
    rules: dataset::PublishRules<'_>,
) -> exn::Result<SinkCommitSummary, IoError> {
    if matches!(
        config.format,
        SinkFormat::Iceberg | SinkFormat::Memory | SinkFormat::Custom(_)
    ) {
        exn::bail!(IoError::internal(
            "A generic catalog table needs a dataset sink format"
        ));
    }
    if is_remote_uri(target_location) {
        dataset::commit_remote(host, config, target_location, schema, staged_files, rules)
    } else {
        dataset::commit_local(config, schema, staged_files, rules)
    }
}

fn commit_sink_remote(
    host: &Arc<goose_ir::GlobalContext>,
    config: &SinkConfig,
    target_location: &str,
    schema: &Schema,
    outcomes: Vec<DriverSinkOutcome>,
) -> exn::Result<SinkCommitSummary, IoError> {
    validate_partition_columns(config, schema)?;
    let staged_layouts = collect_staged_layouts(config, &outcomes)?;
    let staged_files =
        collect_and_validate_staged_files(config, target_location, target_location, outcomes)?;
    match config.format {
        SinkFormat::Custom(_) => exn::bail!(IoError::internal("Missing custom sink driver")),
        SinkFormat::Memory => exn::bail!(IoError::invalid_sql("Memory sink requires a session")),
        SinkFormat::Iceberg => {
            commit_iceberg_remote(host, config, target_location, schema, staged_files)
        }
        SinkFormat::Parquet | SinkFormat::Goose | SinkFormat::Jsonl | SinkFormat::Csv => {
            dataset::commit_remote(
                host,
                config,
                target_location,
                schema,
                staged_files,
                dataset::PublishRules {
                    staged_layouts: &staged_layouts,
                    ..dataset::PublishRules::default()
                },
            )
        }
    }
}

fn commit_sink_inner(
    host: &Arc<goose_ir::GlobalContext>,
    config: &SinkConfig,
    target_location: &str,
    schema: &Schema,
    outcomes: Vec<DriverSinkOutcome>,
) -> exn::Result<SinkCommitSummary, IoError> {
    validate_partition_columns(config, schema)?;
    let staged_layouts = collect_staged_layouts(config, &outcomes)?;
    let staged_files =
        collect_and_validate_staged_files(config, target_location, target_location, outcomes)?;

    match config.format {
        SinkFormat::Custom(_) => exn::bail!(IoError::internal("Missing custom sink driver")),
        SinkFormat::Memory => exn::bail!(IoError::invalid_sql("Memory sink requires a session")),
        SinkFormat::Iceberg => commit_iceberg(host, config, schema, staged_files),
        SinkFormat::Parquet | SinkFormat::Goose | SinkFormat::Jsonl | SinkFormat::Csv => {
            dataset::commit_local(
                config,
                schema,
                staged_files,
                dataset::PublishRules {
                    staged_layouts: &staged_layouts,
                    ..dataset::PublishRules::default()
                },
            )
        }
    }
}

fn commit_iceberg_remote(
    host: &Arc<goose_ir::GlobalContext>,
    config: &SinkConfig,
    target_location: &str,
    schema: &Schema,
    staged_files: Vec<StagedDataFile>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let store = Arc::new(OpenDalObjectStore::from_uri_for_host(
        Arc::clone(host),
        target_location,
        config.credentials.clone(),
    )?);
    let mut precommit_guard = RemoteCommitArtifacts::new(store);
    for sf in &staged_files {
        if let Some(uri) = &sf.remote_uri {
            precommit_guard.push(uri.clone());
        }
    }

    dataset::validate_iceberg_overwrite(host, config, &staged_files)?;
    let (ice_staged, encode_reports, rows_written, bytes_written) =
        staged_files_to_iceberg(&partition_columns(config, schema)?, staged_files, true)?;

    // Transfer rollback ownership of worker-uploaded files into `commit_parquet_files_location`.
    precommit_guard.disarm();
    let _host_guard = host.enter();
    let commit_res = IcebergTableWriter::commit_parquet_files_location_with_options(
        target_location,
        schema,
        &config.partition_by,
        &ice_staged,
        config.write_mode,
        &config.iceberg_write_options(),
        &config.credentials,
    )?;

    Ok(SinkCommitSummary {
        target_path: PathBuf::from(target_location.trim_end_matches('/')),
        format: SinkFormat::Iceberg,
        write_mode: config.write_mode,
        rows_written,
        files_written: commit_res.committed_files.len() as u64,
        bytes_written,
        output_files: commit_res.committed_files,
        snapshot_id: Some(commit_res.snapshot_id),
        format_version: Some(commit_res.format_version),
        encode_reports,
    })
}

fn commit_iceberg(
    host: &Arc<goose_ir::GlobalContext>,
    config: &SinkConfig,
    schema: &Schema,
    staged_files: Vec<StagedDataFile>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let target = &config.target_path;

    if target.is_file() {
        return Err(exn::Exn::new(IoError::internal(format!(
            "Iceberg table target cannot be a file: {}",
            target.display()
        ))));
    }
    if config.iceberg_catalog.is_none()
        && config.write_mode == SinkWriteMode::ErrorIfExists
        && target.exists()
        && (target.join("metadata").exists() || !dir_is_empty(target)?)
    {
        let write_options = config.iceberg_write_options();
        let idempotent_replay =
            match crate::iceberg::writer::load_existing_metadata_version(target)? {
                Some((_, _, existing_meta)) => crate::iceberg::writer::preflight_idempotent_replay(
                    &existing_meta,
                    &crate::iceberg::metadata::path_to_file_uri_for_host(host, target)?,
                    &write_options,
                )?,
                None => false,
            };
        if !idempotent_replay {
            return Err(exn::Exn::new(IoError::cas_conflict(format!(
                "Iceberg table already exists at {}",
                target.display()
            ))));
        }
    }

    dataset::validate_iceberg_overwrite(host, config, &staged_files)?;
    let (ice_staged, encode_reports, rows_written, bytes_written) =
        staged_files_to_iceberg(&partition_columns(config, schema)?, staged_files, false)?;

    let commit_res = IcebergTableWriter::commit_parquet_files_locked(
        target,
        schema,
        &config.partition_by,
        &ice_staged,
        config.write_mode,
        &config.iceberg_write_options(),
        &config.credentials,
    )?;

    Ok(SinkCommitSummary {
        target_path: target.clone(),
        format: SinkFormat::Iceberg,
        write_mode: config.write_mode,
        rows_written,
        files_written: commit_res.committed_files.len() as u64,
        bytes_written,
        output_files: commit_res.committed_files,
        snapshot_id: Some(commit_res.snapshot_id),
        format_version: Some(commit_res.format_version),
        encode_reports,
    })
}
