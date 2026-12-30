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

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use fastant::Instant;
use goose_ir::WriteOriginWire;

use crate::IoError;
use crate::adaptive_encoder::ParquetEncodeReport;
use crate::child_uri;
use crate::credentials::StorageCredentials;
use crate::iceberg::compact::Attempt;
use crate::iceberg::compact::CatalogTableTarget;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::CompactionGroupOutcome;
use crate::iceberg::compact::CompactionStagedOutput;
use crate::iceberg::compact::DataCompactionPlan;
use crate::iceberg::compact::DataCompactionReport;
use crate::iceberg::compact::FileRefKey;
use crate::iceberg::compact::LoadedSnapshotEntries;
use crate::iceberg::compact::ManifestFileNaming;
use crate::iceberg::compact::ManifestWriteGuard;
use crate::iceberg::compact::RewriteManifestsReport;
use crate::iceberg::compact::SnapshotManifestWriteCtx;
use crate::iceberg::compact::SnapshotVersionIds;
use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::compact::assign_compaction_manifest_row_ids;
use crate::iceberg::compact::maintain_guard::RowsetVerifyCtx;
use crate::iceberg::compact::maintain_guard::validate_maintain_commit_operation;
use crate::iceberg::compact::maintain_guard::verify_compaction_rowset_equivalence;
use crate::iceberg::compact::partition_lookup_schema;
use crate::iceberg::compact::partition_specs_map;
use crate::iceberg::compact::retry_overtaken;
use crate::iceberg::compact::validate_compaction_staging;
use crate::iceberg::compact::validate_maintenance_layout;
use crate::iceberg::compact::validate_output_specs;
use crate::iceberg::compact::write_snapshot_manifests;
use crate::iceberg::health::compute_physical_health_tracked;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::ManifestEntry;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::iceberg::metadata::snapshot_counter;
use crate::iceberg::reader::deletes::PartitionBucketKey;
use crate::iceberg::reader::deletes::partition_bucket_key;
use crate::iceberg::reader::pos_delete_applies;
use crate::iceberg::writer::ParquetFooterStats;
use crate::iceberg::writer::compute_data_file_stats;
use crate::iceberg::writer::move_file;
use crate::iceberg::writer::validate_precomputed_footer_stats;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::sink::cleanup_staging_dir;
use crate::sink::ensure_directories;
use crate::sink::lock_sink_target;
use crate::sink::new_run_id;
use crate::sink::validate_relative_file;
use crate::sink::validate_sink_run_id;

/// Best-effort cleanup of remote compacted Parquet files uploaded by workers for an aborted
/// compaction run before metadata commit.
pub fn cleanup_aborted_remote_compaction(
    location: &str,
    base_snapshot_id: i64,
    run_id: &str,
    credentials: &StorageCredentials,
) {
    cleanup_aborted_remote_compaction_in(
        &crate::object_store::ambient_io(),
        location,
        base_snapshot_id,
        run_id,
        credentials,
    );
}

pub fn cleanup_aborted_remote_compaction_in(
    io: &crate::IoGlobalContext,
    location: &str,
    base_snapshot_id: i64,
    run_id: &str,
    credentials: &StorageCredentials,
) {
    if !is_remote_uri(location) || validate_sink_run_id(run_id).is_err() {
        return;
    }
    let trimmed = location.trim_end_matches('/');
    let Ok(store) = OpenDalObjectStore::from_uri_for_maintain(trimmed, credentials.clone()) else {
        return;
    };
    let table_loc = {
        let _cleanup_deadline = goose_vector::QueryDeadline::after_ms(Some(15_000)).replace();
        find_latest_metadata_location_in_store(&store, trimmed)
    }
    .ok()
    .flatten()
    .map(|(_, _, meta)| meta.location)
    .unwrap_or_else(|| trimmed.to_owned());
    let prefix = child_uri(
        &table_loc,
        &format!("data/compact-{base_snapshot_id}-{run_id}"),
    );
    if io.take_uncertain_uploads(&prefix) {
        return;
    }
    let st = store.clone();
    let prefix_c = prefix.clone();
    if let Ok(entries) =
        crate::object_store::run_cleanup_io(async move { st.list_entries(&prefix_c, true).await })
    {
        for entry in entries {
            if !entry.is_dir {
                let st = store.clone();
                let uri = entry.uri;
                let _ = crate::object_store::run_cleanup_io(
                    async move { st.delete_object(&uri).await },
                );
            }
        }
    }
}

/// Atomically commits completed compaction group outputs into a new Iceberg `replace` snapshot
/// after revalidating the planned inputs under the local publication lock.
pub fn commit_data_compaction(
    plan: &DataCompactionPlan,
    outcomes: Vec<CompactionGroupOutcome>,
) -> exn::Result<DataCompactionReport, IoError> {
    let t0 = Instant::now();
    let mut staging_dirs = BTreeSet::new();
    let mut seen = HashSet::new();
    for outcome in &outcomes {
        let managed = validate_compaction_staging(&plan.table_dir, &outcome.staging_dir)?;
        let stage = outcome
            .staging_dir
            .canonicalize()
            .map_err(|e| IoError::internal(e.to_string()))?;
        for file in &outcome.outputs {
            let relative = Path::new(&file.relative_name);
            validate_relative_file(relative)?;
            if relative.components().count() != 1
                || file.staged_path != outcome.staging_dir.join(relative)
                || !file
                    .staged_path
                    .symlink_metadata()
                    .is_ok_and(|m| m.is_file())
                || file
                    .staged_path
                    .canonicalize()
                    .map_err(|e| IoError::internal(e.to_string()))?
                    != stage.join(relative)
                || !seen.insert(relative)
            {
                return Err(exn::Exn::new(IoError::invalid_sql(
                    "Invalid or duplicate compaction output file",
                )));
            }
        }
        if !managed {
            staging_dirs.insert(outcome.staging_dir.clone());
        }
    }
    let res = (|| {
        let _lock = lock_sink_target(&plan.table_dir)?;
        validate_maintenance_layout(&plan.table_dir)?;
        let backend = CompactBackend::Local(plan.table_dir.clone());
        commit_data_compaction_with_backend(plan, &backend, None, outcomes, t0)
    })();
    for dir in &staging_dirs {
        cleanup_staging_dir(dir);
    }
    res
}

/// Atomically commits data compaction outputs for a local or remote Iceberg table using
/// `write_if_not_exists` on `metadata/v{next}.metadata.json` for remote URIs.
pub fn commit_data_compaction_location(
    plan: &DataCompactionPlan,
    outcomes: Vec<CompactionGroupOutcome>,
    credentials: &StorageCredentials,
) -> exn::Result<DataCompactionReport, IoError> {
    let location = plan.location();
    if !is_remote_uri(&location) {
        return commit_data_compaction(plan, outcomes);
    }

    commit_data_compaction_remote(plan, None, outcomes, credentials)
}

/// Atomically commits data compaction outputs through the table's Iceberg catalog. A REST
/// catalog conflict rebases the outputs while the rewritten files are still live.
pub fn commit_data_compaction_catalog(
    plan: &DataCompactionPlan,
    target: impl Into<CatalogTableTarget>,
    outcomes: Vec<CompactionGroupOutcome>,
    credentials: &StorageCredentials,
) -> exn::Result<DataCompactionReport, IoError> {
    commit_data_compaction_remote(plan, Some(target.into()), outcomes, credentials)
}

fn commit_data_compaction_remote(
    plan: &DataCompactionPlan,
    catalog: Option<CatalogTableTarget>,
    outcomes: Vec<CompactionGroupOutcome>,
    credentials: &StorageCredentials,
) -> exn::Result<DataCompactionReport, IoError> {
    let location = plan.location();
    let t0 = Instant::now();
    let staging_dirs: BTreeSet<PathBuf> = outcomes.iter().map(|o| o.staging_dir.clone()).collect();
    let canonical = if catalog.is_some() && !crate::is_remote_uri(&location) {
        Ok(location.to_string())
    } else {
        crate::canonicalize_remote_uri(&location)
    };
    let res = canonical.and_then(|canonical| {
        let backend = match catalog {
            Some(target) => CompactBackend::from_catalog(&canonical, target, credentials)?,
            None => CompactBackend::from_location(&canonical, credentials)?,
        };
        commit_data_compaction_with_backend(plan, &backend, Some(&canonical), outcomes, t0)
    });
    for dir in &staging_dirs {
        // Managed local catalog runs can still have other groups writing here.
        if !dir.join(crate::iceberg::compact::RUN_LOCK).exists() {
            cleanup_staging_dir(dir);
        }
    }
    res
}

fn commit_data_compaction_with_backend(
    plan: &DataCompactionPlan,
    backend: &CompactBackend,
    remote_base_uri: Option<&str>,
    outcomes: Vec<CompactionGroupOutcome>,
    t0: Instant,
) -> exn::Result<DataCompactionReport, IoError> {
    retry_overtaken(|| {
        commit_data_compaction_once(plan, backend, remote_base_uri, outcomes.clone(), t0)
    })
}

fn commit_data_compaction_once(
    plan: &DataCompactionPlan,
    backend: &CompactBackend,
    remote_base_uri: Option<&str>,
    outcomes: Vec<CompactionGroupOutcome>,
    t0: Instant,
) -> exn::Result<Attempt<DataCompactionReport>, IoError> {
    if plan.groups.is_empty() {
        return Ok(Attempt::Done(DataCompactionReport {
            committed: false,
            base_snapshot_id: (plan.base_snapshot_id >= 0).then_some(plan.base_snapshot_id),
            new_snapshot_id: None,
            format_version: plan.format_version,
            groups_compacted: 0,
            conflicted_groups: Vec::new(),
            data_files_before: plan.total_data_files_before,
            data_files_after: plan.total_data_files_before,
            files_rewritten: 0,
            files_created: 0,
            delete_files_before: plan.total_delete_files_before,
            delete_files_after: plan.total_delete_files_before,
            delete_files_absorbed: 0,
            bytes_before: plan.total_data_bytes_before,
            bytes_after: plan.total_data_bytes_before,
            rows_rewritten: 0,
            encode_reports: Vec::new(),
            wall_ms: t0.elapsed().as_secs_f64() * 1000.0,
        }));
    }

    let origin = &plan.write_options.write_origin;
    let mut loaded_table = backend.load_for_write("Iceberg table disappeared", origin)?;
    let worker_uris: Vec<String> = outcomes
        .iter()
        .flat_map(|outcome| &outcome.outputs)
        .filter_map(|file| file.remote_uri.clone())
        .collect();
    let retain_worker_files = || {
        if let CompactBackend::Remote { io, .. } = backend {
            io.retain_uncertain_uploads(worker_uris.iter().map(String::as_str));
        }
    };
    let base_moved = loaded_table.metadata.current_snapshot_id != Some(plan.base_snapshot_id)
        || loaded_table.prev_ver != plan.base_metadata_version;
    // Worker uploads belong to the run, not the attempt. A CAS loser only
    // owns the manifests and coordinator uploads created by that attempt.
    let mut guard = match backend {
        CompactBackend::Local(dir) => ManifestWriteGuard::local(dir),
        CompactBackend::Remote { io, store, .. } => {
            let remote_artifacts = RemoteCommitArtifacts::new(Arc::clone(store));
            let base = loaded_table.catalog_base.take();
            ManifestWriteGuard::remote_in(Arc::clone(io), Arc::clone(store), remote_artifacts, base)
        }
    };

    let metadata = &mut loaded_table.metadata;
    validate_output_specs(metadata, plan.groups.iter().map(|g| g.partition_spec_id))?;
    let prev_snap = metadata
        .resolve_snapshot(None)?
        .ok_or_else(|| IoError::cas_conflict("Iceberg table has no snapshot to compact"))?
        .clone();
    let active_schema = metadata.current_schema()?.clone();
    let (ir_schema, _) = iceberg_schema_to_ir(&active_schema)?;
    let partition_specs = partition_specs_map(metadata);

    let mut loaded = backend.load_snapshot_entries(metadata, &prev_snap)?;
    let data_files_before = loaded.data.len();
    let delete_files_before = loaded.deletes.len();
    let bytes_before = backend.data_file_bytes(&metadata.location, &mut loaded.data)?;

    let mut outcome_by_group = validate_group_outcomes(plan.groups.len(), outcomes)?;
    if plan
        .groups
        .iter()
        .any(|g| !outcome_by_group.contains_key(&g.group_id))
    {
        exn::bail!(IoError::internal("Missing compaction outcome"));
    }
    let mut compacted_keys = HashSet::new();
    let mut conflicted_groups = Vec::new();
    let safe = if base_moved
        || metadata.table_uuid != plan.base_table_uuid
        || metadata.current_schema_id != plan.base_schema_id
    {
        Some(
            check_compaction_rebase(plan, backend, metadata, &loaded)
                .inspect_err(|_| retain_worker_files())?,
        )
    } else {
        None
    };
    for group in &plan.groups {
        let keys = group
            .input_file_paths
            .iter()
            .map(|fp| backend.file_key(&metadata.location, fp));
        if safe
            .as_ref()
            .is_some_and(|live| keys.clone().any(|key| !live.contains(&key)))
        {
            conflicted_groups.push(group.group_id);
            outcome_by_group.remove(&group.group_id);
        } else {
            compacted_keys.extend(keys);
        }
    }
    if conflicted_groups.len() == plan.groups.len() {
        // A replay may refer to files already published by an earlier attempt.
        retain_worker_files();
        exn::bail!(IoError::cas_conflict(
            "Iceberg compaction conflict: rewritten files were removed or deleted"
        ));
    }

    let ids = SnapshotVersionIds::allocate(metadata, loaded_table.prev_ver)?;
    backend.normalize_local_location(metadata)?;
    let base_uri = metadata.location.clone();
    let input_has_complete_lineage = ids.is_v3
        && loaded
            .data
            .iter()
            .filter(|d| {
                compacted_keys.contains(&backend.file_key(&base_uri, &d.entry.data_file.file_path))
            })
            .all(|d| d.entry.first_row_id.is_some());
    if let CompactBackend::Local(dir) = backend {
        ensure_directories(dir, Path::new("data"))?;
        ensure_directories(dir, Path::new("metadata"))?;
    }
    let commit_id = new_run_id();

    let mut untouched_data = Vec::new();
    let mut files_rewritten = 0usize;
    for mut item in loaded.data {
        let key = backend.file_key(&base_uri, &item.entry.data_file.file_path);
        if compacted_keys.contains(&key) {
            files_rewritten += 1;
        } else {
            item.entry.status = 0;
            untouched_data.push(item);
        }
    }

    let table_prefix = format!("{}/", base_uri.trim_end_matches('/'));
    let base_prefix = remote_base_uri.map(|u| format!("{}/", u.trim_end_matches('/')));

    let mut added_data = Vec::new();
    let mut encode_reports: Vec<ParquetEncodeReport> = Vec::new();
    let mut files_created = 0usize;
    let mut rows_rewritten = 0u64;
    let mut added_bytes = 0i64;
    let snapshot_first_row_id = ids.is_v3.then_some(metadata.next_row_id.unwrap_or(0));

    for group in &plan.groups {
        let Some(outcome) = outcome_by_group.remove(&group.group_id) else {
            continue;
        };
        let before_group_rows = rows_rewritten;
        for out_file in outcome.outputs {
            validate_relative_file(Path::new(&out_file.relative_name))?;
            let (data_uri, footer_stats, file_len) = ingest_compacted_output(
                &CompactedIngestCtx {
                    backend,
                    base_uri: &base_uri,
                    table_prefix: &table_prefix,
                    base_prefix: base_prefix.as_deref(),
                    next_snap: ids.next_snap,
                    commit_id: &commit_id,
                    ir_schema: &ir_schema,
                    active_schema: &active_schema,
                },
                &mut guard,
                out_file,
                &mut encode_reports,
            )?;
            let group_spec = partition_specs.get(&group.partition_spec_id);
            let group_part_schema = group_spec
                .map(|spec| partition_lookup_schema(&active_schema, &metadata.schemas, spec));
            crate::iceberg::writer::validate_staged_partition_map_with_lookup(
                &group.partition_values,
                &active_schema,
                group_part_schema.as_deref().unwrap_or(&active_schema),
                group_spec,
                Some(&footer_stats),
            )?;

            rows_rewritten += footer_stats.record_count.max(0) as u64;
            added_bytes += file_len;
            files_created += 1;

            added_data.push(TrackedManifestEntry {
                spec_id: group.partition_spec_id,
                effective_seq: ids.next_seq,
                legacy_mixed_manifest: false,
                source_manifest: None,
                entry: ManifestEntry {
                    status: 1,
                    snapshot_id: Some(ids.next_snap),
                    sequence_number: Some(ids.next_seq),
                    file_sequence_number: Some(ids.next_seq),
                    first_row_id: None,
                    data_file: DataFileEntry {
                        content: 0,
                        file_format: IcebergDataFormat::of_path(&data_uri)
                            .manifest_name()
                            .to_owned(),
                        file_path: data_uri,
                        partition: group.partition_values.clone(),
                        record_count: footer_stats.record_count,
                        file_size_in_bytes: file_len,
                        column_sizes: footer_stats.column_sizes,
                        value_counts: footer_stats.value_counts,
                        null_value_counts: footer_stats.null_value_counts,
                        nan_value_counts: footer_stats.nan_value_counts,
                        lower_bounds: footer_stats.lower_bounds,
                        upper_bounds: footer_stats.upper_bounds,
                        split_offsets: footer_stats.split_offsets,
                        equality_ids: Vec::new(),
                        referenced_data_file: None,
                        content_offset: None,
                        content_size_in_bytes: None,
                    },
                },
            });
        }
        let actual_rows = rows_rewritten - before_group_rows;
        if actual_rows != outcome.rows_written
            || actual_rows > group.input_rows
            || (!group.has_deletes && actual_rows != group.input_rows)
        {
            return Err(exn::Exn::new(IoError::internal(format!(
                "Compaction row count mismatch for group {}",
                group.group_id
            ))));
        }
    }

    let empty_dvs = HashSet::new();
    let surviving_deletes = crate::iceberg::dml::retain_live_deletes(
        &crate::iceberg::dml::DeleteRetentionContext {
            backend,
            base_uri: &base_uri,
            dropped_data: &compacted_keys,
            replaced_dvs: &empty_dvs,
            all_data: &untouched_data,
            partition_specs: &partition_specs,
        },
        loaded.deletes,
        None,
    );
    let delete_files_after = surviving_deletes.len();
    let delete_files_absorbed = delete_files_before.saturating_sub(delete_files_after);

    let mut all_data = untouched_data;
    all_data.extend(added_data);
    let data_files_after = all_data.len();
    let bytes_after = backend.data_file_bytes(&base_uri, &mut all_data)?;
    let total_records: i64 = all_data
        .iter()
        .map(|d| d.entry.data_file.record_count)
        .sum();
    let total_pos_deletes: i64 = surviving_deletes
        .iter()
        .filter(|d| d.entry.data_file.content == 1)
        .map(|d| d.entry.data_file.record_count)
        .sum();
    let total_eq_deletes: i64 = surviving_deletes
        .iter()
        .filter(|d| d.entry.data_file.content == 2)
        .map(|d| d.entry.data_file.record_count)
        .sum();

    let manifest_ctx = SnapshotManifestWriteCtx {
        base_uri: &base_uri,
        active_schema: &active_schema,
        all_schemas: &metadata.schemas,
        partition_specs: &partition_specs,
        next_snap: ids.next_snap,
        next_seq: ids.next_seq,
        commit_id: &commit_id,
        eff_ver: ids.eff_ver,
        max_entries_per_manifest: None,
        naming: ManifestFileNaming::DataOrDeletes,
    };
    let written_manifests =
        write_snapshot_manifests(&manifest_ctx, &all_data, &surviving_deletes, &mut guard)?;
    let manifest_unassigned_rows: Vec<i64> = written_manifests
        .iter()
        .map(|m| m.unassigned_rows)
        .collect();

    let (manifest_list_entries, allocated_rows) = assign_compaction_manifest_row_ids(
        written_manifests,
        &mut metadata.next_row_id,
        ids.is_v3,
    )?;

    let ml_rel = format!(
        "metadata/snap-{}-{}-manifest-list.avro",
        ids.next_snap, commit_id
    );
    let ml_uri = guard.write_manifest_list(
        &base_uri,
        &ml_rel,
        &manifest_list_entries,
        &ids,
        Some(prev_snap.snapshot_id),
    )?;

    let mut summary = carry_forward_custom_summary(&prev_snap.summary);
    let operation = "replace";
    validate_maintain_commit_operation(operation)?;
    summary.insert("operation".to_string(), operation.to_string());
    summary.insert("added-data-files".to_string(), files_created.to_string());
    summary.insert(
        "deleted-data-files".to_string(),
        files_rewritten.to_string(),
    );
    summary.insert("added-records".to_string(), rows_rewritten.to_string());
    summary.insert("added-files-size".to_string(), added_bytes.to_string());
    summary.insert("total-data-files".to_string(), data_files_after.to_string());
    summary.insert("total-records".to_string(), total_records.to_string());
    summary.insert("total-files-size".to_string(), bytes_after.to_string());
    summary.insert(
        "total-delete-files".to_string(),
        delete_files_after.to_string(),
    );
    summary.insert(
        "total-position-deletes".to_string(),
        total_pos_deletes.to_string(),
    );
    summary.insert(
        "total-equality-deletes".to_string(),
        total_eq_deletes.to_string(),
    );
    compute_physical_health_tracked(metadata, &all_data, &surviving_deletes)
        .write_to_summary(&mut summary);

    metadata.last_sequence_number = ids.next_seq;
    metadata.last_updated_ms = ids.now_ms;
    metadata.current_snapshot_id = Some(ids.next_snap);
    metadata.snapshots.push(IcebergSnapshot {
        snapshot_id: ids.next_snap,
        parent_snapshot_id: Some(prev_snap.snapshot_id),
        sequence_number: snapshot_counter(ids.next_seq)?,
        timestamp_ms: ids.now_ms,
        manifest_list: ml_uri,
        schema_id: Some(active_schema.schema_id),
        summary,
        first_row_id: snapshot_first_row_id.map(snapshot_counter).transpose()?,
        added_rows: allocated_rows.map(snapshot_counter).transpose()?,
    });

    if plan.verify_rowset_equivalence {
        let output_keys: HashSet<FileRefKey> = all_data
            .iter()
            .filter(|d| d.entry.status == 1)
            .map(|d| backend.file_key(&base_uri, &d.entry.data_file.file_path))
            .collect();
        verify_compaction_rowset_equivalence(&RowsetVerifyCtx {
            backend,
            metadata,
            prev_snapshot_id: prev_snap.snapshot_id,
            next_snapshot_id: ids.next_snap,
            input_keys: &compacted_keys,
            output_keys: &output_keys,
            manifest_list: &manifest_list_entries,
            manifest_unassigned_rows: &manifest_unassigned_rows,
            snapshot_first_row_id,
            input_has_complete_lineage,
        })?;
    }

    let published = guard
        .commit_metadata(
            metadata,
            ids.next_ver,
            Some((loaded_table.prev_meta_ts, loaded_table.prev_meta_uri)),
            origin,
        )
        .inspect_err(|error| {
            if error.code == goose_ir::ErrorCode::CommitUnknown {
                retain_worker_files();
            }
        })?;
    if let Attempt::Overtaken(error) = published {
        return Ok(Attempt::Overtaken(error));
    }

    Ok(Attempt::Done(DataCompactionReport {
        committed: true,
        base_snapshot_id: Some(plan.base_snapshot_id),
        new_snapshot_id: Some(ids.next_snap),
        format_version: ids.eff_ver,
        groups_compacted: plan.groups.len() - conflicted_groups.len(),
        conflicted_groups,
        data_files_before,
        data_files_after,
        files_rewritten,
        files_created,
        delete_files_before,
        delete_files_after,
        delete_files_absorbed,
        bytes_before,
        bytes_after,
        rows_rewritten,
        encode_reports,
        wall_ms: t0.elapsed().as_secs_f64() * 1000.0,
    }))
}

/// Checks that planned outputs can replace their inputs in a table that moved past the planned
/// snapshot. A replacement can restore old files and remove deletes without advancing their
/// data sequence numbers. Compare both inventories, including individual blobs in a Puffin file.
fn check_compaction_rebase(
    plan: &DataCompactionPlan,
    backend: &CompactBackend,
    metadata: &IcebergTableMetadata,
    loaded: &LoadedSnapshotEntries,
) -> exn::Result<HashSet<FileRefKey>, IoError> {
    let conflict = |reason: &str| {
        IoError::cas_conflict(format!(
            "Iceberg compaction conflict: {reason} since snapshot {} (retry compaction)",
            plan.base_snapshot_id
        ))
    };
    if metadata.table_uuid != plan.base_table_uuid {
        exn::bail!(conflict("the table was replaced"));
    }
    if metadata.current_schema_id != plan.base_schema_id {
        exn::bail!(conflict("the table schema changed"));
    }
    let Some(current_id) = metadata.current_snapshot_id else {
        exn::bail!(conflict("the table has no current snapshot"));
    };
    let mut visited = HashSet::new();
    let mut cursor = Some(current_id);
    let mut base = None;
    while let Some(snap_id) = cursor {
        if !visited.insert(snap_id) {
            exn::bail!(conflict("cyclic snapshot lineage"));
        }
        let Some(snap) = metadata.snapshots.iter().find(|s| s.snapshot_id == snap_id) else {
            exn::bail!(conflict("an ancestor snapshot expired"));
        };
        if snap_id == plan.base_snapshot_id {
            base = Some(snap);
            break;
        }
        if snap.schema_id.is_some_and(|sid| sid != plan.base_schema_id) {
            exn::bail!(conflict("the table schema changed"));
        }
        cursor = snap.parent_snapshot_id;
    }
    let Some(base) = base else {
        let expired = !metadata
            .snapshots
            .iter()
            .any(|snapshot| snapshot.snapshot_id == plan.base_snapshot_id);
        let reason = if expired {
            "the planned snapshot expired"
        } else {
            "the planned snapshot is not an ancestor of the current snapshot"
        };
        exn::bail!(conflict(reason));
    };
    let key = |path: &str| backend.file_key(&metadata.location, path);
    if metadata.current_snapshot_id == Some(base.snapshot_id) {
        return Ok(loaded
            .data
            .iter()
            .map(|d| key(&d.entry.data_file.file_path))
            .collect());
    }
    let planned = backend.load_snapshot_entries(metadata, base)?;
    let original: HashMap<_, _> = planned
        .data
        .iter()
        .map(|d| (key(&d.entry.data_file.file_path), d))
        .collect();
    #[derive(PartialEq, Eq, Hash)]
    enum Scope {
        Global,
        Spec(i32),
        Partition(PartitionBucketKey),
        File(FileRefKey),
    }
    let specs = partition_specs_map(metadata);
    let inventory = |entries: &LoadedSnapshotEntries| {
        entries
            .deletes
            .iter()
            .filter_map(|d| {
                let file = &d.entry.data_file;
                let scope = match (file.content, &file.referenced_data_file) {
                    (1, Some(path)) => {
                        let path = key(path);
                        let data = original.get(&path)?;
                        if !pos_delete_applies(&d.as_tracked_file(), &data.as_tracked_file()) {
                            return None;
                        }
                        Scope::File(path)
                    }
                    (1, None) if d.legacy_mixed_manifest => Scope::Spec(d.spec_id),
                    (2, _)
                        if specs.get(&d.spec_id).is_none_or(|s| {
                            s.fields
                                .iter()
                                .all(|f| f.transform.eq_ignore_ascii_case("void"))
                        }) =>
                    {
                        Scope::Global
                    }
                    _ => Scope::Partition(partition_bucket_key(d.spec_id, &file.partition)),
                };
                let blob = (
                    key(&file.file_path),
                    file.content_offset,
                    file.content_size_in_bytes,
                    file.record_count,
                    file.content,
                    file.equality_ids.clone(),
                );
                // Equality deletes apply strictly to older data. Position deletes include peers.
                let cutoff = d.effective_seq.saturating_sub(i64::from(file.content == 2));
                Some((blob, scope, cutoff))
            })
            .collect::<HashSet<_>>()
    };
    let before = inventory(&planned);
    let after = inventory(loaded);
    // The union of changed deletes in each scope covers all sequences up to its largest cutoff.
    let mut changed = HashMap::new();
    for (_, scope, cutoff) in before.symmetric_difference(&after) {
        let limit = changed.entry(scope).or_insert(*cutoff);
        *limit = (*limit).max(*cutoff);
    }
    let mut live = HashSet::new();
    for file in &loaded.data {
        let data = &file.entry.data_file;
        let path = key(&data.file_path);
        let Some(prev) = original.get(&path) else {
            continue;
        };
        let partition = partition_bucket_key(file.spec_id, &data.partition);
        let seq = file.effective_seq;
        if seq == prev.effective_seq
            && file.entry.first_row_id == prev.entry.first_row_id
            && partition == partition_bucket_key(prev.spec_id, &prev.entry.data_file.partition)
            && [
                Scope::Global,
                Scope::Spec(file.spec_id),
                Scope::Partition(partition),
                Scope::File(path.clone()),
            ]
            .iter()
            .all(|scope| changed.get(scope).is_none_or(|limit| seq > *limit))
        {
            live.insert(path);
        }
    }
    Ok(live)
}

fn validate_group_outcomes(
    expected_groups: usize,
    outcomes: Vec<CompactionGroupOutcome>,
) -> exn::Result<HashMap<usize, CompactionGroupOutcome>, IoError> {
    let mut by_group = HashMap::with_capacity(outcomes.len());
    for o in outcomes {
        if by_group.insert(o.group_id, o).is_some() {
            return Err(exn::Exn::new(IoError::internal(
                "Duplicate compaction group outcome",
            )));
        }
    }
    if by_group.len() != expected_groups {
        return Err(exn::Exn::new(IoError::internal(format!(
            "Compaction outcomes count ({}) does not match planned groups ({expected_groups})",
            by_group.len(),
        ))));
    }
    Ok(by_group)
}

struct CompactedIngestCtx<'a> {
    backend: &'a CompactBackend,
    base_uri: &'a str,
    table_prefix: &'a str,
    base_prefix: Option<&'a str>,
    next_snap: i64,
    commit_id: &'a str,
    ir_schema: &'a goose_ir::Schema,
    active_schema: &'a IcebergSchema,
}

fn ingest_compacted_output(
    ctx: &CompactedIngestCtx<'_>,
    guard: &mut ManifestWriteGuard<'_>,
    out_file: CompactionStagedOutput,
    encode_reports: &mut Vec<ParquetEncodeReport>,
) -> exn::Result<(String, ParquetFooterStats, i64), IoError> {
    let result = match ctx.backend {
        CompactBackend::Local(table_dir) => {
            let data_rel = format!(
                "data/compact-{}-{}/{}",
                ctx.next_snap, ctx.commit_id, out_file.relative_name
            );
            let dest_abs = table_dir.join(&data_rel);
            let data_uri = child_uri(ctx.base_uri, &data_rel);
            ensure_directories(table_dir, Path::new(&data_rel).parent().unwrap())?;
            let footer_stats =
                compute_data_file_stats(&out_file.staged_path, ctx.ir_schema, ctx.active_schema)?;
            move_file(&out_file.staged_path, &dest_abs)?;
            guard.track_local_path(dest_abs.clone());
            let file_len = std::fs::metadata(&dest_abs)
                .map_err(|e| {
                    IoError::internal(format!("Failed to stat {}: {e}", dest_abs.display()))
                })?
                .len() as i64;
            (data_uri, footer_stats, file_len)
        }
        CompactBackend::Remote { store, .. } => {
            if let Some(remote_uri) = out_file.remote_uri {
                let in_table = remote_uri.starts_with(ctx.table_prefix)
                    || ctx.base_prefix.is_some_and(|p| remote_uri.starts_with(p));
                if !in_table {
                    return Err(exn::Exn::new(IoError::internal(
                        "Remote compaction file URI does not belong to target Iceberg table",
                    )));
                }
                let stats = out_file.footer_stats.ok_or_else(|| {
                    IoError::internal("Remote compaction output missing precomputed footer stats")
                })?;
                validate_precomputed_footer_stats(&stats, ctx.active_schema)?;
                let len = i64::try_from(out_file.bytes_written)
                    .map_err(|_| IoError::overflow("Compacted file length exceeds i64"))?;
                (remote_uri, stats, len)
            } else {
                let footer_stats = compute_data_file_stats(
                    &out_file.staged_path,
                    ctx.ir_schema,
                    ctx.active_schema,
                )?;
                let bytes = crate::local_io::AdmittedFile::read_file(&out_file.staged_path)
                    .map_err(|e| {
                        IoError::internal(format!(
                            "Failed to read staged compaction file {}: {e}",
                            out_file.staged_path.display()
                        ))
                    })?;
                let file_len = bytes.len() as i64;
                let data_rel = format!(
                    "data/commit-compact-{}-{}/{}",
                    ctx.next_snap, ctx.commit_id, out_file.relative_name
                );
                let data_uri = child_uri(ctx.base_uri, &data_rel);
                let st = Arc::clone(store);
                let uri = data_uri.clone();
                // A failed upload may still have stored the object.
                guard.track_remote_uri(data_uri.clone());
                crate::run_io(async move { st.write_all(&uri, bytes).await })?;
                (data_uri, footer_stats, file_len)
            }
        }
    };
    if let Some(report) = out_file.encode_report {
        encode_reports.push(report);
    }
    Ok(result)
}

/// Compacts fragmented Avro manifests into target-sized manifests grouped by `(content, spec_id)`
/// with accurate partition summaries, committing an atomic `replace` snapshot.
///
/// Runs as an ad-hoc writer, so a table owned by a manager rejects it.
pub fn rewrite_manifests(
    table_dir: &Path,
    target_manifest_size_bytes: u64,
) -> exn::Result<RewriteManifestsReport, IoError> {
    rewrite_manifests_local(
        table_dir,
        target_manifest_size_bytes,
        &WriteOriginWire::Adhoc,
    )
}

fn rewrite_manifests_local(
    table_dir: &Path,
    target_manifest_size_bytes: u64,
    origin: &WriteOriginWire,
) -> exn::Result<RewriteManifestsReport, IoError> {
    let _lock = lock_sink_target(table_dir)?;
    let backend = CompactBackend::Local(table_dir.to_path_buf());
    rewrite_manifests_with_backend(&backend, target_manifest_size_bytes, origin)
}

/// Rewrites fragmented manifests for either a local path or a remote Iceberg location as
/// `origin`.
pub fn rewrite_manifests_location(
    location: &str,
    target_manifest_size_bytes: u64,
    credentials: &StorageCredentials,
    origin: &WriteOriginWire,
) -> exn::Result<RewriteManifestsReport, IoError> {
    if !is_remote_uri(location) {
        let local = local_path_from_location(location)?;
        return rewrite_manifests_local(&local, target_manifest_size_bytes, origin);
    }

    let backend = CompactBackend::from_location(location, credentials)?;
    rewrite_manifests_with_backend(&backend, target_manifest_size_bytes, origin)
}

/// Rewrites fragmented manifests for a table managed by an Iceberg catalog as `origin`.
pub fn rewrite_manifests_catalog(
    location: &str,
    target: impl Into<CatalogTableTarget>,
    target_manifest_size_bytes: u64,
    credentials: &StorageCredentials,
    origin: &WriteOriginWire,
) -> exn::Result<RewriteManifestsReport, IoError> {
    let backend = CompactBackend::from_catalog(location, target.into(), credentials)?;
    rewrite_manifests_with_backend(&backend, target_manifest_size_bytes, origin)
}

fn rewrite_manifests_with_backend(
    backend: &CompactBackend,
    target_manifest_size_bytes: u64,
    origin: &WriteOriginWire,
) -> exn::Result<RewriteManifestsReport, IoError> {
    let t0 = Instant::now();
    retry_overtaken(|| rewrite_manifests_once(backend, target_manifest_size_bytes, origin, t0))
}

fn rewrite_manifests_once(
    backend: &CompactBackend,
    target_manifest_size_bytes: u64,
    origin: &WriteOriginWire,
    t0: Instant,
) -> exn::Result<Attempt<RewriteManifestsReport>, IoError> {
    let mut loaded_table = backend.load_for_write("No Iceberg table found", origin)?;
    let metadata = &mut loaded_table.metadata;
    let Some(prev_snap) = metadata.resolve_snapshot(None)?.cloned() else {
        return Ok(Attempt::Done(RewriteManifestsReport {
            committed: false,
            new_snapshot_id: None,
            manifests_before: 0,
            manifests_after: 0,
            data_files_tracked: 0,
            delete_files_tracked: 0,
            wall_ms: t0.elapsed().as_secs_f64() * 1000.0,
        }));
    };

    let loaded = backend.load_snapshot_entries(metadata, &prev_snap)?;
    let manifests_before = loaded.manifest_count;
    let active_schema = metadata.current_schema()?.clone();
    let partition_specs = partition_specs_map(metadata);

    // Estimate target entries per manifest (~1 KiB average Avro entry when compressed).
    let max_entries_per_manifest = (target_manifest_size_bytes.max(64 * 1024) / 1024) as usize;
    let data_spec_groups: BTreeSet<i32> = loaded.data.iter().map(|d| d.spec_id).collect();
    let del_spec_groups: BTreeSet<i32> = loaded.deletes.iter().map(|d| d.spec_id).collect();
    let target_manifest_count = data_spec_groups.len() + del_spec_groups.len();
    if manifests_before <= target_manifest_count && loaded.data.len() <= max_entries_per_manifest {
        return Ok(Attempt::Done(RewriteManifestsReport {
            committed: false,
            new_snapshot_id: Some(prev_snap.snapshot_id),
            manifests_before,
            manifests_after: manifests_before,
            data_files_tracked: loaded.data.len(),
            delete_files_tracked: loaded.deletes.len(),
            wall_ms: t0.elapsed().as_secs_f64() * 1000.0,
        }));
    }

    let ids = SnapshotVersionIds::allocate(metadata, loaded_table.prev_ver)?;
    backend.normalize_local_location(metadata)?;
    let base_uri = metadata.location.clone();
    let mut guard = match backend {
        CompactBackend::Local(dir) => ManifestWriteGuard::local(dir),
        CompactBackend::Remote { io, store, .. } => ManifestWriteGuard::remote_in(
            Arc::clone(io),
            Arc::clone(store),
            RemoteCommitArtifacts::new(Arc::clone(store)),
            loaded_table.catalog_base.take(),
        ),
    };
    let commit_id = new_run_id();

    let mut existing_data: Vec<TrackedManifestEntry> = loaded
        .data
        .into_iter()
        .map(|mut d| {
            d.entry.status = 0;
            d
        })
        .collect();
    let existing_deletes: Vec<TrackedManifestEntry> = loaded
        .deletes
        .into_iter()
        .map(|mut d| {
            d.entry.status = 0;
            d
        })
        .collect();
    existing_data.sort_by(|a, b| {
        a.spec_id.cmp(&b.spec_id).then_with(|| {
            a.entry
                .data_file
                .file_path
                .cmp(&b.entry.data_file.file_path)
        })
    });

    let manifest_ctx = SnapshotManifestWriteCtx {
        base_uri: &base_uri,
        active_schema: &active_schema,
        all_schemas: &metadata.schemas,
        partition_specs: &partition_specs,
        next_snap: ids.next_snap,
        next_seq: ids.next_seq,
        commit_id: &commit_id,
        eff_ver: ids.eff_ver,
        max_entries_per_manifest: Some(max_entries_per_manifest.max(1)),
        naming: ManifestFileNaming::IndexedRewrite,
    };
    let written_manifests =
        write_snapshot_manifests(&manifest_ctx, &existing_data, &existing_deletes, &mut guard)?;

    let snapshot_first_row_id = ids.is_v3.then_some(metadata.next_row_id.unwrap_or(0));
    let (manifest_list_entries, allocated_rows) = assign_compaction_manifest_row_ids(
        written_manifests,
        &mut metadata.next_row_id,
        ids.is_v3,
    )?;

    let ml_rel = format!(
        "metadata/snap-{}-{}-manifest-list.avro",
        ids.next_snap, commit_id
    );
    let ml_uri = guard.write_manifest_list(
        &base_uri,
        &ml_rel,
        &manifest_list_entries,
        &ids,
        Some(prev_snap.snapshot_id),
    )?;

    let manifests_after = manifest_list_entries.len();
    let total_records: i64 = existing_data
        .iter()
        .map(|d| d.entry.data_file.record_count)
        .sum();
    let total_pos_deletes: i64 = existing_deletes
        .iter()
        .filter(|d| d.entry.data_file.content == 1)
        .map(|d| d.entry.data_file.record_count)
        .sum();
    let total_eq_deletes: i64 = existing_deletes
        .iter()
        .filter(|d| d.entry.data_file.content == 2)
        .map(|d| d.entry.data_file.record_count)
        .sum();
    let computed_files_size = existing_data
        .iter()
        .all(|d| d.entry.data_file.file_size_in_bytes > 0)
        .then(|| {
            existing_data.iter().try_fold(0_i64, |acc, d| {
                acc.checked_add(d.entry.data_file.file_size_in_bytes)
            })
        })
        .flatten();
    let mut summary = carry_forward_custom_summary(&prev_snap.summary);
    summary.insert("operation".to_string(), "replace".to_string());
    summary.insert(
        "manifests-replaced".to_string(),
        manifests_before.to_string(),
    );
    summary.insert("manifests-created".to_string(), manifests_after.to_string());
    summary.insert(
        "total-data-files".to_string(),
        existing_data.len().to_string(),
    );
    summary.insert("total-records".to_string(), total_records.to_string());
    if let Some(size) = computed_files_size {
        summary.insert("total-files-size".to_string(), size.to_string());
    } else if let Some(prev_size) = prev_snap.summary.get("total-files-size") {
        summary.insert("total-files-size".to_string(), prev_size.clone());
    }
    summary.insert(
        "total-delete-files".to_string(),
        existing_deletes.len().to_string(),
    );
    summary.insert(
        "total-position-deletes".to_string(),
        total_pos_deletes.to_string(),
    );
    summary.insert(
        "total-equality-deletes".to_string(),
        total_eq_deletes.to_string(),
    );
    compute_physical_health_tracked(metadata, &existing_data, &existing_deletes)
        .write_to_summary(&mut summary);

    metadata.last_sequence_number = ids.next_seq;
    metadata.last_updated_ms = ids.now_ms;
    metadata.current_snapshot_id = Some(ids.next_snap);
    metadata.snapshots.push(IcebergSnapshot {
        snapshot_id: ids.next_snap,
        parent_snapshot_id: Some(prev_snap.snapshot_id),
        sequence_number: snapshot_counter(ids.next_seq)?,
        timestamp_ms: ids.now_ms,
        manifest_list: ml_uri,
        schema_id: Some(active_schema.schema_id),
        summary,
        first_row_id: snapshot_first_row_id.map(snapshot_counter).transpose()?,
        added_rows: allocated_rows.map(snapshot_counter).transpose()?,
    });

    let published = guard.commit_metadata(
        metadata,
        ids.next_ver,
        Some((loaded_table.prev_meta_ts, loaded_table.prev_meta_uri)),
        origin,
    )?;
    if let Attempt::Overtaken(error) = published {
        return Ok(Attempt::Overtaken(error));
    }

    Ok(Attempt::Done(RewriteManifestsReport {
        committed: true,
        new_snapshot_id: Some(ids.next_snap),
        manifests_before,
        manifests_after,
        data_files_tracked: existing_data.len(),
        delete_files_tracked: existing_deletes.len(),
        wall_ms: t0.elapsed().as_secs_f64() * 1000.0,
    }))
}

/// Copies non-reserved custom snapshot summary entries (such as `gooseflow.*` watermarks) from
/// `prev` onto a physical `replace` maintenance snapshot while excluding standard Iceberg metrics
/// that are freshly computed for the replacement snapshot.
fn carry_forward_custom_summary(prev: &goose_iceberg_spec::Summary) -> goose_iceberg_spec::Summary {
    prev.iter()
        .filter(|(key, _)| {
            !goose_ir::SinkOptions::is_reserved_commit_property_key(key)
                && !goose_iceberg_spec::HEALTH_SUMMARY_KEYS.contains(&key.as_str())
                && !key.starts_with("partitions.")
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}
