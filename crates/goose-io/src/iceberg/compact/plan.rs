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

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;

use goose_ir::ScalarValue;

use super::CatalogTableTarget;
use super::CompactBackend;
use super::CompactionGroupPlan;
use super::DataCompactionConfig;
use super::DataCompactionPlan;
use super::TrackedManifestEntry;
use super::canonical_partition_key;
use super::partition_specs_map;
use super::validate_output_specs;
use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;

/// Plans partition-pure, FFD bin-packed compaction groups for a local Iceberg table.
pub fn plan_data_compaction(
    table_dir: &Path,
    config: &DataCompactionConfig,
) -> exn::Result<DataCompactionPlan, IoError> {
    plan_with_backend(
        &CompactBackend::Local(table_dir.to_path_buf()),
        table_dir.to_path_buf(),
        None,
        config,
    )
}

/// Plans partition-pure FFD bin-packed data compaction for either a local path or a remote
/// object-storage Iceberg URI (`s3://`, `gs://`, `az://`).
pub fn plan_data_compaction_location(
    location: &str,
    config: &DataCompactionConfig,
    credentials: &StorageCredentials,
) -> exn::Result<DataCompactionPlan, IoError> {
    if !is_remote_uri(location) {
        let local = local_path_from_location(location)?;
        let mut plan = plan_data_compaction(&local, config)?;
        plan.table_location = Some(location.to_owned());
        return Ok(plan);
    }

    let base_uri = location.trim_end_matches('/').to_owned();
    let backend = CompactBackend::from_location(&base_uri, credentials)?;
    plan_with_backend(&backend, PathBuf::from(&base_uri), Some(base_uri), config)
}

/// Plans data compaction for a table whose commits an Iceberg catalog publishes, in object
/// storage or in a local warehouse.
pub fn plan_data_compaction_catalog(
    location: &str,
    target: impl Into<CatalogTableTarget>,
    config: &DataCompactionConfig,
    credentials: &StorageCredentials,
) -> exn::Result<DataCompactionPlan, IoError> {
    let base_uri = location.trim_end_matches('/').to_owned();
    let backend = CompactBackend::from_catalog(&base_uri, target.into(), credentials)?;
    // Local runs stage and rewrite files in the table directory, so they need the decoded
    // filesystem path of a local `file://` location rather than the URI itself.
    let table_dir = if is_remote_uri(&base_uri) {
        PathBuf::from(&base_uri)
    } else {
        local_path_from_location(&base_uri)?
    };
    plan_with_backend(&backend, table_dir, Some(base_uri), config)
}

fn plan_with_backend(
    backend: &CompactBackend,
    table_dir: PathBuf,
    table_location: Option<String>,
    config: &DataCompactionConfig,
) -> exn::Result<DataCompactionPlan, IoError> {
    // Reject a compaction the commit would refuse before any worker rewrites data.
    let loaded_table = backend.load_for_write("No Iceberg table found", &config.write_origin)?;
    let meta = &loaded_table.metadata;
    let mut write_options = crate::iceberg::metadata::read_write_options(&meta.properties)?;
    write_options.write_origin = config.write_origin.clone();
    let Some(snapshot) = meta.resolve_snapshot(None)? else {
        return Ok(DataCompactionPlan {
            write_options,
            table_dir,
            table_location,
            base_table_uuid: meta.table_uuid.clone(),
            base_schema_id: meta.current_schema_id,
            base_metadata_location: Some(loaded_table.prev_meta_uri),
            base_snapshot_id: -1,
            base_metadata_version: loaded_table.prev_ver,
            format_version: meta.format_version as u8,
            total_data_files_before: 0,
            total_delete_files_before: 0,
            total_data_bytes_before: 0,
            groups: Vec::new(),
        });
    };

    // Validate `sort_by` columns up front.
    let (ir_schema, _) = iceberg_schema_to_ir(meta.current_schema()?)?;
    for col in &config.sort_by {
        if ir_schema.index_of(col).is_none() {
            return Err(exn::Exn::new(IoError::data_corruption(format!(
                "Compaction sort column '{col}' does not exist in table schema"
            ))));
        }
    }

    let mut loaded = backend.load_snapshot_entries(meta, snapshot)?;
    let partition_specs = partition_specs_map(meta);
    let total_data_files_before = loaded.data.len();
    let total_delete_files_before = loaded.deletes.len();
    let total_data_bytes_before = backend.data_file_bytes(&meta.location, &mut loaded.data)?;
    let target_bytes = config.target_file_size_bytes.max(1);

    let mut all_spec_ids: Vec<i32> = loaded.data.iter().map(|d| d.spec_id).collect();
    all_spec_ids.extend(loaded.deletes.iter().map(|d| d.spec_id));

    // Group live data files by `(partition_spec_id, canonical_partition_tuple)`.
    type PartitionKey = (i32, BTreeMap<String, Option<ScalarValue>>);
    let mut by_partition: BTreeMap<PartitionKey, Vec<(TrackedManifestEntry, bool)>> =
        BTreeMap::new();
    for item in loaded.data {
        let has_del = backend.data_file_has_applicable_deletes(
            &meta.location,
            &item,
            &loaded.deletes,
            &partition_specs,
        );
        let key = (
            item.spec_id,
            canonical_partition_key(&item.entry.data_file.partition),
        );
        by_partition.entry(key).or_default().push((item, has_del));
    }

    let mut groups = Vec::new();
    let mut next_group_id = 0usize;
    for ((spec_id, _), items) in by_partition {
        let part_values = items
            .first()
            .map(|(i, _)| i.entry.data_file.partition.clone())
            .unwrap_or_default();

        let mut candidates: Vec<(TrackedManifestEntry, bool)> = items
            .into_iter()
            .filter(|(item, has_del)| {
                config.force_rewrite_all
                    || (config.rewrite_files_with_deletes && *has_del)
                    || (item.entry.data_file.file_size_in_bytes as u64) < config.min_file_size_bytes
            })
            .collect();

        if candidates.is_empty() {
            continue;
        }
        let any_has_deletes = candidates.iter().any(|(_, d)| *d);
        if !config.force_rewrite_all
            && !any_has_deletes
            && candidates.len() < config.min_input_files.max(2)
        {
            continue;
        }

        // First-Fit Decreasing (FFD) bin-packing targeting `target_bytes`.
        candidates.sort_by(|a, b| {
            b.0.entry
                .data_file
                .file_size_in_bytes
                .cmp(&a.0.entry.data_file.file_size_in_bytes)
                .then_with(|| {
                    a.0.entry
                        .data_file
                        .file_path
                        .cmp(&b.0.entry.data_file.file_path)
                })
        });

        struct Bin {
            paths: Vec<String>,
            bytes: u64,
            rows: u64,
            has_deletes: bool,
        }
        let mut bins: Vec<Bin> = Vec::new();
        for (item, has_del) in candidates {
            let sz = item.entry.data_file.file_size_in_bytes as u64;
            let rc = item.entry.data_file.record_count.max(0) as u64;
            let fp = item.entry.data_file.file_path;
            if let Some(bin) = bins
                .iter_mut()
                .find(|b| b.bytes.saturating_add(sz) <= target_bytes)
            {
                bin.paths.push(fp);
                bin.bytes = bin.bytes.saturating_add(sz);
                bin.rows = bin.rows.saturating_add(rc);
                bin.has_deletes |= has_del;
            } else {
                bins.push(Bin {
                    paths: vec![fp],
                    bytes: sz,
                    rows: rc,
                    has_deletes: has_del,
                });
            }
        }

        for bin in bins {
            if !config.force_rewrite_all && !bin.has_deletes && bin.paths.len() < 2 {
                continue;
            }
            groups.push(CompactionGroupPlan {
                group_id: next_group_id,
                partition_spec_id: spec_id,
                partition_values: part_values.clone(),
                input_file_paths: bin.paths,
                input_bytes: bin.bytes,
                input_rows: bin.rows,
                has_deletes: bin.has_deletes,
            });
            next_group_id += 1;
        }
    }

    if !groups.is_empty() {
        validate_output_specs(meta, all_spec_ids)?;
    }
    Ok(DataCompactionPlan {
        write_options,
        table_dir,
        table_location,
        base_table_uuid: meta.table_uuid.clone(),
        base_schema_id: meta.current_schema_id,
        base_metadata_location: Some(loaded_table.prev_meta_uri),
        base_snapshot_id: snapshot.snapshot_id,
        base_metadata_version: loaded_table.prev_ver,
        format_version: meta.format_version as u8,
        total_data_files_before,
        total_delete_files_before,
        total_data_bytes_before,
        groups,
    })
}
