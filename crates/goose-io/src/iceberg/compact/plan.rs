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
use std::collections::VecDeque;
use std::path::Path;
use std::path::PathBuf;

use goose_ir::DataType;
use goose_ir::ScalarValue;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::iceberg::compact::CatalogTableTarget;
use crate::iceberg::compact::CompactBackend;
use crate::iceberg::compact::CompactionGroupPlan;
use crate::iceberg::compact::CompactionOrder;
use crate::iceberg::compact::CompactionStrategy;
use crate::iceberg::compact::DataCompactionConfig;
use crate::iceberg::compact::DataCompactionPlan;
use crate::iceberg::compact::SnapshotFileIndex;
use crate::iceberg::compact::SnapshotPin;
use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::compact::canonical_partition_key;
use crate::iceberg::compact::validate_output_specs;
use crate::iceberg::manifest::decode_iceberg_bound;
use crate::iceberg::metadata::IcebergBounds;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;

/// Plans partition-pure, FFD bin-packed compaction groups for a local Iceberg table.
pub fn plan_data_compaction(
    table_dir: &Path,
    config: &DataCompactionConfig,
) -> exn::Result<DataCompactionPlan, IoError> {
    let io = crate::object_store::ambient_io();
    plan_with_backend(
        &io,
        &CompactBackend::Local(table_dir.to_path_buf()),
        table_dir.to_path_buf(),
        None,
        config,
        &StorageCredentials::default(),
    )
}

/// Plans partition-pure FFD bin-packed data compaction for either a local path or a remote
/// object-storage Iceberg URI (`s3://`, `gs://`, `az://`).
pub fn plan_data_compaction_location(
    location: &str,
    config: &DataCompactionConfig,
    credentials: &StorageCredentials,
) -> exn::Result<DataCompactionPlan, IoError> {
    let io = crate::object_store::ambient_io();
    if !is_remote_uri(location) {
        let local = local_path_from_location(location)?;
        credentials
            .location_policy()
            .check_concrete_read_path(&local.to_string_lossy())?;
        let mut plan = plan_with_backend(
            &io,
            &CompactBackend::Local(local.clone()),
            local,
            None,
            config,
            credentials,
        )?;
        plan.table_location = Some(location.to_owned());
        return Ok(plan);
    }

    let base_uri = location.trim_end_matches('/').to_owned();
    let backend =
        CompactBackend::from_location_in(std::sync::Arc::clone(&io), &base_uri, credentials)?;
    plan_with_backend(
        &io,
        &backend,
        PathBuf::from(&base_uri),
        Some(base_uri),
        config,
        credentials,
    )
}

/// Plans data compaction for a table whose commits an Iceberg catalog publishes, in object
/// storage or in a local warehouse.
pub fn plan_data_compaction_catalog(
    location: &str,
    target: impl Into<CatalogTableTarget>,
    config: &DataCompactionConfig,
    credentials: &StorageCredentials,
) -> exn::Result<DataCompactionPlan, IoError> {
    let io = crate::object_store::ambient_io();
    let base_uri = location.trim_end_matches('/').to_owned();
    let backend = CompactBackend::from_catalog_in(
        std::sync::Arc::clone(&io),
        &base_uri,
        target.into(),
        credentials,
    )?;
    // Local runs stage and rewrite files in the table directory, so they need the decoded
    // filesystem path of a local `file://` location rather than the URI itself.
    let table_dir = if is_remote_uri(&base_uri) {
        PathBuf::from(&base_uri)
    } else {
        local_path_from_location(&base_uri)?
    };
    plan_with_backend(
        &io,
        &backend,
        table_dir,
        Some(base_uri),
        config,
        credentials,
    )
}

fn plan_with_backend(
    io: &crate::IoGlobalContext,
    backend: &CompactBackend,
    table_dir: PathBuf,
    table_location: Option<String>,
    config: &DataCompactionConfig,
    credentials: &StorageCredentials,
) -> exn::Result<DataCompactionPlan, IoError> {
    // Reject a compaction the commit would refuse before any worker rewrites data.
    let loaded_table = backend.load_for_write("No Iceberg table found", &config.write_origin)?;
    let meta = &loaded_table.metadata;
    let mut write_options = crate::iceberg::metadata::read_write_options(&meta.properties)?;
    write_options.write_origin = config.write_origin.clone();
    let order = resolve_order(meta, config)?;
    let schema = meta.current_schema()?;
    let (ir, _) = iceberg_schema_to_ir(schema)?;
    let mut keys = Vec::new();
    for name in &order.columns {
        let idx = ir.index_of(name).ok_or_else(|| {
            IoError::invalid_sql(format!(
                "Compaction sort column '{name}' does not exist in table schema"
            ))
        })?;
        keys.push((&schema.fields[idx], &ir.fields[idx].data_type));
    }
    let Some(snapshot) = meta.resolve_snapshot(None)? else {
        return Ok(DataCompactionPlan {
            order,
            write_options,
            table_dir,
            table_location,
            base_table_uuid: meta.table_uuid.clone(),
            base_schema_id: meta.current_schema_id,
            base_metadata_location: Some(loaded_table.prev_meta_uri),
            _pin: None,
            base_snapshot_id: -1,
            base_metadata_version: loaded_table.prev_ver,
            format_version: meta.format_version as u8,
            total_data_files_before: 0,
            total_delete_files_before: 0,
            total_data_bytes_before: 0,
            groups: Vec::new(),
            verify_rowset_equivalence: config.verify_rowset_equivalence,
        });
    };

    let mut loaded = backend.load_snapshot_entries(meta, snapshot)?;

    let total_data_files_before = loaded.data.len();
    let total_delete_files_before = loaded.deletes.len();
    let total_data_bytes_before = backend.data_file_bytes(&meta.location, &mut loaded.data)?;
    let target_bytes = config.target_file_size_bytes.max(1);

    let mut all_spec_ids: Vec<i32> = loaded.data.iter().map(|d| d.spec_id).collect();
    all_spec_ids.extend(loaded.deletes.iter().map(|d| d.spec_id));

    // Group live data files by `(partition_spec_id, canonical_partition_tuple)`.
    type PartitionKey = (i32, BTreeMap<String, Option<ScalarValue>>);
    // A local catalog uses the remote publication backend but its workers
    // resolve file:// inputs to canonical filesystem paths.
    let local = CompactBackend::Local(table_dir.clone());
    let keys_backend = if is_remote_uri(&meta.location) {
        backend
    } else {
        &local
    };
    let index = SnapshotFileIndex::new(keys_backend, meta, loaded)?;
    let mut by_partition: BTreeMap<PartitionKey, Vec<Input<'_>>> = BTreeMap::new();
    for item in &index.entries.data {
        let file_key = keys_backend.file_key(&meta.location, &item.entry.data_file.file_path);
        let has_del = index.applicable(&file_key).next().is_some();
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

        if !keys.is_empty() {
            for bin in cluster_bins(items, &keys, config, &order) {
                let mut group = CompactionGroupPlan {
                    group_id: next_group_id,
                    partition_spec_id: spec_id,
                    partition_values: part_values.clone(),
                    input_file_paths: Vec::new(),
                    input_bytes: 0,
                    input_rows: 0,
                    has_deletes: false,
                };
                for (item, deletes) in bin {
                    let file = &item.entry.data_file;
                    group.input_file_paths.push(file.file_path.clone());
                    group.input_rows += file.record_count.max(0) as u64;
                    group.input_bytes += file.file_size_in_bytes as u64;
                    group.has_deletes |= deletes;
                }
                groups.push(group);
                next_group_id += 1;
            }
            continue;
        }

        let mut candidates: Vec<Input<'_>> = items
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
            let fp = item.entry.data_file.file_path.clone();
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
    groups.sort_by_key(|group| std::cmp::Reverse(group.input_bytes));
    Ok(DataCompactionPlan {
        order,
        write_options,
        table_dir,
        table_location,
        base_table_uuid: meta.table_uuid.clone(),
        base_schema_id: meta.current_schema_id,
        base_metadata_location: Some(loaded_table.prev_meta_uri),
        _pin: Some(SnapshotPin::register(
            io,
            meta,
            snapshot,
            credentials,
            index,
        )),
        base_snapshot_id: snapshot.snapshot_id,
        base_metadata_version: loaded_table.prev_ver,
        format_version: meta.format_version as u8,
        total_data_files_before,
        total_delete_files_before,
        total_data_bytes_before,
        groups,
        verify_rowset_equivalence: config.verify_rowset_equivalence,
    })
}

fn resolve_order(
    meta: &IcebergTableMetadata,
    config: &DataCompactionConfig,
) -> exn::Result<CompactionOrder, IoError> {
    let mut strategy = config.strategy;
    let mut columns = config.cluster_by.clone();
    if !config.sort_by.is_empty() {
        if !columns.is_empty() {
            exn::bail!(IoError::invalid_sql("Specify either CLUSTER BY or SORT_BY"));
        }
        columns.clone_from(&config.sort_by);
    }
    let mut directions = Vec::new();
    if strategy == CompactionStrategy::Binpack {
        columns.clear();
    } else if columns.is_empty()
        && let Some(id) = meta
            .extra
            .get("default-sort-order-id")
            .and_then(|v| v.as_i64())
            .filter(|id| *id > 0)
        && let Some(fields) = meta
            .extra
            .get("sort-orders")
            .and_then(|v| v.as_array())
            .and_then(|orders| orders.iter().find(|o| o["order-id"] == id))
            .and_then(|o| o["fields"].as_array())
    {
        let schema = meta.current_schema()?;
        for key in fields.iter().filter(|key| key["transform"] == "identity") {
            if let Some(field) = schema.fields.iter().find(|f| key["source-id"] == f.id) {
                columns.push(field.name.clone());
                directions.push((
                    key["direction"] == "desc",
                    key["null-order"] == "nulls-last",
                ));
            }
        }
    }
    if strategy == CompactionStrategy::Auto {
        strategy = if columns.is_empty() {
            CompactionStrategy::Binpack
        } else {
            CompactionStrategy::Cluster
        };
    }
    if strategy != CompactionStrategy::Binpack && columns.is_empty()
        || matches!(
            strategy,
            CompactionStrategy::ZOrder | CompactionStrategy::Hilbert
        ) && columns.len() > 4
    {
        exn::bail!(IoError::invalid_sql(
            "Clustering needs keys (1 to 4 for ZORDER or HILBERT)"
        ));
    }
    Ok(CompactionOrder {
        strategy,
        columns,
        directions,
    })
}

// Narrow integers widen on disk. The field handles UUID text and fixed-width binary.
pub(crate) fn bound(field: &IcebergField, bytes: &[u8], ty: &DataType) -> Option<ScalarValue> {
    match ty {
        DataType::Int8 | DataType::Int16 | DataType::UInt8 | DataType::UInt16 => {
            decode_iceberg_bound(bytes, &DataType::Int32)
        }
        DataType::UInt32 | DataType::UInt64 => decode_iceberg_bound(bytes, &DataType::Int64),
        _ => field.decode_bound(bytes, ty),
    }
}

type Input<'a> = (&'a TrackedManifestEntry, bool);

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Endpoint {
    Asc(ScalarValue),
    Desc(std::cmp::Reverse<ScalarValue>),
}

fn cluster_bins<'a>(
    items: Vec<Input<'a>>,
    keys: &[(&IcebergField, &DataType)],
    config: &DataCompactionConfig,
    order: &CompactionOrder,
) -> Vec<Vec<Input<'a>>> {
    let mut files: Vec<_> = items
        .into_iter()
        .map(|item| {
            let file = &item.0.entry.data_file;
            let bounds = keys
                .iter()
                .enumerate()
                .map(|(k, (field, ty))| {
                    let lo = bound(field, file.lower_bounds.get(&field.id)?, ty)?;
                    let hi = bound(field, file.upper_bounds.get(&field.id)?, ty)?;
                    if lo > hi {
                        return None;
                    }
                    if order.directions.get(k).is_some_and(|d| d.0) {
                        Some((
                            Endpoint::Desc(std::cmp::Reverse(hi)),
                            Endpoint::Desc(std::cmp::Reverse(lo)),
                        ))
                    } else {
                        Some((Endpoint::Asc(lo), Endpoint::Asc(hi)))
                    }
                })
                .collect::<Option<Vec<_>>>()
                .map(|pairs| pairs.into_iter().unzip::<_, _, Vec<_>, Vec<_>>());
            (bounds, item)
        })
        .collect();
    files.sort_by(|(a, x), (b, y)| {
        a.cmp(b).then_with(|| {
            x.0.entry
                .data_file
                .file_path
                .cmp(&y.0.entry.data_file.file_path)
        })
    });
    // Missing bounds span the partition. For closed intervals count starts through
    // our end, minus ends strictly before our start, minus the file itself.
    let n = files.len();
    let mut degree = vec![0; n];
    let mut cuts = vec![0isize; n + 1];
    let mut ends: Vec<_> = files
        .iter()
        .filter_map(|(r, _)| r.as_ref().map(|(_, hi)| hi))
        .collect();
    ends.sort_unstable();
    for (i, (range, _)) in files.iter().enumerate() {
        if order.strategy == CompactionStrategy::Cluster {
            let before = range
                .as_ref()
                .map_or(0, |(lo, _)| ends.partition_point(|hi| *hi < lo));
            let through = range.as_ref().map_or(n, |(_, hi)| {
                files.partition_point(|(r, _)| r.as_ref().is_none_or(|(lo, _)| lo <= hi))
            });
            degree[i] = through - before - 1;
            cuts[i] = (i - before) as isize;
        } else {
            for (j, (other, _)) in files.iter().enumerate().skip(i + 1) {
                if let (Some((lo, hi)), Some((a, b))) = (range, other) {
                    if a[0] > hi[0] {
                        break;
                    }
                    if (0..keys.len()).any(|k| a[k] > hi[k] || b[k] < lo[k]) {
                        continue;
                    }
                }
                degree[i] += 1;
                degree[j] += 1;
                cuts[i + 1] += 1;
                cuts[j + 1] -= 1;
            }
        }
    }
    if order.strategy != CompactionStrategy::Cluster {
        for i in 1..n {
            cuts[i] += cuts[i - 1];
        }
    }
    let max = config
        .max_file_size_bytes
        .unwrap_or_else(|| config.target_file_size_bytes.saturating_mul(2));
    let cap = config
        .max_group_bytes
        .unwrap_or_else(|| config.target_file_size_bytes.saturating_mul(8));
    let mut bins = Vec::new();
    let mut pending = VecDeque::new();
    // Monotone queue of candidate cuts keeps splitting linear after the sweep.
    let mut minima: VecDeque<usize> = VecDeque::new();
    let mut bytes = 0u64;
    for (i, (_, item)) in files.into_iter().enumerate() {
        let size = item.0.entry.data_file.file_size_in_bytes as u64;
        if !config.force_rewrite_all
            && !item.1
            && (config.min_file_size_bytes..=max).contains(&size)
            && degree[i] == 0
        {
            continue;
        }
        // Keep adjacent small intervals together. Prefer the least overlap at
        // a forced split, breaking ties in favour of filling the group.
        while minima.back().is_some_and(|&j| cuts[j] >= cuts[i]) {
            minima.pop_back();
        }
        minima.push_back(i);
        while !pending.is_empty() && bytes.saturating_add(size) > cap {
            let cut = minima.pop_front().unwrap();
            let mut bin = Vec::new();
            while pending.front().is_some_and(|&(j, _, _)| j < cut) {
                let (_, len, input) = pending.pop_front().unwrap();
                bytes -= len;
                bin.push(input);
            }
            bins.push(bin);
        }
        if pending.is_empty() {
            minima.clear();
        }
        pending.push_back((i, size, item));
        bytes += size;
    }
    if !pending.is_empty() {
        bins.push(pending.into_iter().map(|(_, _, item)| item).collect());
    }
    bins
}
