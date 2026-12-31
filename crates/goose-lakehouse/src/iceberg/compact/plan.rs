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
use std::collections::HashMap;
use std::path::Path;
use std::path::PathBuf;

use goose_iceberg_spec::Literal;
use goose_iceberg_spec::compaction as spec_compaction;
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
use crate::iceberg::compact::validate_output_specs;
use crate::iceberg::health::scalar_to_literal;
use crate::iceberg::manifest::decode_iceberg_bound;
use crate::iceberg::metadata::IcebergBounds;
use crate::iceberg::metadata::IcebergField;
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

fn to_spec_config(config: &DataCompactionConfig) -> spec_compaction::CompactionPlanConfig {
    let strategy = match config.strategy {
        CompactionStrategy::Auto => spec_compaction::CompactionStrategy::Auto,
        CompactionStrategy::Binpack => spec_compaction::CompactionStrategy::Binpack,
        CompactionStrategy::Cluster => spec_compaction::CompactionStrategy::Cluster,
        CompactionStrategy::ZOrder => spec_compaction::CompactionStrategy::ZOrder,
        CompactionStrategy::Hilbert => spec_compaction::CompactionStrategy::Hilbert,
    };
    spec_compaction::CompactionPlanConfig {
        target_file_size_bytes: config.target_file_size_bytes,
        min_file_size_bytes: config.min_file_size_bytes,
        max_file_size_bytes: config.max_file_size_bytes,
        max_group_bytes: config.max_group_bytes,
        min_input_files: config.min_input_files,
        rewrite_files_with_deletes: config.rewrite_files_with_deletes,
        force_rewrite_all: config.force_rewrite_all,
        strategy,
        cluster_by: config.cluster_by.clone(),
        sort_by: config.sort_by.clone(),
    }
}

fn from_spec_order(order: spec_compaction::CompactionOrder) -> CompactionOrder {
    let strategy = match order.strategy {
        spec_compaction::CompactionStrategy::Auto => CompactionStrategy::Auto,
        spec_compaction::CompactionStrategy::Binpack => CompactionStrategy::Binpack,
        spec_compaction::CompactionStrategy::Cluster => CompactionStrategy::Cluster,
        spec_compaction::CompactionStrategy::ZOrder => CompactionStrategy::ZOrder,
        spec_compaction::CompactionStrategy::Hilbert => CompactionStrategy::Hilbert,
    };
    CompactionOrder {
        strategy,
        columns: order.columns,
        directions: order.directions,
    }
}

fn plan_with_backend(
    _io: &crate::IoGlobalContext,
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

    let spec_meta = meta.to_schema_sort_spec_metadata()?;
    let spec_cfg = to_spec_config(config);
    let spec_order = spec_compaction::resolve_compaction_order(&spec_meta, &spec_cfg)
        .map_err(|e| IoError::invalid_sql(e.to_string()))?;
    let order = from_spec_order(spec_order);

    let schema = meta.current_schema()?;
    let (ir, _) = iceberg_schema_to_ir(schema)?;
    for name in &order.columns {
        if ir.index_of(name).is_none() {
            exn::bail!(IoError::invalid_sql(format!(
                "Compaction sort column '{name}' does not exist in table schema"
            )));
        }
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

    let mut all_spec_ids: Vec<i32> = loaded.data.iter().map(|d| d.spec_id).collect();
    all_spec_ids.extend(loaded.deletes.iter().map(|d| d.spec_id));

    // A local catalog uses the remote publication backend but its workers
    // resolve file:// inputs to canonical filesystem paths.
    let local = CompactBackend::Local(table_dir.clone());
    let keys_backend = if is_remote_uri(&meta.location) {
        backend
    } else {
        &local
    };
    let index = SnapshotFileIndex::new(keys_backend, meta, loaded)?;

    // Preserve original engine `HashMap<String, Option<ScalarValue>>` partition tuples per
    // `(spec_id, canonical Literal partition)` so worker plans keep exact IR scalar types.
    type PartitionScalarMap =
        BTreeMap<(i32, BTreeMap<String, Literal>), HashMap<String, Option<ScalarValue>>>;
    let mut part_scalars: PartitionScalarMap = BTreeMap::new();
    let mut spec_inputs = Vec::with_capacity(index.entries.data.len());
    for item in &index.entries.data {
        let df = &item.entry.data_file;
        let file_key = keys_backend.file_key(&meta.location, &df.file_path);
        let has_del = index.applicable(&file_key).next().is_some();
        let lit_part: BTreeMap<String, Literal> = df
            .partition
            .iter()
            .map(|(k, v)| (k.clone(), scalar_to_literal(v.as_ref())))
            .collect();
        part_scalars
            .entry((item.spec_id, lit_part.clone()))
            .or_insert_with(|| df.partition.clone());
        spec_inputs.push(spec_compaction::CompactionInputFile {
            file_path: df.file_path.clone(),
            spec_id: item.spec_id,
            partition: lit_part,
            file_size_bytes: u64::try_from(df.file_size_in_bytes.max(0)).unwrap_or(0),
            record_count: u64::try_from(df.record_count.max(0)).unwrap_or(0),
            has_applicable_deletes: has_del,
            applicable_delete_rows: 0,
            lower_bounds: df
                .lower_bounds
                .iter()
                .map(|(&k, v)| (k, v.clone()))
                .collect(),
            upper_bounds: df
                .upper_bounds
                .iter()
                .map(|(&k, v)| (k, v.clone()))
                .collect(),
        });
    }

    let (_, planned_groups) =
        spec_compaction::plan_compaction_groups(&spec_meta, &spec_cfg, &spec_inputs)
            .map_err(|e| IoError::invalid_sql(e.to_string()))?;

    let groups: Vec<CompactionGroupPlan> = planned_groups
        .into_iter()
        .map(|g| {
            let partition_values = part_scalars
                .get(&(g.partition_spec_id, g.partition_values))
                .cloned()
                .unwrap_or_default();
            CompactionGroupPlan {
                group_id: g.group_id,
                partition_spec_id: g.partition_spec_id,
                partition_values,
                input_file_paths: g.input_file_paths,
                input_bytes: g.input_bytes,
                input_rows: g.input_rows,
                has_deletes: g.has_deletes,
            }
        })
        .collect();

    if !groups.is_empty() {
        validate_output_specs(meta, all_spec_ids)?;
    }
    Ok(DataCompactionPlan {
        order,
        write_options,
        table_dir,
        table_location,
        base_table_uuid: meta.table_uuid.clone(),
        base_schema_id: meta.current_schema_id,
        base_metadata_location: Some(loaded_table.prev_meta_uri),
        _pin: Some(SnapshotPin::register(
            &crate::LakehouseGlobalContext::of(&crate::object_store::ambient_host()),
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
