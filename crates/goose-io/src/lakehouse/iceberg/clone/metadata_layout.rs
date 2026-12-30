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

//! Schema, partition-spec, sort-order, and property layout construction for cloned Iceberg tables.

use std::collections::HashMap;
use std::collections::HashSet;

use goose_iceberg_catalog::MANAGED_BY_PROPERTY;
use goose_ir::WriteOriginWire;

use crate::IoError;
use crate::iceberg::compact::TrackedManifestEntry;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::writer::new_table_uuid;
use crate::iceberg::writer::serialize_iceberg_metadata_json;

fn build_cloned_properties(
    src_props: &HashMap<String, String>,
    existing_dst: Option<&IcebergTableMetadata>,
    write_origin: &WriteOriginWire,
) -> HashMap<String, String> {
    let mut props = src_props.clone();
    props.remove(MANAGED_BY_PROPERTY);
    match write_origin {
        WriteOriginWire::Managed(owner) => {
            props.insert(MANAGED_BY_PROPERTY.to_owned(), owner.clone());
        }
        WriteOriginWire::Override => {
            if let Some(owner) = existing_dst.and_then(|m| m.properties.get(MANAGED_BY_PROPERTY)) {
                props.insert(MANAGED_BY_PROPERTY.to_owned(), owner.clone());
            }
        }
        WriteOriginWire::Adhoc => {}
    }
    props
}

fn schema_fields_equal(a: &IcebergSchema, b: &IcebergSchema) -> bool {
    serde_json::to_value(&a.fields).ok() == serde_json::to_value(&b.fields).ok()
}

fn spec_fields_equal(a: &PartitionSpec, b: &PartitionSpec) -> bool {
    a.fields.len() == b.fields.len()
        && a.fields.iter().zip(&b.fields).all(|(x, y)| {
            x.source_id == y.source_id
                && x.name == y.name
                && x.transform.eq_ignore_ascii_case(&y.transform)
        })
}

fn spec_compatible_with_schema(spec: &PartitionSpec, schema: &IcebergSchema) -> bool {
    spec.fields
        .iter()
        .all(|pf| pf.source(&schema.fields).is_some())
}

pub(crate) fn select_active_default_spec_id(
    src_meta: &IcebergTableMetadata,
    active_schema: &IcebergSchema,
    data_items: &[TrackedManifestEntry],
) -> i32 {
    if src_meta
        .partition_specs
        .iter()
        .find(|s| s.spec_id == src_meta.default_spec_id)
        .is_some_and(|s| spec_compatible_with_schema(s, active_schema))
    {
        return src_meta.default_spec_id;
    }
    for item in data_items {
        if src_meta
            .partition_specs
            .iter()
            .find(|s| s.spec_id == item.spec_id)
            .is_some_and(|s| spec_compatible_with_schema(s, active_schema))
        {
            return item.spec_id;
        }
    }
    src_meta
        .partition_specs
        .iter()
        .find(|s| spec_compatible_with_schema(s, active_schema))
        .map_or(src_meta.default_spec_id, |s| s.spec_id)
}

pub(crate) fn required_spec_ids(
    active_default_spec_id: i32,
    data_items: &[TrackedManifestEntry],
    delete_items: &[TrackedManifestEntry],
) -> HashSet<i32> {
    let mut ids = HashSet::new();
    ids.insert(active_default_spec_id);
    for item in data_items.iter().chain(delete_items.iter()) {
        ids.insert(item.spec_id);
    }
    ids
}

fn sort_orders_compatible(
    extra: &HashMap<String, serde_json::Value>,
    schema: &IcebergSchema,
) -> bool {
    let field_ids: HashSet<i32> = schema.fields.iter().map(|f| f.id).collect();
    let Some(orders) = extra
        .get("sort-orders")
        .and_then(serde_json::Value::as_array)
    else {
        return false;
    };
    orders.iter().all(|order| {
        order
            .get("fields")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|fields| {
                fields.iter().all(|f| {
                    f.get("source-id")
                        .and_then(serde_json::Value::as_i64)
                        .and_then(|id| i32::try_from(id).ok())
                        .is_some_and(|id| field_ids.contains(&id))
                })
            })
    })
}

pub(crate) struct ClonedMetadataLayout {
    pub(crate) metadata: IcebergTableMetadata,
    pub(crate) spec_id_remap: HashMap<i32, i32>,
}

pub(crate) struct ClonedMetadataBuildInput<'a> {
    pub(crate) src_meta: &'a IcebergTableMetadata,
    pub(crate) active_schema: &'a IcebergSchema,
    pub(crate) active_default_spec_id: i32,
    pub(crate) used_spec_ids: &'a HashSet<i32>,
    pub(crate) existing_dst: Option<&'a IcebergTableMetadata>,
    pub(crate) dst_uri: String,
    pub(crate) now_ms: i64,
    pub(crate) write_origin: &'a WriteOriginWire,
}

fn validate_metadata_spec(
    meta: &IcebergTableMetadata,
    existing_dst: Option<&IcebergTableMetadata>,
) -> exn::Result<(), IoError> {
    let bytes = serialize_iceberg_metadata_json(meta, None)?;
    let parsed = goose_iceberg_spec::TableMetadata::parse(&bytes).map_err(|e| {
        IoError::invalid_sql(format!(
            "Cloned table metadata violates Apache Iceberg schema or partition evolution rules: {e}"
        ))
    })?;
    let parsed_prior = match existing_dst {
        Some(prev) => {
            let prev_bytes = serialize_iceberg_metadata_json(prev, None)?;
            Some(
                goose_iceberg_spec::TableMetadata::parse(&prev_bytes).map_err(|e| {
                    IoError::data_corruption(format!(
                        "Existing destination table metadata is invalid: {e}"
                    ))
                })?,
            )
        }
        None => None,
    };
    parsed
        .validate_schema_transition(parsed_prior.as_ref())
        .map_err(|e| {
            IoError::invalid_sql(format!(
                "Cloned table metadata violates Apache Iceberg schema transition rules: {e}"
            ))
        })?;
    Ok(())
}

pub(crate) fn build_cloned_metadata_skeleton(
    input: ClonedMetadataBuildInput<'_>,
) -> exn::Result<ClonedMetadataLayout, IoError> {
    let ClonedMetadataBuildInput {
        src_meta,
        active_schema,
        active_default_spec_id,
        used_spec_ids,
        existing_dst,
        dst_uri,
        now_ms,
        write_origin,
    } = input;
    let mut spec_id_remap = HashMap::new();
    let Some(prev) = existing_dst else {
        // Keep only schemas at or before `active_schema.schema_id` so historical snapshot
        // clones never carry future evolved schemas that break `validate_schema_transition`.
        let mut schemas: Vec<IcebergSchema> = src_meta
            .schemas
            .iter()
            .filter(|s| s.schema_id <= active_schema.schema_id)
            .cloned()
            .collect();
        if !schemas
            .iter()
            .any(|s| s.schema_id == active_schema.schema_id)
        {
            schemas.push(active_schema.clone());
        }
        let partition_specs: Vec<PartitionSpec> = src_meta
            .partition_specs
            .iter()
            .filter(|s| used_spec_ids.contains(&s.spec_id))
            .cloned()
            .collect();
        for spec in &partition_specs {
            spec_id_remap.insert(spec.spec_id, spec.spec_id);
        }
        let mut max_part_id = 999i32;
        for spec in &partition_specs {
            for pf in &spec.fields {
                max_part_id = max_part_id.max(pf.field_id);
            }
        }
        let mut extra = HashMap::new();
        extra.insert(
            "last-partition-id".to_owned(),
            serde_json::json!(max_part_id),
        );
        if sort_orders_compatible(&src_meta.extra, active_schema) {
            for key in ["sort-orders", "default-sort-order-id"] {
                if let Some(val) = src_meta.extra.get(key) {
                    extra.insert(key.to_owned(), val.clone());
                }
            }
        }
        extra.insert("refs".to_owned(), serde_json::json!({}));
        extra.insert("snapshot-log".to_owned(), serde_json::json!([]));
        let last_column_id = schemas
            .iter()
            .flat_map(|s| s.fields.iter().map(|f| f.id))
            .fold(0, i32::max)
            .max(src_meta.last_column_id);
        let metadata = IcebergTableMetadata {
            format_version: src_meta.format_version,
            table_uuid: new_table_uuid(),
            location: dst_uri,
            last_sequence_number: 0,
            last_updated_ms: now_ms,
            last_column_id,
            current_schema_id: active_schema.schema_id,
            schemas,
            default_spec_id: active_default_spec_id,
            partition_specs,
            properties: build_cloned_properties(&src_meta.properties, None, write_origin),
            current_snapshot_id: None,
            snapshots: Vec::new(),
            next_row_id: if src_meta.format_version >= 3 {
                Some(src_meta.next_row_id.unwrap_or(0))
            } else {
                None
            },
            extra,
        };
        validate_metadata_spec(&metadata, None)?;
        return Ok(ClonedMetadataLayout {
            metadata,
            spec_id_remap,
        });
    };

    let format_version = src_meta.format_version.max(prev.format_version);
    let last_sequence_number = prev.last_sequence_number.max(src_meta.last_sequence_number);
    let last_column_id = prev.last_column_id.max(src_meta.last_column_id);
    let next_row_id = if format_version >= 3 {
        Some(
            prev.next_row_id
                .unwrap_or(0)
                .max(src_meta.next_row_id.unwrap_or(0)),
        )
    } else {
        None
    };

    let mut schemas = prev.schemas.clone();
    let current_schema_id = if prev
        .current_schema()
        .is_ok_and(|cur| schema_fields_equal(cur, active_schema))
    {
        prev.current_schema_id
    } else {
        let next_sid = schemas
            .iter()
            .map(|s| s.schema_id)
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Iceberg schema-id overflow"))?;
        let mut cloned_schema = active_schema.clone();
        cloned_schema.schema_id = next_sid;
        schemas.push(cloned_schema);
        next_sid
    };

    let mut partition_specs = prev.partition_specs.clone();
    let mut max_spec_id = partition_specs.iter().map(|s| s.spec_id).max().unwrap_or(0);
    let mut max_part_field_id = prev.last_partition_id()?;
    for src_spec in src_meta
        .partition_specs
        .iter()
        .filter(|s| used_spec_ids.contains(&s.spec_id))
    {
        if let Some(existing) = partition_specs
            .iter()
            .find(|s| spec_fields_equal(s, src_spec))
        {
            spec_id_remap.insert(src_spec.spec_id, existing.spec_id);
        } else {
            max_spec_id = max_spec_id
                .checked_add(1)
                .ok_or_else(|| IoError::overflow("Iceberg spec-id overflow"))?;
            let mut new_spec = src_spec.clone();
            new_spec.spec_id = max_spec_id;
            for pf in &mut new_spec.fields {
                max_part_field_id = max_part_field_id
                    .checked_add(1)
                    .ok_or_else(|| IoError::overflow("Iceberg partition field-id overflow"))?;
                pf.field_id = max_part_field_id;
            }
            partition_specs.push(new_spec);
            spec_id_remap.insert(src_spec.spec_id, max_spec_id);
        }
    }
    let default_spec_id = spec_id_remap
        .get(&active_default_spec_id)
        .copied()
        .unwrap_or(prev.default_spec_id);

    let mut extra = prev.extra.clone();
    extra.insert(
        "last-partition-id".to_owned(),
        serde_json::json!(max_part_field_id),
    );
    if !extra.contains_key("sort-orders") && sort_orders_compatible(&src_meta.extra, active_schema)
    {
        for key in ["sort-orders", "default-sort-order-id"] {
            if let Some(val) = src_meta.extra.get(key) {
                extra.insert(key.to_owned(), val.clone());
            }
        }
    }
    let table_uuid = if prev.table_uuid.is_empty() {
        new_table_uuid()
    } else {
        prev.table_uuid.clone()
    };

    let metadata = IcebergTableMetadata {
        format_version,
        table_uuid,
        location: dst_uri,
        last_sequence_number,
        last_updated_ms: now_ms,
        last_column_id,
        current_schema_id,
        schemas,
        default_spec_id,
        partition_specs,
        properties: build_cloned_properties(&src_meta.properties, Some(prev), write_origin),
        current_snapshot_id: prev.current_snapshot_id,
        snapshots: prev.snapshots.clone(),
        next_row_id,
        extra,
    };
    validate_metadata_spec(&metadata, Some(prev))?;
    Ok(ClonedMetadataLayout {
        metadata,
        spec_id_remap,
    })
}
