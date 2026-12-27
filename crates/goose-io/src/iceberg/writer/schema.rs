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

//! Field ID resolution and the schema and partition spec evolution of overwrites.

use goose_ir::DataType;
use goose_ir::PartitionConfig;
use goose_ir::PartitionTransform;
use goose_ir::Schema;
use goose_ir::SinkOptions;
use goose_ir::plan::IcebergTemporalType;

use super::prepare::validate_bound_table;
use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionField;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::iceberg::metadata::iceberg_type_to_ir;
use crate::iceberg::metadata::ir_type_to_iceberg;
use crate::iceberg::metadata::is_iceberg_table_dir;
use crate::iceberg::metadata::reject_nested_fields;
use crate::iceberg::stored_type::StoredType;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::sink::SinkWriteMode;

/// The current metadata of the table a write targets, or `None` for a new table.
fn load_write_metadata(
    location: &str,
    credentials: &StorageCredentials,
    catalog: Option<&goose_ir::plan::IcebergCatalogWrite>,
) -> exn::Result<Option<IcebergTableMetadata>, IoError> {
    if let Some(target) = catalog {
        let Some((_, path)) = &target.base else {
            return Ok(None);
        };
        return crate::iceberg::s3_cas_catalog::pinned_write_metadata(
            location,
            path,
            target.kind,
            credentials,
        )
        .map(Some);
    }
    if !is_remote_uri(location) {
        let path = local_path_from_location(location)?;
        if !is_iceberg_table_dir(&path) {
            return Ok(None);
        }
        return IcebergTableMetadata::load_from_table_dir(&path).map(Some);
    }
    let store = OpenDalObjectStore::from_uri(location, credentials.clone())?;
    Ok(find_latest_metadata_location_in_store(&store, location)?.map(|(_, _, meta)| meta))
}

/// Resolves an existing Iceberg table's `write.format.default`, or `None` when the target
/// does not exist yet.
pub fn resolve_existing_iceberg_write_format(
    location: &str,
    credentials: &StorageCredentials,
    catalog: Option<&goose_ir::plan::IcebergCatalogWrite>,
) -> exn::Result<Option<IcebergDataFormat>, IoError> {
    load_write_metadata(location, credentials, catalog)?
        .map(|meta| meta.write_data_format())
        .transpose()
}

/// Resolve the exact schema staged files will commit. The execution types alone
/// cannot distinguish time from long or timestamps with and without a time zone.
pub fn resolve_iceberg_write_layout_location(
    location: &str,
    schema: &Schema,
    write_mode: SinkWriteMode,
    credentials: &StorageCredentials,
    requested: Option<IcebergDataFormat>,
    options: &SinkOptions,
) -> exn::Result<(IcebergSchema, IcebergDataFormat), IoError> {
    let meta = load_write_metadata(location, credentials, options.iceberg_catalog.as_deref())?;
    validate_bound_table(meta.as_ref(), options)?;
    let format = match (requested, &meta) {
        (Some(format), _) => format,
        (None, Some(meta)) => meta.write_data_format()?,
        (None, None) => IcebergDataFormat::Parquet,
    };
    let resolved = match meta {
        None => ir_schema_to_iceberg(schema, 0, options)?,
        Some(meta)
            if write_mode == SinkWriteMode::Append || options.iceberg_base_spec.is_some() =>
        {
            let current = meta.current_schema()?;
            if format == IcebergDataFormat::Goose {
                reject_nested_fields(&current.fields)?;
            }
            validate_inherited_schema(current, schema, options)?;
            current.clone()
        }
        Some(mut meta) => evolve_overwrite_schema(&mut meta, schema, options, true)?,
    };
    Ok((resolved, format))
}

fn matches_logical_type(field: &IcebergField, options: &SinkOptions) -> bool {
    let Some(ty) = field.primitive_type() else {
        return false;
    };
    match options.iceberg_temporal_columns.get(&field.name) {
        Some(declared) => declared.as_str() == ty,
        // An undeclared overwrite may hold values that these narrower types cannot store.
        None => ty != "time" && field.stored_type().is_none(),
    }
}

/// The current field an overwrite keeps: the same name with a primitive type that reads as
/// the written type, however the table spells it (`timestamptz`, `decimal(10, 2)`). Staged
/// files embed these IDs before commit, so the committed schema must make the same choice.
fn overwrite_reusable_field<'a>(
    prior: &'a IcebergSchema,
    name: &str,
    data_type: &DataType,
    options: &SinkOptions,
) -> Option<&'a IcebergField> {
    prior.fields.iter().find(|field| {
        field.name == name
            && matches_logical_type(field, options)
            && iceberg_type_to_ir(&field.field_type).is_ok_and(|ty| ty == *data_type)
    })
}

pub(super) fn evolve_overwrite_schema(
    updated: &mut IcebergTableMetadata,
    schema: &Schema,
    options: &SinkOptions,
    reuse_matching: bool,
) -> exn::Result<IcebergSchema, IoError> {
    let prev_ice_schema = updated.current_schema()?.clone();
    if reuse_matching {
        // A nested column reads as Variant, but `overwrite_reusable_field` keeps only
        // primitive fields. Reuse the whole schema only when every field would be kept,
        // so the committed IDs match those embedded in staged files.
        let (prev_ir_schema, _) = iceberg_schema_to_ir(&prev_ice_schema)?;
        if prev_ir_schema.same_layout(schema)
            && prev_ice_schema
                .fields
                .iter()
                .all(|field| matches_logical_type(field, options))
        {
            return Ok(prev_ice_schema);
        }
    }
    let next_schema_id = updated
        .schemas
        .iter()
        .map(|s| s.schema_id)
        .max()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg schema ID overflow"))?;
    let mut new_ice_schema = ir_schema_to_iceberg(schema, next_schema_id, options)?;
    for (field, ir_field) in new_ice_schema.fields.iter_mut().zip(&schema.fields) {
        let matched = reuse_matching
            .then(|| {
                overwrite_reusable_field(
                    &prev_ice_schema,
                    &field.name,
                    &ir_field.data_type,
                    options,
                )
            })
            .flatten();
        if let Some(prior) = matched {
            field.id = prior.id;
            field.field_type = prior.field_type.clone();
            field.doc = prior.doc.clone();
            // Iceberg schema evolution forbids tightening an optional field to required.
            field.required &= prior.required;
        } else {
            updated.last_column_id = updated
                .last_column_id
                .checked_add(1)
                .ok_or_else(|| IoError::overflow("Iceberg field ID overflow"))?;
            // Older snapshots have no values for new fields and we supply no defaults.
            field.required = false;
            field.id = updated.last_column_id;
        }
    }
    updated.schemas.push(new_ice_schema.clone());
    updated.current_schema_id = next_schema_id;
    Ok(new_ice_schema)
}

pub fn evolve_overwrite_partition_spec(
    updated: &mut IcebergTableMetadata,
    active_schema: &IcebergSchema,
    partition_by: &[String],
    partitions: &[PartitionConfig],
    reuse_matching: bool,
) -> exn::Result<PartitionSpec, IoError> {
    let next_spec_id = updated
        .partition_specs
        .iter()
        .map(|p| p.spec_id)
        .max()
        .unwrap_or(-1)
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg partition spec ID overflow"))?;
    let mut ps = build_partition_spec(active_schema, partition_by, partitions, next_spec_id)?;
    let mut last_partition_id = updated.last_partition_id()?;
    let mut used_field_ids = std::collections::HashSet::with_capacity(ps.fields.len());
    for field in &mut ps.fields {
        let matched_fid = reuse_matching
            .then(|| {
                updated
                    .partition_specs
                    .iter()
                    .flat_map(|spec| &spec.fields)
                    .find(|prior| {
                        prior.single_source_id() == field.source_id
                            && prior.transform == field.transform
                            && !used_field_ids.contains(&prior.field_id)
                    })
                    .map(|prior| prior.field_id)
            })
            .flatten();
        if let Some(fid) = matched_fid {
            field.field_id = fid;
        } else {
            last_partition_id = last_partition_id
                .checked_add(1)
                .ok_or_else(|| IoError::overflow("Iceberg partition field ID overflow"))?;
            field.field_id = last_partition_id;
        }
        used_field_ids.insert(field.field_id);
    }
    if reuse_matching
        && let Some(existing) = updated.partition_specs.iter().find(|spec| {
            spec.fields.len() == ps.fields.len()
                && spec.fields.iter().zip(&ps.fields).all(|(a, b)| {
                    a.single_source_id() == b.source_id
                        && a.transform == b.transform
                        && a.name == b.name
                })
        })
    {
        updated.default_spec_id = existing.spec_id;
        return Ok(existing.clone());
    }
    updated.partition_specs.push(ps.clone());
    updated.default_spec_id = next_spec_id;
    Ok(ps)
}

/// Nanosecond timestamps exist from format version 3.
pub(super) fn validate_type_versions(
    schema: &IcebergSchema,
    format_version: u8,
) -> exn::Result<(), IoError> {
    if format_version < 3
        && let Some(field) = schema
            .fields
            .iter()
            .find(|f| matches!(f.stored_type(), Some(StoredType::TimestampNanos { .. })))
    {
        exn::bail!(IoError::invalid_sql(format!(
            "Iceberg column '{}' of type {} requires format version 3",
            field.name, field.field_type
        )));
    }
    Ok(())
}

pub(super) fn ir_schema_to_iceberg(
    schema: &Schema,
    schema_id: i32,
    options: &SinkOptions,
) -> exn::Result<IcebergSchema, IoError> {
    let ice_fields: Vec<IcebergField> = schema
        .fields
        .iter()
        .enumerate()
        .map(|(i, f)| {
            Ok(IcebergField {
                id: (i + 1) as i32,
                name: f.name.clone(),
                required: !f.nullable,
                field_type: serde_json::Value::String(
                    if let Some(ty) = options.iceberg_temporal_columns.get(&f.name) {
                        let expected = match ty {
                            IcebergTemporalType::Time => DataType::Int64,
                            IcebergTemporalType::Timestamp
                            | IcebergTemporalType::Timestamptz
                            | IcebergTemporalType::TimestampNs
                            | IcebergTemporalType::TimestamptzNs => DataType::TimestampMicros,
                        };
                        if f.data_type != expected {
                            exn::bail!(IoError::invalid_sql(format!(
                                "Iceberg {} column '{}' requires {expected}",
                                ty.as_str(),
                                f.name
                            )));
                        }
                        ty.as_str().into()
                    } else {
                        ir_type_to_iceberg(&f.data_type)?
                    },
                ),
                doc: None,
                initial_default: None,
                write_default: None,
            })
        })
        .collect::<exn::Result<_, IoError>>()?;
    Ok(IcebergSchema {
        schema_type: "struct".to_string(),
        schema_id,
        fields: ice_fields,
        identifier_field_ids: Vec::new(),
    })
}

/// Converts a Goose schema to an Iceberg schema with schema ID 0 and field IDs assigned from 1
/// in column order. A nullable column becomes an optional field.
///
/// Views record their output schema in this form. Types without an Iceberg equivalent are
/// rejected.
pub fn ir_schema_to_iceberg_spec_schema(
    schema: &Schema,
) -> exn::Result<goose_iceberg_spec::Schema, IoError> {
    let fields = ir_schema_to_iceberg(schema, 0, &SinkOptions::default())?
        .fields
        .into_iter()
        .map(|field| {
            let ty = field.primitive_type().ok_or_else(|| {
                IoError::invalid_sql(format!(
                    "Iceberg schemas do not support nested column '{}'",
                    field.name
                ))
            })?;
            Ok(goose_iceberg_spec::Field::new(
                field.id,
                field.name.clone(),
                ty,
                field.required,
            ))
        })
        .collect::<exn::Result<Vec<_>, IoError>>()?;
    let converted = goose_iceberg_spec::Schema::new(0, fields);
    converted
        .validate()
        .map_err(|e| IoError::invalid_sql(format!("Unsupported Iceberg schema: {e}")))?;
    Ok(converted)
}

pub fn build_partition_spec(
    schema: &IcebergSchema,
    partition_by: &[String],
    partitions: &[PartitionConfig],
    spec_id: i32,
) -> exn::Result<PartitionSpec, IoError> {
    if !partition_by.is_empty() && !partitions.is_empty() {
        exn::bail!(IoError::invalid_sql(
            "Conflicting Iceberg partition specifications"
        ));
    }
    let mut fields = Vec::with_capacity(partition_by.len() + partitions.len());
    let identity = partition_by
        .iter()
        .map(|name| (name, name, PartitionTransform::Identity));
    let configured = partitions
        .iter()
        .map(|p| (&p.source_col, &p.partition_field_name, p.transform));
    for (column, name, transform) in identity.chain(configured) {
        let source = schema
            .fields
            .iter()
            .find(|f| f.name == *column)
            .ok_or_else(|| {
                IoError::invalid_sql(format!(
                    "Unknown Iceberg partition source column '{column}'"
                ))
            })?;
        transform
            .result_type(&iceberg_type_to_ir(&source.field_type)?)
            .map_err(IoError::from)?;
        if source.primitive_type() == Some("time")
            && matches!(transform, PartitionTransform::Truncate(_))
        {
            exn::bail!(IoError::invalid_sql("Cannot truncate Iceberg TIME"));
        }
        if let Some(stored) = source.stored_type()
            && !source.supports_transform(transform)
        {
            exn::bail!(IoError::invalid_sql(format!(
                "Cannot truncate Iceberg {}",
                stored.name()
            )));
        }
        let transform_str = transform.to_string();
        if fields
            .iter()
            .any(|field: &PartitionField| field.name == *name)
        {
            exn::bail!(IoError::invalid_sql(format!(
                "Duplicate partition field '{name}'"
            )));
        }
        if fields.iter().any(|field: &PartitionField| {
            field.source_id == Some(source.id) && field.transform == transform_str
        }) {
            exn::bail!(IoError::invalid_sql(format!(
                "Duplicate partition transform '{transform_str}' on column '{column}'"
            )));
        }
        fields.push(PartitionField {
            source_id: Some(source.id),
            source_ids: None,
            field_id: 1000 + fields.len() as i32,
            name: name.clone(),
            transform: transform_str,
        });
    }
    Ok(PartitionSpec { spec_id, fields })
}

pub(super) fn validate_inherited_schema(
    current: &IcebergSchema,
    incoming: &Schema,
    options: &SinkOptions,
) -> exn::Result<(), IoError> {
    let (existing, _) = iceberg_schema_to_ir(current)?;
    if existing.len() != incoming.len() {
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Iceberg write schema mismatch: table has {} columns, incoming has {}",
            existing.len(),
            incoming.len()
        ))));
    }
    for (ef, inf) in existing.fields.iter().zip(incoming.fields.iter()) {
        if ef.name != inf.name || ef.data_type != inf.data_type || (!ef.nullable && inf.nullable) {
            return Err(exn::Exn::new(IoError::internal(format!(
                "Iceberg write field {:?} does not match table field {:?}",
                inf, ef
            ))));
        }
    }
    if options.iceberg_base_spec.is_some() {
        // validate_bound_table already compared the complete temporal mapping.
        return Ok(());
    }
    // A direct append can omit logical type hints. The table supplies them for
    // staging, but an explicit hint must agree with the schema at commit too.
    for (name, ty) in &options.iceberg_temporal_columns {
        if !current
            .fields
            .iter()
            .any(|field| field.name == *name && field.primitive_type() == Some(ty.as_str()))
        {
            exn::bail!(IoError::invalid_sql(format!(
                "Iceberg write expected column '{name}' of type {}",
                ty.as_str()
            )));
        }
    }
    Ok(())
}

#[cfg(feature = "test-utils")]
pub fn iceberg_schema_for_write(
    schema: &Schema,
    field_ids: &[i32],
) -> exn::Result<IcebergSchema, IoError> {
    let mut ice = ir_schema_to_iceberg(schema, 0, &SinkOptions::default())?;
    if ice.fields.len() != field_ids.len() {
        return Err(exn::Exn::new(IoError::internal(
            "Iceberg write field ID count does not match schema",
        )));
    }
    for (field, &id) in ice.fields.iter_mut().zip(field_ids.iter()) {
        field.id = id;
    }
    Ok(ice)
}
