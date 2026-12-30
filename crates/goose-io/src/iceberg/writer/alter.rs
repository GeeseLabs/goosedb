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

//! Metadata-only table changes of `ALTER TABLE`: schema, properties and partition spec
//! evolution, published against the current table revision.

use std::collections::BTreeMap;

use goose_ir::ColumnChange;
use goose_ir::ColumnName;
use goose_ir::ColumnType;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::PartitionTransform;
use goose_ir::SinkOptions;
use goose_ir::TableChange;
use goose_ir::plan::IcebergTemporalType;
use serde_json::Value;
use serde_json::json;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::iceberg::catalog::CatalogCommit;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::IcebergTableMetadata;
use crate::iceberg::metadata::PartitionField;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::WRITE_FORMAT_DEFAULT;
use crate::iceberg::metadata::find_latest_metadata_location_in_store;
use crate::iceberg::metadata::iceberg_schema_to_ir;
use crate::iceberg::metadata::iceberg_type_to_ir;
use crate::iceberg::metadata::ir_type_to_iceberg;
use crate::iceberg::metadata::path_to_file_uri;
use crate::iceberg::metadata::read_write_options;
use crate::iceberg::metadata::validate_iceberg_write_options;
use crate::iceberg::rest_table::MAX_COMMIT_ATTEMPTS;
use crate::iceberg::rest_table::commit_backoff;
use crate::iceberg::writer::prepare::check_write_origin;
use crate::iceberg::writer::prepare::upgrade_table_format;
use crate::iceberg::writer::publish::current_timestamp_ms;
use crate::iceberg::writer::publish::load_existing_metadata_version;
use crate::iceberg::writer::publish::serialize_iceberg_metadata_json;
use crate::iceberg::writer::publish::write_metadata_and_hint;
use crate::iceberg::writer::publish::write_remote_metadata_and_hint;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::sink::lock_sink_target;

const NAME_MAPPING: &str = "schema.name-mapping.default";

/// Names the table format reserves for metadata fields. They are never stored as properties.
const RESERVED_PROPERTIES: [&str; 9] = [
    "format-version",
    "uuid",
    "snapshot-count",
    "current-snapshot-id",
    "current-snapshot-summary",
    "current-snapshot-timestamp-ms",
    "current-schema",
    "default-partition-spec",
    "default-sort-order",
];

/// Applies `change` to the table at `location` and publishes the new metadata.
///
/// `options` carries the catalog binding and the identity of the writer. A concurrent commit
/// makes this apply the change again to the newer revision, a bounded number of times.
/// Returns false when the table already is in the requested state.
pub fn alter_table(
    location: &str,
    change: &TableChange,
    options: &SinkOptions,
    credentials: &StorageCredentials,
) -> exn::Result<bool, IoError> {
    let missing = || IoError::table_not_found("The Iceberg table to alter does not exist");
    let next = |meta| next_metadata(meta, change, location, options);
    if let Some(target) = &options.iceberg_catalog {
        let mut commit = CatalogCommit::open_altered(target, location, credentials)?
            .with_write_origin(&options.write_origin);
        for attempt in 1.. {
            let (_, uri, meta) = commit.existing()?.ok_or_else(missing)?;
            let prior = (meta.last_updated_ms, uri);
            let Some(meta) = next(meta)? else {
                return Ok(false);
            };
            match commit.publish(serialize_iceberg_metadata_json(&meta, Some(prior))?) {
                Err(error)
                    if error.code == ErrorCode::CasConflict && attempt < MAX_COMMIT_ATTEMPTS =>
                {
                    commit_backoff(attempt)?;
                    commit.reload_altered()?;
                }
                published => return published.map(|_| true),
            }
        }
    }
    if !is_remote_uri(location) {
        let table_dir = local_path_from_location(location)?;
        let _lock = lock_sink_target(&table_dir)?;
        let (version, path, meta) =
            load_existing_metadata_version(&table_dir)?.ok_or_else(missing)?;
        let prior = (meta.last_updated_ms, path_to_file_uri(&path)?);
        let Some(meta) = next(meta)? else {
            return Ok(false);
        };
        let version = following(version)?;
        write_metadata_and_hint(&table_dir.join("metadata"), version, &meta, Some(prior))?;
        return Ok(true);
    }
    let base_uri = location.trim_end_matches('/');
    let store = OpenDalObjectStore::from_uri(base_uri, credentials.clone())?;
    for attempt in 1.. {
        let (version, uri, meta) =
            find_latest_metadata_location_in_store(&store, base_uri)?.ok_or_else(missing)?;
        let prior = (meta.last_updated_ms, uri);
        let Some(meta) = next(meta)? else {
            return Ok(false);
        };
        let version = following(version)?;
        match write_remote_metadata_and_hint(&store, base_uri, &meta, version, Some(prior), None) {
            Err(error) if error.code == ErrorCode::CasConflict && attempt < MAX_COMMIT_ATTEMPTS => {
                commit_backoff(attempt)?;
            }
            published => return published.map(|_| true),
        }
    }
    unreachable!("the last attempt returns its outcome")
}

fn following(version: u64) -> exn::Result<u64, IoError> {
    version
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg metadata version overflow").into())
}

/// The revision that follows `meta`, or `None` when `change` has no effect on it.
fn next_metadata(
    mut meta: IcebergTableMetadata,
    change: &TableChange,
    location: &str,
    options: &SinkOptions,
) -> exn::Result<Option<IcebergTableMetadata>, IoError> {
    check_write_origin(Some(&meta), location, options)?;
    let writable = validate_write_settings(&meta).is_ok();
    if !apply_table_change(&mut meta, change)? {
        return Ok(None);
    }
    // A writer may change the owner only to itself.
    check_write_origin(Some(&meta), location, options)?;
    // Settings another engine recorded may already be unusable here. Only reject new conflicts.
    if writable {
        validate_write_settings(&meta)?;
    }
    upgrade_table_format(&mut meta, 2);
    meta.last_updated_ms = meta.last_updated_ms.max(current_timestamp_ms());
    Ok(Some(meta))
}

fn validate_write_settings(meta: &IcebergTableMetadata) -> exn::Result<(), IoError> {
    let options = read_write_options(&meta.properties)?;
    let (schema, _) = iceberg_schema_to_ir(meta.current_schema()?)?;
    validate_iceberg_write_options(&options, &schema, None)
}

fn invalid<T>(message: impl Into<String>) -> exn::Result<T, IoError> {
    Err(IoError::invalid_sql(message).into())
}

/// Applies one change to `meta`. Returns false when it has no effect.
///
/// A schema or partition spec is never edited in place: snapshots and manifests refer to the
/// earlier definitions by ID, so each change adds a definition and keeps the previous ones.
pub fn apply_table_change(
    meta: &mut IcebergTableMetadata,
    change: &TableChange,
) -> exn::Result<bool, IoError> {
    match change {
        TableChange::SetProperties(entries) => return set_properties(meta, entries),
        TableChange::UnsetProperties { keys, if_exists } => {
            return unset_properties(meta, keys, *if_exists);
        }
        TableChange::AddPartitionField {
            column,
            transform,
            name,
        } => return add_partition_field(meta, column, *transform, name.as_ref()),
        TableChange::DropPartitionField(name) => return drop_partition_field(meta, name),
        _ => {}
    }
    let mut schema = meta.current_schema()?.clone();
    match change {
        TableChange::AddColumn {
            name,
            ty,
            comment,
            if_not_exists,
        } => {
            if schema.fields.iter().any(|field| name.matches(&field.name)) {
                if *if_not_exists {
                    return Ok(false);
                }
                return invalid(format!("Column '{}' already exists", name.name));
            }
            check_partition_name(meta, &name.name)?;
            let field_type = iceberg_type(ty)?;
            if field_type == "variant" && meta.format_version < 3 {
                return invalid("VARIANT columns require Iceberg format version 3");
            }
            let id = meta
                .last_column_id
                .checked_add(1)
                .ok_or_else(|| IoError::overflow("Iceberg field ID overflow"))?;
            meta.last_column_id = id;
            schema.fields.push(IcebergField {
                id,
                name: name.name.clone(),
                // Files written before this change have no value for the column.
                required: false,
                field_type: field_type.into(),
                doc: comment.clone(),
                initial_default: None,
                write_default: None,
            });
            map_column_name(meta, id, &name.name)?;
        }
        TableChange::DropColumn { name, if_exists } => {
            let Some(index) = find_column(&schema, name)? else {
                if *if_exists {
                    return Ok(false);
                }
                return Err(unknown_column(&schema, name));
            };
            let field = schema.fields.remove(index);
            check_droppable(meta, &schema, &field)?;
            move_column_settings(meta, &field.name, None);
        }
        TableChange::RenameColumn { name, new_name } => {
            let index = existing_column(&schema, name)?;
            let old = schema.fields[index].name.clone();
            if old == new_name.name {
                return Ok(false);
            }
            let taken = |(other, field): (usize, &IcebergField)| {
                other != index && new_name.matches(&field.name)
            };
            if schema.fields.iter().enumerate().any(taken) {
                return invalid(format!("Column '{}' already exists", new_name.name));
            }
            let id = schema.fields[index].id;
            let own = |field: &PartitionField| {
                field.transform == "identity" && field.single_source_id() == Some(id)
            };
            if let Some(field) = active_spec(meta)?
                .fields
                .iter()
                .find(|field| field.name == new_name.name && !own(field))
            {
                return invalid(format!(
                    "Column name '{}' conflicts with a partition field",
                    field.name
                ));
            }
            schema.fields[index].name = new_name.name.clone();
            move_column_settings(meta, &old, Some(&new_name.name));
            map_column_name(meta, id, &new_name.name)?;
        }
        TableChange::AlterColumn { name, change } => {
            let index = existing_column(&schema, name)?;
            let field = &mut schema.fields[index];
            match change {
                ColumnChange::Type(ty) => {
                    let Some(promoted) = promoted_type(field, ty)? else {
                        return Ok(false);
                    };
                    field.field_type = promoted.into();
                }
                ColumnChange::DropNotNull => {
                    if !field.required {
                        return Ok(false);
                    }
                    if contains_identifier(field, &schema.identifier_field_ids) {
                        return invalid(format!(
                            "Cannot drop NOT NULL from identifier column '{}'",
                            field.name
                        ));
                    }
                    field.required = false;
                }
                ColumnChange::Comment(text) => {
                    let doc = (!text.is_empty()).then(|| text.clone());
                    if field.doc == doc {
                        return Ok(false);
                    }
                    field.doc = doc;
                }
            }
        }
        _ => unreachable!("handled above"),
    }
    schema.schema_id = meta
        .schemas
        .iter()
        .map(|schema| schema.schema_id)
        .fold(-1, i32::max)
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg schema ID overflow"))?;
    meta.current_schema_id = schema.schema_id;
    meta.schemas.push(schema);
    Ok(true)
}

/// The column a name refers to. An exact match wins over one that differs in case.
fn find_column(schema: &IcebergSchema, name: &ColumnName) -> exn::Result<Option<usize>, IoError> {
    let fields = &schema.fields;
    if let Some(index) = fields.iter().position(|field| field.name == name.name) {
        return Ok(Some(index));
    }
    let mut matches = fields
        .iter()
        .enumerate()
        .filter(|(_, field)| name.matches(&field.name));
    let found = matches.next().map(|(index, _)| index);
    if matches.next().is_some() {
        return invalid(format!("Ambiguous column '{}'", name.name));
    }
    Ok(found)
}

fn existing_column(schema: &IcebergSchema, name: &ColumnName) -> exn::Result<usize, IoError> {
    find_column(schema, name)?.ok_or_else(|| unknown_column(schema, name))
}

fn unknown_column(schema: &IcebergSchema, name: &ColumnName) -> exn::Exn<IoError> {
    let known: Vec<_> = schema.fields.iter().map(|f| f.name.as_str()).collect();
    IoError::invalid_sql(format!(
        "Column '{}' not found in table schema [{}]",
        name.name,
        known.join(", ")
    ))
    .into()
}

fn iceberg_type(ty: &ColumnType) -> exn::Result<String, IoError> {
    match ty.temporal {
        Some(temporal) => Ok(temporal.as_str().to_owned()),
        None => ir_type_to_iceberg(&ty.data_type),
    }
}

/// The type `field` changes to, or `None` when it already has that type. Only promotions that
/// leave every stored value readable are valid.
fn promoted_type(field: &IcebergField, ty: &ColumnType) -> exn::Result<Option<String>, IoError> {
    let target = iceberg_type(ty)?;
    let current = field.primitive_type().unwrap_or("nested");
    let from = iceberg_type_to_ir(&field.field_type)?;
    let same_temporal = IcebergTemporalType::parse(current) == ty.temporal;
    // Such a type reads as a SQL type that also has an Iceberg type of its own.
    let stored = field.stored_type().is_some();
    if from == ty.data_type && same_temporal && current != "nested" && !stored {
        return Ok(None);
    }
    let promotes = match (&from, &ty.data_type) {
        (DataType::Int32, DataType::Int64) => ty.temporal.is_none(),
        (DataType::Float32, DataType::Float64) => true,
        (DataType::Decimal(p, s), DataType::Decimal(wider, scale)) => s == scale && wider > p,
        _ => false,
    };
    if !promotes || stored {
        return invalid(format!(
            "Cannot change the type of column '{}' from {current} to {target}; Iceberg allows \
             INT to BIGINT, FLOAT to DOUBLE, and a wider DECIMAL precision with the same scale",
            field.name
        ));
    }
    Ok(Some(target))
}

fn active_spec(meta: &IcebergTableMetadata) -> exn::Result<PartitionSpec, IoError> {
    Ok(meta
        .active_partition_spec()?
        .cloned()
        .unwrap_or(PartitionSpec {
            spec_id: 0,
            fields: Vec::new(),
        }))
}

/// Readers address partition fields by name next to columns, so the names must differ.
fn check_partition_name(meta: &IcebergTableMetadata, column: &str) -> exn::Result<(), IoError> {
    if active_spec(meta)?.fields.iter().any(|f| f.name == column) {
        return invalid(format!(
            "Column name '{column}' conflicts with a partition field"
        ));
    }
    Ok(())
}

fn contains_identifier(field: &IcebergField, identifiers: &[i32]) -> bool {
    !identifiers.is_empty()
        && field.any_field(|id, _| id.is_some_and(|id| identifiers.contains(&id)))
}

fn check_droppable(
    meta: &IcebergTableMetadata,
    remaining: &IcebergSchema,
    field: &IcebergField,
) -> exn::Result<(), IoError> {
    if remaining.fields.is_empty() {
        return invalid("Cannot drop the only column of a table");
    }
    if contains_identifier(field, &remaining.identifier_field_ids) {
        return invalid(format!("Cannot drop identifier column '{}'", field.name));
    }
    let uses = |source: Option<i32>, sources: Option<&[i32]>| {
        source == Some(field.id) || sources.is_some_and(|ids| ids.contains(&field.id))
    };
    if let Some(partition) = active_spec(meta)?
        .fields
        .iter()
        .find(|part| part.transform != "void" && uses(part.source_id, part.source_ids.as_deref()))
    {
        return invalid(format!(
            "Cannot drop column '{}' because partition field '{}' uses it; run ALTER TABLE ... \
             DROP PARTITION FIELD first",
            field.name, partition.name
        ));
    }
    let order = &meta.extra.get("default-sort-order-id");
    let sorted = meta
        .extra
        .get("sort-orders")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter(|candidate| candidate.get("order-id") == *order)
        .flat_map(|candidate| candidate["fields"].as_array().into_iter().flatten())
        .any(|key| key["source-id"].as_i64() == Some(i64::from(field.id)));
    if sorted {
        return invalid(format!(
            "Cannot drop column '{}' because the table sort order uses it",
            field.name
        ));
    }
    Ok(())
}

/// Encoder settings are keyed by column name. They follow a rename and end with a drop.
fn move_column_settings(meta: &mut IcebergTableMetadata, from: &str, to: Option<&str>) {
    for setting in ["encoding", "compression"] {
        let key = |column: &str| format!("goose.write.column.{column}.{setting}");
        if let Some(value) = meta.properties.remove(&key(from))
            && let Some(to) = to
        {
            meta.properties.insert(key(to), value);
        }
    }
}

/// Files without embedded field IDs resolve columns through the name mapping. Adds `name` for
/// field `id` while preserving historical mappings owned by any other field ID so older
/// field-id-less files never misbind or resurrect dropped/renamed column data.
fn map_column_name(
    meta: &mut IcebergTableMetadata,
    id: i32,
    name: &str,
) -> exn::Result<(), IoError> {
    let Some(raw) = meta.properties.get(NAME_MAPPING) else {
        return Ok(());
    };
    let malformed =
        || IoError::data_corruption(format!("Invalid Iceberg property '{NAME_MAPPING}'"));
    let mut mapping: Value = serde_json::from_str(raw).map_err(|_| malformed())?;
    let entries = mapping.as_array_mut().ok_or_else(malformed)?;
    let claimed_by_other = entries.iter().any(|entry| {
        entry["field-id"].as_i64() != Some(i64::from(id))
            && entry
                .get("names")
                .and_then(Value::as_array)
                .is_some_and(|names| names.iter().any(|known| known.as_str() == Some(name)))
    });
    if claimed_by_other {
        return Ok(());
    }
    let mut mapped = false;
    for entry in entries.iter_mut() {
        if entry["field-id"].as_i64() != Some(i64::from(id)) {
            continue;
        }
        let Some(names) = entry.get_mut("names").and_then(Value::as_array_mut) else {
            continue;
        };
        if !names.iter().any(|known| known.as_str() == Some(name)) {
            names.push(name.into());
        }
        mapped = true;
    }
    if !mapped {
        entries.push(json!({"field-id": id, "names": [name]}));
    }
    meta.properties
        .insert(NAME_MAPPING.to_owned(), mapping.to_string());
    Ok(())
}

fn check_property_key(key: &str) -> exn::Result<(), IoError> {
    if key.is_empty() {
        return invalid("Table property names cannot be empty");
    }
    if RESERVED_PROPERTIES.contains(&key) {
        return invalid(format!("Table property '{key}' is reserved"));
    }
    Ok(())
}

fn set_properties(
    meta: &mut IcebergTableMetadata,
    entries: &BTreeMap<String, String>,
) -> exn::Result<bool, IoError> {
    let mut changed = false;
    for (key, value) in entries {
        check_property_key(key)?;
        let value = if key == WRITE_FORMAT_DEFAULT {
            IcebergDataFormat::parse(value)?.property_value().to_owned()
        } else {
            value.clone()
        };
        changed |= meta.properties.get(key) != Some(&value);
        meta.properties.insert(key.clone(), value);
    }
    Ok(changed)
}

fn unset_properties(
    meta: &mut IcebergTableMetadata,
    keys: &[String],
    if_exists: bool,
) -> exn::Result<bool, IoError> {
    let mut changed = false;
    for key in keys {
        check_property_key(key)?;
        if meta.properties.remove(key).is_some() {
            changed = true;
        } else if !if_exists {
            return invalid(format!("Table property '{key}' does not exist"));
        }
    }
    Ok(changed)
}

fn add_partition_field(
    meta: &mut IcebergTableMetadata,
    column: &ColumnName,
    transform: PartitionTransform,
    name: Option<&ColumnName>,
) -> exn::Result<bool, IoError> {
    let schema = meta.current_schema()?;
    let source = &schema.fields[existing_column(schema, column)?];
    let name = name.map_or_else(
        || transform.default_field_name(&source.name),
        |name| name.name.clone(),
    );
    let mut field = PartitionField {
        source_id: Some(source.id),
        source_ids: None,
        field_id: 0,
        name,
        transform: transform.to_string(),
    };
    if source.primitive_type().is_none()
        || !source.supports_transform(transform)
        || field.resolve(&schema.fields).is_none()
    {
        return invalid(format!(
            "Partition transform {transform} does not support column '{}'",
            source.name
        ));
    }
    let own_name =
        |column: &IcebergField| transform == PartitionTransform::Identity && column.id == source.id;
    if schema
        .fields
        .iter()
        .any(|column| column.name.eq_ignore_ascii_case(&field.name) && !own_name(column))
    {
        return invalid(format!(
            "Partition field '{}' conflicts with a schema column",
            field.name
        ));
    }
    let mut fields = active_spec(meta)?.fields;
    if fields
        .iter()
        .any(|other| other.name.eq_ignore_ascii_case(&field.name))
    {
        return invalid(format!("Partition field '{}' already exists", field.name));
    }
    let same = |other: &&PartitionField| {
        other.single_source_id() == field.source_id && other.transform == field.transform
    };
    if let Some(other) = fields.iter().find(same) {
        return invalid(format!(
            "Partition field '{}' already applies {transform} to column '{}'",
            other.name, source.name
        ));
    }
    let known = meta
        .partition_specs
        .iter()
        .flat_map(|spec| &spec.fields)
        .find(|other| same(other) && other.name == field.name);
    field.field_id = match known {
        Some(known) => known.field_id,
        None => meta
            .last_partition_id()?
            .checked_add(1)
            .ok_or_else(|| IoError::overflow("Iceberg partition field ID overflow"))?,
    };
    fields.push(field);
    use_partition_spec(meta, fields)
}

fn drop_partition_field(
    meta: &mut IcebergTableMetadata,
    name: &ColumnName,
) -> exn::Result<bool, IoError> {
    let mut fields = active_spec(meta)?.fields;
    let Some(index) = fields
        .iter()
        .position(|field| field.name == name.name)
        .or_else(|| fields.iter().position(|field| name.matches(&field.name)))
    else {
        let known: Vec<_> = fields.iter().map(|f| f.name.as_str()).collect();
        return invalid(format!(
            "Partition field '{}' not found in the current partition spec [{}]",
            name.name,
            known.join(", ")
        ));
    };
    // The spec that assigned the highest field ID may expire later. Keep the counter itself.
    let last = meta.last_partition_id()?;
    meta.extra.insert("last-partition-id".into(), last.into());
    fields.remove(index);
    use_partition_spec(meta, fields)
}

/// Makes `fields` the spec of later writes, under the ID of an equal earlier spec if any.
fn use_partition_spec(
    meta: &mut IcebergTableMetadata,
    fields: Vec<PartitionField>,
) -> exn::Result<bool, IoError> {
    let same = |a: &PartitionField, b: &PartitionField| {
        a.field_id == b.field_id
            && a.source_id == b.source_id
            && a.source_ids == b.source_ids
            && a.name == b.name
            && a.transform == b.transform
    };
    let known = meta.partition_specs.iter().find(|spec| {
        spec.fields.len() == fields.len()
            && spec.fields.iter().zip(&fields).all(|(a, b)| same(a, b))
    });
    if let Some(known) = known {
        meta.default_spec_id = known.spec_id;
        return Ok(true);
    }
    let spec_id = meta
        .partition_specs
        .iter()
        .map(|spec| spec.spec_id)
        .fold(-1, i32::max)
        .checked_add(1)
        .ok_or_else(|| IoError::overflow("Iceberg partition spec ID overflow"))?;
    meta.partition_specs.push(PartitionSpec { spec_id, fields });
    meta.default_spec_id = spec_id;
    Ok(true)
}
