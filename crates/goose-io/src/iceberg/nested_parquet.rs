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

//! Target-`IcebergSchema`-aware typed nested Parquet schema, encoding, and leaf metadata.
//!
//! Keeps `goose-vector`'s in-engine representation uniformly `Variant` while projecting
//! `Variant` values into native Arrow/Parquet `Struct`, `List`, and `Map` trees with exact
//! `PARQUET:field_id` metadata, declared struct field order, `required` nullability checks,
//! and strong-typed map keys at the Iceberg Parquet write boundary.

mod map_keys;
mod primitives;

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::BinaryArray;
use arrow_array::ListArray;
use arrow_array::MapArray;
use arrow_array::StructArray;
use arrow_buffer::BooleanBuffer;
use arrow_buffer::NullBuffer;
use arrow_buffer::OffsetBuffer;
use arrow_buffer::ScalarBuffer;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Fields as ArrowFields;
use arrow_schema::TimeUnit;
use goose_ir::DataType;
use goose_ir::variant::VariantRef;
use goose_vector::Bitmap;
use goose_vector::VariantSlice;
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use serde_json::Value;

use crate::IoError;
use crate::arrow_ffi::ARROW_EXTENSION_NAME_KEY;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::iceberg_type_to_ir;
use crate::iceberg::nested_parquet::map_keys::encode_map_keys;
use crate::iceberg::nested_parquet::primitives::encode_primitive_array;
use crate::iceberg::stored_type::StoredType;

/// One expected primitive leaf column inside a staged Iceberg Parquet file.
#[derive(Debug, Clone)]
pub(crate) struct ExpectedIcebergLeaf {
    pub(crate) id: i32,
    pub(crate) field: IcebergField,
    pub(crate) ir_type: DataType,
    /// `true` when the leaf lies beneath any Iceberg `list` or `map` (`max_rep_level > 0`).
    pub(crate) repeated: bool,
}

pub(crate) fn has_nested_fields(fields: &[IcebergField]) -> bool {
    fields.iter().any(|f| f.primitive_type().is_none())
}

fn parse_i32_member(ty: &Value, key: &str) -> exn::Result<i32, IoError> {
    ty.get(key)
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok())
        .ok_or_else(|| {
            IoError::data_corruption(format!("Missing or invalid Iceberg '{key}' in {ty}")).into()
        })
}

fn parse_bool_member(ty: &Value, key: &str, default: bool) -> bool {
    ty.get(key).and_then(Value::as_bool).unwrap_or(default)
}

pub(crate) const VARIANT_EXTENSION: &str = "parquet.variant";

pub(crate) fn variant_field(name: &str, nullable: bool) -> ArrowField {
    let children = ["metadata", "value"]
        .map(|name| Arc::new(ArrowField::new(name, ArrowDataType::Binary, false)));
    let mut field = ArrowField::new(name, ArrowDataType::Struct(children.into()), nullable);
    field
        .metadata_mut()
        .insert(ARROW_EXTENSION_NAME_KEY, VARIANT_EXTENSION);
    field
}

fn is_variant(field: &ArrowField) -> bool {
    field
        .metadata()
        .get(ARROW_EXTENSION_NAME_KEY)
        .is_some_and(|s| s == VARIANT_EXTENSION)
}

// Only typed containers and scalar columns interpret a JSON null as SQL NULL.
fn slot<'a>(field: &ArrowField, value: VariantRef<'a>) -> Option<VariantRef<'a>> {
    (!value.is_json_null() || is_variant(field)).then_some(value)
}

fn with_field_id(mut field: ArrowField, id: i32) -> ArrowField {
    field
        .metadata_mut()
        .insert(PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string());
    field
}

/// Builds a typed Arrow field tree from an [`IcebergField`], attaching `PARQUET:field_id`
/// recursively to every node and preserving exact declared struct field order.
pub(crate) fn iceberg_field_to_arrow_field(
    field: &IcebergField,
) -> exn::Result<ArrowField, IoError> {
    iceberg_type_to_arrow_field(&field.name, field.id, !field.required, &field.field_type)
}

fn iceberg_type_to_arrow_field(
    name: &str,
    id: i32,
    nullable: bool,
    ty: &Value,
) -> exn::Result<ArrowField, IoError> {
    if let Some(prim) = ty.as_str() {
        let lower = prim.to_ascii_lowercase();
        let mut ext: Option<&'static str> = None;
        let arrow_dt = match lower.as_str() {
            "boolean" => ArrowDataType::Boolean,
            "int" => ArrowDataType::Int32,
            "long" => ArrowDataType::Int64,
            "float" => ArrowDataType::Float32,
            "double" => ArrowDataType::Float64,
            "string" => ArrowDataType::Utf8,
            "binary" => ArrowDataType::Binary,
            "date" => ArrowDataType::Date32,
            "time" => ArrowDataType::Time64(TimeUnit::Microsecond),
            "timestamp" => ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
            "timestamptz" => ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            "variant" => return Ok(with_field_id(variant_field(name, nullable), id)),
            d if d.starts_with("decimal(") && d.ends_with(')') => {
                let DataType::Decimal(p, s) = iceberg_type_to_ir(ty)? else {
                    unreachable!("decimal parses to DataType::Decimal");
                };
                ArrowDataType::Decimal128(p, s)
            }
            other => match StoredType::parse(other) {
                Some(StoredType::Uuid) => {
                    ext = Some("arrow.uuid");
                    ArrowDataType::FixedSizeBinary(16)
                }
                Some(StoredType::Fixed(width)) => ArrowDataType::FixedSizeBinary(
                    i32::try_from(width)
                        .map_err(|_| IoError::data_corruption("Iceberg fixed width overflow"))?,
                ),
                Some(StoredType::TimestampNanos { utc }) => {
                    ArrowDataType::Timestamp(TimeUnit::Nanosecond, utc.then(|| "UTC".into()))
                }
                None => exn::bail!(IoError::data_corruption(format!(
                    "Unsupported Iceberg type '{other}' for field '{name}'"
                ))),
            },
        };
        let mut field = with_field_id(ArrowField::new(name, arrow_dt, nullable), id);
        if let Some(ext_name) = ext {
            field
                .metadata_mut()
                .insert(ARROW_EXTENSION_NAME_KEY.to_owned(), ext_name.to_owned());
        }
        return Ok(field);
    }

    match ty.get("type").and_then(Value::as_str) {
        Some("struct") => {
            let children_val = ty.get("fields").ok_or_else(|| {
                IoError::data_corruption(format!("Iceberg struct '{name}' missing 'fields'"))
            })?;
            let children: Vec<IcebergField> = serde_json::from_value(children_val.clone())
                .map_err(|e| {
                    IoError::data_corruption(format!("Invalid Iceberg struct '{name}': {e}"))
                })?;
            let mut arrow_children = Vec::with_capacity(children.len());
            for child in &children {
                arrow_children.push(Arc::new(iceberg_field_to_arrow_field(child)?));
            }
            Ok(with_field_id(
                ArrowField::new(
                    name,
                    ArrowDataType::Struct(ArrowFields::from(arrow_children)),
                    nullable,
                ),
                id,
            ))
        }
        Some("list") => {
            let elem_id = parse_i32_member(ty, "element-id")?;
            let elem_required = parse_bool_member(ty, "element-required", false);
            let elem_ty = ty.get("element").ok_or_else(|| {
                IoError::data_corruption(format!("Iceberg list '{name}' missing 'element'"))
            })?;
            let elem_field =
                iceberg_type_to_arrow_field("element", elem_id, !elem_required, elem_ty)?;
            Ok(with_field_id(
                ArrowField::new(name, ArrowDataType::List(Arc::new(elem_field)), nullable),
                id,
            ))
        }
        Some("map") => {
            let key_id = parse_i32_member(ty, "key-id")?;
            let val_id = parse_i32_member(ty, "value-id")?;
            let val_required = parse_bool_member(ty, "value-required", false);
            let key_ty = ty.get("key").ok_or_else(|| {
                IoError::data_corruption(format!("Iceberg map '{name}' missing 'key'"))
            })?;
            let val_ty = ty.get("value").ok_or_else(|| {
                IoError::data_corruption(format!("Iceberg map '{name}' missing 'value'"))
            })?;
            // Iceberg map keys are always required (non-nullable).
            let key_field = iceberg_type_to_arrow_field("key", key_id, false, key_ty)?;
            let val_field = iceberg_type_to_arrow_field("value", val_id, !val_required, val_ty)?;
            let entries = ArrowField::new(
                "key_value",
                ArrowDataType::Struct(ArrowFields::from(vec![
                    Arc::new(key_field),
                    Arc::new(val_field),
                ])),
                false,
            );
            Ok(with_field_id(
                ArrowField::new(name, ArrowDataType::Map(Arc::new(entries), false), nullable),
                id,
            ))
        }
        _ => exn::bail!(IoError::data_corruption(format!(
            "Unsupported Iceberg complex type for field '{name}': {ty}"
        ))),
    }
}

/// Collects every field ID declared anywhere in `schema` (top-level and nested).
pub(crate) fn collect_all_field_ids(schema: &IcebergSchema) -> exn::Result<HashSet<i32>, IoError> {
    let mut ids = HashSet::new();
    for field in &schema.fields {
        collect_ids_in_type(field.id, &field.field_type, &mut ids)?;
    }
    Ok(ids)
}

fn collect_ids_in_type(id: i32, ty: &Value, ids: &mut HashSet<i32>) -> exn::Result<(), IoError> {
    ids.insert(id);
    if ty.is_string() {
        return Ok(());
    }
    match ty.get("type").and_then(Value::as_str) {
        Some("struct") => {
            if let Some(children) = ty.get("fields").and_then(Value::as_array) {
                for child in children {
                    let cid = parse_i32_member(child, "id")?;
                    let cty = child.get("type").ok_or_else(|| {
                        IoError::data_corruption("Iceberg struct child missing 'type'")
                    })?;
                    collect_ids_in_type(cid, cty, ids)?;
                }
            }
        }
        Some("list") => {
            let elem_id = parse_i32_member(ty, "element-id")?;
            let elem_ty = ty
                .get("element")
                .ok_or_else(|| IoError::data_corruption("Iceberg list missing 'element'"))?;
            collect_ids_in_type(elem_id, elem_ty, ids)?;
        }
        Some("map") => {
            let key_id = parse_i32_member(ty, "key-id")?;
            let val_id = parse_i32_member(ty, "value-id")?;
            let key_ty = ty
                .get("key")
                .ok_or_else(|| IoError::data_corruption("Iceberg map missing 'key'"))?;
            let val_ty = ty
                .get("value")
                .ok_or_else(|| IoError::data_corruption("Iceberg map missing 'value'"))?;
            collect_ids_in_type(key_id, key_ty, ids)?;
            collect_ids_in_type(val_id, val_ty, ids)?;
        }
        _ => {}
    }
    Ok(())
}

/// Collects every expected primitive Parquet leaf column for `schema` in schema traversal order.
pub(crate) fn collect_expected_leaves(
    schema: &IcebergSchema,
) -> exn::Result<Vec<ExpectedIcebergLeaf>, IoError> {
    let mut leaves = Vec::new();
    for field in &schema.fields {
        collect_leaves_in_field(field, false, &mut leaves)?;
    }
    Ok(leaves)
}

fn collect_leaves_in_field(
    field: &IcebergField,
    repeated: bool,
    out: &mut Vec<ExpectedIcebergLeaf>,
) -> exn::Result<(), IoError> {
    if field.primitive_type().is_some() {
        let ir_type = iceberg_type_to_ir(&field.field_type)?;
        out.push(ExpectedIcebergLeaf {
            id: field.id,
            field: field.clone(),
            ir_type,
            repeated,
        });
        return Ok(());
    }
    match field.field_type.get("type").and_then(Value::as_str) {
        Some("struct") => {
            let children_val = field.field_type.get("fields").ok_or_else(|| {
                IoError::data_corruption(format!(
                    "Iceberg struct '{}' missing 'fields'",
                    field.name
                ))
            })?;
            let children: Vec<IcebergField> = serde_json::from_value(children_val.clone())
                .map_err(|e| {
                    IoError::data_corruption(format!(
                        "Invalid Iceberg struct '{}': {e}",
                        field.name
                    ))
                })?;
            for child in &children {
                collect_leaves_in_field(child, repeated, out)?;
            }
            Ok(())
        }
        Some("list") => {
            let elem_id = parse_i32_member(&field.field_type, "element-id")?;
            let elem_required = parse_bool_member(&field.field_type, "element-required", false);
            let elem_ty = field.field_type.get("element").ok_or_else(|| {
                IoError::data_corruption(format!("Iceberg list '{}' missing 'element'", field.name))
            })?;
            let elem_field = IcebergField {
                id: elem_id,
                name: "element".to_owned(),
                required: elem_required,
                field_type: elem_ty.clone(),
                doc: None,
                initial_default: None,
                write_default: None,
            };
            collect_leaves_in_field(&elem_field, true, out)
        }
        Some("map") => {
            let key_id = parse_i32_member(&field.field_type, "key-id")?;
            let val_id = parse_i32_member(&field.field_type, "value-id")?;
            let val_required = parse_bool_member(&field.field_type, "value-required", false);
            let key_ty = field.field_type.get("key").ok_or_else(|| {
                IoError::data_corruption(format!("Iceberg map '{}' missing 'key'", field.name))
            })?;
            let val_ty = field.field_type.get("value").ok_or_else(|| {
                IoError::data_corruption(format!("Iceberg map '{}' missing 'value'", field.name))
            })?;
            let key_field = IcebergField {
                id: key_id,
                name: "key".to_owned(),
                required: true,
                field_type: key_ty.clone(),
                doc: None,
                initial_default: None,
                write_default: None,
            };
            let val_field = IcebergField {
                id: val_id,
                name: "value".to_owned(),
                required: val_required,
                field_type: val_ty.clone(),
                doc: None,
                initial_default: None,
                write_default: None,
            };
            collect_leaves_in_field(&key_field, true, out)?;
            collect_leaves_in_field(&val_field, true, out)
        }
        _ => exn::bail!(IoError::data_corruption(format!(
            "Unsupported Iceberg complex type for field '{}': {}",
            field.name, field.field_type
        ))),
    }
}

/// Encodes a `Variant` column into a typed nested Arrow `StructArray`, `ListArray`, or `MapArray`
/// matching `field`.
pub(crate) fn variant_vector_to_arrow_array(
    field: &ArrowField,
    slices: &[VariantSlice],
    arena: &[u8],
    nulls: Option<&Bitmap>,
) -> exn::Result<ArrayRef, IoError> {
    let mut values: Vec<Option<VariantRef<'_>>> = Vec::with_capacity(slices.len());
    for (i, slice) in slices.iter().enumerate() {
        if nulls.is_some_and(|bm| !bm.is_set(i)) {
            values.push(None);
        } else {
            let v = slice.as_variant(arena);
            values.push(slot(field, v));
        }
    }
    encode_variant_values(field, &values)
}

pub(crate) fn build_null_buffer(validity: &[bool], any_null: bool) -> Option<NullBuffer> {
    if !any_null {
        return None;
    }
    Some(NullBuffer::new(BooleanBuffer::from(validity)))
}

#[derive(Clone, Copy)]
pub(crate) enum MapKeyInput<'a> {
    Text(&'a str),
    Variant(VariantRef<'a>),
}

pub(crate) fn encode_variant_values(
    field: &ArrowField,
    values: &[Option<VariantRef<'_>>],
) -> exn::Result<ArrayRef, IoError> {
    let nullable = field.is_nullable();
    let name = field.name();
    if !nullable && values.iter().any(Option::is_none) {
        exn::bail!(IoError::invalid_sql(format!(
            "NOT NULL constraint violated for Iceberg field '{name}'"
        )));
    }
    let len = values.len();
    match field.data_type() {
        ArrowDataType::Struct(children) if is_variant(field) => {
            let mut buffers = [Vec::new(), Vec::new()];
            let mut offsets = [vec![0i32], vec![0i32]];
            let mut validity = Vec::with_capacity(len);
            for value in values {
                validity.push(value.is_some());
                let [metadata, data] = &mut buffers;
                if let Some(v) = value {
                    goose_parquet::variant::encode_variant(*v, metadata, data)?;
                }
                for (ends, bytes) in offsets.iter_mut().zip(&buffers) {
                    ends.push(i32::try_from(bytes.len()).map_err(|_| {
                        IoError::overflow("Parquet VARIANT exceeds Arrow offset limit")
                    })?);
                }
            }
            let columns = buffers
                .into_iter()
                .zip(offsets)
                .map(|(bytes, ends)| {
                    Arc::new(BinaryArray::new(
                        OffsetBuffer::new(ends.into()),
                        bytes.into(),
                        None,
                    )) as ArrayRef
                })
                .collect();
            let any_null = validity.contains(&false);
            let array = StructArray::try_new(
                children.clone(),
                columns,
                build_null_buffer(&validity, any_null),
            )
            .map_err(|e| IoError::internal(e.to_string()))?;
            Ok(Arc::new(array))
        }
        ArrowDataType::Struct(children) => {
            let mut validity = Vec::with_capacity(len);
            let mut any_null = false;
            let mut child_vals: Vec<Vec<Option<VariantRef<'_>>>> =
                children.iter().map(|_| Vec::with_capacity(len)).collect();
            for item in values {
                let Some(v) = item else {
                    validity.push(false);
                    any_null = true;
                    for col in &mut child_vals {
                        col.push(None);
                    }
                    continue;
                };
                let VariantRef::Object(obj) = *v else {
                    exn::bail!(IoError::invalid_sql(format!(
                        "Expected JSON object for Iceberg struct field '{name}', got {}",
                        v.type_name()
                    )));
                };
                validity.push(true);
                let mut matched = 0usize;
                for (cidx, child) in children.iter().enumerate() {
                    match obj.get(child.name()) {
                        Some(cv) => {
                            matched += 1;
                            child_vals[cidx].push(slot(child, cv));
                        }
                        None => child_vals[cidx].push(None),
                    }
                }
                if matched < obj.len() {
                    let unknown = obj
                        .iter()
                        .map(|(k, _)| k)
                        .find(|k| !children.iter().any(|c| c.name() == k))
                        .unwrap_or("<unknown>");
                    exn::bail!(IoError::invalid_sql(format!(
                        "Unknown field '{unknown}' in Iceberg struct column '{name}'"
                    )));
                }
            }
            let mut child_arrays = Vec::with_capacity(children.len());
            for (child, cvals) in children.iter().zip(&child_vals) {
                if !child.is_nullable() {
                    // Only validate non-nullability on rows where the parent struct is non-null.
                    for (row, &parent_valid) in validity.iter().enumerate() {
                        if parent_valid && cvals[row].is_none() {
                            exn::bail!(IoError::invalid_sql(format!(
                                "NOT NULL constraint violated for Iceberg struct field '{name}.{}'",
                                child.name()
                            )));
                        }
                    }
                    // Temporarily encode with a nullable child placeholder for null parent rows
                    // (Arrow StructArray requires child arrays of equal length; Arrow itself
                    // validates non-null children only on valid parent rows via try_new).
                    if any_null {
                        let filled = fill_null_parent_defaults(child, cvals, &validity)?;
                        child_arrays.push(filled);
                        continue;
                    }
                }
                child_arrays.push(encode_variant_values(child, cvals)?);
            }
            let null_buf = build_null_buffer(&validity, any_null);
            let arr = StructArray::try_new(children.clone(), child_arrays, null_buf)
                .map_err(|e| IoError::internal(format!("StructArray build error: {e}")))?;
            Ok(Arc::new(arr))
        }
        ArrowDataType::List(elem_field) => {
            let mut validity = Vec::with_capacity(len);
            let mut any_null = false;
            let mut offsets: Vec<i32> = Vec::with_capacity(len + 1);
            let mut flat_elems: Vec<Option<VariantRef<'_>>> = Vec::new();
            offsets.push(0);
            for item in values {
                let Some(v) = item else {
                    validity.push(false);
                    any_null = true;
                    offsets.push(*offsets.last().expect("initial offset"));
                    continue;
                };
                let VariantRef::Array(arr) = *v else {
                    exn::bail!(IoError::invalid_sql(format!(
                        "Expected JSON array for Iceberg list field '{name}', got {}",
                        v.type_name()
                    )));
                };
                validity.push(true);
                for elem in arr.iter() {
                    flat_elems.push(slot(elem_field, elem));
                }
                let next_off = i32::try_from(flat_elems.len()).map_err(|_| {
                    IoError::overflow(format!(
                        "Iceberg list column '{name}' exceeds Arrow i32 offset limit"
                    ))
                })?;
                offsets.push(next_off);
            }
            let elem_array = encode_variant_values(elem_field, &flat_elems)?;
            let null_buf = build_null_buffer(&validity, any_null);
            let arr = ListArray::try_new(
                Arc::clone(elem_field),
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                elem_array,
                null_buf,
            )
            .map_err(|e| IoError::internal(format!("ListArray build error: {e}")))?;
            Ok(Arc::new(arr))
        }
        ArrowDataType::Map(entries_field, false) => {
            let ArrowDataType::Struct(kv_fields) = entries_field.data_type() else {
                exn::bail!(IoError::internal("Invalid Arrow Map entries struct"));
            };
            if kv_fields.len() != 2 {
                exn::bail!(IoError::internal("Invalid Arrow Map entries width"));
            }
            let key_field = &kv_fields[0];
            let val_field = &kv_fields[1];
            let mut validity = Vec::with_capacity(len);
            let mut any_null = false;
            let mut offsets: Vec<i32> = Vec::with_capacity(len + 1);
            let mut flat_keys: Vec<MapKeyInput<'_>> = Vec::new();
            let mut flat_vals: Vec<Option<VariantRef<'_>>> = Vec::new();
            offsets.push(0);
            for item in values {
                let Some(v) = item else {
                    validity.push(false);
                    any_null = true;
                    offsets.push(*offsets.last().expect("initial offset"));
                    continue;
                };
                validity.push(true);
                match *v {
                    VariantRef::Object(obj) => {
                        for (k, val) in obj.iter() {
                            flat_keys.push(MapKeyInput::Text(k));
                            flat_vals.push(slot(val_field, val));
                        }
                    }
                    VariantRef::Array(arr) => {
                        for entry in arr.iter() {
                            match entry {
                                VariantRef::Array(pair) if pair.len() == 2 => {
                                    let k = pair.get(0).expect("pair key");
                                    let val = pair.get(1).expect("pair value");
                                    if k.is_json_null() {
                                        exn::bail!(IoError::invalid_sql(format!(
                                            "Iceberg map column '{name}' cannot contain NULL keys"
                                        )));
                                    }
                                    flat_keys.push(MapKeyInput::Variant(k));
                                    flat_vals.push(slot(val_field, val));
                                }
                                VariantRef::Object(obj)
                                    if obj.len() == 2
                                        && obj.get("key").is_some()
                                        && obj.get("value").is_some() =>
                                {
                                    let k = obj.get("key").expect("entry key");
                                    let val = obj.get("value").expect("entry value");
                                    if k.is_json_null() {
                                        exn::bail!(IoError::invalid_sql(format!(
                                            "Iceberg map column '{name}' cannot contain NULL keys"
                                        )));
                                    }
                                    flat_keys.push(MapKeyInput::Variant(k));
                                    flat_vals.push(slot(val_field, val));
                                }
                                other => exn::bail!(IoError::invalid_sql(format!(
                                    "Expected [key, value] or {{\"key\": ..., \"value\": ...}} entry for Iceberg map column '{name}', got {}",
                                    other.type_name()
                                ))),
                            }
                        }
                    }
                    other => exn::bail!(IoError::invalid_sql(format!(
                        "Expected JSON object or key-value array for Iceberg map column '{name}', got {}",
                        other.type_name()
                    ))),
                }
                let next_off = i32::try_from(flat_keys.len()).map_err(|_| {
                    IoError::overflow(format!(
                        "Iceberg map column '{name}' exceeds Arrow i32 offset limit"
                    ))
                })?;
                offsets.push(next_off);
            }
            let key_array = encode_map_keys(key_field, &flat_keys, &offsets, name)?;
            let val_array = encode_variant_values(val_field, &flat_vals)?;
            let entries = StructArray::try_new(kv_fields.clone(), vec![key_array, val_array], None)
                .map_err(|e| IoError::internal(format!("Map entries StructArray error: {e}")))?;
            let null_buf = build_null_buffer(&validity, any_null);
            let arr = MapArray::try_new(
                Arc::clone(entries_field),
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                entries,
                null_buf,
                false,
            )
            .map_err(|e| IoError::internal(format!("MapArray build error: {e}")))?;
            Ok(Arc::new(arr))
        }
        _ => encode_primitive_array(field, values),
    }
}

/// Encodes a non-nullable struct child array when some parent struct rows are NULL,
/// supplying valid zero/empty placeholder values in masked parent slots so Arrow's
/// non-null child invariant holds while the parent struct null bitmap hides those slots.
fn fill_null_parent_defaults(
    child: &ArrowField,
    values: &[Option<VariantRef<'_>>],
    parent_valid: &[bool],
) -> exn::Result<ArrayRef, IoError> {
    match child.data_type() {
        ArrowDataType::Struct(_) | ArrowDataType::List(_) | ArrowDataType::Map(_, _) => {
            // Build an owned placeholder VariantValue for masked parent rows.
            let placeholder_val = default_complex_variant(child)?;
            let mut filled = Vec::with_capacity(values.len());
            for (row, &val) in values.iter().enumerate() {
                if parent_valid[row] {
                    filled.push(val);
                } else {
                    filled.push(Some(placeholder_val.as_ref()));
                }
            }
            encode_variant_values(child, &filled)
        }
        _ => {
            // Primitive child: temporarily encode nullable slots then drop null buffer
            // (every primitive builder writes zero/empty bytes in null slots).
            let nullable_child = child.clone().with_nullable(true);
            let arr = encode_primitive_array(&nullable_child, values)?;
            let data = arr
                .to_data()
                .into_builder()
                .null_bit_buffer(None)
                .build()
                .map_err(|e| IoError::internal(format!("Placeholder child array error: {e}")))?;
            Ok(arrow_array::make_array(data))
        }
    }
}

fn default_complex_variant(field: &ArrowField) -> exn::Result<goose_ir::VariantValue, IoError> {
    let mut vb = goose_ir::VariantBuilder::new();
    append_placeholder_variant(field, &mut vb)?;
    vb.finish().map_err(|e| IoError::from(e).into())
}

fn append_placeholder_variant(
    field: &ArrowField,
    vb: &mut goose_ir::VariantBuilder,
) -> exn::Result<(), IoError> {
    match field.data_type() {
        ArrowDataType::Struct(_) if is_variant(field) => vb.add_json_null(),
        ArrowDataType::Struct(children) => {
            vb.begin_object();
            for child in children {
                if !child.is_nullable() {
                    vb.add_string(child.name()).map_err(IoError::from)?;
                    append_placeholder_variant(child, vb)?;
                }
            }
            vb.end_object().map_err(IoError::from)?;
        }
        ArrowDataType::List(_) => {
            vb.begin_array();
            vb.end_array().map_err(IoError::from)?;
        }
        ArrowDataType::Map(_, _) => {
            vb.begin_object();
            vb.end_object().map_err(IoError::from)?;
        }
        ArrowDataType::Boolean => vb.add_bool(false),
        ArrowDataType::Int32 | ArrowDataType::Int64 | ArrowDataType::Time64(_) => vb.add_i64(0),
        ArrowDataType::Float32 | ArrowDataType::Float64 => vb.add_f64(0.0),
        ArrowDataType::Decimal128(_, s) => vb.add_decimal128(0, *s),
        ArrowDataType::Date32 => vb.add_date32(0),
        ArrowDataType::Timestamp(_, _) => vb.add_timestamp_micros(0),
        ArrowDataType::Utf8 => vb.add_string("").map_err(IoError::from)?,
        ArrowDataType::Binary => vb.add_binary(&[]).map_err(IoError::from)?,
        ArrowDataType::FixedSizeBinary(w) => {
            let zeros = vec![0u8; (*w).max(0) as usize];
            vb.add_binary(&zeros).map_err(IoError::from)?;
        }
        other => exn::bail!(IoError::internal(format!(
            "Unsupported Iceberg child type {other:?}"
        ))),
    }
    Ok(())
}
