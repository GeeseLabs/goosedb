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

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::BinaryArray;
use arrow_array::BooleanArray;
use arrow_array::Date32Array;
use arrow_array::Decimal128Array;
use arrow_array::FixedSizeBinaryArray;
use arrow_array::Float32Array;
use arrow_array::Float64Array;
use arrow_array::Int32Array;
use arrow_array::Int64Array;
use arrow_array::ListArray;
use arrow_array::MapArray;
use arrow_array::StringArray;
use arrow_array::StructArray;
use arrow_array::Time64MicrosecondArray;
use arrow_array::TimestampMicrosecondArray;
use arrow_array::TimestampNanosecondArray;
use arrow_buffer::BooleanBuffer;
use arrow_buffer::Buffer;
use arrow_buffer::NullBuffer;
use arrow_buffer::OffsetBuffer;
use arrow_buffer::ScalarBuffer;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Fields as ArrowFields;
use arrow_schema::TimeUnit;
use goose_ir::DataType;
use goose_ir::ScalarValue;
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
use crate::iceberg::partition::MICROS_PER_DAY;
use crate::iceberg::stored_type::StoredType;
use crate::iceberg::stored_type::micros_to_nanos;
use crate::iceberg::stored_type::parse_uuid;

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

fn build_null_buffer(validity: &[bool], any_null: bool) -> Option<NullBuffer> {
    if !any_null {
        return None;
    }
    Some(NullBuffer::new(BooleanBuffer::from(validity)))
}

#[derive(Clone, Copy)]
enum MapKeyInput<'a> {
    Text(&'a str),
    Variant(VariantRef<'a>),
}

fn encode_variant_values(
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

fn encode_map_keys(
    key_field: &ArrowField,
    keys: &[MapKeyInput<'_>],
    offsets: &[i32],
    map_name: &str,
) -> exn::Result<ArrayRef, IoError> {
    let array: ArrayRef = match key_field.data_type() {
        ArrowDataType::Utf8 => {
            let mut data = Vec::new();
            let mut str_offsets = Vec::with_capacity(keys.len() + 1);
            str_offsets.push(0i32);
            let mut scratch = String::new();
            for key in keys {
                let s: &str = match *key {
                    MapKeyInput::Text(t) => t,
                    MapKeyInput::Variant(VariantRef::String(t)) => t,
                    MapKeyInput::Variant(other) => {
                        scratch.clear();
                        other.display_text(&mut scratch).ok_or_else(|| {
                            IoError::invalid_sql(format!(
                                "Invalid string map key in Iceberg column '{map_name}'"
                            ))
                        })?
                    }
                };
                data.extend_from_slice(s.as_bytes());
                str_offsets.push(i32::try_from(data.len()).map_err(|_| {
                    IoError::overflow("Iceberg map string keys exceed Arrow i32 offset limit")
                })?);
            }
            let mut seen = HashSet::new();
            for pair in offsets.windows(2) {
                let start = pair[0] as usize;
                let end = pair[1] as usize;
                if end - start <= 1 {
                    continue;
                }
                seen.clear();
                for k in start..end {
                    let slice = &data[str_offsets[k] as usize..str_offsets[k + 1] as usize];
                    if !seen.insert(slice) {
                        exn::bail!(IoError::invalid_sql(format!(
                            "Duplicate typed map key in Iceberg column '{map_name}'"
                        )));
                    }
                }
            }
            Arc::new(
                StringArray::try_new(
                    OffsetBuffer::new(ScalarBuffer::from(str_offsets)),
                    Buffer::from_vec(data),
                    None,
                )
                .map_err(|e| IoError::internal(e.to_string()))?,
            )
        }
        ArrowDataType::Int32 => {
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                let val = match *key {
                    MapKeyInput::Text(t) => t.trim().parse::<i32>().map_err(|_| {
                        IoError::invalid_sql(format!(
                            "Invalid INT map key '{t}' for Iceberg column '{map_name}'"
                        ))
                    })?,
                    MapKeyInput::Variant(v) => variant_to_i32(v, map_name)?,
                };
                out.push(val);
            }
            check_unique_map_keys(&out, offsets, map_name)?;
            Arc::new(Int32Array::from(out))
        }
        ArrowDataType::Int64 => {
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                let val = match *key {
                    MapKeyInput::Text(t) => t.trim().parse::<i64>().map_err(|_| {
                        IoError::invalid_sql(format!(
                            "Invalid BIGINT map key '{t}' for Iceberg column '{map_name}'"
                        ))
                    })?,
                    MapKeyInput::Variant(v) => variant_to_i64(v, map_name)?,
                };
                out.push(val);
            }
            check_unique_map_keys(&out, offsets, map_name)?;
            Arc::new(Int64Array::from(out))
        }
        ArrowDataType::Boolean => {
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                let val = match *key {
                    MapKeyInput::Text(t) => match t.trim() {
                        "true" | "TRUE" => true,
                        "false" | "FALSE" => false,
                        _ => exn::bail!(IoError::invalid_sql(format!(
                            "Invalid BOOLEAN map key '{t}' for Iceberg column '{map_name}'"
                        ))),
                    },
                    MapKeyInput::Variant(VariantRef::Boolean(b)) => b,
                    MapKeyInput::Variant(other) => exn::bail!(IoError::invalid_sql(format!(
                        "Expected BOOLEAN map key for Iceberg column '{map_name}', got {}",
                        other.type_name()
                    ))),
                };
                out.push(val);
            }
            check_unique_map_keys(&out, offsets, map_name)?;
            Arc::new(BooleanArray::from(out))
        }
        ArrowDataType::Float32 => {
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                let val = match *key {
                    MapKeyInput::Text(t) => t.trim().parse::<f32>().map_err(|_| {
                        IoError::invalid_sql(format!(
                            "Invalid FLOAT map key '{t}' for Iceberg column '{map_name}'"
                        ))
                    })?,
                    MapKeyInput::Variant(v) => variant_to_f32(v, map_name)?,
                };
                out.push(val);
            }
            let canonical: Vec<u32> = out
                .iter()
                .map(|&v| {
                    if v.is_nan() {
                        f32::NAN.to_bits()
                    } else if v == 0.0 {
                        0.0f32.to_bits()
                    } else {
                        v.to_bits()
                    }
                })
                .collect();
            check_unique_map_keys(&canonical, offsets, map_name)?;
            Arc::new(Float32Array::from(out))
        }
        ArrowDataType::Float64 => {
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                let val = match *key {
                    MapKeyInput::Text(t) => t.trim().parse::<f64>().map_err(|_| {
                        IoError::invalid_sql(format!(
                            "Invalid DOUBLE map key '{t}' for Iceberg column '{map_name}'"
                        ))
                    })?,
                    MapKeyInput::Variant(v) => variant_to_f64(v, map_name)?,
                };
                out.push(val);
            }
            let canonical: Vec<u64> = out
                .iter()
                .map(|&v| {
                    if v.is_nan() {
                        f64::NAN.to_bits()
                    } else if v == 0.0 {
                        0.0f64.to_bits()
                    } else {
                        v.to_bits()
                    }
                })
                .collect();
            check_unique_map_keys(&canonical, offsets, map_name)?;
            Arc::new(Float64Array::from(out))
        }
        ArrowDataType::Decimal128(p, s) => {
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                let val = match *key {
                    MapKeyInput::Text(t) => {
                        let ScalarValue::Decimal128(v, _, _) =
                            goose_ir::decimal::parse(t.trim(), *p, *s).map_err(IoError::from)?
                        else {
                            unreachable!("decimal::parse returns Decimal128");
                        };
                        v
                    }
                    MapKeyInput::Variant(v) => variant_to_decimal128(v, *p, *s, map_name)?,
                };
                out.push(val);
            }
            check_unique_map_keys(&out, offsets, map_name)?;
            Arc::new(
                Decimal128Array::from(out)
                    .with_precision_and_scale(*p, *s)
                    .map_err(|e| IoError::internal(e.to_string()))?,
            )
        }
        ArrowDataType::Date32 => {
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                let val = match *key {
                    MapKeyInput::Text(t) => parse_date_days(t.trim(), map_name)?,
                    MapKeyInput::Variant(v) => variant_to_date32(v, map_name)?,
                };
                out.push(val);
            }
            check_unique_map_keys(&out, offsets, map_name)?;
            Arc::new(Date32Array::from(out))
        }
        ArrowDataType::Time64(TimeUnit::Microsecond) => {
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                let val = match *key {
                    MapKeyInput::Text(t) => parse_time_micros(t.trim(), map_name)?,
                    MapKeyInput::Variant(v) => variant_to_time_micros(v, map_name)?,
                };
                out.push(val);
            }
            check_unique_map_keys(&out, offsets, map_name)?;
            Arc::new(Time64MicrosecondArray::from(out))
        }
        ArrowDataType::Timestamp(TimeUnit::Microsecond, tz) => {
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                let val = match *key {
                    MapKeyInput::Text(t) => parse_timestamp_micros(t.trim(), map_name)?,
                    MapKeyInput::Variant(v) => variant_to_timestamp_micros(v, map_name)?,
                };
                out.push(val);
            }
            check_unique_map_keys(&out, offsets, map_name)?;
            Arc::new(TimestampMicrosecondArray::from(out).with_timezone_opt(tz.clone()))
        }
        ArrowDataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                let micros = match *key {
                    MapKeyInput::Text(t) => parse_timestamp_micros(t.trim(), map_name)?,
                    MapKeyInput::Variant(v) => variant_to_timestamp_micros(v, map_name)?,
                };
                let nanos = micros_to_nanos(micros).ok_or_else(|| {
                    IoError::overflow(format!(
                        "Timestamp map key exceeds nanosecond range in '{map_name}'"
                    ))
                })?;
                out.push(nanos);
            }
            check_unique_map_keys(&out, offsets, map_name)?;
            Arc::new(TimestampNanosecondArray::from(out).with_timezone_opt(tz.clone()))
        }
        ArrowDataType::FixedSizeBinary(16)
            if key_field
                .metadata()
                .get(ARROW_EXTENSION_NAME_KEY)
                .is_some_and(|ext| ext == "arrow.uuid") =>
        {
            let mut bytes = Vec::with_capacity(keys.len() * 16);
            let mut seen_keys = Vec::with_capacity(keys.len());
            for key in keys {
                let id = match *key {
                    MapKeyInput::Text(t) => parse_uuid(t.trim()).ok_or_else(|| {
                        IoError::invalid_sql(format!(
                            "Invalid UUID map key '{t}' for Iceberg column '{map_name}'"
                        ))
                    })?,
                    MapKeyInput::Variant(v) => variant_to_uuid(v, map_name)?,
                };
                bytes.extend_from_slice(&id);
                seen_keys.push(id);
            }
            check_unique_map_keys(&seen_keys, offsets, map_name)?;
            Arc::new(
                FixedSizeBinaryArray::try_new(16, Buffer::from_vec(bytes), None)
                    .map_err(|e| IoError::internal(e.to_string()))?,
            )
        }
        ArrowDataType::FixedSizeBinary(width) => {
            let size = usize::try_from(*width)
                .map_err(|_| IoError::internal("Negative fixed binary width"))?;
            let mut bytes = Vec::with_capacity(keys.len() * size);
            for key in keys {
                match *key {
                    MapKeyInput::Text(t) => {
                        let decoded =
                            goose_ir::types::decode_hex(t.trim()).map_err(IoError::from)?;
                        if decoded.len() != size {
                            exn::bail!(IoError::invalid_sql(format!(
                                "Expected {size}-byte fixed map key for Iceberg column '{map_name}'"
                            )));
                        }
                        bytes.extend_from_slice(&decoded);
                    }
                    MapKeyInput::Variant(VariantRef::Binary(b)) if b.len() == size => {
                        bytes.extend_from_slice(b);
                    }
                    MapKeyInput::Variant(VariantRef::String(t)) => {
                        let decoded =
                            goose_ir::types::decode_hex(t.trim()).map_err(IoError::from)?;
                        if decoded.len() != size {
                            exn::bail!(IoError::invalid_sql(format!(
                                "Expected {size}-byte fixed map key for Iceberg column '{map_name}'"
                            )));
                        }
                        bytes.extend_from_slice(&decoded);
                    }
                    _ => exn::bail!(IoError::invalid_sql(format!(
                        "Expected {size}-byte fixed map key for Iceberg column '{map_name}'"
                    ))),
                }
            }
            let mut seen = HashSet::new();
            for pair in offsets.windows(2) {
                let start = pair[0] as usize;
                let end = pair[1] as usize;
                if end - start <= 1 {
                    continue;
                }
                seen.clear();
                for k in start..end {
                    let slice = &bytes[k * size..(k + 1) * size];
                    if !seen.insert(slice) {
                        exn::bail!(IoError::invalid_sql(format!(
                            "Duplicate typed map key in Iceberg column '{map_name}'"
                        )));
                    }
                }
            }
            Arc::new(
                FixedSizeBinaryArray::try_new(*width, Buffer::from_vec(bytes), None)
                    .map_err(|e| IoError::internal(e.to_string()))?,
            )
        }
        ArrowDataType::Binary => {
            let mut data = Vec::new();
            let mut bin_offsets = Vec::with_capacity(keys.len() + 1);
            bin_offsets.push(0i32);
            for key in keys {
                match *key {
                    MapKeyInput::Text(t) => {
                        let decoded =
                            goose_ir::types::decode_hex(t.trim()).map_err(IoError::from)?;
                        data.extend_from_slice(&decoded);
                    }
                    MapKeyInput::Variant(VariantRef::Binary(b)) => data.extend_from_slice(b),
                    MapKeyInput::Variant(VariantRef::String(t)) => {
                        let decoded =
                            goose_ir::types::decode_hex(t.trim()).map_err(IoError::from)?;
                        data.extend_from_slice(&decoded);
                    }
                    MapKeyInput::Variant(other) => exn::bail!(IoError::invalid_sql(format!(
                        "Expected binary map key for Iceberg column '{map_name}', got {}",
                        other.type_name()
                    ))),
                }
                bin_offsets.push(i32::try_from(data.len()).map_err(|_| {
                    IoError::overflow("Iceberg map binary keys exceed Arrow i32 offset limit")
                })?);
            }
            let mut seen = HashSet::new();
            for pair in offsets.windows(2) {
                let start = pair[0] as usize;
                let end = pair[1] as usize;
                if end - start <= 1 {
                    continue;
                }
                seen.clear();
                for k in start..end {
                    let slice = &data[bin_offsets[k] as usize..bin_offsets[k + 1] as usize];
                    if !seen.insert(slice) {
                        exn::bail!(IoError::invalid_sql(format!(
                            "Duplicate typed map key in Iceberg column '{map_name}'"
                        )));
                    }
                }
            }
            Arc::new(
                BinaryArray::try_new(
                    OffsetBuffer::new(ScalarBuffer::from(bin_offsets)),
                    Buffer::from_vec(data),
                    None,
                )
                .map_err(|e| IoError::internal(e.to_string()))?,
            )
        }
        _ => {
            // Complex map key (e.g. struct/list/map): requires Variant array entry form.
            let mut var_keys = Vec::with_capacity(keys.len());
            for key in keys {
                match *key {
                    MapKeyInput::Variant(v) => var_keys.push(Some(v)),
                    MapKeyInput::Text(_) => exn::bail!(IoError::invalid_sql(format!(
                        "Iceberg map column '{map_name}' with complex key type requires [key, value] array entries"
                    ))),
                }
            }
            encode_variant_values(key_field, &var_keys)?
        }
    };
    Ok(array)
}

fn check_unique_map_keys<T: Eq + std::hash::Hash>(
    keys: &[T],
    offsets: &[i32],
    map_name: &str,
) -> exn::Result<(), IoError> {
    let mut seen = HashSet::new();
    for pair in offsets.windows(2) {
        let start = pair[0] as usize;
        let end = pair[1] as usize;
        if end - start <= 1 {
            continue;
        }
        seen.clear();
        for key in &keys[start..end] {
            if !seen.insert(key) {
                exn::bail!(IoError::invalid_sql(format!(
                    "Duplicate typed map key in Iceberg column '{map_name}'"
                )));
            }
        }
    }
    Ok(())
}

fn encode_primitive_array(
    field: &ArrowField,
    values: &[Option<VariantRef<'_>>],
) -> exn::Result<ArrayRef, IoError> {
    let name = field.name();
    let len = values.len();
    let mut validity = Vec::with_capacity(len);
    let mut any_null = false;
    for v in values {
        let valid = v.is_some();
        validity.push(valid);
        any_null |= !valid;
    }
    let null_buf = build_null_buffer(&validity, any_null);
    let is_uuid = field
        .metadata()
        .get(ARROW_EXTENSION_NAME_KEY)
        .is_some_and(|ext| ext == "arrow.uuid");

    match field.data_type() {
        ArrowDataType::Boolean => {
            let mut vals = Vec::with_capacity(len);
            for item in values {
                match item {
                    None => vals.push(false),
                    Some(VariantRef::Boolean(b)) => vals.push(*b),
                    Some(other) => exn::bail!(IoError::invalid_sql(format!(
                        "Expected BOOLEAN for Iceberg field '{name}', got {}",
                        other.type_name()
                    ))),
                }
            }
            Ok(Arc::new(BooleanArray::new(
                BooleanBuffer::from(vals),
                null_buf,
            )))
        }
        ArrowDataType::Int32 => {
            let mut vals = Vec::with_capacity(len);
            for item in values {
                match item {
                    None => vals.push(0),
                    Some(v) => vals.push(variant_to_i32(*v, name)?),
                }
            }
            Ok(Arc::new(Int32Array::new(
                ScalarBuffer::from(vals),
                null_buf,
            )))
        }
        ArrowDataType::Int64 => {
            let mut vals = Vec::with_capacity(len);
            for item in values {
                match item {
                    None => vals.push(0),
                    Some(v) => vals.push(variant_to_i64(*v, name)?),
                }
            }
            Ok(Arc::new(Int64Array::new(
                ScalarBuffer::from(vals),
                null_buf,
            )))
        }
        ArrowDataType::Float32 => {
            let mut vals = Vec::with_capacity(len);
            for item in values {
                match item {
                    None => vals.push(0.0),
                    Some(v) => vals.push(variant_to_f32(*v, name)?),
                }
            }
            Ok(Arc::new(Float32Array::new(
                ScalarBuffer::from(vals),
                null_buf,
            )))
        }
        ArrowDataType::Float64 => {
            let mut vals = Vec::with_capacity(len);
            for item in values {
                match item {
                    None => vals.push(0.0),
                    Some(v) => vals.push(variant_to_f64(*v, name)?),
                }
            }
            Ok(Arc::new(Float64Array::new(
                ScalarBuffer::from(vals),
                null_buf,
            )))
        }
        ArrowDataType::Decimal128(p, s) => {
            let mut vals = Vec::with_capacity(len);
            for item in values {
                match item {
                    None => vals.push(0),
                    Some(v) => vals.push(variant_to_decimal128(*v, *p, *s, name)?),
                }
            }
            let arr = Decimal128Array::new(ScalarBuffer::from(vals), null_buf)
                .with_precision_and_scale(*p, *s)
                .map_err(|e| IoError::internal(e.to_string()))?;
            Ok(Arc::new(arr))
        }
        ArrowDataType::Date32 => {
            let mut vals = Vec::with_capacity(len);
            for item in values {
                match item {
                    None => vals.push(0),
                    Some(v) => vals.push(variant_to_date32(*v, name)?),
                }
            }
            Ok(Arc::new(Date32Array::new(
                ScalarBuffer::from(vals),
                null_buf,
            )))
        }
        ArrowDataType::Time64(TimeUnit::Microsecond) => {
            let mut vals = Vec::with_capacity(len);
            for item in values {
                match item {
                    None => vals.push(0),
                    Some(v) => vals.push(variant_to_time_micros(*v, name)?),
                }
            }
            Ok(Arc::new(Time64MicrosecondArray::new(
                ScalarBuffer::from(vals),
                null_buf,
            )))
        }
        ArrowDataType::Timestamp(TimeUnit::Microsecond, tz) => {
            let mut vals = Vec::with_capacity(len);
            for item in values {
                match item {
                    None => vals.push(0),
                    Some(v) => vals.push(variant_to_timestamp_micros(*v, name)?),
                }
            }
            Ok(Arc::new(
                TimestampMicrosecondArray::new(ScalarBuffer::from(vals), null_buf)
                    .with_timezone_opt(tz.clone()),
            ))
        }
        ArrowDataType::Timestamp(TimeUnit::Nanosecond, tz) => {
            let mut vals = Vec::with_capacity(len);
            for item in values {
                match item {
                    None => vals.push(0),
                    Some(v) => {
                        let micros = variant_to_timestamp_micros(*v, name)?;
                        let nanos = micros_to_nanos(micros).ok_or_else(|| {
                            IoError::overflow(format!(
                                "Timestamp exceeds nanosecond range for Iceberg field '{name}'"
                            ))
                        })?;
                        vals.push(nanos);
                    }
                }
            }
            Ok(Arc::new(
                TimestampNanosecondArray::new(ScalarBuffer::from(vals), null_buf)
                    .with_timezone_opt(tz.clone()),
            ))
        }
        ArrowDataType::Utf8 => {
            let mut data = Vec::new();
            let mut offsets = Vec::with_capacity(len + 1);
            offsets.push(0i32);
            for item in values {
                match item {
                    None => {}
                    Some(VariantRef::String(s)) => data.extend_from_slice(s.as_bytes()),
                    Some(other) => exn::bail!(IoError::invalid_sql(format!(
                        "Expected STRING for Iceberg field '{name}', got {}",
                        other.type_name()
                    ))),
                }
                offsets.push(i32::try_from(data.len()).map_err(|_| {
                    IoError::overflow("Iceberg string field exceeds Arrow i32 offset limit")
                })?);
            }
            Ok(Arc::new(
                StringArray::try_new(
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    Buffer::from_vec(data),
                    null_buf,
                )
                .map_err(|e| IoError::internal(e.to_string()))?,
            ))
        }
        ArrowDataType::Binary => {
            let mut data = Vec::new();
            let mut offsets = Vec::with_capacity(len + 1);
            offsets.push(0i32);
            for item in values {
                match item {
                    None => {}
                    Some(VariantRef::Binary(b)) => data.extend_from_slice(b),
                    Some(other) => exn::bail!(IoError::invalid_sql(format!(
                        "Expected BINARY for Iceberg field '{name}', got {}",
                        other.type_name()
                    ))),
                }
                offsets.push(i32::try_from(data.len()).map_err(|_| {
                    IoError::overflow("Iceberg binary field exceeds Arrow i32 offset limit")
                })?);
            }
            Ok(Arc::new(
                BinaryArray::try_new(
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    Buffer::from_vec(data),
                    null_buf,
                )
                .map_err(|e| IoError::internal(e.to_string()))?,
            ))
        }
        ArrowDataType::FixedSizeBinary(16) if is_uuid => {
            let mut data = Vec::with_capacity(len * 16);
            for item in values {
                match item {
                    None => data.extend_from_slice(&[0u8; 16]),
                    Some(v) => data.extend_from_slice(&variant_to_uuid(*v, name)?),
                }
            }
            Ok(Arc::new(
                FixedSizeBinaryArray::try_new(16, Buffer::from_vec(data), null_buf)
                    .map_err(|e| IoError::internal(e.to_string()))?,
            ))
        }
        ArrowDataType::FixedSizeBinary(width) => {
            let size = usize::try_from(*width)
                .map_err(|_| IoError::internal("Negative fixed binary width"))?;
            let mut data = Vec::with_capacity(len * size);
            for item in values {
                match item {
                    None => data.resize(data.len() + size, 0),
                    Some(VariantRef::Binary(b)) if b.len() == size => data.extend_from_slice(b),
                    Some(other) => exn::bail!(IoError::invalid_sql(format!(
                        "Expected {size}-byte FIXED binary for Iceberg field '{name}', got {}",
                        other.type_name()
                    ))),
                }
            }
            Ok(Arc::new(
                FixedSizeBinaryArray::try_new(*width, Buffer::from_vec(data), null_buf)
                    .map_err(|e| IoError::internal(e.to_string()))?,
            ))
        }
        other => exn::bail!(IoError::internal(format!(
            "Unsupported Arrow target type {other:?} for Iceberg field '{name}'"
        ))),
    }
}

fn variant_to_i32(v: VariantRef<'_>, name: &str) -> exn::Result<i32, IoError> {
    match v {
        VariantRef::Int(n) => i32::try_from(n).map_err(|_| {
            IoError::overflow(format!(
                "Value {n} out of INT32 range for Iceberg field '{name}'"
            ))
            .into()
        }),
        VariantRef::UInt(n) => i32::try_from(n).map_err(|_| {
            IoError::overflow(format!(
                "Value {n} out of INT32 range for Iceberg field '{name}'"
            ))
            .into()
        }),
        other => exn::bail!(IoError::invalid_sql(format!(
            "Expected INT for Iceberg field '{name}', got {}",
            other.type_name()
        ))),
    }
}

fn variant_to_i64(v: VariantRef<'_>, name: &str) -> exn::Result<i64, IoError> {
    match v {
        VariantRef::Int(n) => Ok(n),
        VariantRef::UInt(n) => i64::try_from(n).map_err(|_| {
            IoError::overflow(format!(
                "Value {n} out of INT64 range for Iceberg field '{name}'"
            ))
            .into()
        }),
        other => exn::bail!(IoError::invalid_sql(format!(
            "Expected BIGINT for Iceberg field '{name}', got {}",
            other.type_name()
        ))),
    }
}

fn variant_to_f32(v: VariantRef<'_>, name: &str) -> exn::Result<f32, IoError> {
    match v {
        VariantRef::Float(f) => Ok(f as f32),
        VariantRef::Int(n) => Ok(n as f32),
        VariantRef::UInt(n) => Ok(n as f32),
        VariantRef::Decimal(d, s) => Ok(goose_ir::decimal::to_f32(d, s)),
        other => exn::bail!(IoError::invalid_sql(format!(
            "Expected FLOAT for Iceberg field '{name}', got {}",
            other.type_name()
        ))),
    }
}

fn variant_to_f64(v: VariantRef<'_>, name: &str) -> exn::Result<f64, IoError> {
    match v {
        VariantRef::Float(f) => Ok(f),
        VariantRef::Int(n) => Ok(n as f64),
        VariantRef::UInt(n) => Ok(n as f64),
        VariantRef::Decimal(d, s) => Ok(goose_ir::decimal::to_f64(d, s)),
        other => exn::bail!(IoError::invalid_sql(format!(
            "Expected DOUBLE for Iceberg field '{name}', got {}",
            other.type_name()
        ))),
    }
}

fn variant_to_decimal128(
    v: VariantRef<'_>,
    precision: u8,
    scale: i8,
    name: &str,
) -> exn::Result<i128, IoError> {
    let scalar = match v {
        VariantRef::Decimal(d, s) => ScalarValue::Decimal128(d, 38, s),
        VariantRef::Int(n) => ScalarValue::Int64(n),
        VariantRef::UInt(n) => ScalarValue::UInt64(n),
        VariantRef::Float(f) => ScalarValue::Float64(f),
        VariantRef::String(s) => {
            let ScalarValue::Decimal128(d, _, _) =
                goose_ir::decimal::parse(s.trim(), precision, scale).map_err(IoError::from)?
            else {
                unreachable!("decimal::parse returns Decimal128");
            };
            return Ok(d);
        }
        other => exn::bail!(IoError::invalid_sql(format!(
            "Expected DECIMAL({precision},{scale}) for Iceberg field '{name}', got {}",
            other.type_name()
        ))),
    };
    let cast = scalar
        .cast_to(&DataType::Decimal(precision, scale))
        .map_err(IoError::from)?;
    let ScalarValue::Decimal128(d, _, _) = cast else {
        exn::bail!(IoError::internal("Unexpected cast result for decimal"));
    };
    Ok(d)
}

fn parse_date_days(text: &str, name: &str) -> exn::Result<i32, IoError> {
    let date = text.parse::<jiff::civil::Date>().map_err(|_| {
        IoError::invalid_sql(format!("Invalid DATE '{text}' for Iceberg field '{name}'"))
    })?;
    Ok(date
        .since(jiff::civil::date(1970, 1, 1))
        .map_err(|e| IoError::invalid_sql(e.to_string()))?
        .get_days())
}

fn variant_to_date32(v: VariantRef<'_>, name: &str) -> exn::Result<i32, IoError> {
    match v {
        VariantRef::Date32(d) => Ok(d),
        VariantRef::String(s) => parse_date_days(s.trim(), name),
        other => exn::bail!(IoError::invalid_sql(format!(
            "Expected DATE for Iceberg field '{name}', got {}",
            other.type_name()
        ))),
    }
}

fn parse_time_micros(text: &str, name: &str) -> exn::Result<i64, IoError> {
    if let Ok(us) = text.parse::<i64>() {
        if (0..MICROS_PER_DAY).contains(&us) {
            return Ok(us);
        }
        exn::bail!(IoError::invalid_sql(format!(
            "TIME value {us} out of day range for Iceberg field '{name}'"
        )));
    }
    let time = text.parse::<jiff::civil::Time>().map_err(|_| {
        IoError::invalid_sql(format!("Invalid TIME '{text}' for Iceberg field '{name}'"))
    })?;
    let micros = i64::from(time.hour()) * 3_600_000_000
        + i64::from(time.minute()) * 60_000_000
        + i64::from(time.second()) * 1_000_000
        + i64::from(time.subsec_nanosecond() / 1_000);
    Ok(micros)
}

fn variant_to_time_micros(v: VariantRef<'_>, name: &str) -> exn::Result<i64, IoError> {
    match v {
        VariantRef::Int(us) if (0..MICROS_PER_DAY).contains(&us) => Ok(us),
        VariantRef::Int(us) => exn::bail!(IoError::invalid_sql(format!(
            "TIME value {us} out of day range for Iceberg field '{name}'"
        ))),
        VariantRef::String(s) => parse_time_micros(s.trim(), name),
        other => exn::bail!(IoError::invalid_sql(format!(
            "Expected TIME for Iceberg field '{name}', got {}",
            other.type_name()
        ))),
    }
}

fn parse_timestamp_micros(text: &str, name: &str) -> exn::Result<i64, IoError> {
    let cast = ScalarValue::Utf8(text.to_owned())
        .cast_to(&DataType::TimestampMicros)
        .map_err(|_| {
            IoError::invalid_sql(format!(
                "Invalid TIMESTAMP '{text}' for Iceberg field '{name}'"
            ))
        })?;
    let ScalarValue::TimestampMicros(us) = cast else {
        exn::bail!(IoError::internal("Unexpected cast result for timestamp"));
    };
    Ok(us)
}

fn variant_to_timestamp_micros(v: VariantRef<'_>, name: &str) -> exn::Result<i64, IoError> {
    match v {
        VariantRef::TimestampMicros(us) => Ok(us),
        VariantRef::String(s) => parse_timestamp_micros(s.trim(), name),
        other => exn::bail!(IoError::invalid_sql(format!(
            "Expected TIMESTAMP for Iceberg field '{name}', got {}",
            other.type_name()
        ))),
    }
}

fn variant_to_uuid(v: VariantRef<'_>, name: &str) -> exn::Result<[u8; 16], IoError> {
    match v {
        VariantRef::String(s) => parse_uuid(s.trim()).ok_or_else(|| {
            IoError::invalid_sql(format!("Invalid UUID '{s}' for Iceberg field '{name}'")).into()
        }),
        VariantRef::Binary(b) if b.len() == 16 => {
            let mut out = [0u8; 16];
            out.copy_from_slice(b);
            Ok(out)
        }
        other => exn::bail!(IoError::invalid_sql(format!(
            "Expected UUID for Iceberg field '{name}', got {}",
            other.type_name()
        ))),
    }
}
