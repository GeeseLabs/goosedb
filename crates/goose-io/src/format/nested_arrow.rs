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

//! Pure Arrow nested/Variant encoding helpers for Parquet writes (`Struct`, `List`, `Map`, and
//! `parquet.variant` binary columns) without Iceberg catalog or spec dependencies.

mod map_keys;
mod primitives;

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
use goose_ir::variant::VariantRef;
use goose_vector::Bitmap;
use goose_vector::VariantSlice;

use crate::IoError;
use crate::arrow_ffi::ARROW_EXTENSION_NAME_KEY;
use crate::format::nested_arrow::map_keys::encode_map_keys;
use crate::format::nested_arrow::primitives::encode_primitive_array;

pub const VARIANT_EXTENSION: &str = "parquet.variant";

pub fn variant_field(name: &str, nullable: bool) -> ArrowField {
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

/// Encodes a `Variant` column into a typed nested Arrow `StructArray`, `ListArray`, or `MapArray`
/// matching `field`.
pub fn variant_vector_to_arrow_array(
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
                    for (row, &parent_valid) in validity.iter().enumerate() {
                        if parent_valid && cvals[row].is_none() {
                            exn::bail!(IoError::invalid_sql(format!(
                                "NOT NULL constraint violated for Iceberg struct field '{name}.{}'",
                                child.name()
                            )));
                        }
                    }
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

fn fill_null_parent_defaults(
    child: &ArrowField,
    values: &[Option<VariantRef<'_>>],
    parent_valid: &[bool],
) -> exn::Result<ArrayRef, IoError> {
    match child.data_type() {
        ArrowDataType::Struct(_) | ArrowDataType::List(_) | ArrowDataType::Map(_, _) => {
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
