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

use std::sync::Arc;

use arrow_array::Array;
use arrow_array::StructArray;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_parquet::variant::ffi_array_to_vector;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::IoError;
use crate::arrow_ffi::ARROW_FLAG_NULLABLE;
use crate::arrow_ffi::ArrowArray;
use crate::arrow_ffi::ArrowArrayStream;
use crate::arrow_ffi::ArrowSchema;
use crate::arrow_ffi::raw::ArrowStreamReader;
use crate::arrow_ffi::raw::ValidatedSchema;
use crate::arrow_ffi::raw::import_borrowed_struct_array;
use crate::arrow_ffi::raw::validate_and_parse_schema;
use crate::arrow_ffi::raw::validate_parameter_row_array;
use crate::arrow_ipc::goose_data_type_from_arrow;
use crate::arrow_ipc::is_json_extension;

/// One statement-local Arrow table with its independently owned batches.
pub struct ArrowTableArgument {
    pub name: String,
    pub schema: Schema,
    pub batches: Vec<RowVector>,
}

struct ParsedStructSchema {
    goose: Schema,
    arrow_type: ArrowDataType,
}

fn validate_map_key_type(dt: &ArrowDataType) -> exn::Result<(), IoError> {
    match dt {
        ArrowDataType::Dictionary(_, value_dt) => validate_map_key_type(value_dt),
        ArrowDataType::Null
        | ArrowDataType::Struct(_)
        | ArrowDataType::List(_)
        | ArrowDataType::LargeList(_)
        | ArrowDataType::FixedSizeList(_, _)
        | ArrowDataType::Map(_, _)
        | ArrowDataType::Duration(_) => exn::bail!(IoError::data_corruption(format!(
            "Unsupported Arrow map key type {dt}"
        ))),
        _ => Ok(()),
    }
}

fn validate_nested_map_keys(dt: &ArrowDataType) -> exn::Result<(), IoError> {
    match dt {
        ArrowDataType::Struct(fields) => {
            for f in fields {
                validate_nested_map_keys(f.data_type())?;
            }
        }
        ArrowDataType::List(item)
        | ArrowDataType::LargeList(item)
        | ArrowDataType::FixedSizeList(item, _) => {
            validate_nested_map_keys(item.data_type())?;
        }
        ArrowDataType::Map(entries, _) => {
            let ArrowDataType::Struct(entry_fields) = entries.data_type() else {
                exn::bail!(IoError::data_corruption(
                    "Arrow map entries must be a 2-field struct"
                ));
            };
            if entry_fields.len() != 2 {
                exn::bail!(IoError::data_corruption(
                    "Arrow map entries must have key and value fields"
                ));
            }
            validate_map_key_type(entry_fields[0].data_type())?;
            validate_nested_map_keys(entry_fields[1].data_type())?;
        }
        ArrowDataType::Dictionary(_, value_dt) => validate_nested_map_keys(value_dt)?,
        _ => {}
    }
    Ok(())
}

fn normalize_arrow_type_for_ffi(dt: &ArrowDataType) -> ArrowDataType {
    match dt {
        ArrowDataType::Struct(fields) => ArrowDataType::Struct(
            fields
                .iter()
                .map(|f| {
                    Arc::new(
                        ArrowField::clone(f.as_ref())
                            .with_data_type(normalize_arrow_type_for_ffi(f.data_type())),
                    )
                })
                .collect(),
        ),
        ArrowDataType::List(item) => ArrowDataType::List(Arc::new(
            ArrowField::clone(item.as_ref())
                .with_data_type(normalize_arrow_type_for_ffi(item.data_type())),
        )),
        ArrowDataType::LargeList(item) => ArrowDataType::LargeList(Arc::new(
            ArrowField::clone(item.as_ref())
                .with_data_type(normalize_arrow_type_for_ffi(item.data_type())),
        )),
        ArrowDataType::FixedSizeList(item, size) => ArrowDataType::FixedSizeList(
            Arc::new(
                ArrowField::clone(item.as_ref())
                    .with_data_type(normalize_arrow_type_for_ffi(item.data_type())),
            ),
            *size,
        ),
        ArrowDataType::Map(entries, sorted) => {
            if let ArrowDataType::Struct(entry_fields) = entries.data_type()
                && entry_fields.len() == 2
            {
                let key = Arc::new(
                    ArrowField::clone(entry_fields[0].as_ref())
                        .with_data_type(normalize_arrow_type_for_ffi(entry_fields[0].data_type()))
                        .with_nullable(false),
                );
                let val = Arc::new(
                    ArrowField::clone(entry_fields[1].as_ref())
                        .with_data_type(normalize_arrow_type_for_ffi(entry_fields[1].data_type())),
                );
                let norm_entries = Arc::new(
                    ArrowField::clone(entries.as_ref())
                        .with_data_type(ArrowDataType::Struct(vec![key, val].into()))
                        .with_nullable(false),
                );
                ArrowDataType::Map(norm_entries, *sorted)
            } else {
                dt.clone()
            }
        }
        ArrowDataType::Dictionary(k, v) => {
            ArrowDataType::Dictionary(k.clone(), Box::new(normalize_arrow_type_for_ffi(v)))
        }
        _ => dt.clone(),
    }
}

fn parse_struct_schema(
    validated: ValidatedSchema,
    named_parameters: bool,
) -> exn::Result<ParsedStructSchema, IoError> {
    let ArrowDataType::Struct(arrow_fields) = validated.root_field.data_type().clone() else {
        exn::bail!(IoError::data_corruption(
            "Expected Arrow struct schema '+s'"
        ));
    };
    let root_nullable = (validated.root_flags & ARROW_FLAG_NULLABLE) != 0;
    let mut goose_fields = Vec::with_capacity(arrow_fields.len());
    for (i, (af, meta)) in arrow_fields
        .iter()
        .zip(validated.child_meta.iter())
        .enumerate()
    {
        let is_dict = matches!(af.data_type(), ArrowDataType::Dictionary(_, _));
        if named_parameters && (is_dict || meta.n_children != 0 || !meta.has_name) {
            exn::bail!(IoError::invalid_sql(
                "Arrow parameters require named scalar fields without dictionaries"
            ));
        }
        let name = if meta.has_name {
            af.name().clone()
        } else {
            format!("col_{i}")
        };
        if named_parameters && name.is_empty() {
            exn::bail!(IoError::invalid_sql(
                "Arrow parameter field names must not be empty"
            ));
        }
        let dt = goose_data_type_from_arrow(af.data_type(), is_json_extension(af), 0)?;
        validate_nested_map_keys(af.data_type())?;
        let nullable = root_nullable || af.is_nullable() || is_dict;
        goose_fields.push(Field::new(name, dt, nullable));
    }
    let arrow_type = ArrowDataType::Struct(
        arrow_fields
            .iter()
            .map(|f| {
                let norm_dt = normalize_arrow_type_for_ffi(f.data_type());
                let mut field = ArrowField::clone(f.as_ref()).with_data_type(norm_dt);
                if root_nullable {
                    field = field.with_nullable(true);
                }
                Arc::new(field)
            })
            .collect(),
    );
    Ok(ParsedStructSchema {
        goose: Schema::new(goose_fields),
        arrow_type,
    })
}

/// Imports an Apache Arrow C [`ArrowSchema`] (`+s` struct) into a Goose [`Schema`].
///
/// # Safety
/// Throughout the call, each non-null child or dictionary must point to a live schema
/// satisfying this same contract. Non-null child arrays must cover `n_children` pointers,
/// names and formats must be NUL-terminated, and metadata must be readable through its
/// declared key/value pairs or the first negative length.
pub unsafe fn import_arrow_schema(schema: &ArrowSchema) -> exn::Result<Schema, IoError> {
    // SAFETY: Caller guarantees the schema tree remains live and readable for this call.
    let validated = unsafe { validate_and_parse_schema(schema)? };
    Ok(parse_struct_schema(validated, false)?.goose)
}

fn intersect_nulls(existing: Option<Bitmap>, parent: &Bitmap) -> Option<Bitmap> {
    Some(match existing {
        Some(child) => child.bitwise_and(parent),
        None => parent.clone(),
    })
}

fn apply_parent_validity(vector: Vector, parent: &Bitmap) -> exn::Result<Vector, IoError> {
    if vector.data_type() == DataType::Null {
        return Ok(vector);
    }
    match vector {
        Vector::Flat(mut flat) => {
            match &mut flat {
                FlatVector::Boolean { nulls, .. }
                | FlatVector::Int8 { nulls, .. }
                | FlatVector::Int16 { nulls, .. }
                | FlatVector::Int32 { nulls, .. }
                | FlatVector::Int64 { nulls, .. }
                | FlatVector::UInt8 { nulls, .. }
                | FlatVector::UInt16 { nulls, .. }
                | FlatVector::UInt32 { nulls, .. }
                | FlatVector::UInt64 { nulls, .. }
                | FlatVector::Float32 { nulls, .. }
                | FlatVector::Float64 { nulls, .. }
                | FlatVector::Date32 { nulls, .. }
                | FlatVector::TimestampMicros { nulls, .. }
                | FlatVector::Decimal128 { nulls, .. }
                | FlatVector::Utf8 { nulls, .. }
                | FlatVector::Binary { nulls, .. }
                | FlatVector::Variant { nulls, .. } => {
                    *nulls = intersect_nulls(nulls.take(), parent);
                }
            }
            Ok(Vector::Flat(flat))
        }
        Vector::Dictionary(mut dict) => {
            dict.nulls = intersect_nulls(dict.nulls.take(), parent);
            Ok(Vector::Dictionary(dict))
        }
        other => {
            let flat = other.to_flat();
            apply_parent_validity(Vector::Flat(flat), parent)
        }
    }
}

fn struct_parent_validity(struct_array: &StructArray) -> Option<Bitmap> {
    if struct_array.null_count() == 0 {
        return None;
    }
    let mut bm = MutableBitmap::with_capacity(struct_array.len());
    for i in 0..struct_array.len() {
        bm.push(struct_array.is_valid(i));
    }
    Some(bm.freeze())
}

fn convert_struct_array(
    parsed: &ParsedStructSchema,
    struct_array: &StructArray,
) -> exn::Result<RowVector, IoError> {
    let num_rows = struct_array.len();
    let parent_valid = struct_parent_validity(struct_array);
    let mut columns = Vec::with_capacity(parsed.goose.fields.len());
    for (col, field) in struct_array.columns().iter().zip(&parsed.goose.fields) {
        let mut vec = ffi_array_to_vector(col, &field.data_type)?;
        if let Some(parent) = &parent_valid {
            vec = apply_parent_validity(vec, parent)?;
        }
        columns.push(vec);
    }
    let mut schema = parsed.goose.clone();
    if parent_valid.is_some() {
        for field in &mut schema.fields {
            field.nullable = true;
        }
    }
    RowVector::new_with_rows(Arc::new(schema), columns, num_rows).map_err(IoError::from_vector)
}

/// Imports a single Apache Arrow C `(ArrowSchema, ArrowArray)` struct pair into a Goose
/// [`RowVector`].
///
/// # Safety
/// The caller guarantees only what the descriptors cannot express themselves:
/// - every non-null `format` and `name` is a NUL-terminated string, and non-null `metadata` follows
///   the interface's encoding up to its pair count or first negative length;
/// - a non-null `children` or `buffers` array holds at least `n_children` or `n_buffers` readable
///   pointers when that count is positive, and every non-null child or dictionary pointer refers to
///   a descriptor that meets these same requirements;
/// - every non-null buffer covers the elements implied by its array's own `offset + length` for the
///   layout its format declares: validity and boolean bits, fixed-width values, one extra offset
///   for variable-width and list layouts, and 16-byte views;
/// - variable-width offsets do not exceed their data buffer, and each declared byte view buffer
///   size does not exceed that buffer.
pub unsafe fn import_arrow_batch(
    schema: &ArrowSchema,
    array: &ArrowArray,
) -> exn::Result<RowVector, IoError> {
    // SAFETY: Caller guarantees both descriptor trees and backing buffers remain live for this
    // call.
    let validated = unsafe { validate_and_parse_schema(schema)? };
    let parsed = parse_struct_schema(validated, false)?;
    // SAFETY: `array` and its backing buffers remain live until `struct_array` is dropped below.
    let struct_array = unsafe { import_borrowed_struct_array(array, &parsed.arrow_type)? };
    let batch = convert_struct_array(&parsed, &struct_array)?;
    drop(struct_array);
    Ok(batch)
}

/// Borrows a single valid struct row of named scalar SQL parameters.
///
/// # Safety
/// Both descriptors and their buffers must be live Arrow C Data Interface values.
pub unsafe fn import_arrow_parameter_row(
    schema: &ArrowSchema,
    row: &ArrowArray,
) -> exn::Result<RowVector, IoError> {
    if row.length != 1
        || !matches!(row.null_count, -1 | 0)
        || row.n_buffers != 1
        || !row.dictionary.is_null()
        || !schema.dictionary.is_null()
    {
        exn::bail!(IoError::invalid_sql(
            "Expected one non-null Arrow parameter struct row"
        ));
    }
    if !(0..isize::MAX as i64).contains(&row.offset) {
        exn::bail!(IoError::invalid_sql("Invalid Arrow parameter offset"));
    }
    // SAFETY: Caller supplies live borrowed parameter schema and 1-row struct array descriptors.
    let validated = unsafe { validate_and_parse_schema(schema)? };
    let parsed = parse_struct_schema(validated, true)?;
    // SAFETY: Caller supplies a live 1-row struct descriptor and backing buffers.
    unsafe { validate_parameter_row_array(row, &parsed.arrow_type)? };
    // SAFETY: Validated parameter row array remains live until `struct_array` is dropped below.
    let struct_array = unsafe { import_borrowed_struct_array(row, &parsed.arrow_type)? };
    let batch = convert_struct_array(&parsed, &struct_array)?;
    drop(struct_array);
    Ok(batch)
}

/// Consumes an external Apache Arrow C [`ArrowArrayStream`], returning the decoded Goose
/// [`Schema`] and [`RowVector`] batches.
///
/// Ownership of `stream` is transferred to this function; its `release` callback is always
/// invoked before returning (even on error).
///
/// # Safety
/// `stream` must be a valid, non-null pointer to an initialized [`ArrowArrayStream`].
pub unsafe fn import_arrow_stream(
    stream: *mut ArrowArrayStream,
) -> exn::Result<(Schema, Vec<RowVector>), IoError> {
    // SAFETY: The caller transfers ownership under the C Stream contract.
    unsafe { import_arrow_stream_checked(stream, |_| Ok(())) }
}

/// Consumes an Arrow C Stream and checks each decoded batch before retaining it.
///
/// # Safety
/// The pointer and its callbacks must satisfy the same contract as [`import_arrow_stream`].
pub unsafe fn import_arrow_stream_checked(
    stream: *mut ArrowArrayStream,
    mut check: impl FnMut(&RowVector) -> exn::Result<(), IoError>,
) -> exn::Result<(Schema, Vec<RowVector>), IoError> {
    // SAFETY: The caller transfers exclusive ownership of `stream` under the C Stream contract.
    let mut reader = unsafe { ArrowStreamReader::take(stream)? };

    let parsed = {
        let mut c_schema = ArrowSchema::empty();
        let validated = reader.schema(&mut c_schema)?;
        parse_struct_schema(validated, false)?
    };
    let mut schema = parsed.goose.clone();

    let mut batches: Vec<RowVector> = Vec::new();
    loop {
        let batch = {
            let mut c_array = ArrowArray::empty();
            let Some(struct_array) = reader.next_batch(&mut c_array, &parsed.arrow_type)? else {
                break;
            };
            convert_struct_array(&parsed, &struct_array)?
        };
        if batch.schema.as_ref() != &schema {
            // A producer may supply a parent validity bitmap only in a later batch.
            schema = batch.schema.as_ref().clone();
            for previous in &mut batches {
                previous.schema = Arc::clone(&batch.schema);
            }
        }
        check(&batch)?;
        batches.push(batch);
    }

    Ok((schema, batches))
}
