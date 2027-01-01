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

//! Conversions from Arrow arrays and `RecordBatch`es into Goose vectors and binary `Variant`.

use std::sync::Arc;

use arrow_array::Array;
use arrow_array::ArrayRef;
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Date32Type;
use arrow_array::types::Date64Type;
use arrow_array::types::Decimal128Type;
use arrow_array::types::DurationMicrosecondType;
use arrow_array::types::DurationMillisecondType;
use arrow_array::types::DurationNanosecondType;
use arrow_array::types::DurationSecondType;
use arrow_array::types::Float16Type;
use arrow_array::types::Float32Type;
use arrow_array::types::Float64Type;
use arrow_array::types::Int8Type;
use arrow_array::types::Int16Type;
use arrow_array::types::Int32Type;
use arrow_array::types::Int64Type;
use arrow_array::types::Time32MillisecondType;
use arrow_array::types::Time32SecondType;
use arrow_array::types::Time64MicrosecondType;
use arrow_array::types::Time64NanosecondType;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::types::TimestampMillisecondType;
use arrow_array::types::TimestampNanosecondType;
use arrow_array::types::TimestampSecondType;
use arrow_array::types::UInt8Type;
use arrow_array::types::UInt16Type;
use arrow_array::types::UInt32Type;
use arrow_array::types::UInt64Type;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::TimeUnit;
use goose_ir::DataType;
use goose_ir::Schema;
use goose_ir::variant::VariantBuilder;
use goose_ir::variant::parse_json_into;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalScratchGuard;
use parquet::basic::LogicalType;

use crate::schema::checked_timestamp_millis;
use crate::schema::uuid_text;
use crate::variant::Child;
use crate::variant::Layout;
use crate::variant::binary_variant;

pub(crate) fn record_batch_to_row_vector(
    rb: &RecordBatch,
    schema: &Arc<Schema>,
    legacy: &[Option<Vector>],
    logical_roots: &[Option<LogicalLayout>],
    evolution: &[Option<&(Layout, Vec<usize>)>],
    offset: usize,
) -> exn::Result<RowVector, IoError> {
    let num_rows = rb.num_rows();
    let mut cols = Vec::with_capacity(schema.len());
    let mut arrow_idx = 0;
    for (idx, field) in schema.fields.iter().enumerate() {
        let vec = if let Some(Some(values)) = legacy.get(idx) {
            values.slice(offset, num_rows)
        } else {
            let arr = rb.column(arrow_idx);
            let uuid = logical_roots.get(arrow_idx).and_then(Option::as_ref);
            arrow_idx += 1;
            if let Some((layout, _)) = evolution[idx] {
                arrow_array_to_variant_selected(arr.as_ref(), false, uuid, Some(layout))?
            } else {
                // A text root maps to VARIANT only for a JSON annotation or a JSON
                // extension, so its strings are JSON documents, as in the scalar decoder.
                // Structured roots decode to lists, structs and maps, never strings.
                arrow_array_to_vector(arr, &field.data_type, true, uuid, true)?
            }
        };
        cols.push(vec);
    }
    RowVector::new_with_rows(Arc::clone(schema), cols, num_rows).map_err(IoError::from_vector)
}

fn arrow_nulls_to_bitmap(arr: &dyn Array) -> Option<Bitmap> {
    if arr.null_count() == 0 {
        return None;
    }
    let mut bm = MutableBitmap::with_capacity(arr.len());
    for i in 0..arr.len() {
        bm.push(arr.is_valid(i));
    }
    Some(bm.freeze())
}

pub fn ipc_array_to_vector(arr: &ArrayRef, dt: &DataType) -> exn::Result<Vector, IoError> {
    arrow_array_to_vector(arr, dt, *dt == DataType::Variant, None, true)
}

pub fn ffi_array_to_vector(arr: &ArrayRef, dt: &DataType) -> exn::Result<Vector, IoError> {
    arrow_array_to_vector(arr, dt, *dt == DataType::Variant, None, false)
}

fn arrow_primitive_to_vector(arr: &ArrayRef, dt: &DataType) -> exn::Result<Vector, IoError> {
    let len = arr.len();
    let nulls = arrow_nulls_to_bitmap(arr.as_ref());
    match dt {
        DataType::Boolean => {
            let b = arr
                .as_boolean_opt()
                .ok_or_else(|| IoError::data_corruption("Expected Arrow BooleanArray"))?;
            let mut vals = MutableBitmap::with_capacity(len);
            for i in 0..len {
                vals.push(b.is_valid(i) && b.value(i));
            }
            Ok(Vector::Flat(FlatVector::Boolean {
                values: vals.freeze(),
                nulls,
            }))
        }
        DataType::Int8 => {
            let source = arr
                .as_primitive_opt::<Int8Type>()
                .ok_or_else(|| IoError::data_corruption("Unexpected Arrow integer type"))?;
            Ok(Vector::Flat(FlatVector::Int8 {
                values: AlignedBuffer::from_slice(source.values()),
                nulls,
            }))
        }
        DataType::Int16 => {
            let source = arr
                .as_primitive_opt::<Int16Type>()
                .ok_or_else(|| IoError::data_corruption("Unexpected Arrow integer type"))?;
            Ok(Vector::Flat(FlatVector::Int16 {
                values: AlignedBuffer::from_slice(source.values()),
                nulls,
            }))
        }
        DataType::UInt8 => {
            let source = arr
                .as_primitive_opt::<UInt8Type>()
                .ok_or_else(|| IoError::data_corruption("Unexpected Arrow integer type"))?;
            Ok(Vector::Flat(FlatVector::UInt8 {
                values: AlignedBuffer::from_slice(source.values()),
                nulls,
            }))
        }
        DataType::UInt16 => {
            let source = arr
                .as_primitive_opt::<UInt16Type>()
                .ok_or_else(|| IoError::data_corruption("Unexpected Arrow integer type"))?;
            Ok(Vector::Flat(FlatVector::UInt16 {
                values: AlignedBuffer::from_slice(source.values()),
                nulls,
            }))
        }
        DataType::UInt32 => {
            let source = arr
                .as_primitive_opt::<UInt32Type>()
                .ok_or_else(|| IoError::data_corruption("Unexpected Arrow integer type"))?;
            Ok(Vector::Flat(FlatVector::UInt32 {
                values: AlignedBuffer::from_slice(source.values()),
                nulls,
            }))
        }
        DataType::UInt64 => {
            let source = arr
                .as_primitive_opt::<UInt64Type>()
                .ok_or_else(|| IoError::data_corruption("Unexpected Arrow integer type"))?;
            Ok(Vector::Flat(FlatVector::UInt64 {
                values: AlignedBuffer::from_slice(source.values()),
                nulls,
            }))
        }
        DataType::Int32 => {
            let values = match arr.data_type() {
                ArrowDataType::Int32 => {
                    AlignedBuffer::from_slice(arr.as_primitive::<Int32Type>().values())
                }
                ArrowDataType::Int16 => {
                    let a = arr.as_primitive::<Int16Type>();
                    let mut out = MutableBuffer::<i32>::with_capacity(len);
                    for i in 0..len {
                        out.push(if a.is_valid(i) {
                            i32::from(a.value(i))
                        } else {
                            0
                        });
                    }
                    out.freeze()
                }
                ArrowDataType::Int8 => {
                    let a = arr.as_primitive::<Int8Type>();
                    let mut out = MutableBuffer::<i32>::with_capacity(len);
                    for i in 0..len {
                        out.push(if a.is_valid(i) {
                            i32::from(a.value(i))
                        } else {
                            0
                        });
                    }
                    out.freeze()
                }
                other => {
                    return Err(exn::Exn::new(IoError::data_corruption(format!(
                        "Expected Int32-compatible Arrow array, got {other:?}"
                    ))));
                }
            };
            Ok(Vector::Flat(FlatVector::Int32 { values, nulls }))
        }
        DataType::Int64 => {
            let mut out = MutableBuffer::<i64>::with_capacity(len);
            for i in 0..len {
                let value = if arr.is_null(i) {
                    0
                } else if matches!(arr.data_type(), ArrowDataType::Int64) {
                    arr.as_primitive::<Int64Type>().value(i)
                } else {
                    arrow_time_micros(arr.as_ref(), i)?
                };
                out.push(value);
            }
            Ok(Vector::Flat(FlatVector::Int64 {
                values: out.freeze(),
                nulls,
            }))
        }
        DataType::Float32 => {
            let mut out = MutableBuffer::<f32>::with_capacity(len);
            match arr.data_type() {
                ArrowDataType::Float32 => {
                    out.extend_from_slice(arr.as_primitive::<Float32Type>().values().as_ref())
                }
                ArrowDataType::Float16 => {
                    for value in arr.as_primitive::<Float16Type>().values() {
                        out.push(value.to_f32());
                    }
                }
                _ => exn::bail!(IoError::data_corruption(
                    "Expected Arrow Float32 or Float16 column"
                )),
            }
            Ok(Vector::Flat(FlatVector::Float32 {
                values: out.freeze(),
                nulls,
            }))
        }
        DataType::Float64 => {
            let a = arr.as_primitive_opt::<Float64Type>().ok_or_else(|| {
                IoError::data_corruption(format!(
                    "Expected Float64 Arrow array, got {:?}",
                    arr.data_type()
                ))
            })?;
            Ok(Vector::Flat(FlatVector::Float64 {
                values: AlignedBuffer::from_slice(a.values()),
                nulls,
            }))
        }
        _ => unreachable!("non-primitive dispatched to arrow_primitive_to_vector"),
    }
}

fn arrow_temporal_or_decimal_to_vector(
    arr: &ArrayRef,
    dt: &DataType,
    decimal_overflow_is_corruption: bool,
) -> exn::Result<Vector, IoError> {
    let len = arr.len();
    let nulls = arrow_nulls_to_bitmap(arr.as_ref());
    match dt {
        DataType::Date32 => {
            if let Some(a) = arr.as_primitive_opt::<Date32Type>() {
                return Ok(Vector::Flat(FlatVector::Date32 {
                    values: AlignedBuffer::from_slice(a.values()),
                    nulls,
                }));
            }
            if let Some(a) = arr.as_primitive_opt::<Date64Type>() {
                let mut out = MutableBuffer::<i32>::with_capacity(len);
                for i in 0..len {
                    if a.is_valid(i) {
                        let days = i32::try_from(a.value(i).div_euclid(86_400_000))
                            .map_err(|_| IoError::overflow("Arrow date exceeds date range"))?;
                        out.push(days);
                    } else {
                        out.push(0);
                    }
                }
                return Ok(Vector::Flat(FlatVector::Date32 {
                    values: out.freeze(),
                    nulls,
                }));
            }
            Err(exn::Exn::new(IoError::data_corruption(format!(
                "Expected Date32 or Date64 Arrow array, got {:?}",
                arr.data_type()
            ))))
        }
        DataType::TimestampMicros => {
            let mut out = MutableBuffer::<i64>::with_capacity(len);
            for i in 0..len {
                out.push(if arr.is_null(i) {
                    0
                } else {
                    arrow_timestamp_micros(arr.as_ref(), i)?
                });
            }
            Ok(Vector::Flat(FlatVector::TimestampMicros {
                values: out.freeze(),
                nulls,
            }))
        }
        DataType::Decimal(p, s) => {
            let a = arr.as_primitive_opt::<Decimal128Type>().ok_or_else(|| {
                IoError::data_corruption(format!(
                    "Expected Decimal128 Arrow array, got {:?}",
                    arr.data_type()
                ))
            })?;
            if !matches!(arr.data_type(), ArrowDataType::Decimal128(_, scale) if scale == s) {
                return Err(exn::Exn::new(IoError::data_corruption(format!(
                    "Arrow Decimal128 type {:?} does not match expected Decimal({p}, {s})",
                    arr.data_type()
                ))));
            }
            let mut out = MutableBuffer::<i128>::with_capacity(len);
            for i in 0..len {
                if a.is_valid(i) {
                    let v = a.value(i);
                    goose_ir::decimal::checked(v, *p, *s).map_err(|err| {
                        if decimal_overflow_is_corruption {
                            IoError::data_corruption(err.to_string())
                        } else {
                            IoError::from(err)
                        }
                    })?;
                    out.push(v);
                } else {
                    out.push(0);
                }
            }
            Ok(Vector::Flat(FlatVector::Decimal128 {
                values: out.freeze(),
                precision: *p,
                scale: *s,
                nulls,
            }))
        }
        _ => unreachable!("non-temporal/decimal dispatched to arrow_temporal_or_decimal_to_vector"),
    }
}

fn arrow_bytes_to_vector(
    arr: &ArrayRef,
    dt: &DataType,
    uuid: Option<&LogicalLayout>,
) -> exn::Result<Vector, IoError> {
    let len = arr.len();
    match dt {
        DataType::Binary => {
            let mut out = BinaryViewBuilder::with_capacity(len);
            for row in 0..len {
                if arr.is_null(row) {
                    out.append_null();
                    continue;
                }
                let value = match arr.data_type() {
                    ArrowDataType::BinaryView => arr.as_binary_view().value(row),
                    ArrowDataType::Binary => arr.as_binary::<i32>().value(row),
                    ArrowDataType::LargeBinary => arr.as_binary::<i64>().value(row),
                    ArrowDataType::FixedSizeBinary(_) => arr.as_fixed_size_binary().value(row),
                    _ => exn::bail!(IoError::data_corruption("Expected Arrow binary column")),
                };
                out.try_append(value).map_err(crate::from_vector)?;
            }
            Ok(Vector::Flat(out.finish()))
        }
        DataType::Utf8 => {
            let mut b = StringViewBuilder::with_capacity(len);
            match arr.data_type() {
                ArrowDataType::Utf8View => {
                    for value in arr.as_string_view().iter() {
                        if let Some(v) = value {
                            b.try_append_str(v).map_err(crate::from_vector)?;
                        } else {
                            b.append_null();
                        }
                    }
                }
                ArrowDataType::Utf8 => {
                    let a = arr.as_string::<i32>();
                    for i in 0..len {
                        if a.is_valid(i) {
                            b.try_append_str(a.value(i)).map_err(crate::from_vector)?;
                        } else {
                            b.append_null();
                        }
                    }
                }
                ArrowDataType::LargeUtf8 => {
                    let a = arr.as_string::<i64>();
                    for i in 0..len {
                        if a.is_valid(i) {
                            b.try_append_str(a.value(i)).map_err(crate::from_vector)?;
                        } else {
                            b.append_null();
                        }
                    }
                }
                ArrowDataType::FixedSizeBinary(16) if matches!(uuid, Some(LogicalLayout::Uuid)) => {
                    let a = arr.as_fixed_size_binary();
                    for i in 0..len {
                        if a.is_valid(i) {
                            let uuid = uuid_text(a.value(i))?;
                            b.try_append_str(std::str::from_utf8(&uuid).expect("hex is ASCII"))
                                .map_err(crate::from_vector)?;
                        } else {
                            b.append_null();
                        }
                    }
                }
                other => {
                    return Err(exn::Exn::new(IoError::data_corruption(format!(
                        "Expected Utf8 Arrow array, got {other:?}"
                    ))));
                }
            }
            Ok(Vector::Flat(b.finish()))
        }
        _ => unreachable!("non-bytes dispatched to arrow_bytes_to_vector"),
    }
}

fn arrow_dictionary_to_vector(
    arr: &ArrayRef,
    dt: &DataType,
    parse_json_strings: bool,
    uuid: Option<&LogicalLayout>,
    decimal_overflow_is_corruption: bool,
) -> exn::Result<Vector, IoError> {
    let ArrowDataType::Dictionary(key_dt, _) = arr.data_type() else {
        unreachable!("non-dictionary dispatched to arrow_dictionary_to_vector");
    };
    macro_rules! decode_dict {
        ($key_ty:ty) => {{
            let dict = arr.as_dictionary::<$key_ty>();
            let values_arr = dict.values();
            let count = values_arr.len();
            let values = arrow_array_to_vector(
                values_arr,
                dt,
                parse_json_strings,
                uuid,
                decimal_overflow_is_corruption,
            )?;
            let nulls = arrow_nulls_to_bitmap(arr.as_ref());
            if count == 0 {
                return Ok(Vector::new_null(values.data_type(), arr.len()));
            }
            let keys = dict.keys();
            let mut codes = MutableBuffer::<u32>::with_capacity(keys.len());
            for i in 0..keys.len() {
                if keys.is_null(i) {
                    codes.push(0);
                    continue;
                }
                let idx = u32::try_from(keys.value(i))
                    .ok()
                    .filter(|&k| (k as usize) < count)
                    .ok_or_else(|| {
                        IoError::data_corruption("Arrow dictionary index out of bounds")
                    })?;
                codes.push(idx);
            }
            Vector::from_dictionary(codes.freeze(), values, nulls).map_err(crate::from_vector)
        }};
    }
    match key_dt.as_ref() {
        ArrowDataType::Int8 => decode_dict!(Int8Type),
        ArrowDataType::Int16 => decode_dict!(Int16Type),
        ArrowDataType::Int32 => decode_dict!(Int32Type),
        ArrowDataType::Int64 => decode_dict!(Int64Type),
        ArrowDataType::UInt8 => decode_dict!(UInt8Type),
        ArrowDataType::UInt16 => decode_dict!(UInt16Type),
        ArrowDataType::UInt32 => decode_dict!(UInt32Type),
        ArrowDataType::UInt64 => decode_dict!(UInt64Type),
        other => Err(exn::Exn::new(IoError::data_corruption(format!(
            "Unsupported Arrow dictionary index type: {other:?}"
        )))),
    }
}

fn arrow_dictionary_value_row(
    arr: &dyn Array,
    row: usize,
) -> exn::Result<(&dyn Array, usize), IoError> {
    let ArrowDataType::Dictionary(key_dt, _) = arr.data_type() else {
        unreachable!("non-dictionary dispatched to arrow_dictionary_value_row");
    };
    macro_rules! resolve_dict {
        ($key_ty:ty) => {{
            let dict = arr.as_dictionary::<$key_ty>();
            let values = dict.values().as_ref();
            let idx = usize::try_from(dict.keys().value(row))
                .ok()
                .filter(|&k| k < values.len())
                .ok_or_else(|| IoError::data_corruption("Arrow dictionary index out of bounds"))?;
            Ok((values, idx))
        }};
    }
    match key_dt.as_ref() {
        ArrowDataType::Int8 => resolve_dict!(Int8Type),
        ArrowDataType::Int16 => resolve_dict!(Int16Type),
        ArrowDataType::Int32 => resolve_dict!(Int32Type),
        ArrowDataType::Int64 => resolve_dict!(Int64Type),
        ArrowDataType::UInt8 => resolve_dict!(UInt8Type),
        ArrowDataType::UInt16 => resolve_dict!(UInt16Type),
        ArrowDataType::UInt32 => resolve_dict!(UInt32Type),
        ArrowDataType::UInt64 => resolve_dict!(UInt64Type),
        other => Err(exn::Exn::new(IoError::data_corruption(format!(
            "Unsupported Arrow dictionary index type: {other:?}"
        )))),
    }
}

fn arrow_array_to_vector(
    arr: &ArrayRef,
    dt: &DataType,
    parse_json_strings: bool,
    uuid: Option<&LogicalLayout>,
    decimal_overflow_is_corruption: bool,
) -> exn::Result<Vector, IoError> {
    if matches!(arr.data_type(), ArrowDataType::Dictionary(_, _)) {
        return arrow_dictionary_to_vector(
            arr,
            dt,
            parse_json_strings,
            uuid,
            decimal_overflow_is_corruption,
        );
    }
    match dt {
        DataType::Variant => arrow_array_to_variant(arr.as_ref(), parse_json_strings, uuid),
        DataType::Null => Ok(Vector::new_null(DataType::Null, arr.len())),
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float32
        | DataType::Float64 => arrow_primitive_to_vector(arr, dt),
        DataType::Date32 | DataType::TimestampMicros | DataType::Decimal(_, _) => {
            arrow_temporal_or_decimal_to_vector(arr, dt, decimal_overflow_is_corruption)
        }
        DataType::Binary | DataType::Utf8 => arrow_bytes_to_vector(arr, dt, uuid),
        _ => exn::bail!(IoError::data_corruption(format!(
            "Unsupported Parquet target DataType: {dt:?}"
        ))),
    }
}

fn arrow_array_to_variant(
    arr: &dyn Array,
    parse_json_strings: bool,
    uuid: Option<&LogicalLayout>,
) -> exn::Result<Vector, IoError> {
    arrow_array_to_variant_selected(arr, parse_json_strings, uuid, None)
}

fn arrow_array_to_variant_selected(
    arr: &dyn Array,
    parse_json_strings: bool,
    uuid: Option<&LogicalLayout>,
    layout: Option<&Layout>,
) -> exn::Result<Vector, IoError> {
    let len = arr.len();
    let mut out = VariantVectorBuilder::with_capacity(len);
    let mut vb = VariantBuilder::new();
    for row in 0..len {
        if arr.is_null(row) {
            out.append_null();
            continue;
        }
        vb.clear();
        if parse_json_strings {
            let json = match arr.data_type() {
                ArrowDataType::Utf8 => Some(arr.as_string::<i32>().value(row)),
                ArrowDataType::LargeUtf8 => Some(arr.as_string::<i64>().value(row)),
                ArrowDataType::Utf8View => Some(arr.as_string_view().value(row)),
                _ => None,
            };
            if let Some(json) = json {
                parse_json_into(json, &mut vb).map_err(|e| {
                    IoError::data_corruption(format!("Invalid JSON in Parquet VARIANT: {e}"))
                })?;
                out.try_append_builder(&mut vb)
                    .map_err(crate::from_vector)?;
                continue;
            }
        }
        encode_selected_row(arr, row, &mut vb, uuid, layout)?;
        out.try_append_builder(&mut vb)
            .map_err(crate::from_vector)?;
    }
    Ok(Vector::Flat(out.finish()))
}

fn arrow_time_micros(arr: &dyn Array, row: usize) -> exn::Result<i64, IoError> {
    match arr.data_type() {
        ArrowDataType::Time32(TimeUnit::Second) => crate::schema::checked_time_secs(i64::from(
            arr.as_primitive::<Time32SecondType>().value(row),
        )),
        ArrowDataType::Time32(TimeUnit::Millisecond) => crate::schema::checked_time_millis(
            i64::from(arr.as_primitive::<Time32MillisecondType>().value(row)),
        ),
        ArrowDataType::Time64(TimeUnit::Microsecond) => crate::schema::checked_time_micros(
            arr.as_primitive::<Time64MicrosecondType>().value(row),
        ),
        ArrowDataType::Time64(TimeUnit::Nanosecond) => {
            crate::schema::checked_time_nanos(arr.as_primitive::<Time64NanosecondType>().value(row))
        }
        ArrowDataType::Duration(TimeUnit::Second) => arr
            .as_primitive::<DurationSecondType>()
            .value(row)
            .checked_mul(1_000_000)
            .ok_or_else(|| IoError::overflow("Arrow duration exceeds microsecond range").into()),
        ArrowDataType::Duration(TimeUnit::Millisecond) => arr
            .as_primitive::<DurationMillisecondType>()
            .value(row)
            .checked_mul(1_000)
            .ok_or_else(|| IoError::overflow("Arrow duration exceeds microsecond range").into()),
        ArrowDataType::Duration(TimeUnit::Microsecond) => {
            Ok(arr.as_primitive::<DurationMicrosecondType>().value(row))
        }
        ArrowDataType::Duration(TimeUnit::Nanosecond) => Ok(arr
            .as_primitive::<DurationNanosecondType>()
            .value(row)
            .div_euclid(1_000)),
        _ => exn::bail!(IoError::data_corruption("Expected Arrow time column")),
    }
}

fn arrow_timestamp_micros(arr: &dyn Array, row: usize) -> exn::Result<i64, IoError> {
    Ok(match arr.data_type() {
        ArrowDataType::Timestamp(TimeUnit::Second, _) => arr
            .as_primitive::<TimestampSecondType>()
            .value(row)
            .checked_mul(1_000_000)
            .ok_or_else(|| {
                IoError::overflow("Arrow timestamp in seconds exceeds microsecond range")
            })?,
        ArrowDataType::Timestamp(TimeUnit::Millisecond, _) => {
            checked_timestamp_millis(arr.as_primitive::<TimestampMillisecondType>().value(row))?
        }
        ArrowDataType::Timestamp(TimeUnit::Microsecond, _) => {
            arr.as_primitive::<TimestampMicrosecondType>().value(row)
        }
        ArrowDataType::Timestamp(TimeUnit::Nanosecond, _) => arr
            .as_primitive::<TimestampNanosecondType>()
            .value(row)
            .div_euclid(1_000),
        _ => exn::bail!(IoError::data_corruption("Expected Arrow timestamp column")),
    })
}

/// Align physical annotations with the projected Arrow tree. In particular, an
/// ordinary struct can have the same field names and storage as a VARIANT.
pub(crate) enum LogicalLayout {
    Uuid,
    Json,
    VariantMetadata,
    Variant(Vec<Option<LogicalLayout>>),
    Struct(Vec<Option<LogicalLayout>>),
    Element(Box<LogicalLayout>),
}

impl LogicalLayout {
    pub(crate) fn project(
        fields: &arrow_schema::Fields,
        leaves: &[Option<&LogicalType>],
    ) -> exn::Result<Vec<Option<Self>>, IoError> {
        if !leaves.iter().any(|ty| {
            matches!(
                ty,
                Some(LogicalType::Uuid | LogicalType::Variant(_) | LogicalType::Json)
            )
        }) {
            return Ok(Vec::new());
        }
        let mut leaves = leaves.iter().copied();
        let roots = fields
            .iter()
            .map(|field| Self::project_type(field.data_type(), &mut leaves))
            .collect::<exn::Result<Vec<_>, IoError>>()?;
        if leaves.next().is_some() {
            exn::bail!(IoError::data_corruption(
                "Arrow projection does not match Parquet leaf columns"
            ));
        }
        Ok(roots)
    }

    fn project_type<'a>(
        data_type: &ArrowDataType,
        leaves: &mut impl Iterator<Item = Option<&'a LogicalType>>,
    ) -> exn::Result<Option<Self>, IoError> {
        Ok(match data_type {
            ArrowDataType::Struct(fields) => {
                let children = fields
                    .iter()
                    .map(|field| Self::project_type(field.data_type(), leaves))
                    .collect::<exn::Result<Vec<_>, IoError>>()?;
                if children
                    .iter()
                    .any(|child| matches!(child, Some(Self::VariantMetadata)))
                    && fields
                        .iter()
                        .any(|field| matches!(field.name().as_str(), "value" | "typed_value"))
                {
                    Some(Self::Variant(children))
                } else {
                    children
                        .iter()
                        .any(Option::is_some)
                        .then_some(Self::Struct(children))
                }
            }
            ArrowDataType::List(field)
            | ArrowDataType::LargeList(field)
            | ArrowDataType::FixedSizeList(field, _)
            | ArrowDataType::Map(field, _) => Self::project_type(field.data_type(), leaves)?
                .map(|element| Self::Element(Box::new(element))),
            _ => match leaves.next() {
                Some(Some(LogicalType::Uuid))
                    if *data_type == ArrowDataType::FixedSizeBinary(16) =>
                {
                    Some(Self::Uuid)
                }
                Some(Some(LogicalType::Uuid)) => exn::bail!(IoError::data_corruption(
                    "Expected fixed-size Arrow binary storage for Parquet UUID"
                )),
                Some(Some(LogicalType::Variant(_))) => Some(Self::VariantMetadata),
                Some(Some(LogicalType::Json)) => Some(Self::Json),
                Some(_) => None,
                None => exn::bail!(IoError::data_corruption(
                    "Arrow projection does not match Parquet leaf columns"
                )),
            },
        })
    }

    pub(crate) fn child(layout: Option<&Self>, index: usize) -> Option<&Self> {
        match layout? {
            Self::Struct(children) | Self::Variant(children) => children.get(index)?.as_ref(),
            Self::Element(element) if index == 0 => Some(element.as_ref()),
            _ => None,
        }
    }
}

pub(crate) fn encode_arrow_row(
    arr: &dyn Array,
    row: usize,
    vb: &mut VariantBuilder,
    uuid: Option<&LogicalLayout>,
) -> exn::Result<(), IoError> {
    encode_selected_row(arr, row, vb, uuid, None)
}

fn encode_primitive_or_temporal_row(
    arr: &dyn Array,
    row: usize,
    vb: &mut VariantBuilder,
) -> exn::Result<(), IoError> {
    match arr.data_type() {
        ArrowDataType::Null => vb.add_json_null(),
        ArrowDataType::Boolean => vb.add_bool(arr.as_boolean().value(row)),
        ArrowDataType::Int8 => vb.add_i64(i64::from(arr.as_primitive::<Int8Type>().value(row))),
        ArrowDataType::Int16 => vb.add_i64(i64::from(arr.as_primitive::<Int16Type>().value(row))),
        ArrowDataType::Int32 => vb.add_i64(i64::from(arr.as_primitive::<Int32Type>().value(row))),
        ArrowDataType::Int64 => vb.add_i64(arr.as_primitive::<Int64Type>().value(row)),
        ArrowDataType::UInt8 => vb.add_u64(u64::from(arr.as_primitive::<UInt8Type>().value(row))),
        ArrowDataType::UInt16 => vb.add_u64(u64::from(arr.as_primitive::<UInt16Type>().value(row))),
        ArrowDataType::UInt32 => vb.add_u64(u64::from(arr.as_primitive::<UInt32Type>().value(row))),
        ArrowDataType::UInt64 => vb.add_u64(arr.as_primitive::<UInt64Type>().value(row)),
        ArrowDataType::Float16 => vb.add_f32(arr.as_primitive::<Float16Type>().value(row).to_f32()),
        ArrowDataType::Float32 => vb.add_f32(arr.as_primitive::<Float32Type>().value(row)),
        ArrowDataType::Float64 => vb.add_f64(arr.as_primitive::<Float64Type>().value(row)),
        ArrowDataType::Decimal128(precision, scale) => {
            let a = arr.as_primitive_opt::<Decimal128Type>().ok_or_else(|| {
                IoError::data_corruption("Expected Decimal128 Arrow array for variant value")
            })?;
            let v = a.value(row);
            goose_ir::decimal::checked(v, *precision, *scale)
                .map_err(|e| IoError::data_corruption(e.to_string()))?;
            vb.add_decimal128(v, *scale);
        }
        ArrowDataType::Date32 => vb.add_date32(arr.as_primitive::<Date32Type>().value(row)),
        ArrowDataType::Date64 => {
            let days = i32::try_from(
                arr.as_primitive::<Date64Type>()
                    .value(row)
                    .div_euclid(86_400_000),
            )
            .map_err(|_| IoError::overflow("Arrow date exceeds date range"))?;
            vb.add_date32(days);
        }
        ArrowDataType::Timestamp(_, _) => {
            vb.add_timestamp_micros(arrow_timestamp_micros(arr, row)?)
        }
        ArrowDataType::Time32(_) | ArrowDataType::Time64(_) | ArrowDataType::Duration(_) => {
            vb.add_i64(arrow_time_micros(arr, row)?)
        }
        _ => unreachable!("non-primitive dispatched to encode_primitive_or_temporal_row"),
    }
    Ok(())
}

fn encode_bytes_row(
    arr: &dyn Array,
    row: usize,
    vb: &mut VariantBuilder,
    uuid: Option<&LogicalLayout>,
) -> exn::Result<(), IoError> {
    match arr.data_type() {
        ArrowDataType::Utf8View => vb
            .add_string(arr.as_string_view().value(row))
            .map_err(IoError::from)?,
        ArrowDataType::BinaryView => vb
            .add_binary(arr.as_binary_view().value(row))
            .map_err(IoError::from)?,
        ArrowDataType::Utf8 if matches!(uuid, Some(LogicalLayout::Json)) => {
            let v =
                goose_ir::variant::parse_json(arr.as_string::<i32>().value(row)).map_err(|e| {
                    IoError::data_corruption(format!("Invalid nested Parquet JSON: {e}"))
                })?;
            vb.add_value(v.as_ref()).map_err(IoError::from)?;
        }
        ArrowDataType::Utf8 => vb
            .add_string(arr.as_string::<i32>().value(row))
            .map_err(IoError::from)?,
        ArrowDataType::LargeUtf8 => vb
            .add_string(arr.as_string::<i64>().value(row))
            .map_err(IoError::from)?,
        ArrowDataType::Binary => vb
            .add_binary(arr.as_binary::<i32>().value(row))
            .map_err(IoError::from)?,
        ArrowDataType::LargeBinary => vb
            .add_binary(arr.as_binary::<i64>().value(row))
            .map_err(IoError::from)?,
        ArrowDataType::FixedSizeBinary(16) if matches!(uuid, Some(LogicalLayout::Uuid)) => {
            let uuid = uuid_text(arr.as_fixed_size_binary().value(row))?;
            vb.add_string(std::str::from_utf8(&uuid).expect("hex is ASCII"))
                .map_err(IoError::from)?;
        }
        ArrowDataType::FixedSizeBinary(_) => vb
            .add_binary(arr.as_fixed_size_binary().value(row))
            .map_err(IoError::from)?,
        _ => unreachable!("non-bytes dispatched to encode_bytes_row"),
    }
    Ok(())
}

fn encode_struct_row(
    arr: &dyn Array,
    fields: &arrow_schema::Fields,
    row: usize,
    vb: &mut VariantBuilder,
    uuid: Option<&LogicalLayout>,
    layout: Option<&Layout>,
) -> exn::Result<(), IoError> {
    let sa = arr
        .as_struct_opt()
        .ok_or_else(|| IoError::data_corruption("Expected Arrow StructArray"))?;
    if matches!(uuid, Some(LogicalLayout::Variant(_))) {
        return binary_variant::decode_row(sa, row, vb, uuid);
    }
    vb.begin_object();
    if let Some(Layout::Struct(children)) = layout {
        for (name, choice) in children {
            vb.add_string(name).map_err(IoError::from)?;
            match choice {
                Child::Present(index, nested) => encode_selected_row(
                    sa.column(*index).as_ref(),
                    row,
                    vb,
                    LogicalLayout::child(uuid, *index),
                    Some(nested),
                )?,
                Child::Missing(value) => vb.add_value(value.as_ref()).map_err(IoError::from)?,
            }
        }
    } else {
        for (index, (field, col)) in fields.iter().zip(sa.columns()).enumerate() {
            vb.add_string(field.name()).map_err(IoError::from)?;
            encode_arrow_row(col.as_ref(), row, vb, LogicalLayout::child(uuid, index))?;
        }
    }
    vb.end_object().map_err(IoError::from)?;
    Ok(())
}

fn encode_list_range(
    values: &dyn Array,
    range: std::ops::Range<usize>,
    vb: &mut VariantBuilder,
    uuid: Option<&LogicalLayout>,
    layout: Option<&Layout>,
) -> exn::Result<(), IoError> {
    let child_uuid = LogicalLayout::child(uuid, 0);
    let elem_layout = layout.and_then(Layout::element);
    vb.begin_array();
    for i in range {
        encode_selected_row(values, i, vb, child_uuid, elem_layout)?;
    }
    vb.end_array().map_err(IoError::from)?;
    Ok(())
}

fn encode_map_row(
    arr: &dyn Array,
    row: usize,
    vb: &mut VariantBuilder,
    uuid: Option<&LogicalLayout>,
    layout: Option<&Layout>,
) -> exn::Result<(), IoError> {
    let ma = arr
        .as_map_opt()
        .ok_or_else(|| IoError::data_corruption("Expected Arrow MapArray"))?;
    let keys = ma.keys();
    let vals = ma.values();
    let offsets = ma.value_offsets();
    let start = offsets[row] as usize;
    let end = offsets[row + 1] as usize;
    let entries = LogicalLayout::child(uuid, 0);
    let key_uuid = LogicalLayout::child(entries, 0);
    let value_uuid = LogicalLayout::child(entries, 1);
    vb.begin_object();
    let mut key_scratch = EvalScratchGuard::default();
    for i in start..end {
        let key_str = arrow_map_key_to_string(keys.as_ref(), i, key_uuid, &mut key_scratch)?;
        vb.add_string(&key_str).map_err(IoError::from)?;
        drop(key_str);
        key_scratch.try_resize(0).map_err(crate::from_vector)?;
        encode_selected_row(
            vals.as_ref(),
            i,
            vb,
            value_uuid,
            layout.and_then(Layout::element),
        )?;
    }
    vb.end_object().map_err(IoError::from)?;
    Ok(())
}

fn encode_selected_row(
    arr: &dyn Array,
    row: usize,
    vb: &mut VariantBuilder,
    uuid: Option<&LogicalLayout>,
    layout: Option<&Layout>,
) -> exn::Result<(), IoError> {
    if arr.is_null(row) {
        vb.add_json_null();
        return Ok(());
    }
    match arr.data_type() {
        ArrowDataType::Null
        | ArrowDataType::Boolean
        | ArrowDataType::Int8
        | ArrowDataType::Int16
        | ArrowDataType::Int32
        | ArrowDataType::Int64
        | ArrowDataType::UInt8
        | ArrowDataType::UInt16
        | ArrowDataType::UInt32
        | ArrowDataType::UInt64
        | ArrowDataType::Float16
        | ArrowDataType::Float32
        | ArrowDataType::Float64
        | ArrowDataType::Decimal128(_, _)
        | ArrowDataType::Date32
        | ArrowDataType::Date64
        | ArrowDataType::Timestamp(_, _)
        | ArrowDataType::Time32(_)
        | ArrowDataType::Time64(_)
        | ArrowDataType::Duration(_) => encode_primitive_or_temporal_row(arr, row, vb),
        ArrowDataType::Dictionary(_, _) => {
            let (values, idx) = arrow_dictionary_value_row(arr, row)?;
            encode_selected_row(values, idx, vb, uuid, layout)
        }
        ArrowDataType::Utf8View
        | ArrowDataType::BinaryView
        | ArrowDataType::Utf8
        | ArrowDataType::LargeUtf8
        | ArrowDataType::Binary
        | ArrowDataType::LargeBinary
        | ArrowDataType::FixedSizeBinary(_) => encode_bytes_row(arr, row, vb, uuid),
        ArrowDataType::Struct(fields) => encode_struct_row(arr, fields, row, vb, uuid, layout),
        ArrowDataType::List(_) => {
            let la = arr
                .as_list_opt::<i32>()
                .ok_or_else(|| IoError::data_corruption("Expected Arrow ListArray"))?;
            let offsets = la.value_offsets();
            encode_list_range(
                la.values().as_ref(),
                offsets[row] as usize..offsets[row + 1] as usize,
                vb,
                uuid,
                layout,
            )
        }
        ArrowDataType::LargeList(_) => {
            let la = arr
                .as_list_opt::<i64>()
                .ok_or_else(|| IoError::data_corruption("Expected Arrow LargeListArray"))?;
            let offsets = la.value_offsets();
            encode_list_range(
                la.values().as_ref(),
                offsets[row] as usize..offsets[row + 1] as usize,
                vb,
                uuid,
                layout,
            )
        }
        ArrowDataType::FixedSizeList(_, size) => {
            let la = arr
                .as_fixed_size_list_opt()
                .ok_or_else(|| IoError::data_corruption("Expected Arrow FixedSizeListArray"))?;
            let start = la.value_offset_at(row);
            encode_list_range(
                la.values().as_ref(),
                start..start + (*size as usize),
                vb,
                uuid,
                layout,
            )
        }
        ArrowDataType::Map(_, _) => encode_map_row(arr, row, vb, uuid, layout),
        other => Err(exn::Exn::new(IoError::data_corruption(format!(
            "Unsupported Arrow type in nested Parquet Variant decoding: {other:?}"
        )))),
    }
}

/// Bare lowercase hex, the text of binary values in Variant JSON. Nested column writes decode a
/// binary map key from exactly this form, so a key survives a round trip for any bytes.
fn hex_key(bytes: &[u8], scratch: &mut EvalScratchGuard) -> exn::Result<String, IoError> {
    use std::fmt::Write as _;
    let cap = bytes
        .len()
        .checked_mul(2)
        .ok_or_else(|| IoError::data_corruption("Parquet binary MAP key exceeds size limit"))?;
    scratch.try_reserve_total(cap).map_err(crate::from_vector)?;
    let mut out = String::with_capacity(cap);
    for byte in bytes {
        write!(out, "{byte:02x}").expect("write to String");
    }
    Ok(out)
}

pub(crate) fn arrow_map_key_to_string(
    keys: &dyn Array,
    row: usize,
    uuid: Option<&LogicalLayout>,
    scratch: &mut EvalScratchGuard,
) -> exn::Result<String, IoError> {
    if keys.is_null(row) {
        exn::bail!(IoError::data_corruption("Parquet MAP key cannot be NULL"));
    }
    Ok(match keys.data_type() {
        ArrowDataType::Date32 => {
            goose_ir::format_date32(keys.as_primitive::<Date32Type>().value(row))
        }
        ArrowDataType::Date64 => {
            let days = i32::try_from(
                keys.as_primitive::<Date64Type>()
                    .value(row)
                    .div_euclid(86_400_000),
            )
            .map_err(|_| IoError::overflow("Arrow date exceeds date range"))?;
            goose_ir::format_date32(days)
        }
        ArrowDataType::Dictionary(_, _) => {
            let (values, idx) = arrow_dictionary_value_row(keys, row)?;
            arrow_map_key_to_string(values, idx, uuid, scratch)?
        }
        ArrowDataType::Utf8View => keys.as_string_view().value(row).to_string(),
        ArrowDataType::Utf8 => keys.as_string::<i32>().value(row).to_string(),
        ArrowDataType::LargeUtf8 => keys.as_string::<i64>().value(row).to_string(),
        ArrowDataType::Int32 => keys.as_primitive::<Int32Type>().value(row).to_string(),
        ArrowDataType::Int64 => keys.as_primitive::<Int64Type>().value(row).to_string(),
        ArrowDataType::Int16 => keys.as_primitive::<Int16Type>().value(row).to_string(),
        ArrowDataType::Int8 => keys.as_primitive::<Int8Type>().value(row).to_string(),
        ArrowDataType::UInt8 => keys.as_primitive::<UInt8Type>().value(row).to_string(),
        ArrowDataType::UInt16 => keys.as_primitive::<UInt16Type>().value(row).to_string(),
        ArrowDataType::Float16 => keys.as_primitive::<Float16Type>().value(row).to_string(),
        ArrowDataType::Float32 => keys.as_primitive::<Float32Type>().value(row).to_string(),
        ArrowDataType::Float64 => keys.as_primitive::<Float64Type>().value(row).to_string(),
        ArrowDataType::Decimal128(precision, scale) => {
            let a = keys.as_primitive_opt::<Decimal128Type>().ok_or_else(|| {
                IoError::data_corruption("Expected Decimal128 Arrow array for MAP key")
            })?;
            let v = a.value(row);
            goose_ir::decimal::checked(v, *precision, *scale)
                .map_err(|e| IoError::data_corruption(e.to_string()))?;
            goose_ir::decimal::format(v, *scale)
        }
        ArrowDataType::UInt32 => keys.as_primitive::<UInt32Type>().value(row).to_string(),
        ArrowDataType::UInt64 => keys.as_primitive::<UInt64Type>().value(row).to_string(),
        ArrowDataType::Boolean => keys.as_boolean().value(row).to_string(),
        ArrowDataType::FixedSizeBinary(16) if matches!(uuid, Some(LogicalLayout::Uuid)) => {
            let uuid = uuid_text(keys.as_fixed_size_binary().value(row))?;
            String::from_utf8(uuid.to_vec()).expect("hex is ASCII")
        }
        ArrowDataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let ns = keys.as_primitive::<TimestampNanosecondType>().value(row);
            if ns.rem_euclid(1_000) != 0 {
                exn::bail!(IoError::data_corruption(
                    "Sub-microsecond nanosecond timestamp MAP key cannot be represented without truncation"
                ));
            }
            goose_ir::format_timestamp_micros(ns.div_euclid(1_000))
        }
        ArrowDataType::Timestamp(_, _) => {
            goose_ir::format_timestamp_micros(arrow_timestamp_micros(keys, row)?)
        }
        // TIME values are microseconds since midnight everywhere, so a key has the same digits.
        ArrowDataType::Time64(TimeUnit::Nanosecond) => {
            let ns = keys.as_primitive::<Time64NanosecondType>().value(row);
            if ns.rem_euclid(1_000) != 0 {
                exn::bail!(IoError::data_corruption(
                    "Sub-microsecond nanosecond time MAP key cannot be represented without truncation"
                ));
            }
            crate::schema::checked_time_nanos(ns)?.to_string()
        }
        ArrowDataType::Time32(_) | ArrowDataType::Time64(_) => {
            arrow_time_micros(keys, row)?.to_string()
        }
        ArrowDataType::Binary => hex_key(keys.as_binary::<i32>().value(row), scratch)?,
        ArrowDataType::LargeBinary => hex_key(keys.as_binary::<i64>().value(row), scratch)?,
        ArrowDataType::BinaryView => hex_key(keys.as_binary_view().value(row), scratch)?,
        ArrowDataType::FixedSizeBinary(_) => {
            hex_key(keys.as_fixed_size_binary().value(row), scratch)?
        }
        other => {
            return Err(exn::Exn::new(IoError::data_corruption(format!(
                "Unsupported Parquet MAP key type {other:?}"
            ))));
        }
    })
}
