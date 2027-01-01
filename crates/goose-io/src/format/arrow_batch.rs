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

//! Shared typed Arrow output for IPC and Parquet.

use std::borrow::Cow;
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::BinaryArray;
use arrow_array::BooleanArray;
use arrow_array::Date32Array;
use arrow_array::Decimal128Array;
use arrow_array::FixedSizeBinaryArray;
use arrow_array::Float32Array;
use arrow_array::Float64Array;
use arrow_array::Int8Array;
use arrow_array::Int16Array;
use arrow_array::Int32Array;
use arrow_array::Int64Array;
use arrow_array::LargeBinaryArray;
use arrow_array::LargeStringArray;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_array::Time64MicrosecondArray;
use arrow_array::TimestampMicrosecondArray;
use arrow_array::TimestampNanosecondArray;
use arrow_array::UInt8Array;
use arrow_array::UInt16Array;
use arrow_array::UInt32Array;
use arrow_array::UInt64Array;
use arrow_buffer::ArrowNativeType;
use arrow_buffer::BooleanBuffer;
use arrow_buffer::Buffer;
use arrow_buffer::NullBuffer;
use arrow_buffer::OffsetBuffer;
use arrow_buffer::ScalarBuffer;
use arrow_buffer::ToByteSlice;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::Schema as ArrowSchema;
use arrow_schema::TimeUnit;
use goose_ir::DataType;
use goose_ir::ErrorCode;
pub(crate) use goose_parquet::variant::ipc_array_to_vector;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::RowVector;

use crate::IoError;

const NANOS_PER_MICRO: i64 = 1_000;

/// Parses the hyphenated form of a UUID in either case.
pub fn parse_uuid(text: &str) -> Option<[u8; 16]> {
    let text = text.as_bytes();
    if text.len() != 36 {
        return None;
    }
    let mut out = [0u8; 16];
    let mut digits = 0;
    for (index, &byte) in text.iter().enumerate() {
        if matches!(index, 8 | 13 | 18 | 23) {
            if byte != b'-' {
                return None;
            }
            continue;
        }
        let digit = char::from(byte).to_digit(16)? as u8;
        out[digits / 2] = (out[digits / 2] << 4) | digit;
        digits += 1;
    }
    Some(out)
}

pub fn micros_to_nanos(micros: i64) -> Option<i64> {
    micros.checked_mul(NANOS_PER_MICRO)
}

fn arrow_type(data_type: &DataType) -> ArrowDataType {
    match *data_type {
        DataType::Boolean => ArrowDataType::Boolean,
        DataType::Int32 => ArrowDataType::Int32,
        DataType::Int8 => ArrowDataType::Int8,
        DataType::Int16 => ArrowDataType::Int16,
        DataType::UInt8 => ArrowDataType::UInt8,
        DataType::UInt16 => ArrowDataType::UInt16,
        DataType::UInt32 => ArrowDataType::UInt32,
        DataType::UInt64 => ArrowDataType::UInt64,
        DataType::Binary => ArrowDataType::Binary,
        DataType::Int64 => ArrowDataType::Int64,
        DataType::Float32 => ArrowDataType::Float32,
        DataType::Decimal(p, s) => ArrowDataType::Decimal128(p, s),
        DataType::Float64 => ArrowDataType::Float64,
        DataType::Utf8 | DataType::Variant => ArrowDataType::Utf8,
        DataType::Date32 => ArrowDataType::Date32,
        DataType::TimestampMicros => ArrowDataType::Timestamp(TimeUnit::Microsecond, None),
        DataType::Null => ArrowDataType::Null,
        _ => unreachable!("unsupported DataType: {data_type:?}"),
    }
}

pub(crate) fn arrow_field(field: &goose_ir::Field, variant_extension: &str) -> ArrowField {
    let result = ArrowField::new(&field.name, arrow_type(&field.data_type), field.nullable);
    if field.data_type == DataType::Variant {
        result.with_metadata(std::collections::HashMap::from([(
            crate::arrow_ffi::ARROW_EXTENSION_NAME_KEY.to_owned(),
            variant_extension.to_owned(),
        )]))
    } else {
        result
    }
}

pub(crate) fn arrow_schema_for_exchange(
    schema: &goose_ir::Schema,
    large_flags: &[bool],
) -> ArrowSchema {
    ArrowSchema::new(
        schema
            .fields
            .iter()
            .enumerate()
            .map(|(idx, f)| {
                let mut field = arrow_field(f, crate::arrow_ffi::VARIANT_EXTENSION_NAME);
                let is_large = large_flags.get(idx).copied().unwrap_or(false);
                match f.data_type {
                    DataType::TimestampMicros => {
                        field = field.with_data_type(ArrowDataType::Timestamp(
                            TimeUnit::Microsecond,
                            Some("UTC".into()),
                        ));
                    }
                    DataType::Utf8 | DataType::Variant if is_large => {
                        field = field.with_data_type(ArrowDataType::LargeUtf8);
                    }
                    DataType::Binary if is_large => {
                        field = field.with_data_type(ArrowDataType::LargeBinary);
                    }
                    _ => {}
                }
                field
            })
            .collect::<Vec<_>>(),
    )
}

/// Own the vector allocation for the entire lifetime of the Arrow array, including slices.
struct SharedValues<T: ArrowNativeType>(AlignedBuffer<T>);

impl<T: ArrowNativeType> AsRef<[u8]> for SharedValues<T> {
    fn as_ref(&self) -> &[u8] {
        self.0.as_slice().to_byte_slice()
    }
}

fn shared_buffer<T: ArrowNativeType>(values: AlignedBuffer<T>) -> Buffer {
    Buffer::from(bytes::Bytes::from_owner(SharedValues(values)))
}

pub fn shared_values<T: ArrowNativeType>(values: AlignedBuffer<T>) -> ScalarBuffer<T> {
    ScalarBuffer::from(shared_buffer(values))
}

#[cfg(target_endian = "little")]
fn bitmap_to_boolean_buffer(bm: &Bitmap) -> BooleanBuffer {
    BooleanBuffer::new(shared_buffer(bm.to_aligned_words()), 0, bm.len())
}

#[cfg(target_endian = "big")]
fn bitmap_to_boolean_buffer(bm: &Bitmap) -> BooleanBuffer {
    let len = bm.len();
    let num_words = bm.num_words();
    let mut bytes = Vec::with_capacity(num_words * 8);
    for w in 0..num_words {
        bytes.extend_from_slice(&bm.get_word(w).to_le_bytes());
    }
    BooleanBuffer::new(Buffer::from_vec(bytes), 0, len)
}

fn nulls_to_arrow(nulls: Option<&Bitmap>) -> Option<NullBuffer> {
    nulls.map(|bm| NullBuffer::new(bitmap_to_boolean_buffer(bm)))
}

fn large_byte_buffers<'a>(
    rows: usize,
    valid: Option<&Bitmap>,
    bytes: impl Fn(usize) -> &'a [u8],
    overflow: &'static str,
) -> exn::Result<(OffsetBuffer<i64>, Buffer), IoError> {
    let mut offsets = Vec::with_capacity(rows + 1);
    let mut length = 0usize;
    offsets.push(0i64);
    for row in 0..rows {
        if valid.is_none_or(|bm| bm.is_set(row)) {
            length = length
                .checked_add(bytes(row).len())
                .ok_or_else(|| IoError::overflow(overflow))?;
        }
        offsets.push(i64::try_from(length).map_err(|_| IoError::overflow(overflow))?);
    }
    let mut data = Vec::with_capacity(length);
    for (row, ends) in offsets.windows(2).enumerate() {
        if ends[0] != ends[1] {
            data.extend_from_slice(bytes(row));
        }
    }
    Ok((
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        Buffer::from_vec(data),
    ))
}

fn byte_buffers<'a>(
    rows: usize,
    valid: Option<&Bitmap>,
    bytes: impl Fn(usize) -> &'a [u8],
    overflow: &'static str,
) -> exn::Result<(OffsetBuffer<i32>, Buffer), IoError> {
    let mut offsets = Vec::with_capacity(rows + 1);
    let mut length = 0usize;
    offsets.push(0);
    for row in 0..rows {
        if valid.is_none_or(|bm| bm.is_set(row)) {
            length += bytes(row).len();
        }
        offsets.push(i32::try_from(length).map_err(|_| IoError::overflow(overflow))?);
    }
    let mut data = Vec::with_capacity(length);
    for (row, ends) in offsets.windows(2).enumerate() {
        if ends[0] != ends[1] {
            data.extend_from_slice(bytes(row));
        }
    }
    Ok((
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        Buffer::from_vec(data),
    ))
}

macro_rules! primitive_array {
    ($ty:ty, $values:expr, $nulls:expr) => {
        Arc::new(<$ty>::new(
            shared_values($values),
            nulls_to_arrow($nulls.as_ref()),
        ))
    };
}

/// Fixed-width values of `width` bytes. `bytes` returns `None` for a value it cannot store.
fn fixed_binary<'a>(
    width: i32,
    rows: usize,
    valid: Option<&Bitmap>,
    bytes: impl Fn(usize) -> Option<Cow<'a, [u8]>>,
    column: &str,
) -> exn::Result<ArrayRef, IoError> {
    let size = usize::try_from(width)
        .map_err(|_| IoError::internal("Negative fixed-width binary column width"))?;
    let mut data = Vec::with_capacity(rows.saturating_mul(size));
    for row in 0..rows {
        if valid.is_none_or(|bm| bm.is_set(row)) {
            let value = bytes(row).filter(|b| b.len() == size).ok_or_else(|| {
                IoError::invalid_sql(format!(
                    "Value of column '{column}' does not fit its {size}-byte storage"
                ))
            })?;
            data.extend_from_slice(&value);
        } else {
            data.resize(data.len() + size, 0);
        }
    }
    FixedSizeBinaryArray::try_new(width, Buffer::from_vec(data), nulls_to_arrow(valid))
        .map(|array| Arc::new(array) as ArrayRef)
        .map_err(|e| IoError::internal(e.to_string()).into())
}

pub fn to_record_batch(
    arrow_schema: &Arc<ArrowSchema>,
    batch: &RowVector,
) -> exn::Result<RecordBatch, IoError> {
    if batch.columns.len() != arrow_schema.fields().len() {
        exn::bail!(IoError::internal(format!(
            "Arrow schema width {} does not match batch width {}",
            arrow_schema.fields().len(),
            batch.columns.len()
        )));
    }
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(batch.columns.len());
    for (col, field) in batch.columns.iter().zip(arrow_schema.fields()) {
        if col.data_type() == DataType::Null {
            arrays.push(Arc::new(arrow_array::NullArray::new(col.len())));
            continue;
        }
        let flat = col.to_flat();
        let arr: ArrayRef = match flat {
            FlatVector::Boolean { values, nulls, .. } => Arc::new(BooleanArray::new(
                bitmap_to_boolean_buffer(&values),
                nulls_to_arrow(nulls.as_ref()),
            )),
            FlatVector::Int32 { values, nulls } => primitive_array!(Int32Array, values, nulls),
            FlatVector::Int8 { values, nulls } => primitive_array!(Int8Array, values, nulls),
            FlatVector::Int16 { values, nulls } => primitive_array!(Int16Array, values, nulls),
            FlatVector::UInt8 { values, nulls } => primitive_array!(UInt8Array, values, nulls),
            FlatVector::UInt16 { values, nulls } => primitive_array!(UInt16Array, values, nulls),
            FlatVector::UInt32 { values, nulls } => primitive_array!(UInt32Array, values, nulls),
            FlatVector::UInt64 { values, nulls } => primitive_array!(UInt64Array, values, nulls),
            FlatVector::Int64 { values, nulls }
                if matches!(
                    field.data_type(),
                    ArrowDataType::Time64(TimeUnit::Microsecond)
                ) =>
            {
                primitive_array!(Time64MicrosecondArray, values, nulls)
            }
            FlatVector::Int64 { values, nulls } => primitive_array!(Int64Array, values, nulls),
            FlatVector::Decimal128 {
                values,
                precision,
                scale,
                nulls,
            } => {
                let arr =
                    Decimal128Array::new(shared_values(values), nulls_to_arrow(nulls.as_ref()))
                        .with_precision_and_scale(precision, scale)
                        .map_err(|e| IoError::internal(e.to_string()))?;
                Arc::new(arr)
            }
            FlatVector::Float32 { values, nulls } => primitive_array!(Float32Array, values, nulls),
            FlatVector::Float64 { values, nulls } => primitive_array!(Float64Array, values, nulls),
            FlatVector::Date32 { values, nulls } => primitive_array!(Date32Array, values, nulls),
            FlatVector::TimestampMicros { values, nulls }
                if matches!(
                    field.data_type(),
                    ArrowDataType::Timestamp(TimeUnit::Nanosecond, _)
                ) =>
            {
                let ArrowDataType::Timestamp(_, timezone) = field.data_type() else {
                    unreachable!("matched a timestamp field")
                };
                let nanos = values
                    .as_slice()
                    .iter()
                    .enumerate()
                    .map(|(row, &micros)| {
                        if nulls.as_ref().is_some_and(|bm| !bm.is_set(row)) {
                            return Ok(0);
                        }
                        micros_to_nanos(micros).ok_or_else(|| {
                            IoError::overflow(format!(
                                "Timestamp {micros} us exceeds the nanosecond range of column '{}'",
                                field.name()
                            ))
                            .into()
                        })
                    })
                    .collect::<exn::Result<Vec<i64>, IoError>>()?;
                Arc::new(
                    TimestampNanosecondArray::new(nanos.into(), nulls_to_arrow(nulls.as_ref()))
                        .with_timezone_opt(timezone.clone()),
                )
            }
            FlatVector::TimestampMicros { values, nulls } => {
                let array = TimestampMicrosecondArray::new(
                    shared_values(values),
                    nulls_to_arrow(nulls.as_ref()),
                );
                Arc::new(match field.data_type() {
                    ArrowDataType::Timestamp(TimeUnit::Microsecond, timezone) => {
                        array.with_timezone_opt(timezone.clone())
                    }
                    _ => array,
                })
            }
            FlatVector::Utf8 {
                views,
                buffers,
                nulls,
                ..
            } if *field.data_type() == ArrowDataType::FixedSizeBinary(16) => fixed_binary(
                16,
                views.len(),
                nulls.as_ref(),
                |row| parse_uuid(views[row].as_str(&buffers)).map(|id| Cow::Owned(id.to_vec())),
                field.name(),
            )?,
            FlatVector::Utf8 {
                views,
                buffers,
                nulls,
                ..
            } if *field.data_type() == ArrowDataType::LargeUtf8 => {
                let (offsets, data) = large_byte_buffers(
                    views.len(),
                    nulls.as_ref(),
                    |row| views[row].as_bytes(&buffers),
                    "UTF-8 column exceeds Arrow LargeStringArray 64-bit offset limit",
                )?;
                Arc::new(
                    LargeStringArray::try_new(offsets, data, nulls_to_arrow(nulls.as_ref()))
                        .map_err(|e| {
                            IoError::internal(format!("LargeStringArray build error: {e}"))
                        })?,
                )
            }
            FlatVector::Utf8 {
                views,
                buffers,
                nulls,
                ..
            } => {
                let (offsets, data) = byte_buffers(
                    views.len(),
                    nulls.as_ref(),
                    |row| views[row].as_bytes(&buffers),
                    "UTF-8 column exceeds Arrow StringArray 2 GiB offset limit",
                )?;
                Arc::new(
                    StringArray::try_new(offsets, data, nulls_to_arrow(nulls.as_ref()))
                        .map_err(|e| IoError::internal(format!("StringArray build error: {e}")))?,
                )
            }
            FlatVector::Binary {
                views,
                buffers,
                nulls,
            } if let ArrowDataType::FixedSizeBinary(width) = field.data_type() => fixed_binary(
                *width,
                views.len(),
                nulls.as_ref(),
                |row| Some(Cow::Borrowed(views[row].0.as_bytes(&buffers))),
                field.name(),
            )?,
            FlatVector::Binary {
                views,
                buffers,
                nulls,
            } if *field.data_type() == ArrowDataType::LargeBinary => {
                let (offsets, data) = large_byte_buffers(
                    views.len(),
                    nulls.as_ref(),
                    |row| views[row].0.as_bytes(&buffers),
                    "Binary column exceeds Arrow 64-bit offset limit",
                )?;
                Arc::new(
                    LargeBinaryArray::try_new(offsets, data, nulls_to_arrow(nulls.as_ref()))
                        .map_err(|e| IoError::internal(e.to_string()))?,
                )
            }
            FlatVector::Binary {
                views,
                buffers,
                nulls,
            } => {
                let (offsets, data) = byte_buffers(
                    views.len(),
                    nulls.as_ref(),
                    |row| views[row].0.as_bytes(&buffers),
                    "Binary column exceeds Arrow offset limit",
                )?;
                Arc::new(
                    BinaryArray::try_new(offsets, data, nulls_to_arrow(nulls.as_ref()))
                        .map_err(|e| IoError::internal(e.to_string()))?,
                )
            }
            FlatVector::Variant {
                slices,
                arena,
                nulls,
            } if matches!(
                field.data_type(),
                ArrowDataType::Struct(_) | ArrowDataType::List(_) | ArrowDataType::Map(_, _)
            ) =>
            {
                crate::format::nested_arrow::variant_vector_to_arrow_array(
                    field,
                    slices.as_slice(),
                    arena.as_slice(),
                    nulls.as_ref(),
                )?
            }
            FlatVector::Variant {
                slices,
                arena,
                nulls,
            } if *field.data_type() == ArrowDataType::LargeUtf8 => {
                let slice = slices.as_slice();
                let arena_s = arena.as_slice();
                let mut offsets: Vec<i64> = Vec::with_capacity(slice.len() + 1);
                let mut data: Vec<u8> = Vec::with_capacity(arena_s.len());
                let mut scratch = String::new();
                offsets.push(0);
                for (i, s) in slice.iter().enumerate() {
                    if nulls.as_ref().is_none_or(|bm| bm.is_set(i)) {
                        scratch.clear();
                        goose_ir::variant::write_variant_json(s.as_variant(arena_s), &mut scratch);
                        data.extend_from_slice(scratch.as_bytes());
                    }
                    offsets.push(i64::try_from(data.len()).map_err(|_| {
                        IoError::overflow(
                            "Variant JSON column exceeds Arrow LargeStringArray 64-bit offset limit",
                        )
                    })?);
                }
                let arr = LargeStringArray::try_new(
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    Buffer::from_vec(data),
                    nulls_to_arrow(nulls.as_ref()),
                )
                .map_err(|e| IoError::internal(format!("LargeStringArray build error: {e}")))?;
                Arc::new(arr)
            }
            FlatVector::Variant {
                slices,
                arena,
                nulls,
            } => {
                let slice = slices.as_slice();
                let arena_s = arena.as_slice();
                let mut offsets: Vec<i32> = Vec::with_capacity(slice.len() + 1);
                let mut data: Vec<u8> = Vec::with_capacity(arena_s.len());
                let mut scratch = String::new();
                offsets.push(0);
                for (i, s) in slice.iter().enumerate() {
                    if nulls.as_ref().is_none_or(|bm| bm.is_set(i)) {
                        scratch.clear();
                        goose_ir::variant::write_variant_json(s.as_variant(arena_s), &mut scratch);
                        data.extend_from_slice(scratch.as_bytes());
                        if data.len() > i32::MAX as usize {
                            exn::bail!(IoError::overflow(
                                "Variant JSON column exceeds Arrow StringArray 2 GiB offset limit"
                            ));
                        }
                    }
                    offsets.push(data.len() as i32);
                }
                let arr = StringArray::try_new(
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    Buffer::from_vec(data),
                    nulls_to_arrow(nulls.as_ref()),
                )
                .map_err(|e| IoError::internal(format!("StringArray build error: {e}")))?;
                Arc::new(arr)
            }
        };
        arrays.push(arr);
    }
    RecordBatch::try_new_with_options(
        Arc::clone(arrow_schema),
        arrays,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows)),
    )
    .map_err(|e| {
        let message = format!("RecordBatch build error: {e}");
        let code = if message.ends_with("declared as non-nullable but contains null values") {
            ErrorCode::InvalidRequest
        } else {
            ErrorCode::Internal
        };
        exn::Exn::new(IoError::new(code, message))
    })
}
