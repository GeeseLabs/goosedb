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

//! Primitive Arrow leaf array encoding and typed `VariantRef` scalar extractors.

use std::sync::Arc;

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
use arrow_array::StringArray;
use arrow_array::Time64MicrosecondArray;
use arrow_array::TimestampMicrosecondArray;
use arrow_array::TimestampNanosecondArray;
use arrow_buffer::BooleanBuffer;
use arrow_buffer::Buffer;
use arrow_buffer::OffsetBuffer;
use arrow_buffer::ScalarBuffer;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::TimeUnit;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::variant::VariantRef;

use crate::IoError;
use crate::arrow_ffi::ARROW_EXTENSION_NAME_KEY;
use crate::iceberg::nested_parquet::build_null_buffer;
use crate::iceberg::partition::MICROS_PER_DAY;
use crate::iceberg::stored_type::micros_to_nanos;
use crate::iceberg::stored_type::parse_uuid;

pub(crate) fn encode_primitive_array(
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

pub(crate) fn variant_to_i32(v: VariantRef<'_>, name: &str) -> exn::Result<i32, IoError> {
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

pub(crate) fn variant_to_i64(v: VariantRef<'_>, name: &str) -> exn::Result<i64, IoError> {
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

pub(crate) fn variant_to_f32(v: VariantRef<'_>, name: &str) -> exn::Result<f32, IoError> {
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

pub(crate) fn variant_to_f64(v: VariantRef<'_>, name: &str) -> exn::Result<f64, IoError> {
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

pub(crate) fn variant_to_decimal128(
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

pub(crate) fn parse_date_days(text: &str, name: &str) -> exn::Result<i32, IoError> {
    let date = text.parse::<jiff::civil::Date>().map_err(|_| {
        IoError::invalid_sql(format!("Invalid DATE '{text}' for Iceberg field '{name}'"))
    })?;
    Ok(date
        .since(jiff::civil::date(1970, 1, 1))
        .map_err(|e| IoError::invalid_sql(e.to_string()))?
        .get_days())
}

pub(crate) fn variant_to_date32(v: VariantRef<'_>, name: &str) -> exn::Result<i32, IoError> {
    match v {
        VariantRef::Date32(d) => Ok(d),
        VariantRef::String(s) => parse_date_days(s.trim(), name),
        other => exn::bail!(IoError::invalid_sql(format!(
            "Expected DATE for Iceberg field '{name}', got {}",
            other.type_name()
        ))),
    }
}

pub(crate) fn parse_time_micros(text: &str, name: &str) -> exn::Result<i64, IoError> {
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

pub(crate) fn variant_to_time_micros(v: VariantRef<'_>, name: &str) -> exn::Result<i64, IoError> {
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

pub(crate) fn parse_timestamp_micros(text: &str, name: &str) -> exn::Result<i64, IoError> {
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

pub(crate) fn variant_to_timestamp_micros(
    v: VariantRef<'_>,
    name: &str,
) -> exn::Result<i64, IoError> {
    match v {
        VariantRef::TimestampMicros(us) => Ok(us),
        VariantRef::String(s) => parse_timestamp_micros(s.trim(), name),
        other => exn::bail!(IoError::invalid_sql(format!(
            "Expected TIMESTAMP for Iceberg field '{name}', got {}",
            other.type_name()
        ))),
    }
}

pub(crate) fn variant_to_uuid(v: VariantRef<'_>, name: &str) -> exn::Result<[u8; 16], IoError> {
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
