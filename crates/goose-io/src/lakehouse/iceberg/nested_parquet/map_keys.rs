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

//! Strong-typed Iceberg map key encoding and duplicate-key validation for nested Parquet writes.

use std::collections::HashSet;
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
use arrow_buffer::Buffer;
use arrow_buffer::OffsetBuffer;
use arrow_buffer::ScalarBuffer;
use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Field as ArrowField;
use arrow_schema::TimeUnit;
use goose_ir::ScalarValue;
use goose_ir::variant::VariantRef;

use crate::IoError;
use crate::arrow_ffi::ARROW_EXTENSION_NAME_KEY;
use crate::iceberg::nested_parquet::MapKeyInput;
use crate::iceberg::nested_parquet::encode_variant_values;
use crate::iceberg::nested_parquet::primitives::parse_date_days;
use crate::iceberg::nested_parquet::primitives::parse_time_micros;
use crate::iceberg::nested_parquet::primitives::parse_timestamp_micros;
use crate::iceberg::nested_parquet::primitives::variant_to_date32;
use crate::iceberg::nested_parquet::primitives::variant_to_decimal128;
use crate::iceberg::nested_parquet::primitives::variant_to_f32;
use crate::iceberg::nested_parquet::primitives::variant_to_f64;
use crate::iceberg::nested_parquet::primitives::variant_to_i32;
use crate::iceberg::nested_parquet::primitives::variant_to_i64;
use crate::iceberg::nested_parquet::primitives::variant_to_time_micros;
use crate::iceberg::nested_parquet::primitives::variant_to_timestamp_micros;
use crate::iceberg::nested_parquet::primitives::variant_to_uuid;
use crate::iceberg::stored_type::micros_to_nanos;
use crate::iceberg::stored_type::parse_uuid;

pub(crate) fn encode_map_keys(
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
