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

//! Iceberg <-> Goose IR type conversions and default-value parsing.

use std::collections::HashMap;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use super::IcebergSchema;
use crate::IoError;
use crate::iceberg::stored_type::StoredType;
use crate::iceberg::stored_type::nanos_to_micros;
use crate::iceberg::stored_type::parse_uuid;

pub fn iceberg_type_to_ir(t: &serde_json::Value) -> exn::Result<DataType, IoError> {
    let Some(s) = t.as_str() else {
        if matches!(
            t.get("type").and_then(|v| v.as_str()),
            Some("struct" | "list" | "map")
        ) {
            return Ok(DataType::Variant);
        }
        return Err(exn::Exn::new(IoError::data_corruption(format!(
            "Unsupported complex Iceberg type {t}"
        ))));
    };
    match s.to_ascii_lowercase().as_str() {
        "boolean" => Ok(DataType::Boolean),
        "int" => Ok(DataType::Int32),
        "long" | "time" => Ok(DataType::Int64),
        "float" => Ok(DataType::Float32),
        "double" => Ok(DataType::Float64),
        "string" => Ok(DataType::Utf8),
        "binary" => Ok(DataType::Binary),
        "variant" => Ok(DataType::Variant),
        "date" => Ok(DataType::Date32),
        "timestamp" | "timestamptz" => Ok(DataType::TimestampMicros),
        d if d.starts_with("decimal(") && d.ends_with(')') => {
            let (p, s) = d[8..d.len() - 1]
                .split_once(',')
                .ok_or_else(|| IoError::data_corruption("Invalid Iceberg decimal"))?;
            goose_ir::decimal::decimal_type(
                p.trim()
                    .parse()
                    .map_err(|_| IoError::data_corruption("Invalid precision"))?,
                s.trim()
                    .parse()
                    .map_err(|_| IoError::data_corruption("Invalid scale"))?,
            )
            .map_err(|e| exn::Exn::new(IoError::from(e)))
        }
        other => StoredType::parse(other)
            .map(StoredType::execution_type)
            .ok_or_else(|| {
                IoError::data_corruption(format!("Unsupported Iceberg type '{other}'")).into()
            }),
    }
}

pub fn ir_type_to_iceberg(dt: &DataType) -> exn::Result<String, IoError> {
    match dt {
        DataType::Boolean => Ok("boolean".into()),
        DataType::Int32 => Ok("int".into()),
        DataType::Binary => Ok("binary".into()),
        DataType::Int8
        | DataType::Int16
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => exn::bail!(IoError::invalid_sql(format!(
            "Iceberg schemas do not support {dt}"
        ))),
        DataType::Int64 => Ok("long".into()),
        DataType::Float32 => Ok("float".into()),
        DataType::Float64 => Ok("double".into()),
        DataType::Utf8 => Ok("string".into()),
        DataType::Variant => Ok("variant".into()),
        DataType::Date32 => Ok("date".into()),
        DataType::TimestampMicros => Ok("timestamp".into()),
        DataType::Decimal(p, s) => Ok(format!("decimal({p},{s})")),
        DataType::Null => Err(exn::Exn::new(IoError::data_corruption(
            "Cannot represent Null type in Iceberg schema",
        ))),
        _ => exn::bail!(IoError::invalid_sql(format!(
            "Iceberg schemas do not support {dt}"
        ))),
    }
}

pub fn iceberg_schema_to_ir(
    schema: &IcebergSchema,
) -> exn::Result<(Schema, HashMap<i32, usize>), IoError> {
    let mut fields = Vec::with_capacity(schema.fields.len());
    let mut id_to_idx = HashMap::with_capacity(schema.fields.len());
    for (idx, f) in schema.fields.iter().enumerate() {
        let dt = iceberg_type_to_ir(&f.field_type)?;
        fields.push(Field::new(f.name.clone(), dt, !f.required));
        id_to_idx.insert(f.id, idx);
    }
    Ok((Schema::new(fields), id_to_idx))
}

/// Parses an Iceberg v3 JSON `initial-default` / `write-default` value into a `ScalarValue`.
pub fn parse_iceberg_default_value(
    val: &serde_json::Value,
    dt: &DataType,
) -> exn::Result<ScalarValue, IoError> {
    if val.is_null() {
        return Ok(ScalarValue::Null(dt.clone()));
    }
    match dt {
        DataType::Boolean => val.as_bool().map(ScalarValue::Boolean).ok_or_else(|| {
            exn::Exn::new(IoError::data_corruption(format!(
                "Invalid Iceberg boolean default {val}"
            )))
        }),
        DataType::Binary => {
            let text = val.as_str().ok_or_else(|| {
                IoError::data_corruption("Expected Iceberg binary default string")
            })?;
            Ok(ScalarValue::Binary(
                goose_ir::types::decode_hex(text).map_err(IoError::from)?,
            ))
        }
        DataType::Int8
        | DataType::Int16
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => exn::bail!(IoError::data_corruption(format!(
            "Invalid Iceberg type {dt}"
        ))),
        DataType::Int32 => val
            .as_i64()
            .and_then(|v| i32::try_from(v).ok())
            .map(ScalarValue::Int32)
            .ok_or_else(|| {
                exn::Exn::new(IoError::data_corruption(format!(
                    "Invalid Iceberg int default {val}"
                )))
            }),
        DataType::Int64 => val.as_i64().map(ScalarValue::Int64).ok_or_else(|| {
            exn::Exn::new(IoError::data_corruption(format!(
                "Invalid Iceberg long default {val}"
            )))
        }),
        DataType::Float32 => val
            .as_f64()
            .map(|v| ScalarValue::Float32(v as f32))
            .ok_or_else(|| {
                exn::Exn::new(IoError::data_corruption(format!(
                    "Invalid Iceberg float default {val}"
                )))
            }),
        DataType::Decimal(p, s) => goose_ir::decimal::parse(
            val.as_str()
                .ok_or_else(|| IoError::data_corruption("Expected decimal string"))?,
            *p,
            *s,
        )
        .map_err(|e| exn::Exn::new(IoError::from(e))),
        DataType::Float64 => val.as_f64().map(ScalarValue::Float64).ok_or_else(|| {
            exn::Exn::new(IoError::data_corruption(format!(
                "Invalid Iceberg double default {val}"
            )))
        }),
        DataType::Utf8 => val
            .as_str()
            .map(|s| ScalarValue::Utf8(s.to_string()))
            .ok_or_else(|| {
                exn::Exn::new(IoError::data_corruption(format!(
                    "Invalid Iceberg string default {val}"
                )))
            }),
        DataType::Variant => Ok(ScalarValue::Variant(
            crate::parquet_variant::serde_json_to_variant_value(val)?,
        )),
        DataType::Date32 => {
            if let Some(s) = val.as_str() {
                let date = s
                    .parse::<jiff::civil::Date>()
                    .map_err(|e| IoError::data_corruption(e.to_string()))?;
                let days = date
                    .since(jiff::civil::date(1970, 1, 1))
                    .map_err(|e| IoError::data_corruption(e.to_string()))?
                    .get_days();
                Ok(ScalarValue::Date32(days))
            } else if let Some(d) = val.as_i64().and_then(|v| i32::try_from(v).ok()) {
                Ok(ScalarValue::Date32(d))
            } else {
                Err(exn::Exn::new(IoError::data_corruption(format!(
                    "Invalid Iceberg date default {val}"
                ))))
            }
        }
        DataType::TimestampMicros => {
            if let Some(us) = val.as_i64() {
                Ok(ScalarValue::TimestampMicros(us))
            } else if let Some(s) = val.as_str() {
                parse_iso_timestamp_micros(s).map(ScalarValue::TimestampMicros)
            } else {
                Err(exn::Exn::new(IoError::data_corruption(format!(
                    "Invalid Iceberg timestamp default {val}"
                ))))
            }
        }
        DataType::Null => Ok(ScalarValue::Null(DataType::Null)),
        _ => exn::bail!(IoError::data_corruption(format!(
            "Invalid Iceberg type {dt}"
        ))),
    }
}

/// Parses the default of a type whose stored form differs from its execution type.
pub(super) fn parse_stored_default(
    stored: StoredType,
    value: &serde_json::Value,
) -> exn::Result<ScalarValue, IoError> {
    let parsed = match (stored, value.as_str()) {
        (StoredType::Uuid, Some(text)) => parse_uuid(text).and_then(|id| stored.decode(&id)),
        (StoredType::Fixed(_), Some(text)) => goose_ir::types::decode_hex(text)
            .ok()
            .and_then(|bytes| stored.decode(&bytes)),
        (StoredType::TimestampNanos { .. }, Some(text)) => Some(ScalarValue::TimestampMicros(
            parse_iso_timestamp_micros(text)?,
        )),
        (StoredType::TimestampNanos { .. }, None) => value
            .as_i64()
            .map(|nanos| ScalarValue::TimestampMicros(nanos_to_micros(nanos))),
        _ => None,
    };
    parsed.ok_or_else(|| {
        IoError::data_corruption(format!("Invalid Iceberg {} default {value}", stored.name()))
            .into()
    })
}

fn parse_iso_timestamp_micros(raw: &str) -> exn::Result<i64, IoError> {
    let raw = raw.trim();
    // Round down, as stored nanosecond values do, rather than toward the epoch.
    let micros = |ts: jiff::Timestamp| ts.as_nanosecond().div_euclid(1_000) as i64;
    if let Ok(ts) = raw.parse::<jiff::Timestamp>() {
        return Ok(micros(ts));
    }
    if let Ok(naive) = raw.parse::<jiff::civil::DateTime>()
        && let Ok(ts) = jiff::tz::Offset::UTC.to_timestamp(naive)
    {
        return Ok(micros(ts));
    }
    Err(exn::Exn::new(IoError::data_corruption(format!(
        "Invalid ISO-8601 timestamp '{raw}'"
    ))))
}
