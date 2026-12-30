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
use goose_ir::VariantBuilder;
use goose_ir::VariantBuilderExt;

use crate::IoError;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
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

/// Parses an Iceberg v3 Appendix D single-value JSON default according to its full Iceberg
/// schema type (handling `time`, stored primitives such as `uuid`/`fixed`/`timestamp_ns`, and
/// nested `struct`/`list`/`map` schemas).
pub(crate) fn parse_iceberg_typed_default(
    field_type: &serde_json::Value,
    value: &serde_json::Value,
) -> exn::Result<ScalarValue, IoError> {
    if value.is_null() {
        return Ok(ScalarValue::Null(iceberg_type_to_ir(field_type)?));
    }
    if let Some(type_str) = field_type.as_str() {
        return parse_primitive_iceberg_default(type_str, value);
    }
    let mut vb = VariantBuilder::new();
    encode_iceberg_default_to_variant(field_type, value, &mut vb)?;
    Ok(ScalarValue::Variant(vb.finish().map_err(IoError::from)?))
}

fn parse_primitive_iceberg_default(
    type_str: &str,
    value: &serde_json::Value,
) -> exn::Result<ScalarValue, IoError> {
    if value.is_null() {
        return Ok(ScalarValue::Null(iceberg_type_to_ir(
            &serde_json::Value::String(type_str.to_owned()),
        )?));
    }
    if type_str.eq_ignore_ascii_case("time") {
        let invalid = || IoError::data_corruption(format!("Invalid Iceberg time default {value}"));
        let micros = if let Some(text) = value.as_str() {
            let (hms, frac) = match text.split_once('.') {
                Some((hms, frac)) if !frac.is_empty() && frac.len() <= 6 => (hms, frac),
                Some(_) => return Err(invalid().into()),
                None => (text, ""),
            };
            let mut parts = hms.split(':');
            let (Some(h), Some(m), Some(s), None) =
                (parts.next(), parts.next(), parts.next(), parts.next())
            else {
                return Err(invalid().into());
            };
            if h.len() != 2
                || m.len() != 2
                || s.len() != 2
                || !frac.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(invalid().into());
            }
            let h: i8 = h.parse().map_err(|_| invalid())?;
            let m: i8 = m.parse().map_err(|_| invalid())?;
            let s: i8 = s.parse().map_err(|_| invalid())?;
            let mut scale = 100_000i32;
            let mut subsec_micros = 0i32;
            for b in frac.bytes() {
                subsec_micros += i32::from(b - b'0') * scale;
                scale /= 10;
            }
            let time =
                jiff::civil::Time::new(h, m, s, subsec_micros * 1_000).map_err(|_| invalid())?;
            let secs = i64::from(time.hour()) * 3_600
                + i64::from(time.minute()) * 60
                + i64::from(time.second());
            secs * 1_000_000 + i64::from(time.subsec_nanosecond() / 1_000)
        } else {
            value
                .as_i64()
                .filter(|v| (0..crate::iceberg::partition::MICROS_PER_DAY).contains(v))
                .ok_or_else(invalid)?
        };
        return Ok(ScalarValue::Int64(micros));
    }
    if let Some(stored) = StoredType::parse(type_str) {
        return parse_stored_default(stored, value);
    }
    parse_iceberg_default_value(
        value,
        &iceberg_type_to_ir(&serde_json::Value::String(type_str.to_owned()))?,
    )
}

fn format_iceberg_map_key_default(
    key_type: &serde_json::Value,
    value: &serde_json::Value,
) -> exn::Result<String, IoError> {
    if value.is_null() {
        exn::bail!(IoError::data_corruption(
            "Iceberg map default key cannot be null"
        ));
    }
    let Some(type_str) = key_type.as_str() else {
        exn::bail!(IoError::data_corruption(format!(
            "Unsupported non-primitive Iceberg map key type {key_type}"
        )));
    };
    if matches!(
        StoredType::parse(type_str),
        Some(StoredType::TimestampNanos { .. })
    ) {
        let nanos: i128 = if let Some(text) = value.as_str() {
            parse_iso_timestamp_nanos(text)?
        } else if let Some(n) = value.as_i64() {
            i128::from(n)
        } else {
            exn::bail!(IoError::data_corruption(format!(
                "Invalid Iceberg {type_str} map key default {value}"
            )));
        };
        if nanos.rem_euclid(1_000) != 0 {
            exn::bail!(IoError::data_corruption(
                "Sub-microsecond nanosecond timestamp MAP default key cannot be represented without truncation"
            ));
        }
    }
    let scalar = parse_primitive_iceberg_default(type_str, value)?;
    Ok(match scalar {
        ScalarValue::Utf8(s) => s,
        ScalarValue::Int32(v) => v.to_string(),
        ScalarValue::Int64(v) => v.to_string(),
        ScalarValue::Float32(v) => v.to_string(),
        ScalarValue::Float64(v) => v.to_string(),
        ScalarValue::Boolean(v) => v.to_string(),
        ScalarValue::Date32(d) => goose_ir::format_date32(d),
        ScalarValue::Decimal128(v, _, s) => goose_ir::decimal::format(v, s),
        ScalarValue::TimestampMicros(us) => ScalarValue::TimestampMicros(us).to_string(),
        // Match Parquet binary MAP keys (bare lowercase hex) so defaults and stored rows agree.
        ScalarValue::Binary(b) => {
            use std::fmt::Write as _;
            let mut out = String::with_capacity(b.len() * 2);
            for byte in b {
                write!(out, "{byte:02x}").expect("write to String");
            }
            out
        }
        other => {
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Iceberg map key default value {other:?}"
            )));
        }
    })
}

fn encode_iceberg_default_to_variant(
    field_type: &serde_json::Value,
    value: &serde_json::Value,
    vb: &mut VariantBuilder,
) -> exn::Result<(), IoError> {
    if value.is_null() {
        vb.add_json_null();
        return Ok(());
    }
    if let Some(type_str) = field_type.as_str() {
        let scalar = parse_primitive_iceberg_default(type_str, value)?;
        vb.add_scalar(&scalar).map_err(IoError::from)?;
        return Ok(());
    }
    match field_type.get("type").and_then(serde_json::Value::as_str) {
        Some("struct") => {
            let obj = value.as_object().ok_or_else(|| {
                IoError::data_corruption(format!("Invalid Iceberg struct default {value}"))
            })?;
            let fields: Vec<IcebergField> = serde_json::from_value(field_type["fields"].clone())
                .map_err(|e| {
                    IoError::data_corruption(format!("Invalid Iceberg struct schema: {e}"))
                })?;
            let valid_ids: std::collections::HashSet<i32> = fields.iter().map(|f| f.id).collect();
            for key in obj.keys() {
                let id = key.parse::<i32>().map_err(|_| {
                    IoError::data_corruption(format!(
                        "Iceberg struct default key '{key}' must be a stringified field-id"
                    ))
                })?;
                if !valid_ids.contains(&id) {
                    exn::bail!(IoError::data_corruption(format!(
                        "Unknown field-id {id} in Iceberg struct default"
                    )));
                }
            }
            vb.begin_object();
            for child in &fields {
                let id_key = child.id.to_string();
                if let Some(child_val) = obj.get(&id_key) {
                    if child_val.is_null() && child.required {
                        exn::bail!(IoError::data_corruption(format!(
                            "Required Iceberg struct field '{}' (id {}) cannot be null in default",
                            child.name, child.id
                        )));
                    }
                    vb.add_string(&child.name).map_err(IoError::from)?;
                    encode_iceberg_default_to_variant(&child.field_type, child_val, vb)?;
                } else if let Some(default) = &child.initial_default {
                    vb.add_string(&child.name).map_err(IoError::from)?;
                    encode_iceberg_default_to_variant(&child.field_type, default, vb)?;
                } else if !child.required {
                    vb.add_string(&child.name).map_err(IoError::from)?;
                    vb.add_json_null();
                } else {
                    exn::bail!(IoError::data_corruption(format!(
                        "Missing required Iceberg struct field '{}' (id {}) in default",
                        child.name, child.id
                    )));
                }
            }
            vb.end_object().map_err(IoError::from)?;
            Ok(())
        }
        Some("list") => {
            let items = value.as_array().ok_or_else(|| {
                IoError::data_corruption(format!("Invalid Iceberg list default {value}"))
            })?;
            let elem_type = field_type.get("element").ok_or_else(|| {
                IoError::data_corruption("Iceberg list type missing 'element' schema")
            })?;
            let elem_required = field_type
                .get("element-required")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            vb.begin_array();
            for item in items {
                if item.is_null() && elem_required {
                    exn::bail!(IoError::data_corruption(
                        "Required Iceberg list element cannot be null in default"
                    ));
                }
                encode_iceberg_default_to_variant(elem_type, item, vb)?;
            }
            vb.end_array().map_err(IoError::from)?;
            Ok(())
        }
        Some("map") => {
            let obj = value.as_object().ok_or_else(|| {
                IoError::data_corruption(format!("Invalid Iceberg map default {value}"))
            })?;
            if obj.len() != 2 || !obj.contains_key("keys") || !obj.contains_key("values") {
                exn::bail!(IoError::data_corruption(format!(
                    "Iceberg map default must have exactly 'keys' and 'values' arrays: {value}"
                )));
            }
            let keys = obj["keys"].as_array().ok_or_else(|| {
                IoError::data_corruption("Iceberg map default 'keys' must be a JSON array")
            })?;
            let values = obj["values"].as_array().ok_or_else(|| {
                IoError::data_corruption("Iceberg map default 'values' must be a JSON array")
            })?;
            if keys.len() != values.len() {
                exn::bail!(IoError::data_corruption(format!(
                    "Iceberg map default 'keys' ({}) and 'values' ({}) length mismatch",
                    keys.len(),
                    values.len()
                )));
            }
            let key_type = field_type
                .get("key")
                .ok_or_else(|| IoError::data_corruption("Iceberg map type missing 'key' schema"))?;
            let val_type = field_type.get("value").ok_or_else(|| {
                IoError::data_corruption("Iceberg map type missing 'value' schema")
            })?;
            let val_required = field_type
                .get("value-required")
                .and_then(serde_json::Value::as_bool)
                .unwrap_or(false);
            vb.begin_object();
            for (k_json, v_json) in keys.iter().zip(values.iter()) {
                if v_json.is_null() && val_required {
                    exn::bail!(IoError::data_corruption(
                        "Required Iceberg map value cannot be null in default"
                    ));
                }
                let key_str = format_iceberg_map_key_default(key_type, k_json)?;
                vb.add_string(&key_str).map_err(IoError::from)?;
                encode_iceberg_default_to_variant(val_type, v_json, vb)?;
            }
            vb.end_object().map_err(IoError::from)?;
            Ok(())
        }
        _ => exn::bail!(IoError::data_corruption(format!(
            "Unsupported complex Iceberg type {field_type}"
        ))),
    }
}

/// Parses the default of a type whose stored form differs from its execution type.
fn parse_stored_default(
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

fn parse_iso_timestamp_nanos(raw: &str) -> exn::Result<i128, IoError> {
    let raw = raw.trim();
    if let Ok(ts) = raw.parse::<jiff::Timestamp>() {
        return Ok(ts.as_nanosecond());
    }
    if let Ok(naive) = raw.parse::<jiff::civil::DateTime>()
        && let Ok(ts) = jiff::tz::Offset::UTC.to_timestamp(naive)
    {
        return Ok(ts.as_nanosecond());
    }
    Err(exn::Exn::new(IoError::data_corruption(format!(
        "Invalid ISO-8601 timestamp '{raw}'"
    ))))
}

fn parse_iso_timestamp_micros(raw: &str) -> exn::Result<i64, IoError> {
    // Round down, as stored nanosecond values do, rather than toward the epoch.
    Ok(parse_iso_timestamp_nanos(raw)?.div_euclid(1_000) as i64)
}
