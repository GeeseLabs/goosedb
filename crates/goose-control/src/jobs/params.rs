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

//! JSON parameter decoding, typed literal validation, and named SQL parameter binding.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::Value;

use crate::ControlError;

pub(super) fn deserialize_params<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, Value>, D::Error> {
    let raw_map = BTreeMap::<String, Box<serde_json::value::RawValue>>::deserialize(deserializer)?;
    let mut out = BTreeMap::new();
    for (key, raw) in raw_map {
        out.insert(
            key,
            decode_raw_param(raw.get()).map_err(serde::de::Error::custom)?,
        );
    }
    Ok(out)
}

fn is_raw_json_number(text: &str) -> bool {
    text.as_bytes()
        .first()
        .is_some_and(|b| *b == b'-' || b.is_ascii_digit())
}

fn decode_raw_param(raw: &str) -> Result<Value, serde_json::Error> {
    let text = raw.trim();
    if is_raw_json_number(text) {
        if text.contains(['e', 'E']) {
            if text.parse::<f64>().is_ok_and(f64::is_finite) {
                return Ok(serde_json::json!({ "type": "DOUBLE", "value": text }));
            }
            return serde_json::from_str(text);
        }
        if !text.contains('.')
            && text != "-0"
            && (text.parse::<i64>().is_ok() || text.parse::<u64>().is_ok())
        {
            return serde_json::from_str(text);
        }
        if serde_json::from_str::<Value>(text)
            .and_then(|parsed| serde_json::to_string(&parsed))
            .ok()
            .as_deref()
            != Some(text)
            && validate_decimal_literal("", text, DecimalSpec::Auto).is_ok()
        {
            return Ok(serde_json::json!({ "type": "DECIMAL", "value": text }));
        }
        return serde_json::from_str(text);
    }
    if text.starts_with('{')
        && let Ok(fields) =
            serde_json::from_str::<BTreeMap<String, Box<serde_json::value::RawValue>>>(text)
        && fields.len() == 2
        && let Some(raw_ty) = fields.get("type")
        && let Ok(ty_str) = serde_json::from_str::<String>(raw_ty.get())
        && let Some(raw_val) = fields.get("value")
    {
        let val_text = raw_val.get().trim();
        let ty_upper = ty_str.trim().to_ascii_uppercase();
        let is_numeric_type = ty_upper.starts_with("DECIMAL")
            || ty_upper.starts_with("NUMERIC")
            || matches!(
                ty_upper.as_str(),
                "INT8"
                    | "TINYINT"
                    | "INT16"
                    | "SMALLINT"
                    | "INT32"
                    | "INT"
                    | "INTEGER"
                    | "INT64"
                    | "BIGINT"
                    | "UINT8"
                    | "UINT16"
                    | "UINT32"
                    | "UINT64"
                    | "FLOAT"
                    | "FLOAT4"
                    | "FLOAT32"
                    | "REAL"
                    | "DOUBLE"
                    | "FLOAT8"
                    | "FLOAT64"
            );
        if is_numeric_type && is_raw_json_number(val_text) {
            return Ok(serde_json::json!({ "type": ty_str, "value": val_text }));
        }
        if matches!(ty_upper.as_str(), "JSON" | "JSONB")
            && !val_text.starts_with('"')
            && val_text != "null"
        {
            return Ok(serde_json::json!({ "type": ty_str, "value": val_text }));
        }
    }
    serde_json::from_str(text)
}

pub fn bind_params(
    sql: &str,
    params: &BTreeMap<String, Value>,
) -> exn::Result<String, ControlError> {
    Ok(bind_params_mapped(sql, params)?.sql.into_owned())
}

pub(super) fn bind_params_mapped<'a>(
    sql: &'a str,
    params: &BTreeMap<String, Value>,
) -> exn::Result<goose_sql::BoundSql<'a>, ControlError> {
    for (name, value) in params {
        if let Value::Object(map) = value {
            let _ = bind_typed_param(name, map)?;
        }
    }
    goose_sql::bind_named_literals_mapped(sql, |name| {
        let v = params.get(name).ok_or_else(|| {
            goose_sql::SqlError::invalid_sql(format!("Missing parameter '{name}'"))
        })?;
        match v {
            Value::String(s) => Ok(format!("'{}'", s.replace('\'', "''"))),
            Value::Number(n) if n.as_u64().is_some_and(|i| i > i64::MAX as u64) => {
                Ok(format!("CAST('{n}' AS UINT64)"))
            }
            Value::Number(n) => Ok(n.to_string()),
            Value::Bool(b) => Ok(if *b { "TRUE" } else { "FALSE" }.into()),
            Value::Null => Ok("NULL".into()),
            Value::Object(map) => bind_typed_param(name, map)
                .map_err(|e| exn::Exn::new(goose_sql::SqlError::new(e.code, e.message.clone()))),
            _ => exn::bail!(goose_sql::SqlError::type_mismatch(format!(
                "Parameter '{name}' must be scalar or a typed parameter object"
            ))),
        }
    })
    .map_err(ControlError::from_sql)
}

fn bind_typed_param(
    name: &str,
    map: &serde_json::Map<String, Value>,
) -> exn::Result<String, ControlError> {
    if map.len() != 2 || !map.contains_key("type") || !map.contains_key("value") {
        exn::bail!(ControlError::invalid_request(format!(
            "Parameter '{name}' typed object must contain only 'type' and 'value' fields"
        )));
    }
    let Some(raw_type) = map.get("type").and_then(Value::as_str) else {
        exn::bail!(ControlError::invalid_request(format!(
            "Parameter '{name}' typed object 'type' must be a string"
        )));
    };
    let value = map.get("value").expect("checked contains_key");
    let ty = raw_type.trim().to_ascii_uppercase();
    if ty.is_empty() {
        exn::bail!(ControlError::invalid_request(format!(
            "Parameter '{name}' typed object 'type' must not be empty"
        )));
    }

    if let Some(spec) = parse_decimal_type(&ty, name)? {
        if value.is_null() {
            let (p, s) = match spec {
                DecimalSpec::Auto => (38, 0),
                DecimalSpec::Fixed(p, s) => (p, s),
            };
            return Ok(format!("CAST(NULL AS DECIMAL({p}, {s}))"));
        }
        let raw = value_as_numeric_text(name, value, &ty)?;
        let (p, s) = validate_decimal_literal(name, &raw, spec)?;
        return Ok(format!("CAST('{raw}' AS DECIMAL({p}, {s}))"));
    }

    let canonical_sql_type = match ty.as_str() {
        "BOOL" | "BOOLEAN" => "BOOLEAN",
        "INT8" | "TINYINT" => "TINYINT",
        "INT16" | "SMALLINT" => "SMALLINT",
        "INT32" | "INT" | "INTEGER" => "INTEGER",
        "INT64" | "BIGINT" => "BIGINT",
        "UINT8" => "UINT8",
        "UINT16" => "UINT16",
        "UINT32" => "UINT32",
        "UINT64" => "UINT64",
        "FLOAT" | "FLOAT4" | "FLOAT32" | "REAL" => "REAL",
        "DOUBLE" | "FLOAT8" | "FLOAT64" => "DOUBLE",
        "STRING" | "VARCHAR" | "TEXT" => "VARCHAR",
        "DATE" => "DATE",
        "TIMESTAMP" => "TIMESTAMP",
        "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => "TIMESTAMPTZ",
        "BINARY" | "VARBINARY" | "BLOB" | "BYTEA" => "VARBINARY",
        "VARIANT" | "JSON" | "JSONB" => "VARIANT",
        _ => {
            exn::bail!(ControlError::invalid_request(format!(
                "Unsupported parameter type '{raw_type}' for parameter '{name}'"
            )));
        }
    };

    if value.is_null() {
        return Ok(format!("CAST(NULL AS {canonical_sql_type})"));
    }

    match canonical_sql_type {
        "BOOLEAN" => {
            let b = match value {
                Value::Bool(b) => *b,
                Value::String(s) if s.eq_ignore_ascii_case("true") => true,
                Value::String(s) if s.eq_ignore_ascii_case("false") => false,
                _ => exn::bail!(ControlError::invalid_request(format!(
                    "Invalid BOOLEAN value for parameter '{name}'"
                ))),
            };
            Ok(if b { "TRUE" } else { "FALSE" }.to_owned())
        }
        "TINYINT" => parse_integer_param::<i8>(name, value, "TINYINT"),
        "SMALLINT" => parse_integer_param::<i16>(name, value, "SMALLINT"),
        "INTEGER" => parse_integer_param::<i32>(name, value, "INTEGER"),
        "BIGINT" => parse_integer_param::<i64>(name, value, "BIGINT"),
        "UINT8" => parse_integer_param::<u8>(name, value, "UINT8"),
        "UINT16" => parse_integer_param::<u16>(name, value, "UINT16"),
        "UINT32" => parse_integer_param::<u32>(name, value, "UINT32"),
        "UINT64" => parse_integer_param::<u64>(name, value, "UINT64"),
        "REAL" => parse_float_param::<f32>(name, value, "REAL"),
        "DOUBLE" => parse_float_param::<f64>(name, value, "DOUBLE"),
        "VARCHAR" => {
            let Some(s) = value.as_str() else {
                exn::bail!(ControlError::invalid_request(format!(
                    "Invalid STRING value for parameter '{name}': expected string"
                )));
            };
            Ok(format!("'{}'", s.replace('\'', "''")))
        }
        "DATE" => {
            let s = expect_param_str(name, value, "DATE")?;
            validate_iso_date(s).ok_or_else(|| {
                ControlError::invalid_request(format!(
                    "Invalid DATE value '{s}' for parameter '{name}' (expected YYYY-MM-DD)"
                ))
            })?;
            Ok(format!("DATE '{s}'"))
        }
        "TIMESTAMP" => {
            let s = expect_param_str(name, value, "TIMESTAMP")?;
            let normalized = normalize_iso_timestamp(s, false).ok_or_else(|| {
                ControlError::invalid_request(format!(
                    "Invalid TIMESTAMP value '{s}' for parameter '{name}'"
                ))
            })?;
            Ok(format!("TIMESTAMP '{normalized}'"))
        }
        "TIMESTAMPTZ" => {
            let s = expect_param_str(name, value, "TIMESTAMPTZ")?;
            let normalized = normalize_iso_timestamp(s, true).ok_or_else(|| {
                ControlError::invalid_request(format!(
                    "Invalid TIMESTAMPTZ value '{s}' for parameter '{name}'"
                ))
            })?;
            Ok(format!("TIMESTAMPTZ '{normalized}'"))
        }
        "VARBINARY" => {
            let s = expect_param_str(name, value, "BINARY")?;
            let hex = s
                .strip_prefix("0x")
                .or_else(|| s.strip_prefix("0X"))
                .unwrap_or(s);
            if !hex.len().is_multiple_of(2) || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                exn::bail!(ControlError::invalid_request(format!(
                    "Invalid BINARY value for parameter '{name}': expected even-length hex string"
                )));
            }
            Ok(format!("X'{hex}'"))
        }
        "VARIANT" => {
            let json_text = match (ty.as_str(), value) {
                ("JSON" | "JSONB", Value::String(raw)) => {
                    serde_json::from_str::<Value>(raw).map_err(|e| {
                        ControlError::invalid_request(format!(
                            "Invalid {ty} value for parameter '{name}': {e}"
                        ))
                    })?;
                    raw.clone()
                }
                _ => value.to_string(),
            };
            goose_ir::variant::parse_json(&json_text).map_err(|e| {
                ControlError::invalid_request(format!(
                    "Invalid VARIANT value for parameter '{name}': {e}"
                ))
            })?;
            Ok(format!("PARSE_JSON('{}')", json_text.replace('\'', "''")))
        }
        _ => unreachable!(),
    }
}

fn expect_param_str<'a>(
    name: &str,
    value: &'a Value,
    ty: &str,
) -> exn::Result<&'a str, ControlError> {
    value.as_str().map(str::trim).ok_or_else(|| {
        exn::Exn::new(ControlError::invalid_request(format!(
            "Invalid {ty} value for parameter '{name}': expected string"
        )))
    })
}

fn value_as_numeric_text(name: &str, value: &Value, ty: &str) -> exn::Result<String, ControlError> {
    match value {
        Value::String(s) => Ok(s.trim().to_owned()),
        Value::Number(n) => Ok(n.to_string()),
        _ => exn::bail!(ControlError::invalid_request(format!(
            "Invalid {ty} value for parameter '{name}': expected string or number"
        ))),
    }
}

fn parse_integer_param<T>(
    name: &str,
    value: &Value,
    sql_type: &str,
) -> exn::Result<String, ControlError>
where
    T: std::str::FromStr + std::fmt::Display,
{
    let text = value_as_numeric_text(name, value, sql_type)?;
    let parsed = text.parse::<T>().map_err(|_| {
        ControlError::invalid_request(format!(
            "Invalid {sql_type} value '{text}' for parameter '{name}'"
        ))
    })?;
    Ok(format!("CAST('{parsed}' AS {sql_type})"))
}

trait FloatParam: std::str::FromStr + Copy {
    fn is_finite_value(self) -> bool;
}

impl FloatParam for f32 {
    fn is_finite_value(self) -> bool {
        self.is_finite()
    }
}

impl FloatParam for f64 {
    fn is_finite_value(self) -> bool {
        self.is_finite()
    }
}

fn parse_float_param<T>(
    name: &str,
    value: &Value,
    sql_type: &str,
) -> exn::Result<String, ControlError>
where
    T: FloatParam,
{
    let text = value_as_numeric_text(name, value, sql_type)?;
    let normalized = match text.to_ascii_lowercase().as_str() {
        "nan" | "+nan" | "-nan" => "NaN".to_owned(),
        "inf" | "+inf" | "infinity" | "+infinity" => "Infinity".to_owned(),
        "-inf" | "-infinity" => "-Infinity".to_owned(),
        _ => {
            if !text
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.' | b'e' | b'E'))
            {
                exn::bail!(ControlError::invalid_request(format!(
                    "Invalid {sql_type} value '{text}' for parameter '{name}'"
                )));
            }
            let parsed = text.parse::<T>().map_err(|_| {
                ControlError::invalid_request(format!(
                    "Invalid {sql_type} value '{text}' for parameter '{name}'"
                ))
            })?;
            if !parsed.is_finite_value() {
                exn::bail!(ControlError::invalid_request(format!(
                    "{sql_type} value '{text}' overflows finite range for parameter '{name}' (use 'Infinity' or '-Infinity' explicitly)"
                )));
            }
            text
        }
    };
    Ok(format!("CAST('{normalized}' AS {sql_type})"))
}

#[derive(Clone, Copy)]
enum DecimalSpec {
    Auto,
    Fixed(u8, u8),
}

fn parse_decimal_type(ty: &str, name: &str) -> exn::Result<Option<DecimalSpec>, ControlError> {
    if ty == "DECIMAL" || ty == "NUMERIC" {
        return Ok(Some(DecimalSpec::Auto));
    }
    let rest = ty
        .strip_prefix("DECIMAL")
        .or_else(|| ty.strip_prefix("NUMERIC"));
    let Some(rest) = rest else {
        return Ok(None);
    };
    let rest = rest.trim();
    let Some(inner) = rest.strip_prefix('(').and_then(|s| s.strip_suffix(')')) else {
        return Ok(None);
    };
    let parts: Vec<&str> = inner.split(',').map(str::trim).collect();
    if parts.is_empty() || parts.len() > 2 {
        exn::bail!(ControlError::invalid_request(format!(
            "Invalid DECIMAL type '{ty}' for parameter '{name}'"
        )));
    }
    if !parts[0].bytes().all(|b| b.is_ascii_digit())
        || (parts.len() == 2 && !parts[1].bytes().all(|b| b.is_ascii_digit()))
    {
        exn::bail!(ControlError::invalid_request(format!(
            "Invalid DECIMAL type '{ty}' for parameter '{name}'"
        )));
    }
    let p: u8 = parts[0].parse().map_err(|_| {
        ControlError::invalid_request(format!(
            "Invalid DECIMAL precision in '{ty}' for parameter '{name}'"
        ))
    })?;
    let s: u8 = if parts.len() == 2 {
        parts[1].parse().map_err(|_| {
            ControlError::invalid_request(format!(
                "Invalid DECIMAL scale in '{ty}' for parameter '{name}'"
            ))
        })?
    } else {
        0
    };
    if p == 0 || p > 38 || s > p {
        exn::bail!(ControlError::invalid_request(format!(
            "Invalid DECIMAL({p}, {s}) for parameter '{name}' (precision must be 1..=38 and scale <= precision)"
        )));
    }
    Ok(Some(DecimalSpec::Fixed(p, s)))
}

fn validate_decimal_literal(
    name: &str,
    raw: &str,
    spec: DecimalSpec,
) -> exn::Result<(u8, u8), ControlError> {
    let body = raw
        .strip_prefix('+')
        .or_else(|| raw.strip_prefix('-'))
        .unwrap_or(raw);
    if body.is_empty() {
        exn::bail!(ControlError::invalid_request(format!(
            "Invalid DECIMAL value '{raw}' for parameter '{name}'"
        )));
    }
    let (int_part, frac_part) = match body.split_once('.') {
        Some((i, f)) => (i, f),
        None => (body, ""),
    };
    if (int_part.is_empty() && frac_part.is_empty())
        || !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        exn::bail!(ControlError::invalid_request(format!(
            "Invalid DECIMAL value '{raw}' for parameter '{name}'"
        )));
    }
    let sig_int = int_part.trim_start_matches('0').len();
    let frac_len = frac_part.len();
    match spec {
        DecimalSpec::Fixed(p, s) => {
            if frac_len > usize::from(s) || sig_int > usize::from(p - s) {
                exn::bail!(ControlError::invalid_request(format!(
                    "DECIMAL value '{raw}' exceeds DECIMAL({p}, {s}) for parameter '{name}'"
                )));
            }
            Ok((p, s))
        }
        DecimalSpec::Auto => {
            let total = sig_int.saturating_add(frac_len).max(1);
            if total > 38 || frac_len > 38 {
                exn::bail!(ControlError::invalid_request(format!(
                    "DECIMAL value '{raw}' exceeds maximum precision 38 for parameter '{name}'"
                )));
            }
            Ok((total as u8, frac_len as u8))
        }
    }
}

fn validate_iso_date(s: &str) -> Option<()> {
    let body = s.strip_prefix('-').unwrap_or(s);
    let mut parts = body.split('-');
    let year = parts.next()?;
    let month = parts.next()?;
    let day = parts.next()?;
    if parts.next().is_some()
        || year.len() < 4
        || month.len() != 2
        || day.len() != 2
        || !year.bytes().all(|b| b.is_ascii_digit())
        || !month.bytes().all(|b| b.is_ascii_digit())
        || !day.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    goose_ir::types::parse_date32(s).ok().map(|_| ())
}

fn validate_iso_time(s: &str) -> Option<()> {
    let (hms, frac) = match s.split_once('.') {
        Some((h, f)) => (h, Some(f)),
        None => (s, None),
    };
    let bytes = hms.as_bytes();
    if bytes.len() != 8
        || bytes[2] != b':'
        || bytes[5] != b':'
        || !bytes[0..2].iter().all(u8::is_ascii_digit)
        || !bytes[3..5].iter().all(u8::is_ascii_digit)
        || !bytes[6..8].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    let hour: u32 = hms[0..2].parse().ok()?;
    let minute: u32 = hms[3..5].parse().ok()?;
    let second: u32 = hms[6..8].parse().ok()?;
    if hour > 23 || minute > 59 || second > 59 {
        return None;
    }
    if let Some(f) = frac
        && (f.is_empty() || f.len() > 9 || !f.bytes().all(|b| b.is_ascii_digit()))
    {
        return None;
    }
    Some(())
}

fn normalize_iso_timestamp(s: &str, require_tz: bool) -> Option<String> {
    if s.len() < 19 || !s.is_char_boundary(10) || !s.is_char_boundary(11) {
        return None;
    }
    let sep = s.as_bytes()[10];
    if sep != b'T' && sep != b't' && sep != b' ' {
        return None;
    }
    let date_part = &s[0..10];
    validate_iso_date(date_part)?;
    let time_and_tz = &s[11..];
    let normalized = if !require_tz {
        validate_iso_time(time_and_tz)?;
        format!("{date_part}T{time_and_tz}")
    } else if let Some(time_part) = time_and_tz
        .strip_suffix('Z')
        .or_else(|| time_and_tz.strip_suffix('z'))
    {
        validate_iso_time(time_part)?;
        format!("{date_part}T{time_part}Z")
    } else {
        let tz_pos = time_and_tz.rfind(['+', '-'])?;
        let (time_part, tz_part) = time_and_tz.split_at(tz_pos);
        validate_iso_time(time_part)?;
        let sign = &tz_part[0..1];
        let offset = &tz_part[1..];
        let (hh_s, mm_s) = match offset.len() {
            2 if offset.bytes().all(|b| b.is_ascii_digit()) => (offset, "00"),
            4 if offset.bytes().all(|b| b.is_ascii_digit()) => (&offset[0..2], &offset[2..4]),
            5 if offset.as_bytes()[2] == b':'
                && offset[0..2].bytes().all(|b| b.is_ascii_digit())
                && offset[3..5].bytes().all(|b| b.is_ascii_digit()) =>
            {
                (&offset[0..2], &offset[3..5])
            }
            _ => return None,
        };
        let hh: u32 = hh_s.parse().ok()?;
        let mm: u32 = mm_s.parse().ok()?;
        if hh > 23 || mm > 59 {
            return None;
        }
        format!("{date_part}T{time_part}{sign}{hh_s}:{mm_s}")
    };
    // Verify against the exact engine timestamp parser used at SQL bind time.
    goose_ir::types::parse_iso_timestamp_micros(&normalized).ok()?;
    Some(normalized)
}
