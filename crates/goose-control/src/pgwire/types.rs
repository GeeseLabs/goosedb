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

//! PostgreSQL type OIDs, result encoding and parameter decoding.

use std::fmt::Write as _;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use serde_json::Value;
use serde_json::json;

use crate::pgwire::protocol::PgError;

const BOOL: u32 = 16;
const BYTEA: u32 = 17;
const NAME: u32 = 19;
pub(crate) const INT8: u32 = 20;
pub(crate) const INT2: u32 = 21;
pub(crate) const INT4: u32 = 23;
const TEXT: u32 = 25;
const OID: u32 = 26;
const JSON: u32 = 114;
const FLOAT4: u32 = 700;
const FLOAT8: u32 = 701;
const UNKNOWN: u32 = 705;
const BPCHAR: u32 = 1042;
const VARCHAR: u32 = 1043;
const DATE: u32 = 1082;
const TIMESTAMP: u32 = 1114;
const TIMESTAMPTZ: u32 = 1184;
const NUMERIC: u32 = 1700;
const JSONB: u32 = 3802;

/// Binary dates and timestamps count from 2000-01-01.
const EPOCH_DAYS: i32 = 10_957;
const EPOCH_MICROS: i64 = EPOCH_DAYS as i64 * 86_400_000_000;
const NUMERIC_NEGATIVE: u16 = 0x4000;
const MAX_DECIMAL_DIGITS: usize = 38;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Column {
    pub name: String,
    pub oid: u32,
    pub width: i16,
    pub modifier: i32,
}

impl Column {
    pub fn text(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            oid: TEXT,
            width: -1,
            modifier: -1,
        }
    }
}

pub(crate) fn columns(schema: &Schema) -> Vec<Column> {
    let column = |field: &goose_ir::Field| {
        let (oid, width) = match field.data_type {
            DataType::Boolean => (BOOL, 1),
            DataType::Int8 | DataType::Int16 | DataType::UInt8 => (INT2, 2),
            DataType::Int32 | DataType::UInt16 => (INT4, 4),
            DataType::Int64 | DataType::UInt32 => (INT8, 8),
            DataType::Float32 => (FLOAT4, 4),
            DataType::Float64 => (FLOAT8, 8),
            DataType::Decimal(..) | DataType::UInt64 => (NUMERIC, -1),
            DataType::Binary => (BYTEA, -1),
            DataType::Variant => (JSON, -1),
            DataType::Date32 => (DATE, 4),
            DataType::TimestampMicros => (TIMESTAMPTZ, 8),
            _ => (TEXT, -1),
        };
        let modifier = match field.data_type {
            DataType::Decimal(p, s) if s >= 0 => ((i32::from(p) << 16) | i32::from(s)) + 4,
            _ => -1,
        };
        Column {
            name: field.name.clone(),
            oid,
            width,
            modifier,
        }
    };
    schema.fields().iter().map(column).collect()
}

/// Appends one `DataRow` field: a length and the value, or -1 for NULL.
pub(crate) fn encode(out: &mut Vec<u8>, value: &ScalarValue, binary: bool) {
    if matches!(value, ScalarValue::Null(_)) {
        out.extend_from_slice(&(-1_i32).to_be_bytes());
        return;
    }
    let start = out.len();
    out.extend_from_slice(&[0; 4]);
    if binary {
        encode_binary(out, value);
    } else {
        encode_text(out, value);
    }
    let length = (out.len() - start - 4) as i32;
    out[start..start + 4].copy_from_slice(&length.to_be_bytes());
}

fn encode_text(out: &mut Vec<u8>, value: &ScalarValue) {
    let text = match value {
        ScalarValue::Utf8(s) => return out.extend_from_slice(s.as_bytes()),
        ScalarValue::Boolean(b) => if *b { "t" } else { "f" }.to_owned(),
        ScalarValue::Float32(v) => float_text(f64::from(*v), v),
        ScalarValue::Float64(v) => float_text(*v, v),
        ScalarValue::Variant(v) => v.to_json_string(),
        ScalarValue::Date32(_) => era_text(value.to_string()),
        ScalarValue::TimestampMicros(_) => era_text(format!("{value}+00")),
        other => other.to_string(),
    };
    out.extend_from_slice(text.as_bytes());
}

/// Shortest text that reads back as the same value, with exponents for very large and
/// very small magnitudes.
fn float_text(wide: f64, value: &(impl std::fmt::Display + std::fmt::LowerExp)) -> String {
    let magnitude = wide.abs();
    if wide.is_infinite() {
        if wide > 0.0 { "Infinity" } else { "-Infinity" }.to_owned()
    } else if magnitude != 0.0 && !(1e-4..1e15).contains(&magnitude) && !wide.is_nan() {
        format!("{value:e}")
    } else {
        value.to_string()
    }
}

/// Clients expect plain years past 9999 and a `BC` suffix for years before 1.
fn era_text(text: String) -> String {
    if let Some(plain) = text.strip_prefix('+') {
        return plain.to_owned();
    }
    let (sign, digits) = match text.strip_prefix('-') {
        Some(rest) => (1, rest),
        None => (0, text.as_str()),
    };
    match digits.split_once('-') {
        Some((year, rest)) if sign == 1 || year == "0000" => {
            let year = year.parse::<i64>().unwrap_or_default() + 1;
            format!("{year:04}-{rest} BC")
        }
        _ => text,
    }
}

fn encode_binary(out: &mut Vec<u8>, value: &ScalarValue) {
    match value {
        ScalarValue::Boolean(v) => out.push(u8::from(*v)),
        ScalarValue::Int8(v) => out.extend_from_slice(&i16::from(*v).to_be_bytes()),
        ScalarValue::UInt8(v) => out.extend_from_slice(&i16::from(*v).to_be_bytes()),
        ScalarValue::Int16(v) => out.extend_from_slice(&v.to_be_bytes()),
        ScalarValue::UInt16(v) => out.extend_from_slice(&i32::from(*v).to_be_bytes()),
        ScalarValue::Int32(v) => out.extend_from_slice(&v.to_be_bytes()),
        ScalarValue::UInt32(v) => out.extend_from_slice(&i64::from(*v).to_be_bytes()),
        ScalarValue::Int64(v) => out.extend_from_slice(&v.to_be_bytes()),
        ScalarValue::Float32(v) => out.extend_from_slice(&v.to_be_bytes()),
        ScalarValue::Float64(v) => out.extend_from_slice(&v.to_be_bytes()),
        ScalarValue::Date32(v) => {
            out.extend_from_slice(&v.saturating_sub(EPOCH_DAYS).to_be_bytes());
        }
        ScalarValue::TimestampMicros(v) => {
            out.extend_from_slice(&v.saturating_sub(EPOCH_MICROS).to_be_bytes());
        }
        ScalarValue::Binary(v) => out.extend_from_slice(v),
        ScalarValue::UInt64(_) | ScalarValue::Decimal128(..) => {
            encode_numeric(out, &value.to_string());
        }
        _ => encode_text(out, value),
    }
}

/// Writes plain decimal text as base-10000 digit groups.
fn encode_numeric(out: &mut Vec<u8>, text: &str) {
    let (sign, digits) = match text.strip_prefix('-') {
        Some(rest) => (NUMERIC_NEGATIVE, rest),
        None => (0, text),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let padded = format!(
        "{}{whole}{fraction}{}",
        "0".repeat(whole.len().next_multiple_of(4) - whole.len()),
        "0".repeat(fraction.len().next_multiple_of(4) - fraction.len()),
    );
    let groups: Vec<u16> = padded
        .as_bytes()
        .chunks(4)
        .map(|c| c.iter().fold(0, |n, b| n * 10 + u16::from(b - b'0')))
        .collect();
    let first = groups.iter().position(|g| *g != 0);
    let last = groups.iter().rposition(|g| *g != 0);
    let (significant, weight) = match (first, last) {
        (Some(a), Some(b)) => (
            &groups[a..=b],
            whole.len().div_ceil(4) as i16 - 1 - a as i16,
        ),
        _ => (&[][..], 0),
    };
    out.extend_from_slice(&(significant.len() as u16).to_be_bytes());
    out.extend_from_slice(&weight.to_be_bytes());
    out.extend_from_slice(&sign.to_be_bytes());
    out.extend_from_slice(&(fraction.len() as u16).to_be_bytes());
    for group in significant {
        out.extend_from_slice(&group.to_be_bytes());
    }
}

fn decode_numeric(raw: &[u8]) -> Option<String> {
    let words: Vec<u16> = raw
        .chunks(2)
        .map(|c| Some(u16::from_be_bytes(c.try_into().ok()?)))
        .collect::<Option<_>>()?;
    let [count, weight, sign, scale, groups @ ..] = words.as_slice() else {
        return None;
    };
    let (weight, scale) = (i32::from(*weight as i16), usize::from(*scale));
    let whole = usize::try_from(weight + 1).unwrap_or(0);
    if groups.len() != usize::from(*count)
        || groups.iter().any(|g| *g > 9999)
        || !matches!(*sign, 0 | NUMERIC_NEGATIVE)
        || whole > MAX_DECIMAL_DIGITS.div_ceil(4)
        || scale > MAX_DECIMAL_DIGITS
    {
        return None;
    }
    // Group `i` holds the digits with weight 10000^(weight - i).
    let group = |power: i32| {
        usize::try_from(weight - power)
            .ok()
            .and_then(|i| groups.get(i))
            .copied()
            .unwrap_or(0)
    };
    let mut text = String::from(if *sign == 0 { "" } else { "-" });
    if whole == 0 {
        text.push('0');
    }
    for power in (0..whole as i32).rev() {
        let _ = write!(text, "{:04}", group(power));
    }
    if scale > 0 {
        let mut fraction = String::new();
        for power in 1..=scale.div_ceil(4) as i32 {
            let _ = write!(fraction, "{:04}", group(-power));
        }
        text.push('.');
        text.push_str(&fraction[..scale]);
    }
    Some(text)
}

fn engine_type(oid: u32) -> Option<&'static str> {
    Some(match oid {
        BOOL => "BOOLEAN",
        INT2 => "SMALLINT",
        INT4 => "INTEGER",
        INT8 | OID => "BIGINT",
        FLOAT4 => "REAL",
        FLOAT8 => "DOUBLE",
        NUMERIC => "DECIMAL",
        BYTEA => "VARBINARY",
        DATE => "DATE",
        TIMESTAMP => "TIMESTAMP",
        TIMESTAMPTZ => "TIMESTAMPTZ",
        JSON => "JSON",
        JSONB => "JSONB",
        0 | TEXT | VARCHAR | BPCHAR | NAME | UNKNOWN => "VARCHAR",
        _ => return None,
    })
}

fn typed(oid: u32, value: Value) -> Result<Value, PgError> {
    let ty = engine_type(oid).ok_or_else(|| {
        PgError::new(
            "0A000",
            format!("Parameters of type OID {oid} are not supported"),
        )
    })?;
    Ok(json!({"type": ty, "value": value}))
}

pub(crate) fn cast_oid(name: &str) -> Option<u32> {
    Some(match name.to_ascii_uppercase().as_str() {
        "BOOL" | "BOOLEAN" => BOOL,
        "TINYINT" | "SMALLINT" | "INT2" | "INT16" => INT2,
        "INT" | "INT4" | "INTEGER" | "INT32" => INT4,
        "BIGINT" | "INT8" | "INT64" => INT8,
        "REAL" | "FLOAT4" | "FLOAT32" => FLOAT4,
        "FLOAT" | "DOUBLE" | "FLOAT8" | "FLOAT64" => FLOAT8,
        "DEC" | "DECIMAL" | "NUMERIC" => NUMERIC,
        "BYTEA" | "BINARY" | "VARBINARY" | "BLOB" => BYTEA,
        "DATE" => DATE,
        "TIMESTAMP" | "TIMESTAMPTZ" => TIMESTAMPTZ,
        "JSON" => JSON,
        "JSONB" => JSONB,
        "VARCHAR" | "STRING" | "TEXT" | "CHAR" | "CHARACTER" => TEXT,
        _ => return None,
    })
}

/// Types tried, in order, for a parameter whose type the client left open.
pub(crate) const INFERRED: [u32; 5] = [TEXT, INT8, FLOAT8, BOOL, TIMESTAMP];

/// A typed NULL, which describes a statement before its values are known.
pub(crate) fn placeholder(oid: u32) -> Result<Value, PgError> {
    typed(oid, Value::Null)
}

/// `LIMIT` and `OFFSET` accept only a plain integer literal.
pub(crate) fn row_count(value: Value) -> Value {
    match value["value"].as_str().map(|n| n.trim().parse::<u64>()) {
        Some(Ok(n)) => json!(n),
        _ => value,
    }
}

/// Corrects an inferred type that cannot hold the text now bound to it: a fraction for an
/// integer, or the `2025-01-01 +08` form that drivers use for dates.
pub(crate) fn refine_inferred(oid: u32, raw: Option<&[u8]>) -> u32 {
    let Some(text) = raw.and_then(|raw| std::str::from_utf8(raw).ok()) else {
        return oid;
    };
    let offset_date = || {
        text.split_once(' ').is_some_and(|(date, offset)| {
            date.len() == 10
                && goose_ir::types::parse_date32(date).is_ok()
                && offset.starts_with(['+', '-'])
                && offset[1..].bytes().all(|b| b.is_ascii_digit() || b == b':')
        })
    };
    match oid {
        INT8 if text.trim().parse::<i64>().is_err() => NUMERIC,
        TEXT if offset_date() => DATE,
        _ => oid,
    }
}

pub(crate) fn decode_parameter(
    oid: u32,
    binary: bool,
    raw: Option<&[u8]>,
) -> Result<Value, PgError> {
    let Some(raw) = raw else {
        return typed(oid, Value::Null);
    };
    let value = if binary {
        decode_binary(oid, raw)
    } else {
        decode_text(oid, raw)
    };
    let code = if binary { "22P03" } else { "22P02" };
    typed(
        oid,
        value.ok_or_else(|| {
            PgError::new(
                code,
                format!("Invalid value for a parameter of type OID {oid}"),
            )
        })?,
    )
}

fn decode_text(oid: u32, raw: &[u8]) -> Option<Value> {
    let text = std::str::from_utf8(raw).ok()?;
    Some(match oid {
        BOOL => match text.trim().to_ascii_lowercase().as_str() {
            "t" | "true" | "1" | "y" | "yes" | "on" => json!(true),
            "f" | "false" | "0" | "n" | "no" | "off" => json!(false),
            _ => return None,
        },
        BYTEA => {
            let hex = text
                .strip_prefix("\\x")
                .or_else(|| text.strip_prefix("\\X"))?;
            if hex
                .split_ascii_whitespace()
                .any(|s| !s.len().is_multiple_of(2) || !s.bytes().all(|b| b.is_ascii_hexdigit()))
            {
                return None;
            }
            json!(hex.split_ascii_whitespace().collect::<String>())
        }
        DATE => json!(decode_pg_date(text)?),
        TIMESTAMP => match wall_clock(text) {
            date if date.len() == 10 => json!(format!("{date} 00:00:00")),
            time => json!(time),
        },
        TIMESTAMPTZ => match text.trim() {
            date if date.len() == 10 => json!(format!("{date} 00:00:00Z")),
            time => match time
                .char_indices()
                .skip(10)
                .find(|(_, c)| matches!(c, '+' | '-' | 'Z' | 'z'))
            {
                Some((i, _)) => json!(format!("{}{}", time[..i].trim_end(), &time[i..])),
                None => json!(format!("{time}Z")),
            },
        },
        _ => json!(text),
    })
}

/// Strictly parses a PostgreSQL text `DATE`, supporting 4+ digit years, `BC`/`AD` era
/// suffixes, and driver-appended UTC offsets while rejecting trailing garbage.
fn decode_pg_date(text: &str) -> Option<String> {
    let trimmed = text.trim();
    let (date_part, trailing) = match trimmed.find(|c: char| c.is_ascii_whitespace()) {
        Some(idx) => (&trimmed[..idx], trimmed[idx..].trim()),
        None => (trimmed, ""),
    };
    let is_bc = if trailing.is_empty() || trailing.eq_ignore_ascii_case("AD") {
        false
    } else if trailing.eq_ignore_ascii_case("BC") {
        true
    } else if is_valid_utc_offset(trailing) {
        false
    } else {
        return None;
    };

    let mut parts = date_part.split('-');
    let year_s = parts.next()?;
    let month_s = parts.next()?;
    let day_s = parts.next()?;
    if parts.next().is_some()
        || year_s.len() < 4
        || month_s.len() != 2
        || day_s.len() != 2
        || !year_s.bytes().all(|b| b.is_ascii_digit())
        || !month_s.bytes().all(|b| b.is_ascii_digit())
        || !day_s.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let year: i32 = year_s.parse().ok()?;
    let iso = if is_bc {
        if year <= 0 {
            return None;
        }
        let astro_year = 1_i32.checked_sub(year)?;
        if astro_year < 0 {
            format!("-{:04}-{month_s}-{day_s}", astro_year.unsigned_abs())
        } else {
            format!("{astro_year:04}-{month_s}-{day_s}")
        }
    } else {
        if year == 0 {
            return None;
        }
        format!("{year_s}-{month_s}-{day_s}")
    };
    goose_ir::types::parse_date32(&iso).ok()?;
    Some(iso)
}

fn is_valid_utc_offset(s: &str) -> bool {
    if s.eq_ignore_ascii_case("Z") {
        return true;
    }
    let Some(rest) = s.strip_prefix(['+', '-']) else {
        return false;
    };
    let (hh_s, mm_s) = match rest.len() {
        2 if rest.bytes().all(|b| b.is_ascii_digit()) => (rest, "00"),
        4 if rest.bytes().all(|b| b.is_ascii_digit()) => (&rest[..2], &rest[2..4]),
        5 if rest.as_bytes()[2] == b':'
            && rest[..2].bytes().all(|b| b.is_ascii_digit())
            && rest[3..5].bytes().all(|b| b.is_ascii_digit()) =>
        {
            (&rest[..2], &rest[3..5])
        }
        _ => return false,
    };
    let Ok(hh) = hh_s.parse::<u32>() else {
        return false;
    };
    let Ok(mm) = mm_s.parse::<u32>() else {
        return false;
    };
    hh <= 23 && mm <= 59
}

/// Drops the UTC offset that drivers append to values without a time zone, such as
/// `2025-01-01 09:30:00+08`. The wall-clock time is what the client meant.
fn wall_clock(text: &str) -> &str {
    let text = text.trim();
    let offset = text
        .char_indices()
        .skip(10)
        .find(|(_, c)| matches!(c, '+' | '-' | 'Z' | 'z'));
    offset.map_or(text, |(i, _)| text[..i].trim_end())
}

fn decode_binary(oid: u32, raw: &[u8]) -> Option<Value> {
    let micros = || {
        i64::from_be_bytes(raw.try_into().ok()?)
            .checked_add(EPOCH_MICROS)
            .map(goose_ir::format_timestamp_micros)
    };
    Some(match oid {
        BOOL => match raw {
            [byte] => json!(*byte != 0),
            _ => return None,
        },
        INT2 => json!(i16::from_be_bytes(raw.try_into().ok()?).to_string()),
        INT4 => json!(i32::from_be_bytes(raw.try_into().ok()?).to_string()),
        INT8 => json!(i64::from_be_bytes(raw.try_into().ok()?).to_string()),
        OID => json!(u32::from_be_bytes(raw.try_into().ok()?).to_string()),
        FLOAT4 => json!(format!("{:e}", f32::from_be_bytes(raw.try_into().ok()?))),
        FLOAT8 => json!(format!("{:e}", f64::from_be_bytes(raw.try_into().ok()?))),
        NUMERIC => json!(decode_numeric(raw)?),
        DATE => json!(goose_ir::format_date32(
            i32::from_be_bytes(raw.try_into().ok()?).checked_add(EPOCH_DAYS)?
        )),
        TIMESTAMP => json!(micros()?),
        TIMESTAMPTZ => json!(format!("{}Z", micros()?)),
        BYTEA => {
            let mut hex = String::with_capacity(raw.len() * 2);
            for byte in raw {
                let _ = write!(hex, "{byte:02x}");
            }
            json!(hex)
        }
        // The JSONB binary form is a version byte followed by JSON text.
        JSONB => json!(std::str::from_utf8(raw.strip_prefix(&[1])?).ok()?),
        _ => json!(std::str::from_utf8(raw).ok()?),
    })
}
