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

use std::borrow::Cow;
use std::collections::HashMap;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::parse_date32;
use serde::de::DeserializeSeed;

use crate::IoError;
use crate::text_source::TextFormat;
use crate::text_source::TextScanOptions;
use crate::text_source::csv::CsvCursor;
use crate::text_source::csv::CsvRecord;
use crate::text_source::csv::csv_columns;
use crate::text_source::csv::valid_csv_width;
use crate::text_source::jsonl::JsonObject;
use crate::text_source::jsonl::json_objects;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InferredType {
    Null,
    Boolean,
    Int64,
    UInt64,
    WideInteger,
    Float64,
    Date32,
    TimestampMicros,
    Utf8,
    Variant,
}

impl InferredType {
    pub(crate) fn merge_for(self, other: Self, json_mode: bool) -> Self {
        match (self, other) {
            (Self::Null, t) | (t, Self::Null) => t,
            (a, b) if a == b => a,
            (Self::Int64, Self::UInt64 | Self::WideInteger)
            | (Self::UInt64, Self::Int64 | Self::WideInteger)
            | (Self::WideInteger, Self::Int64 | Self::UInt64) => Self::WideInteger,
            (Self::Int64 | Self::UInt64 | Self::WideInteger, Self::Float64)
            | (Self::Float64, Self::Int64 | Self::UInt64 | Self::WideInteger) => Self::Float64,
            (Self::Date32, Self::TimestampMicros) | (Self::TimestampMicros, Self::Date32) => {
                Self::TimestampMicros
            }
            (Self::Date32 | Self::TimestampMicros, Self::Utf8)
            | (Self::Utf8, Self::Date32 | Self::TimestampMicros)
                if json_mode =>
            {
                Self::Utf8
            }
            (Self::Variant, _) | (_, Self::Variant) if !json_mode => Self::Variant,
            _ if json_mode => Self::Variant,
            _ => Self::Utf8,
        }
    }

    /// Like [`Self::to_data_type`], but a column without values stays `Null`.
    pub(crate) fn known_type(self) -> DataType {
        match self {
            Self::Null => DataType::Null,
            known => known.to_data_type(),
        }
    }

    fn to_data_type(self) -> DataType {
        match self {
            Self::Null | Self::Utf8 => DataType::Utf8,
            Self::Boolean => DataType::Boolean,
            Self::Int64 => DataType::Int64,
            Self::UInt64 => DataType::UInt64,
            Self::WideInteger => DataType::Decimal(20, 0),
            Self::Float64 => DataType::Float64,
            Self::Date32 => DataType::Date32,
            Self::TimestampMicros => DataType::TimestampMicros,
            Self::Variant => DataType::Variant,
        }
    }
}

#[derive(Clone)]
pub(crate) struct SampleField {
    pub(crate) name: String,
    pub(crate) ty: InferredType,
    pub(crate) nullable: bool,
}

pub(crate) fn sample_schema(
    fields: Vec<SampleField>,
    _incomplete: bool,
    options: &TextScanOptions,
) -> exn::Result<Schema, IoError> {
    if fields.is_empty() {
        exn::bail!(IoError::data_corruption(
            "Cannot infer schema from empty text input"
        ));
    }
    Ok(Schema::new(
        fields
            .into_iter()
            .enumerate()
            .map(|(idx, field)| {
                let data_type = options
                    .column_type_override(&field.name, idx)
                    .unwrap_or_else(|| field.ty.to_data_type());
                Field::new(field.name, data_type, true)
            })
            .collect(),
    ))
}

pub(crate) fn infer_schema_from_sample(
    format: TextFormat,
    sample: &[u8],
    options: &TextScanOptions,
    max_records: usize,
    truncated: bool,
    json_document: bool,
    file_key: &str,
) -> exn::Result<Vec<SampleField>, IoError> {
    match format {
        TextFormat::Csv | TextFormat::Tsv => {
            let mut cursor = CsvCursor::new(sample, options.delimiter_for(format), options);
            cursor
                .skip_records(options.skip_leading_records, options.ignore_errors)
                .map_err(|e| {
                    crate::text_source::wrap_csv_error(file_key, Some(cursor.record_line), e)
                })?;
            let headers = csv_columns(&mut cursor, options).map_err(|e| {
                crate::text_source::wrap_csv_error(file_key, Some(cursor.record_line), e)
            })?;
            if truncated && cursor.pos == sample.len() {
                exn::bail!(IoError::data_corruption(
                    crate::text_source::format_csv_error(
                        file_key,
                        Some(cursor.record_line),
                        "CSV header exceeds schema sample budget",
                    )
                ));
            }
            let num_cols = headers.len();
            let overridden: Vec<bool> = headers
                .iter()
                .enumerate()
                .map(|(i, name)| options.column_type_override(name, i).is_some())
                .collect();
            let mut types = vec![InferredType::Null; num_cols];
            let mut nullables = vec![false; num_cols];
            let mut fields = CsvRecord::default();
            let mut seen = 0usize;
            while seen < max_records {
                match cursor.next_fields(&mut fields, options.ignore_errors) {
                    Ok(true) if truncated && cursor.pos == sample.len() => break,
                    Ok(true) => {
                        if fields.len() == 1
                            && num_cols > 1
                            && !fields.quoted(0)
                            && fields
                                .get(sample, 0)
                                .map_err(|e| {
                                    crate::text_source::wrap_csv_error(
                                        file_key,
                                        Some(cursor.record_line),
                                        e,
                                    )
                                })?
                                .is_empty()
                        {
                            continue;
                        }
                        if !valid_csv_width(
                            file_key,
                            cursor.record_line,
                            fields.len(),
                            num_cols,
                            options,
                        )? {
                            continue;
                        }
                        for (i, t_slot) in types.iter_mut().enumerate() {
                            if overridden[i] {
                                continue;
                            }
                            if i < fields.len() {
                                let raw = fields.get(sample, i).map_err(|e| {
                                    crate::text_source::wrap_csv_error(
                                        file_key,
                                        Some(cursor.record_line),
                                        e,
                                    )
                                })?;
                                if fields.quoted(i) {
                                    *t_slot = t_slot.merge_for(InferredType::Utf8, false);
                                } else if !is_null_text_with(raw, options)
                                    && (options.all_varchar
                                        || !is_null_text_with(raw.trim(), options))
                                {
                                    *t_slot = if options.all_varchar {
                                        InferredType::Utf8
                                    } else {
                                        t_slot.merge_for(infer_text_value_type(raw), false)
                                    };
                                } else {
                                    nullables[i] = true;
                                }
                            } else {
                                nullables[i] = true;
                            }
                        }
                        seen += 1;
                    }
                    Ok(false) => break,
                    Err(_) if truncated && cursor.pos == sample.len() => {
                        // Sample prefix may have truncated mid-record at 2 MiB; stop sampling.
                        break;
                    }
                    Err(e) => {
                        return Err(crate::text_source::wrap_csv_error(
                            file_key,
                            Some(cursor.record_line),
                            e,
                        ));
                    }
                }
            }
            Ok(headers
                .into_iter()
                .enumerate()
                .map(|(i, name)| SampleField {
                    name,
                    ty: types[i],
                    nullable: nullables[i] || seen == 0 || types[i] == InferredType::Null,
                })
                .collect())
        }
        TextFormat::Jsonl => {
            let sample = if truncated && !json_document {
                &sample[..sample
                    .iter()
                    .rposition(|&b| b == b'\n')
                    .map_or(0, |i| i + 1)]
            } else {
                sample
            };
            let mut col_order: Vec<String> = Vec::new();
            let mut col_idx_map: HashMap<String, usize> = HashMap::new();
            let mut col_types: Vec<InferredType> = Vec::new();
            let mut col_present_count: Vec<usize> = Vec::new();
            let mut col_has_null: Vec<bool> = Vec::new();
            let mut records_seen = 0usize;

            let sample = sample.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(sample);
            let mut document =
                crate::text_source::document::DocumentRecords::new(sample, json_document);
            let mut bytes = Vec::new();
            let objects: Box<dyn Iterator<Item = exn::Result<JsonObject, IoError>>> =
                if json_document || options.skip_leading_records > 0 {
                    for _ in 0..options.skip_leading_records {
                        if !document.next(
                            &mut bytes,
                            crate::text_stream::MAX_TEXT_RECORD_BYTES,
                            truncated,
                        )? {
                            break;
                        }
                    }
                    Box::new(std::iter::from_fn(|| {
                        loop {
                            match document.next(
                                &mut bytes,
                                crate::text_stream::MAX_TEXT_RECORD_BYTES,
                                truncated,
                            ) {
                                Ok(true) => match serde_json::from_slice::<JsonObject>(&bytes) {
                                    Ok(obj) => return Some(Ok(obj)),
                                    Err(_) if options.ignore_errors => continue,
                                    Err(e) => {
                                        return Some(Err(IoError::data_corruption(format!(
                                            "Invalid JSON object: {e}"
                                        ))
                                        .into()));
                                    }
                                },
                                Ok(false) => return None,
                                Err(e) => return Some(Err(e)),
                            }
                        }
                    }))
                } else {
                    Box::new(json_objects(sample, options.ignore_errors, truncated))
                };
            for obj in objects.take(max_records) {
                let obj = obj?;
                for (k, v) in obj.0 {
                    let idx = match col_idx_map.get(&k) {
                        Some(&i) => i,
                        None => {
                            let i = col_order.len();
                            col_order.push(k.clone());
                            col_idx_map.insert(k, i);
                            col_types.push(InferredType::Null);
                            col_present_count.push(0);
                            col_has_null.push(records_seen > 0);
                            i
                        }
                    };
                    col_present_count[idx] += 1;
                    if v == InferredType::Null {
                        col_has_null[idx] = true;
                    } else {
                        col_types[idx] = col_types[idx].merge_for(v, true);
                    }
                }
                records_seen += 1;
            }

            Ok(col_order
                .into_iter()
                .enumerate()
                .map(|(i, name)| SampleField {
                    name,
                    ty: col_types[i],
                    nullable: col_has_null[i]
                        || col_present_count[i] < records_seen
                        || col_types[i] == InferredType::Null,
                })
                .collect())
        }
    }
}

pub(crate) fn is_null_text_with(raw: &str, options: &TextScanOptions) -> bool {
    raw.is_empty()
        || raw.eq_ignore_ascii_case("null")
        || options
            .null_strings
            .as_ref()
            .is_some_and(|list| list.iter().any(|s| raw == s))
}

fn infer_temporal_or_utf8(s: &str) -> InferredType {
    // Both date parsers require signed or unsigned decimal years and a dash.
    // Avoid building an InvalidSql error for ordinary text such as log messages.
    if !s
        .trim_start()
        .as_bytes()
        .first()
        .is_some_and(|c| c.is_ascii_digit() || matches!(c, b'-' | b'+'))
        || !s.contains('-')
    {
        return InferredType::Utf8;
    }
    if parse_date32(s).is_ok() {
        InferredType::Date32
    } else if parse_iso_timestamp_micros(s).is_some() {
        InferredType::TimestampMicros
    } else {
        InferredType::Utf8
    }
}

pub(crate) fn is_leading_plus_or_zero_code(s: &str) -> bool {
    let bytes = s.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    if bytes[0] == b'+' {
        return true;
    }
    let unsigned = bytes.strip_prefix(b"-").unwrap_or(bytes);
    unsigned.len() >= 2 && unsigned[0] == b'0' && unsigned[1].is_ascii_digit()
}

fn is_pure_integer_spelling(s: &str) -> bool {
    let bytes = s.as_bytes();
    let digits = bytes.strip_prefix(b"-").unwrap_or(bytes);
    !digits.is_empty() && digits.iter().all(u8::is_ascii_digit)
}

fn infer_text_value_type(raw: &str) -> InferredType {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return InferredType::Null;
    }
    if trimmed.eq_ignore_ascii_case("true") || trimmed.eq_ignore_ascii_case("false") {
        return InferredType::Boolean;
    }
    if !is_leading_plus_or_zero_code(trimmed) {
        if trimmed.parse::<i64>().is_ok() {
            return InferredType::Int64;
        }
        if trimmed.parse::<u64>().is_ok() {
            return InferredType::UInt64;
        }
        if is_pure_integer_spelling(trimmed) {
            return InferredType::Utf8;
        }
        if trimmed.parse::<f64>().is_ok_and(|v| v.is_finite()) {
            return InferredType::Float64;
        }
    }
    infer_temporal_or_utf8(trimmed)
}

// Nested JSON is always Variant. Visit its scalar values to preserve normal JSON
// validation (including numeric overflow and UTF-8) without constructing a DOM.
#[derive(Clone, Copy)]
pub(crate) struct JsonTypeVisitor {
    classify_string: bool,
}

impl JsonTypeVisitor {
    pub(crate) const VALIDATE: Self = Self {
        classify_string: false,
    };
}

impl<'de> DeserializeSeed<'de> for JsonTypeVisitor {
    type Value = InferredType;
    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        de.deserialize_any(self)
    }
}

impl<'de> serde::Deserialize<'de> for InferredType {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        JsonTypeVisitor {
            classify_string: true,
        }
        .deserialize(de)
    }
}
impl<'de> serde::de::Visitor<'de> for JsonTypeVisitor {
    type Value = InferredType;
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a JSON value")
    }
    fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
        Ok(InferredType::Boolean)
    }
    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(InferredType::Null)
    }
    fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
        Ok(InferredType::Int64)
    }
    fn visit_u64<E>(self, n: u64) -> Result<Self::Value, E> {
        Ok(if i64::try_from(n).is_ok() {
            InferredType::Int64
        } else {
            InferredType::UInt64
        })
    }
    fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
        Ok(InferredType::Float64)
    }
    fn visit_str<E>(self, s: &str) -> Result<Self::Value, E> {
        Ok(if self.classify_string {
            infer_temporal_or_utf8(s)
        } else {
            InferredType::Utf8
        })
    }
    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let nested = Self::VALIDATE;
        while seq.next_element_seed(nested)?.is_some() {}
        Ok(InferredType::Variant)
    }
    fn visit_map<M: serde::de::MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        let nested = Self::VALIDATE;
        while map.next_key_seed(nested)?.is_some() {
            map.next_value_seed(nested)?;
        }
        Ok(InferredType::Variant)
    }
}
fn timestamp(raw: &str) -> Option<i64> {
    parse_iso_timestamp_micros(raw).or_else(|| {
        parse_date32(raw)
            .ok()
            .and_then(|d| i64::from(d).checked_mul(86_400_000_000))
    })
}

fn hex_word(text: &str, scratch: Option<&mut Vec<u8>>) -> Option<u128> {
    let hex = text.strip_prefix(r"\x")?;
    match scratch {
        Some(bytes) => goose_ir::types::decode_hex_into(hex, bytes).is_ok(),
        None => hex.len().is_multiple_of(2) && hex.bytes().all(|b| b.is_ascii_hexdigit()),
    }
    .then_some(0)
}

fn primitive_word<const JSON: bool>(raw: &str, dt: &DataType) -> Option<u128> {
    let number = || serde_json::from_str::<serde_json::Number>(raw).ok();
    macro_rules! integer {
        ($ty:ty) => {{
            // RawValue has already checked JSON syntax. Integer text converts
            // directly, except the signed zero that serde may classify as a float.
            if JSON && raw == "-0" {
                let n = number()?;
                let v = n
                    .as_i64()
                    .map(i128::from)
                    .or_else(|| n.as_u64().map(i128::from))?;
                <$ty>::try_from(v).ok()? as u128
            } else {
                raw.parse::<$ty>().ok()? as u128
            }
        }};
    }
    Some(match dt {
        DataType::Boolean if JSON => u128::from(raw.parse::<bool>().ok()?),
        DataType::Boolean if raw.eq_ignore_ascii_case("true") => 1,
        DataType::Boolean if raw.eq_ignore_ascii_case("false") => 0,
        DataType::Int8 => integer!(i8),
        DataType::Int16 => integer!(i16),
        DataType::Int32 => integer!(i32),
        DataType::Int64 => integer!(i64),
        DataType::UInt8 => integer!(u8),
        DataType::UInt16 => integer!(u16),
        DataType::UInt32 => integer!(u32),
        DataType::UInt64 => integer!(u64),
        // JSON number syntax is a subset of the correctly rounded standard float
        // grammar. JSON has no spelling for a non-finite value.
        DataType::Float32 => {
            let value = raw.parse::<f32>().ok()?;
            let value = if JSON {
                value.is_finite().then_some(value)?
            } else {
                finite_or_spelled(raw, value, f32::is_finite)?
            };
            u128::from(value.to_bits())
        }
        DataType::Float64 => {
            let value = raw.parse::<f64>().ok()?;
            let value = if JSON {
                value.is_finite().then_some(value)?
            } else {
                finite_or_spelled(raw, value, f64::is_finite)?
            };
            u128::from(value.to_bits())
        }
        _ => return None,
    })
}

/// Decimal digits that round to infinity overflow the type, like an out-of-range
/// integer. Only the literal spellings `inf`, `infinity` and `NaN` are non-finite.
fn finite_or_spelled<F: Copy>(raw: &str, value: F, is_finite: fn(F) -> bool) -> Option<F> {
    (is_finite(value) || !raw.bytes().any(|b| b.is_ascii_digit())).then_some(value)
}

fn temporal_or_decimal(raw: &str, dt: &DataType) -> Option<u128> {
    match dt {
        DataType::Date32 => Some(parse_date32(raw).ok()? as u128),
        DataType::TimestampMicros => Some(timestamp(raw)? as u128),
        DataType::Decimal(p, s) => {
            Some(goose_ir::decimal::parse_coefficient(raw, *p, *s).ok()? as u128)
        }
        _ => None,
    }
}

/// Prove that ordinary decimal spellings fit the declared type without computing
/// unused values. Wider magnitudes, exponents, null markers and calendar edge cases
/// continue through the same conversion used for projected fields.
#[inline]
pub fn csv_value_fits(raw: &[u8], dt: &DataType) -> bool {
    let digits = raw.strip_prefix(b"-").unwrap_or(raw);
    let width = match dt {
        DataType::Int8 | DataType::UInt8 => 2,
        DataType::Int16 | DataType::UInt16 => 4,
        DataType::Int32 | DataType::UInt32 => 9,
        DataType::Int64 | DataType::UInt64 => 18,
        DataType::Float32 | DataType::Float64 => {
            // All magnitudes with at most 38 (or 308) decimal digits are finite.
            // Wider spellings need the same rounded conversion as projected fields.
            let limit = if *dt == DataType::Float32 { 38 } else { 308 };
            let mut dot = false;
            return digits.len() <= limit
                && !digits.is_empty()
                && digits != b"."
                && digits.iter().all(|&b| {
                    b.is_ascii_digit() || (b == b'.' && !std::mem::replace(&mut dot, true))
                });
        }
        DataType::Date32 | DataType::TimestampMicros => {
            return raw.len() == 10
                && raw[4] == b'-'
                && raw[7] == b'-'
                && raw[..4].iter().all(u8::is_ascii_digit)
                && (b"01".as_slice()..=b"12".as_slice()).contains(&&raw[5..7])
                && raw[5..7].iter().all(u8::is_ascii_digit)
                && (b"01".as_slice()..=b"28".as_slice()).contains(&&raw[8..])
                && raw[8..].iter().all(u8::is_ascii_digit);
        }
        _ => return false,
    };
    !digits.is_empty()
        && digits.len() <= width
        && (digits.len() == raw.len() || dt.is_signed_integer())
        && !(digits.len() >= 2 && digits[0] == b'0')
        && digits.iter().all(u8::is_ascii_digit)
}

/// Passing no binary scratch validates a skipped field without materializing its bytes.
#[cfg(feature = "test-utils")]
#[cfg(feature = "test-utils")]
pub fn csv_word(
    raw: &str,
    dt: &DataType,
    options: &TextScanOptions,
    binary: Option<&mut Vec<u8>>,
) -> exn::Result<Option<u128>, IoError> {
    csv_word_with_column(raw, dt, options, None, binary)
}

pub(crate) fn csv_word_with_column(
    raw: &str,
    dt: &DataType,
    options: &TextScanOptions,
    strict_inferred_col: Option<&str>,
    binary: Option<&mut Vec<u8>>,
) -> exn::Result<Option<u128>, IoError> {
    let text = raw.trim();
    if *dt == DataType::Null || is_null_text_with(raw, options) || is_null_text_with(text, options)
    {
        return Ok(None);
    }
    if let Some(col_name) = strict_inferred_col
        && matches!(dt, DataType::Int64 | DataType::UInt64)
        && is_leading_plus_or_zero_code(text)
    {
        exn::bail!(IoError::data_corruption(format!(
            "Invalid inferred {dt} value {raw:?} in column '{col_name}' (leading zero or '+' would be lost); specify types => {{'{col_name}': 'VARCHAR'}} or increase sample_size"
        )));
    }
    let word = match dt {
        DataType::Binary => hex_word(text, binary),
        DataType::Date32 | DataType::TimestampMicros | DataType::Decimal(..) => {
            temporal_or_decimal(text, dt)
        }
        _ => primitive_word::<false>(text, dt),
    };
    word.map(Some).ok_or_else(|| {
        IoError::data_corruption(format!("Invalid {dt} value {raw:?} in CSV record")).into()
    })
}

#[derive(serde::Deserialize)]
pub(crate) struct JsonText<'a>(#[serde(borrow)] pub(crate) Cow<'a, str>);

pub fn json_word(
    raw: &str,
    dt: &DataType,
    binary: Option<&mut Vec<u8>>,
) -> exn::Result<Option<u128>, IoError> {
    if *dt == DataType::Null {
        JsonTypeVisitor::VALIDATE
            .deserialize(&mut serde_json::Deserializer::from_str(raw))
            .map_err(|e| IoError::data_corruption(format!("Invalid JSONL value: {e}")))?;
    }
    if raw == "null" || *dt == DataType::Null {
        return Ok(None);
    }
    let text = || serde_json::from_str::<JsonText<'_>>(raw).ok().map(|t| t.0);
    let word = match dt {
        DataType::Binary => text().and_then(|s| hex_word(&s, binary)),
        DataType::Decimal(..) if !raw.starts_with('"') => temporal_or_decimal(raw, dt),
        DataType::Date32 | DataType::TimestampMicros | DataType::Decimal(..) => {
            text().and_then(|s| temporal_or_decimal(s.trim(), dt))
        }
        _ => primitive_word::<true>(raw, dt),
    };
    word.map(Some).ok_or_else(|| {
        IoError::data_corruption(format!("JSONL value cannot be converted to {dt}")).into()
    })
}

pub fn parse_iso_timestamp_micros(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if !s.contains(['T', 't', ' ']) {
        return None;
    }
    if let Ok(micros) = goose_ir::types::parse_iso_timestamp_micros(s) {
        return Some(micros);
    }
    if let Ok(dt) = s.parse::<jiff::Timestamp>() {
        return i64::try_from(dt.as_nanosecond().div_euclid(1_000)).ok();
    }
    None
}
