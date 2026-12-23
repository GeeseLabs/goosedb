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

use std::cell::RefCell;
use std::path::Path;

use goose_ir::GlobalContext;
use serde::Deserialize;
use serde::Deserializer;
use serde::de;
use serde::de::Error;
use serde_json::Map;
use serde_json::Number;
use serde_json::Value;
use serde_json::json;

use super::TableFormatSpec;
use super::WorkspaceSpec;
use crate::IoError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkspaceFormat {
    Toml,
    Yaml,
    Json,
}

impl WorkspaceFormat {
    /// Only the extensionless Goosefile requires reading the file.
    pub fn from_path(path: impl AsRef<Path>) -> exn::Result<Self, IoError> {
        let path = path.as_ref();
        if path.file_name().is_some_and(|name| name == "Goosefile") {
            return Ok(Self::sniff(&read(path)?));
        }
        match path
            .extension()
            .and_then(|s| s.to_str())
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("json") => Ok(Self::Json),
            Some("toml") => Ok(Self::Toml),
            Some("yaml" | "yml") => Ok(Self::Yaml),
            _ => exn::bail!(IoError::invalid_sql(
                "Expected Goosefile or a .toml, .yaml, .yml or .json file"
            )),
        }
    }

    pub fn sniff(src: &str) -> Self {
        let trimmed = src.trim_start_matches('\u{feff}');
        let first = trimmed
            .lines()
            .map(str::trim_start)
            .find(|line| !line.is_empty() && !line.starts_with('#'))
            .unwrap_or_default();
        if first.is_empty() {
            Self::Toml
        } else if first.starts_with('{') {
            if serde_json::from_str::<de::IgnoredAny>(trimmed).is_ok() {
                Self::Json
            } else {
                Self::Yaml
            }
        } else if first.starts_with('[')
            || first
                .find(['=', ':'])
                .is_some_and(|i| first.as_bytes()[i] == b'=')
        {
            Self::Toml
        } else {
            Self::Yaml
        }
    }
}

fn read(path: &Path) -> exn::Result<String, IoError> {
    const LIMIT: usize = 8 << 20;
    let bytes = GlobalContext::current()
        .read_host_file_limited(path, LIMIT + 1)
        .map_err(|err| crate::local_access_error(path, err))?;
    if bytes.len() > LIMIT {
        exn::bail!(IoError::invalid_sql("Goosefile exceeds 8 MiB"));
    }
    String::from_utf8(bytes).map_err(|_| IoError::invalid_sql("Goosefile must be UTF-8").into())
}

pub(super) fn read_document(path: &Path) -> exn::Result<Value, IoError> {
    let src = read(path)?;
    let format = if path.file_name().is_some_and(|name| name == "Goosefile") {
        WorkspaceFormat::sniff(&src)
    } else {
        WorkspaceFormat::from_path(path)?
    };
    document_with_path(&src, format, Some(path))
}

struct CheckedValue(Value);

impl<'de> Deserialize<'de> for CheckedValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct CheckedVisitor;

        impl<'de> de::Visitor<'de> for CheckedVisitor {
            type Value = CheckedValue;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a valid Goosefile value")
            }

            fn visit_bool<E: de::Error>(self, v: bool) -> Result<Self::Value, E> {
                Ok(CheckedValue(Value::Bool(v)))
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(CheckedValue(Value::Number(v.into())))
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(CheckedValue(Value::Number(v.into())))
            }

            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
                if !v.is_finite() {
                    return Err(E::custom("Non-finite float is not supported in Goosefile"));
                }
                Number::from_f64(v)
                    .map(|n| CheckedValue(Value::Number(n)))
                    .ok_or_else(|| E::custom("Invalid floating-point number"))
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(CheckedValue(Value::String(v.to_owned())))
            }

            fn visit_string<E: de::Error>(self, v: String) -> Result<Self::Value, E> {
                Ok(CheckedValue(Value::String(v)))
            }

            fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(CheckedValue(Value::Null))
            }

            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(CheckedValue(Value::Null))
            }

            fn visit_some<D: Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> Result<Self::Value, D::Error> {
                CheckedValue::deserialize(deserializer)
            }

            fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut items = Vec::new();
                while let Some(CheckedValue(item)) = seq.next_element()? {
                    items.push(item);
                }
                Ok(CheckedValue(Value::Array(items)))
            }

            fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut out = Map::new();
                while let Some((CheckedValue(key), CheckedValue(val))) =
                    map.next_entry::<CheckedValue, CheckedValue>()?
                {
                    let Value::String(key) = key else {
                        return Err(A::Error::custom("mapping keys must be strings"));
                    };
                    if out.contains_key(&key) {
                        return Err(A::Error::custom(format!("duplicate field `{key}`")));
                    }
                    out.insert(key, val);
                }
                Ok(CheckedValue(Value::Object(out)))
            }
        }

        deserializer.deserialize_any(CheckedVisitor)
    }
}

fn stringify_large_byte_sizes_for_toml(value: &mut Value) {
    match value {
        Value::Array(items) => {
            for item in items {
                stringify_large_byte_sizes_for_toml(item);
            }
        }
        Value::Object(map) => {
            for (key, item) in map.iter_mut() {
                if matches!(key.as_str(), "max_scan" | "max_cell_input")
                    && let Some(u) = item.as_u64()
                    && u > i64::MAX as u64
                {
                    *item = Value::String(u.to_string());
                } else {
                    stringify_large_byte_sizes_for_toml(item);
                }
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
    }
}

fn line_col_and_snippet(src: &str, offset: usize) -> (usize, usize, Option<String>) {
    let mut clamped = offset.min(src.len());
    while clamped > 0 && !src.is_char_boundary(clamped) {
        clamped -= 1;
    }
    let prefix = &src[..clamped];
    let line = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
    let line_start = prefix.rfind('\n').map_or(0, |idx| idx + 1);
    let col = src[line_start..clamped].chars().count() + 1;
    let line_end = src[line_start..]
        .find('\n')
        .map_or(src.len(), |rel| line_start + rel);
    let raw_line = src[line_start..line_end].trim_end_matches('\r').trim();
    let snippet = if raw_line.is_empty() {
        None
    } else {
        Some(sanitize_toml_snippet(raw_line))
    };
    (line, col, snippet)
}

fn sanitize_toml_snippet(line: &str) -> String {
    let lower = line.to_ascii_lowercase();
    let sensitive_key = [
        "secret",
        "token",
        "password",
        "access_key",
        "key_id",
        "credential",
        "literal",
        "sas_token",
    ]
    .iter()
    .any(|kw| lower.contains(kw));
    let safe = if sensitive_key {
        if let Some((lhs, _)) = line.split_once('=') {
            format!("{} = [redacted]", lhs.trim_end())
        } else if let Some((lhs, _)) = line.split_once(':') {
            format!("{}: [redacted]", lhs.trim_end())
        } else {
            "[redacted]".to_owned()
        }
    } else {
        crate::opendal_store::redact_storage_error(line)
    };
    goose_ir::error::truncate_utf8(&safe, 120)
}

// Keep sensitive scalar values out of diagnostics while preserving actionable source locations.
pub(super) fn document(src: &str, format: WorkspaceFormat) -> exn::Result<Value, IoError> {
    document_with_path(src, format, None)
}

fn document_with_path(
    src: &str,
    format: WorkspaceFormat,
    path: Option<&Path>,
) -> exn::Result<Value, IoError> {
    let src = src.trim_start_matches('\u{feff}');
    let file_ctx = path
        .map(|p| format!(" in '{}'", p.display()))
        .unwrap_or_default();
    let CheckedValue(value) = match format {
        WorkspaceFormat::Toml => toml::from_str::<CheckedValue>(src).map_err(|e| {
            let offset = e.span().map_or(0, |s| s.start);
            let (line, col, snippet) = line_col_and_snippet(src, offset);
            let reason = crate::opendal_store::redact_storage_error(e.message());
            let detail = match snippet {
                Some(snippet) => {
                    format!("Invalid TOML{file_ctx} at line {line}, column {col}: {reason} (near `{snippet}`)")
                }
                None => format!("Invalid TOML{file_ctx} at line {line}, column {col}: {reason}"),
            };
            IoError::invalid_sql(detail)
        })?,
        WorkspaceFormat::Json => serde_json::from_str::<CheckedValue>(src).map_err(|e| {
            IoError::invalid_sql(format!(
                "Invalid JSON{file_ctx} at line {}, column {}",
                e.line(),
                e.column()
            ))
        })?,
        WorkspaceFormat::Yaml => {
            let mut options = serde_saphyr::Options::default();
            options.reject_unsupported_tags = true;
            options.strict_booleans = true;
            options.duplicate_keys = serde_saphyr::DuplicateKeyPolicy::Error;
            serde_saphyr::from_str_with_options::<CheckedValue>(src, options).map_err(|e| {
                let pos = e
                    .location()
                    .map(|l| format!(" at line {}, column {}", l.line(), l.column()))
                    .unwrap_or_default();
                IoError::invalid_sql(format!("Invalid YAML{file_ctx}{pos}"))
            })?
        }
    };
    if value.get("version").is_some_and(|v| v.as_u64() != Some(1)) {
        exn::bail!(IoError::invalid_sql(
            "Unsupported Goosefile version, expected version 1"
        ));
    }
    Ok(value)
}

pub(super) fn infer_catalogs(value: &mut Value) {
    if let Some(catalogs) = value.get_mut("catalogs").and_then(Value::as_object_mut) {
        for catalog in catalogs.values_mut() {
            if catalog.get("type").is_some() {
                continue;
            }
            let Some(uri) = catalog.get("uri").and_then(Value::as_str) else {
                continue;
            };
            let kind = if !uri.is_empty()
                && !uri.contains("://")
                && !uri.contains(':')
                && !crate::goose_db::is_goose_location(uri)
                && (uri.ends_with('/') || Path::new(uri).extension().is_none())
            {
                "directory"
            } else {
                continue;
            };
            catalog["type"] = json!(kind);
        }
    }
}

// On failure, replay the typed decoder over borrowed maps. Record only the
// keys whose values failed, never input scalars or decoder snippets.
struct TracedValue<'a> {
    value: &'a Value,
    key: &'a str,
    path: &'a RefCell<Vec<&'a str>>,
}

impl<'de> de::IntoDeserializer<'de, serde_json::Error> for TracedValue<'de> {
    type Deserializer = Self;

    fn into_deserializer(self) -> Self {
        self
    }
}

impl<'de> Deserializer<'de> for TracedValue<'de> {
    type Error = serde_json::Error;

    fn deserialize_any<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        let result = match self.value {
            Value::Object(map) => {
                let entries = map.iter().map(|(key, value)| {
                    (
                        key.as_str(),
                        TracedValue {
                            value,
                            key,
                            path: self.path,
                        },
                    )
                });
                de::value::MapDeserializer::new(entries).deserialize_any(visitor)
            }
            other => other.deserialize_any(visitor),
        };
        result.inspect_err(|_| {
            if !self.key.is_empty() {
                self.path.borrow_mut().push(self.key);
            }
        })
    }

    fn deserialize_option<V: de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        if self.value.is_null() {
            visitor.visit_none()
        } else {
            visitor.visit_some(self)
        }
    }

    fn deserialize_enum<V: de::Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.value
            .deserialize_enum(name, variants, visitor)
            .inspect_err(|_| self.path.borrow_mut().push(self.key))
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct newtype_struct seq tuple tuple_struct map
        struct identifier ignored_any
    }
}

pub(super) fn decode<T: serde::de::DeserializeOwned>(value: Value) -> exn::Result<T, IoError> {
    decode_at(value, &[])
}

pub(super) fn decode_at<T: serde::de::DeserializeOwned>(
    value: Value,
    prefix: &[&str],
) -> exn::Result<T, IoError> {
    T::deserialize(&value).map_err(|error| {
        let path = RefCell::new(Vec::new());
        let _ = T::deserialize(TracedValue {
            value: &value,
            key: "",
            path: &path,
        });
        let mut path = path.take();
        path.extend(prefix.iter().rev().copied());
        path.reverse();
        let message = error.to_string();
        let reason = if message.starts_with("unknown field")
            || message.starts_with("missing field")
            || message.starts_with("duplicate field")
            || message.starts_with("Invalid max_scan")
            || message.starts_with("Invalid max_cell_input")
            || message.starts_with("Invalid timeout")
            || message == UNSUPPORTED_TIMEZONE
        {
            &message
        } else {
            "invalid field type or variant"
        };
        let hint = message
            .strip_prefix("unknown field `")
            .and_then(|rest| rest.split_once('`'))
            .and_then(|(field, _)| {
                matches!(field, "allow_roles" | "write_roles" | "public" | "access").then_some(
                    ". Catalog access control belongs in server.toml ([access] / policies_dir), not Goosefile.toml.",
                )
            })
            .unwrap_or("");
        if message.starts_with("missing field")
            && let Some(field) = message.split('`').nth(1)
        {
            path.push(field);
        }
        let location = if path.is_empty() {
            String::new()
        } else {
            format!(" at {}", path.join("."))
        };
        IoError::invalid_sql(format!("Invalid Goosefile{location}: {reason}{hint}")).into()
    })
}

/// Decode one document. References may point into other files until composition.
pub fn parse_str(src: &str, format: WorkspaceFormat) -> exn::Result<WorkspaceSpec, IoError> {
    let mut value = document(src, format)?;
    infer_catalogs(&mut value);
    decode(value)
}

/// Renders credentials as supplied. Call redacted() first for diagnostic output.
pub fn to_string(spec: &WorkspaceSpec, format: WorkspaceFormat) -> exn::Result<String, IoError> {
    if spec.version != 1 {
        exn::bail!(IoError::invalid_sql("Expected Goosefile version 1"));
    }
    // Route externally tagged secrets through maps in every encoding.
    let mut value = serde_json::to_value(spec)
        .map_err(|_| IoError::invalid_sql("Workspace paths must be UTF-8"))?;
    let error = || IoError::invalid_sql(format!("Workspace cannot be represented in {format:?}"));
    Ok(match format {
        WorkspaceFormat::Json => serde_json::to_string_pretty(&value).map_err(|_| error())?,
        WorkspaceFormat::Yaml => serde_saphyr::to_string(&value).map_err(|_| error())?,
        WorkspaceFormat::Toml => {
            stringify_large_byte_sizes_for_toml(&mut value);
            toml::to_string_pretty(&value).map_err(|_| error())?
        }
    })
}

pub(super) fn default_version() -> u32 {
    1
}
pub(super) fn version<'de, D: Deserializer<'de>>(de: D) -> Result<u32, D::Error> {
    match u32::deserialize(de)? {
        1 => Ok(1),
        _ => Err(D::Error::custom("Expected Goosefile version 1")),
    }
}

pub(super) fn table_format<'de, D: Deserializer<'de>>(de: D) -> Result<TableFormatSpec, D::Error> {
    let mut value = Value::deserialize(de)?;
    if value.is_string() {
        value = json!({"type":value});
    }
    if matches!(value["type"].as_str(), Some("auto" | "avro" | "goose"))
        && value.as_object().is_some_and(|v| v.len() != 1)
    {
        return Err(D::Error::custom("Unexpected table format options"));
    }
    serde_json::from_value(value).map_err(D::Error::custom)
}

fn parse_bsize_value(value: Value) -> Option<u64> {
    match value {
        Value::Number(n) => n.as_u64(),
        Value::String(text) => {
            let trimmed = text.trim();
            if trimmed.is_empty() || trimmed.starts_with('-') {
                None
            } else {
                trimmed
                    .parse::<bsize::BSize64>()
                    .ok()
                    .map(bsize::BSize64::bytes)
            }
        }
        _ => None,
    }
}

pub(super) fn byte_size<'de, D: Deserializer<'de>>(de: D) -> Result<Option<u64>, D::Error> {
    let Some(value) = Option::<Value>::deserialize(de)? else {
        return Ok(None);
    };
    parse_bsize_value(value).map(Some).ok_or_else(|| {
        D::Error::custom("Invalid max_scan, expected bytes or a size such as 50 GiB")
    })
}

pub(super) fn byte_size_usize<'de, D: Deserializer<'de>>(de: D) -> Result<Option<usize>, D::Error> {
    let Some(value) = Option::<Value>::deserialize(de)? else {
        return Ok(None);
    };
    parse_bsize_value(value)
        .and_then(|bytes| usize::try_from(bytes).ok())
        .map(Some)
        .ok_or_else(|| {
            D::Error::custom("Invalid max_cell_input, expected bytes or a size such as 128 MiB")
        })
}

pub(super) const UNSUPPORTED_TIMEZONE: &str =
    "Unsupported timezone setting. GooseDB operates in UTC only";

pub(super) fn reject_timezone<'de, D: Deserializer<'de>>(_: D) -> Result<Option<String>, D::Error> {
    Err(D::Error::custom(UNSUPPORTED_TIMEZONE))
}

pub(super) fn serialize_duration_ms<S: serde::Serializer>(
    ms: &Option<u64>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match ms {
        Some(value) => serializer.collect_str(&format_args!("{value}ms")),
        None => serializer.serialize_none(),
    }
}

pub(super) fn duration_ms<'de, D: Deserializer<'de>>(de: D) -> Result<Option<u64>, D::Error> {
    let Some(value) = Option::<Value>::deserialize(de)? else {
        return Ok(None);
    };
    let millis = match value {
        Value::String(text) => goose_ir::DurationSpec::parse_str(&text)
            .ok()
            .and_then(goose_ir::DurationSpec::checked_millis),
        _ => None,
    };
    millis.map(Some).ok_or_else(|| {
        D::Error::custom(
            "Invalid timeout, expected a duration with a unit suffix such as 500ms, 30s, or 5m",
        )
    })
}
