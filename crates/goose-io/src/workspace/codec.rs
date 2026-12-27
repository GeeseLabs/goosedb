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
    Json,
}

impl WorkspaceFormat {
    /// Human Goosefiles on disk are strictly TOML (`Goosefile.toml`, `*.toml`, or extensionless
    /// `Goosefile`).
    pub fn from_path(path: impl AsRef<Path>) -> exn::Result<Self, IoError> {
        let path = path.as_ref();
        if path.file_name().is_some_and(|name| name == "Goosefile")
            || path
                .extension()
                .and_then(|s| s.to_str())
                .is_some_and(|ext| ext.eq_ignore_ascii_case("toml"))
        {
            return Ok(Self::Toml);
        }
        let detail = match path
            .extension()
            .and_then(|s| s.to_str())
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some(ext @ ("yaml" | "yml" | "json")) => format!(
                "Unsupported Goosefile format '.{ext}'; use Goosefile.toml (or an extensionless TOML Goosefile)"
            ),
            _ => "Expected Goosefile.toml, a .toml file, or an extensionless TOML Goosefile"
                .to_owned(),
        };
        exn::bail!(IoError::invalid_sql(detail))
    }

    /// Distinguishes in-memory JSON wire/FFI objects `{...}` from TOML Goosefile text.
    pub fn sniff(src: &str) -> Self {
        let trimmed = src.trim_start_matches('\u{feff}').trim_start();
        if trimmed.starts_with('{') {
            Self::Json
        } else {
            Self::Toml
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
    let format = WorkspaceFormat::from_path(path)?;
    let src = read(path)?;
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
                if key == "max_scan"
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
            || message.starts_with("Invalid timeout")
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

fn can_use_toml_multiline_literal(sql: &str) -> bool {
    sql.contains('\n')
        && !sql.contains("'''")
        && !sql.contains('\r')
        && sql
            .chars()
            .all(|c| c == '\n' || c == '\t' || (c >= ' ' && c != '\u{7f}'))
}

fn value_contains_str(value: &Value, needle: &str) -> bool {
    match value {
        Value::String(s) => s.contains(needle),
        Value::Array(items) => items.iter().any(|item| value_contains_str(item, needle)),
        Value::Object(map) => map
            .iter()
            .any(|(k, v)| k.contains(needle) || value_contains_str(v, needle)),
        Value::Null | Value::Bool(_) | Value::Number(_) => false,
    }
}

fn next_unique_sentinel(root: &Value, counter: &mut usize) -> String {
    loop {
        let candidate = format!("__GOOSE_VIEW_SQL_LITERAL_{}__", *counter);
        *counter += 1;
        if !value_contains_str(root, &candidate) {
            return candidate;
        }
    }
}

fn collect_view_sql_replacements(
    value: &mut Value,
    replacements: &mut Vec<(String, String)>,
    counter: &mut usize,
) {
    let mut pending = Vec::new();
    let collect_section =
        |section: &Value, prefix: &str, out: &mut Vec<(Option<String>, String, String)>| {
            if let Some(views) = section.get("views").and_then(Value::as_object) {
                for (name, view) in views {
                    if let Some(sql) = view.get("sql").and_then(Value::as_str)
                        && can_use_toml_multiline_literal(sql)
                    {
                        out.push((
                            (!prefix.is_empty()).then(|| prefix.to_owned()),
                            name.clone(),
                            sql.to_owned(),
                        ));
                    }
                }
            }
        };
    collect_section(value, "", &mut pending);
    if let Some(profiles) = value.get("profiles").and_then(Value::as_object) {
        for (profile_name, profile) in profiles {
            collect_section(profile, profile_name, &mut pending);
        }
    }
    let assigned: Vec<_> = pending
        .into_iter()
        .map(|(profile_name, view_name, sql)| {
            let sentinel = next_unique_sentinel(value, counter);
            (profile_name, view_name, sentinel, sql)
        })
        .collect();
    for (profile_name, view_name, sentinel, sql) in assigned {
        let slot = match profile_name {
            Some(ref profile) => value
                .get_mut("profiles")
                .and_then(|p| p.get_mut(profile))
                .and_then(|p| p.get_mut("views"))
                .and_then(|v| v.get_mut(&view_name))
                .and_then(|v| v.get_mut("sql")),
            None => value
                .get_mut("views")
                .and_then(|v| v.get_mut(&view_name))
                .and_then(|v| v.get_mut("sql")),
        };
        if let Some(slot) = slot {
            *slot = Value::String(sentinel.clone());
            replacements.push((sentinel, sql));
        }
    }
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
        WorkspaceFormat::Toml => {
            stringify_large_byte_sizes_for_toml(&mut value);
            let mut replacements = Vec::new();
            let mut counter = 0usize;
            collect_view_sql_replacements(&mut value, &mut replacements, &mut counter);
            let mut rendered = toml::to_string_pretty(&value).map_err(|_| error())?;
            for (sentinel, sql) in replacements {
                let literal = format!("'''\n{sql}'''");
                let double_quoted = format!("\"{sentinel}\"");
                if rendered.contains(&double_quoted) {
                    rendered = rendered.replacen(&double_quoted, &literal, 1);
                } else {
                    let single_quoted = format!("'{sentinel}'");
                    rendered = rendered.replacen(&single_quoted, &literal, 1);
                }
            }
            rendered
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
        Value::String(text) => goose_ir::parse_byte_size(&text).ok(),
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
