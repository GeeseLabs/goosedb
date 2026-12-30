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

//! Text scan options, format detection, stdin helpers, and byte-range readers for
//! [`crate::text_source::TextTableSource`].

use std::collections::BTreeMap;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::path::Component;
use std::path::Path;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_ir::DataType;
use goose_ir::Schema;

use crate::CachedObjectReader;
use crate::CachedObjectStream;
use crate::IoError;
use crate::local_io::AdmittedFile;
use crate::object_store::ObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::text_source::SCHEMA_INFER_MAX_RECORDS;
use crate::text_stream::read_prefix;

/// Input captured once for an explicitly stdin-enabled SQL session.
#[derive(Default)]
pub struct StdinBuffer {
    pub(crate) bytes: OnceLock<exn::Result<Arc<[u8]>, IoError>>,
}

fn is_stdin_path(path: &Path) -> bool {
    let path_parts = path.components().collect::<Vec<_>>();
    match path_parts.as_slice() {
        [
            Component::RootDir,
            Component::Normal(dev),
            Component::Normal(stdin),
        ] => dev == &"dev" && stdin == &"stdin",
        [
            Component::RootDir,
            Component::Normal(dev),
            Component::Normal(fd),
            Component::Normal(number),
        ] => dev == &"dev" && fd == &"fd" && number == &"0",
        [
            Component::RootDir,
            Component::Normal(proc),
            Component::Normal(process),
            Component::Normal(fd),
            Component::Normal(number),
        ] => {
            proc == &"proc"
                && fd == &"fd"
                && number == &"0"
                && (process == &"self"
                    || process == &"thread-self"
                    || process
                        .to_str()
                        .is_some_and(|pid| pid.bytes().all(|b| b.is_ascii_digit())))
        }
        _ => false,
    }
}

/// Recognizes standard input and local aliases before opening the path.
pub fn is_stdin_location(location: &str) -> bool {
    let location = location.trim();
    if location == "-" {
        return true;
    }
    if is_remote_uri(location) || location.starts_with("goose_scan://") {
        return false;
    }
    let Ok(mut path) = crate::local_path_from_location(location) else {
        return false;
    };
    for _ in 0..=16 {
        if is_stdin_path(&path) {
            return true;
        }
        if let Some((parent, name)) = path.parent().zip(path.file_name()) {
            let parent = if parent.as_os_str().is_empty() {
                Path::new(".")
            } else {
                parent
            };
            if let Ok(parent) = parent.canonicalize() {
                path = parent.join(name);
                if is_stdin_path(&path) {
                    return true;
                }
            }
        }
        match std::fs::read_link(&path) {
            Ok(target) => path = path.parent().unwrap_or(Path::new("")).join(target),
            Err(_) => {
                return path
                    .canonicalize()
                    .is_ok_and(|resolved| is_stdin_path(&resolved));
            }
        }
    }
    path.canonicalize()
        .is_ok_and(|resolved| is_stdin_path(&resolved))
}

pub(crate) fn capture_input(reader: impl Read, limit: usize) -> exn::Result<Arc<[u8]>, IoError> {
    let (bytes, truncated) = read_prefix(reader, limit)?;
    if truncated {
        exn::bail!(IoError::new(
            goose_ir::ErrorCode::MemoryLimitExceeded,
            format!("Stdin exceeds the {limit}-byte input limit"),
        ));
    }
    Ok(bytes.into())
}

/// Parsing policy shared by schema inference, stripe planning and worker scans.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct TextScanOptions {
    /// Local scheduling and sample cache identity. Never read from serialized options.
    #[serde(skip)]
    pub tenant: goose_ir::TenantTag,
    pub delimiter: Option<u8>,
    pub has_header: Option<bool>,
    /// Discard this many records before any optional column-name header.
    #[serde(skip_serializing_if = "is_zero")]
    pub skip_leading_records: usize,
    pub quote: u8,
    pub escape: Option<u8>,
    pub sample_size: usize,
    pub all_varchar: bool,
    pub null_padding: bool,
    pub null_strings: Option<Vec<String>>,
    pub ignore_errors: bool,
    pub filename: bool,
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        with = "column_types_serde"
    )]
    pub column_types: BTreeMap<String, DataType>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        with = "positional_column_types_serde"
    )]
    pub positional_column_types: Vec<DataType>,
    #[serde(default)]
    pub allow_unmatched_column_types: bool,
}

impl TextScanOptions {
    /// Parses a canonical `DataType::Display` name (e.g. `Int8`, `Utf8`, `Decimal(18,4)`) via
    /// the authoritative [`DataType::parse_canonical`] SSOT.
    pub fn parse_canonical_type(raw: &str) -> exn::Result<DataType, IoError> {
        DataType::parse_canonical(raw)
            .map_err(|_| IoError::invalid_sql(format!("Invalid scan column type '{raw}'")).into())
    }

    /// Parses a SQL type name (e.g. `INT8 -> Int64`, `FLOAT -> Float64`, `NUMERIC(10, 2)`) via
    /// the authoritative [`DataType::parse_sql_type`] SSOT.
    pub fn parse_sql_type(raw: &str) -> exn::Result<DataType, IoError> {
        DataType::parse_sql_type(raw)
            .map_err(|_| IoError::invalid_sql(format!("Invalid scan column type '{raw}'")).into())
    }

    /// Parses a canonical `DataType::Display` or SQL type name (e.g. `Utf8`, `VARCHAR`,
    /// `Decimal(18,4)`, `DECIMAL(18, 4)`).
    pub fn parse_column_type(raw: &str) -> exn::Result<DataType, IoError> {
        let s = raw.trim();
        // Try exact canonical `DataType::Display` first so `"Int8"` keeps its canonical meaning
        // while SQL `"INT8"` follows the authoritative SQL type parser (`Int64`).
        if let Ok(dt) = DataType::parse_canonical(s) {
            return Ok(dt);
        }
        if let Some(dt) = match s.to_ascii_lowercase().as_str() {
            "utf8" => Some(DataType::Utf8),
            "date32" => Some(DataType::Date32),
            "timestampmicros" => Some(DataType::TimestampMicros),
            "null" => Some(DataType::Null),
            _ => None,
        } {
            return Ok(dt);
        }
        Self::parse_sql_type(s)
    }

    pub(crate) fn delimiter_for(&self, format: TextFormat) -> u8 {
        self.delimiter.or(format.delimiter()).unwrap_or(b',')
    }

    pub(crate) fn has_header(&self) -> bool {
        self.has_header.unwrap_or(true)
    }

    pub(crate) fn column_type_override(&self, name: &str, position: usize) -> Option<DataType> {
        if let Some(dt) = self.positional_column_types.get(position) {
            return Some(dt.clone());
        }
        if self.column_types.is_empty() {
            return None;
        }
        if let Some(dt) = self.column_types.get(name) {
            return Some(dt.clone());
        }
        self.column_types
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, dt)| dt.clone())
    }

    pub(crate) fn validate_column_types(&self, schema: &Schema) -> exn::Result<(), IoError> {
        if self.allow_unmatched_column_types || self.column_types.is_empty() {
            return Ok(());
        }
        for name in self.column_types.keys() {
            if !schema
                .fields
                .iter()
                .any(|f| f.name.eq_ignore_ascii_case(name))
            {
                let available: Vec<&str> = schema.fields.iter().map(|f| f.name.as_str()).collect();
                exn::bail!(IoError::invalid_sql(format!(
                    "Unknown column '{name}' in CSV column type overrides; available columns: [{}]",
                    available.join(", ")
                )));
            }
        }
        Ok(())
    }
}

mod column_types_serde {
    pub fn serialize<S: serde::Serializer>(
        map: &std::collections::BTreeMap<String, goose_ir::DataType>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let encoded: std::collections::BTreeMap<&str, String> = map
            .iter()
            .map(|(k, v)| (k.as_str(), v.to_string()))
            .collect();
        serde::Serialize::serialize(&encoded, serializer)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<std::collections::BTreeMap<String, goose_ir::DataType>, D::Error> {
        let encoded =
            <std::collections::BTreeMap<String, String> as serde::Deserialize>::deserialize(
                deserializer,
            )?;
        encoded
            .into_iter()
            .map(|(k, v)| {
                crate::text_source::options::TextScanOptions::parse_canonical_type(&v)
                    .map(|dt| (k, dt))
                    .map_err(serde::de::Error::custom)
            })
            .collect()
    }
}

mod positional_column_types_serde {
    pub fn serialize<S: serde::Serializer>(
        list: &[goose_ir::DataType],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let encoded: Vec<String> = list.iter().map(ToString::to_string).collect();
        serde::Serialize::serialize(&encoded, serializer)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<goose_ir::DataType>, D::Error> {
        let encoded = <Vec<String> as serde::Deserialize>::deserialize(deserializer)?;
        encoded
            .into_iter()
            .map(|v| {
                crate::text_source::options::TextScanOptions::parse_canonical_type(&v)
                    .map_err(serde::de::Error::custom)
            })
            .collect()
    }
}

impl Default for TextScanOptions {
    fn default() -> Self {
        Self {
            tenant: Default::default(),
            delimiter: None,
            has_header: None,
            skip_leading_records: 0,
            quote: b'"',
            escape: None,
            sample_size: SCHEMA_INFER_MAX_RECORDS,
            all_varchar: false,
            null_padding: false,
            null_strings: None,
            ignore_errors: false,
            filename: false,
            column_types: BTreeMap::new(),
            positional_column_types: Vec::new(),
            allow_unmatched_column_types: false,
        }
    }
}

fn is_zero(value: &usize) -> bool {
    *value == 0
}

pub(crate) fn format_csv_error(file_key: &str, line: Option<usize>, detail: &str) -> String {
    match line {
        Some(line) => format!("CSV error in '{file_key}' at line {line}: {detail}"),
        None => format!("CSV error in '{file_key}': {detail}"),
    }
}

pub(crate) fn wrap_csv_error(
    file_key: &str,
    line: Option<usize>,
    error: exn::Exn<IoError>,
) -> exn::Exn<IoError> {
    if error.message.starts_with("CSV error in '") {
        return error;
    }
    let code = error.code;
    let message = format_csv_error(file_key, line, &error.message);
    error.raise(IoError::new(code, message))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextFormat {
    Csv,
    Tsv,
    Jsonl,
}

impl TextFormat {
    pub fn from_location(location: &str) -> Option<Self> {
        let clean = crate::glob_hive::data_path(location);
        let clean = match clean.rsplit_once('.') {
            Some((stem, ext))
                if ext.eq_ignore_ascii_case("gz") || ext.eq_ignore_ascii_case("zst") =>
            {
                stem
            }
            _ => clean,
        };
        let (stem, ext) = clean.rsplit_once('.')?;
        if ext.eq_ignore_ascii_case("json")
            && stem
                .rsplit('.')
                .next()
                .is_some_and(|s| s.eq_ignore_ascii_case("metadata"))
        {
            return None;
        }
        if ext.eq_ignore_ascii_case("csv") {
            Some(Self::Csv)
        } else if ext.eq_ignore_ascii_case("tsv") {
            Some(Self::Tsv)
        } else if ext.eq_ignore_ascii_case("jsonl")
            || ext.eq_ignore_ascii_case("ndjson")
            || ext.eq_ignore_ascii_case("json")
        {
            Some(Self::Jsonl)
        } else {
            None
        }
    }

    pub fn delimiter(self) -> Option<u8> {
        match self {
            Self::Csv => Some(b','),
            Self::Tsv => Some(b'\t'),
            Self::Jsonl => None,
        }
    }
}

pub(crate) fn open_text_file(
    key: &str,
    store: Option<&Arc<dyn ObjectStore>>,
    len: u64,
) -> exn::Result<Box<dyn Read + Send>, IoError> {
    open_text_file_in(&crate::text_source::ambient_io(), key, store, len)
}

pub(crate) fn open_text_file_in(
    io: &Arc<crate::IoGlobalContext>,
    key: &str,
    store: Option<&Arc<dyn ObjectStore>>,
    len: u64,
) -> exn::Result<Box<dyn Read + Send>, IoError> {
    if let Some(store) = store.filter(|_| is_remote_uri(key)) {
        Ok(Box::new(CachedObjectStream::new(
            CachedObjectReader::new_in(Arc::clone(io), store.clone(), key)
                .without_scan_byte_budget(),
            len,
        )))
    } else {
        Ok(Box::new(
            AdmittedFile::open_in(io, Path::new(key))
                .map_err(|e| crate::local_access_error(Path::new(key), e))?,
        ))
    }
}

pub(crate) fn read_sample_prefix_in(
    io: &crate::IoGlobalContext,
    key: &str,
    store: Option<&Arc<dyn ObjectStore>>,
    file_len: u64,
    max_bytes: usize,
) -> exn::Result<(Vec<u8>, bool), IoError> {
    let raw = read_byte_range_in(io, key, store, 0, file_len.min(max_bytes as u64) as usize)?;
    Ok((raw, file_len > max_bytes as u64))
}

pub(crate) fn read_byte_range(
    key: &str,
    store: Option<&Arc<dyn ObjectStore>>,
    start: u64,
    len: usize,
) -> exn::Result<Vec<u8>, IoError> {
    read_byte_range_in(&crate::text_source::ambient_io(), key, store, start, len)
}

pub(crate) fn read_byte_range_in(
    io: &crate::IoGlobalContext,
    key: &str,
    store: Option<&Arc<dyn ObjectStore>>,
    start: u64,
    len: usize,
) -> exn::Result<Vec<u8>, IoError> {
    if len == 0 {
        return Ok(Vec::new());
    }
    if let Some(st) = store.filter(|_| is_remote_uri(key)) {
        let bytes = crate::object_store::admitted_range(st, key, start, len)?;
        return Ok(bytes.to_vec());
    }
    let mut f = AdmittedFile::open_in(io, Path::new(key))
        .map_err(|e| crate::local_access_error(Path::new(key), e))?;
    f.seek(SeekFrom::Start(start))
        .map_err(|e| IoError::transport(format!("Failed to seek '{key}': {e}")))?;
    let mut buf = vec![0u8; len];
    let mut filled = 0usize;
    while filled < len {
        let n = f
            .read(&mut buf[filled..])
            .map_err(|e| crate::local_access_error(Path::new(key), e))?;
        if n == 0 {
            break;
        }
        filled += n;
    }
    buf.truncate(filled);
    Ok(buf)
}
