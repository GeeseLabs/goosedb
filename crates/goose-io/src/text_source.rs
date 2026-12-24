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

//! Streaming RFC 4180 CSV/TSV and NDJSON/JSONL [`TableSource`] with 1,024-record
//! schema inference, projection pushdown, virtual Hive partition synthesis & pre-I/O pruning,
//! and quote/newline-safe byte-range parallel [`CustomMorsel`] stripes.

use std::any::Any;
use std::collections::HashMap;
use std::io::Cursor;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::ConstantVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::CachedObjectReader;
use crate::CachedObjectStream;
use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::glob_hive::ExpandedFile;
use crate::glob_hive::HivePartitionSpec;
use crate::glob_hive::discover_hive_partitions;
use crate::glob_hive::expand_locations_with_roots;
use crate::glob_hive::is_text_data_extension;
use crate::local_io::AdmittedFile;
use crate::object_store::ObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::open_store_for_location;
use crate::table_source::CustomMorsel;
use crate::table_source::IoMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;
use crate::text_stream::MAX_TEXT_RECORD_BYTES;
use crate::text_stream::TextCompression;
use crate::text_stream::TextRecords;
use crate::text_stream::read_prefix;

pub(crate) mod column;
pub(crate) mod csv;
mod csv_scan;
mod document;
pub(crate) mod infer;
pub(crate) mod jsonl;
mod sample;

use csv::CsvCursor;
use csv::CsvRecord;
use csv::compute_quote_safe_csv_stripes_streaming;
use csv::csv_columns;
use csv::map_csv_headers;
use csv::normalize_csv_names;
use csv::sniff_delimiter;
use infer::SampleField;
use infer::infer_schema_from_sample;
use infer::sample_schema;
use jsonl::read_jsonl_aligned_stripe;

/// Default byte-range stripe size for parallel CSV/TSV/JSONL scans (16 MiB).
pub const DEFAULT_TEXT_STRIPE_BYTES: u64 = 16 * 1024 * 1024;
pub(crate) const SCHEMA_INFER_MAX_RECORDS: usize = 8192;
const SCHEMA_INFER_SAMPLE_BYTES: usize = 2 * 1024 * 1024;
const STDIN_MAX_BYTES: usize = 64 * 1024 * 1024;
const CSV_SCAN_CHUNK_BYTES: usize = 2 * 1024 * 1024;

/// Input captured once for an explicitly stdin-enabled SQL session.
#[derive(Default)]
pub struct StdinBuffer {
    bytes: OnceLock<exn::Result<Arc<[u8]>, IoError>>,
}

fn is_stdin_path(path: &Path) -> bool {
    use std::path::Component::Normal;
    let path_parts = path.components().collect::<Vec<_>>();
    match path_parts.as_slice() {
        [std::path::Component::RootDir, Normal(dev), Normal(stdin)] => {
            dev == &"dev" && stdin == &"stdin"
        }
        [
            std::path::Component::RootDir,
            Normal(dev),
            Normal(fd),
            Normal(number),
        ] => dev == &"dev" && fd == &"fd" && number == &"0",
        [
            std::path::Component::RootDir,
            Normal(proc),
            Normal(process),
            Normal(fd),
            Normal(number),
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
        skip_serializing_if = "std::collections::BTreeMap::is_empty",
        with = "column_types_serde"
    )]
    pub column_types: std::collections::BTreeMap<String, goose_ir::DataType>,
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        with = "positional_column_types_serde"
    )]
    pub positional_column_types: Vec<goose_ir::DataType>,
    #[serde(default)]
    pub allow_unmatched_column_types: bool,
}

impl TextScanOptions {
    /// Parses a canonical `DataType::Display` or SQL type name (e.g. `Utf8`, `VARCHAR`,
    /// `Decimal(18,4)`, `DECIMAL(18, 4)`).
    pub fn parse_column_type(raw: &str) -> exn::Result<goose_ir::DataType, IoError> {
        use goose_ir::DataType as D;
        let s = raw.trim();
        let lower = s.to_ascii_lowercase();
        if let Some(inner) = lower
            .strip_prefix("decimal(")
            .and_then(|v| v.strip_suffix(')'))
        {
            let Some((p, sc)) = inner.split_once(',') else {
                exn::bail!(IoError::invalid_sql(format!(
                    "Invalid Decimal scan column type '{raw}'"
                )));
            };
            let precision = p.trim().parse::<i32>().map_err(|_| {
                IoError::invalid_sql(format!("Invalid Decimal precision in '{raw}'"))
            })?;
            let scale = sc
                .trim()
                .parse::<i32>()
                .map_err(|_| IoError::invalid_sql(format!("Invalid Decimal scale in '{raw}'")))?;
            return goose_ir::decimal::decimal_type(precision, scale)
                .map_err(|e| IoError::invalid_sql(e.to_string()).into());
        }
        Ok(match lower.as_str() {
            "boolean" | "bool" => D::Boolean,
            "int8" | "tinyint" => D::Int8,
            "int16" | "smallint" => D::Int16,
            "int32" | "int" | "integer" => D::Int32,
            "int64" | "bigint" => D::Int64,
            "uint8" | "utinyint" => D::UInt8,
            "uint16" | "usmallint" => D::UInt16,
            "uint32" | "uinteger" => D::UInt32,
            "uint64" | "ubigint" => D::UInt64,
            "float32" | "real" | "float" => D::Float32,
            "float64" | "double" => D::Float64,
            "utf8" | "varchar" | "text" | "string" => D::Utf8,
            "binary" | "varbinary" | "bytea" => D::Binary,
            "date32" | "date" => D::Date32,
            "timestampmicros" | "timestamp" => D::TimestampMicros,
            "variant" | "json" => D::Variant,
            "null" => D::Null,
            _ => exn::bail!(IoError::invalid_sql(format!(
                "Invalid scan column type '{raw}'"
            ))),
        })
    }
}

mod column_types_serde {
    use std::collections::BTreeMap;

    use serde::Deserialize;
    use serde::Deserializer;
    use serde::Serialize;
    use serde::Serializer;

    use super::TextScanOptions;

    pub fn serialize<S: Serializer>(
        map: &BTreeMap<String, goose_ir::DataType>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let encoded: BTreeMap<&str, String> = map
            .iter()
            .map(|(k, v)| (k.as_str(), v.to_string()))
            .collect();
        encoded.serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<BTreeMap<String, goose_ir::DataType>, D::Error> {
        let encoded = BTreeMap::<String, String>::deserialize(deserializer)?;
        encoded
            .into_iter()
            .map(|(k, v)| {
                TextScanOptions::parse_column_type(&v)
                    .map(|dt| (k, dt))
                    .map_err(serde::de::Error::custom)
            })
            .collect()
    }
}

mod positional_column_types_serde {
    use serde::Deserialize;
    use serde::Deserializer;
    use serde::Serialize;
    use serde::Serializer;

    use super::TextScanOptions;

    pub fn serialize<S: Serializer>(
        list: &[goose_ir::DataType],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let encoded: Vec<String> = list.iter().map(ToString::to_string).collect();
        encoded.serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<goose_ir::DataType>, D::Error> {
        let encoded = Vec::<String>::deserialize(deserializer)?;
        encoded
            .into_iter()
            .map(|v| TextScanOptions::parse_column_type(&v).map_err(serde::de::Error::custom))
            .collect()
    }
}

impl Default for TextScanOptions {
    fn default() -> Self {
        Self {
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
            column_types: std::collections::BTreeMap::new(),
            positional_column_types: Vec::new(),
            allow_unmatched_column_types: false,
        }
    }
}

fn is_zero(value: &usize) -> bool {
    *value == 0
}

impl TextScanOptions {
    fn delimiter_for(&self, format: TextFormat) -> u8 {
        self.delimiter.or(format.delimiter()).unwrap_or(b',')
    }

    fn has_header(&self) -> bool {
        self.has_header.unwrap_or(true)
    }

    pub(super) fn column_type_override(
        &self,
        name: &str,
        position: usize,
    ) -> Option<goose_ir::DataType> {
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
    pub(super) fn validate_column_types(&self, schema: &Schema) -> exn::Result<(), IoError> {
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

pub(super) fn format_csv_error(file_key: &str, line: Option<usize>, detail: &str) -> String {
    match line {
        Some(line) => format!("CSV error in '{file_key}' at line {line}: {detail}"),
        None => format!("CSV error in '{file_key}': {detail}"),
    }
}

pub(super) fn wrap_csv_error(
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

#[derive(Debug, Clone)]
pub struct TextMorsel {
    pub file_key: String,
    pub stripe_idx: u64,
    pub byte_start: u64,
    pub byte_end: u64,
    pub format: TextFormat,
    compression: TextCompression,
    json_document: bool,
    buffered_text: Option<bytes::Bytes>,
    // Completed record spanning the preceding positional read, if any.
    csv_prefix: Option<bytes::Bytes>,
    csv_start_line: Option<usize>,
    pub(crate) options: Arc<TextScanOptions>,
    file_col_count: usize,
    csv_positions: Arc<[Option<usize>]>,
    pub physical_schema: Schema,
    pub full_schema: Schema,
    pub projection: Option<Vec<usize>>,
    pub hive_values: Vec<ScalarValue>,
    leaves: Vec<goose_vector::VariantLeaf>,
    variant_fields: Vec<(usize, Arc<goose_ir::variant::json::FieldProjection>)>,
    /// True when `byte_start..byte_end` is already aligned to exact record boundaries (CSV/TSV
    /// or single-stripe JSONL); false for lazy JSONL mid-file byte ranges that trim the partial
    /// leading line and extend through the trailing newline.
    pub aligned_boundaries: bool,
    pub file_len: u64,
}

impl TextMorsel {
    fn physical_leaves(
        &self,
        leaves: &[goose_vector::VariantLeaf],
    ) -> Option<Vec<goose_vector::VariantLeaf>> {
        (self.format == TextFormat::Jsonl).then_some(())?;
        leaves
            .iter()
            .map(|leaf| {
                let phys = if let Some(p) = &self.projection {
                    let phys = *p.get(leaf.output)?;
                    if p.iter().filter(|&&i| i == phys).count() != 1 {
                        return None;
                    }
                    phys
                } else {
                    leaf.output
                };
                let field = self.physical_schema.fields.get(phys)?;
                (field.data_type == goose_ir::DataType::Variant && !leaf.path.is_empty()).then(
                    || goose_vector::VariantLeaf {
                        output: phys,
                        ..leaf.clone()
                    },
                )
            })
            .collect()
    }
}

impl CustomMorsel for TextMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn project_variant_fields(&mut self, fields: &[(usize, Arc<[String]>)]) {
        let paths = fields
            .iter()
            .map(|(i, keys)| (*i, keys.iter().cloned().map(|k| vec![k]).collect()))
            .collect::<Vec<_>>();
        self.project_variant_paths(&paths);
    }

    fn project_variant_paths(&mut self, fields: &[(usize, Arc<[Vec<String>]>)]) {
        if self.format == TextFormat::Jsonl {
            self.variant_fields = fields
                .iter()
                .filter_map(|(output, keys)| {
                    let phys = match &self.projection {
                        Some(projection) => *projection.get(*output)?,
                        None => *output,
                    };
                    // Duplicate output positions may have independent whole-object consumers.
                    if self
                        .projection
                        .as_ref()
                        .is_some_and(|p| p.iter().filter(|&&i| i == phys).count() > 1)
                    {
                        return None;
                    }
                    (phys < self.physical_schema.len()).then(|| {
                        (
                            phys,
                            Arc::new(goose_ir::variant::json::FieldProjection::new(
                                keys.iter().map(Vec::as_slice),
                            )),
                        )
                    })
                })
                .collect();
        }
    }

    fn supports_sibling_variant_leaves(&self) -> bool {
        true
    }

    fn with_variant_leaves(
        &self,
        leaves: &[goose_vector::VariantLeaf],
    ) -> Option<Arc<dyn CustomMorsel>> {
        let mut split = self.clone();
        split.leaves = split.physical_leaves(leaves)?;
        Some(Arc::new(split))
    }

    fn estimated_rows(&self) -> usize {
        ((self.byte_end.saturating_sub(self.byte_start)) / 64).max(1) as usize
    }

    fn planned_scan_bytes(&self) -> Option<u64> {
        // Buffered stripes of a compressed input use decompressed byte offsets.
        (self.compression == TextCompression::None || self.buffered_text.is_none())
            .then(|| self.byte_end.saturating_sub(self.byte_start))
    }

    fn estimated_storage_bytes(&self) -> Option<u64> {
        Some(self.byte_end.saturating_sub(self.byte_start))
    }

    fn locality_key(&self) -> Option<&str> {
        Some(&self.file_key)
    }

    fn locality_offset(&self) -> u64 {
        self.byte_start
    }

    fn locality_sub_id(&self) -> u64 {
        self.byte_start / (4 << 20)
    }
}

#[derive(Clone)]
struct CsvStripes {
    target: u64,
    ranges: Vec<(u64, u64)>,
    start_lines: Option<Vec<usize>>,
}

#[derive(Clone)]
struct CsvColumns {
    positions: Arc<[Option<usize>]>,
    count: usize,
}

impl CsvColumns {
    fn from_record(
        data: &[u8],
        fields: &CsvRecord,
        schema: &Schema,
        header: bool,
    ) -> exn::Result<Self, IoError> {
        let count = fields.len();
        if !header {
            return Ok(Self::positional(schema.len(), count));
        }
        let mut names = (0..count)
            .map(|i| fields.get(data, i).map(str::to_owned))
            .collect::<exn::Result<Vec<_>, _>>()?;
        normalize_csv_names(&mut names);
        Ok(Self {
            positions: map_csv_headers(&names, schema),
            count,
        })
    }

    fn positional(schema_len: usize, count: usize) -> Self {
        let positions = (0..schema_len).map(|i| (i < count).then_some(i)).collect();
        Self { positions, count }
    }
}

struct TextFileEntry {
    key: String,
    /// Lazily resolved file length so pruned Hive partition files trigger zero HEAD/GET requests.
    file_len: OnceLock<u64>,
    compression: OnceLock<TextCompression>,
    json_document: OnceLock<bool>,
    /// Cached quote-safe record stripe ranges `(start, end)` for CSV/TSV files.
    csv_stripes: parking_lot::Mutex<Option<CsvStripes>>,
    csv_positions: OnceLock<CsvColumns>,
}

/// Streaming, parallel RFC 4180 CSV/TSV and NDJSON/JSONL [`TableSource`].
pub struct TextTableSource {
    name: String,
    pub(crate) options: Arc<TextScanOptions>,
    format: TextFormat,
    keys: Vec<String>,
    pub(crate) stdin: Option<Arc<[u8]>>,
    files: Vec<TextFileEntry>,
    physical_schema: Schema,
    schema: Schema,
    visible_schema: Option<Schema>,
    hive: HivePartitionSpec,
    pub(crate) stripe_bytes: u64,
    pub(crate) store: Option<Arc<dyn ObjectStore>>,
    storage_credentials: StorageCredentials,
    pre_pruned_files: usize,
}

impl TextTableSource {
    pub fn open_locations_with_options(
        name: impl Into<String>,
        locations: Vec<String>,
        forced_format: Option<TextFormat>,
        options: TextScanOptions,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        if locations.iter().any(|loc| is_stdin_location(loc)) {
            exn::bail!(IoError::invalid_sql(
                "Stdin requires an enabled SQL session"
            ));
        }
        let filter: fn(&str) -> bool = match forced_format {
            None => is_text_data_extension,
            Some(TextFormat::Csv) => |p| TextFormat::from_location(p) == Some(TextFormat::Csv),
            Some(TextFormat::Tsv) => |p| TextFormat::from_location(p) == Some(TextFormat::Tsv),
            Some(TextFormat::Jsonl) => |p| TextFormat::from_location(p) == Some(TextFormat::Jsonl),
        };
        let expanded = expand_locations_with_roots(&locations, &credentials, Some(filter))?;
        if expanded.is_empty() {
            exn::bail!(IoError::table_not_found(
                "TextTableSource requires at least one matching CSV/TSV/JSONL file"
            ));
        }
        Self::open_expanded_with_options(
            name,
            expanded,
            forced_format,
            options,
            credentials,
            DEFAULT_TEXT_STRIPE_BYTES,
        )
    }

    /// Captures a bounded input once so schema discovery and scans can replay it independently.
    #[cfg(feature = "test-utils")]
    pub(crate) fn open_reader(
        name: impl Into<String>,
        reader: impl Read,
        format: Option<TextFormat>,
        options: TextScanOptions,
    ) -> exn::Result<Self, IoError> {
        Self::open_input_bytes(
            name,
            capture_input(reader, STDIN_MAX_BYTES)?,
            format,
            options,
        )
    }

    pub fn has_compressed_input(&self) -> bool {
        self.files.iter().any(|file| {
            file.compression
                .get()
                .is_none_or(|codec| *codec != TextCompression::None)
        })
    }

    pub fn open_stdin_with_options(
        name: impl Into<String>,
        buffer: &StdinBuffer,
        memory_limit_bytes: Option<usize>,
        format: Option<TextFormat>,
        options: TextScanOptions,
    ) -> exn::Result<Self, IoError> {
        let memory_limit = memory_limit_bytes
            .unwrap_or(STDIN_MAX_BYTES)
            .min(STDIN_MAX_BYTES);
        let budget = goose_vector::ScanByteBudget::current();
        let scan_limit = budget
            .remaining()
            .and_then(|limit| usize::try_from(limit).ok());
        let limit = memory_limit.min(scan_limit.unwrap_or(usize::MAX));
        let bytes = buffer
            .bytes
            .get_or_init(|| capture_input(std::io::stdin().lock(), limit))
            .as_ref()
            .map_err(|error| exn::Exn::new((**error).clone()))?;
        if bytes.len() > limit {
            exn::bail!(IoError::new(
                goose_ir::ErrorCode::MemoryLimitExceeded,
                format!("Stdin exceeds the {limit}-byte input limit"),
            ));
        }
        Self::open_input_bytes(name, bytes.clone(), format, options)
    }

    pub fn open_input_bytes(
        name: impl Into<String>,
        bytes: Arc<[u8]>,
        format: Option<TextFormat>,
        mut options: TextScanOptions,
    ) -> exn::Result<Self, IoError> {
        let compression = TextCompression::detect(&bytes);
        let (sample, truncated) = read_prefix(
            compression.decode(Cursor::new(bytes.clone()))?,
            SCHEMA_INFER_SAMPLE_BYTES,
        )?;
        let format = format.unwrap_or_else(|| {
            let sample = sample.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(&sample);
            if matches!(
                sample.iter().find(|b| !b.is_ascii_whitespace()),
                Some(b'{' | b'[')
            ) {
                TextFormat::Jsonl
            } else {
                TextFormat::Csv
            }
        });
        if format == TextFormat::Csv && options.delimiter.is_none() {
            options.delimiter = Some(sniff_delimiter(&sample, &options, truncated));
        }
        let json_document = format == TextFormat::Jsonl;
        let fields = infer_schema_from_sample(
            format,
            &sample,
            &options,
            options.sample_size.max(1),
            truncated,
            json_document,
            "-",
        )?;
        let schema = sample_schema(fields, false, &options)?;
        options.validate_column_types(&schema)?;
        Ok(Self {
            name: name.into(),
            options: Arc::new(options),
            format,
            keys: vec!["-".into()],
            files: vec![TextFileEntry {
                key: "-".into(),
                file_len: OnceLock::from(bytes.len() as u64),
                compression: OnceLock::from(compression),
                json_document: OnceLock::from(json_document),
                csv_stripes: Default::default(),
                csv_positions: OnceLock::new(),
            }],
            stdin: Some(bytes),
            physical_schema: schema.clone(),
            schema,
            visible_schema: None,
            hive: HivePartitionSpec::default(),
            stripe_bytes: DEFAULT_TEXT_STRIPE_BYTES,
            store: None,
            storage_credentials: StorageCredentials::default(),
            pre_pruned_files: 0,
        }
        .with_virtual_filename())
    }

    /// Opens one or more local paths, remote URIs, directories, or glob patterns (`*`, `?`, `**`)
    /// pointing to `.csv`, `.tsv`, `.jsonl`, or `.ndjson` files.
    pub fn open_locations(
        name: impl Into<String>,
        locations: Vec<String>,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::open_locations_with_options(
            name,
            locations,
            None,
            TextScanOptions::default(),
            credentials,
        )
    }

    /// Opens concrete local paths (helper for unit tests and direct file registration).
    pub fn open_paths(name: impl Into<String>, paths: Vec<PathBuf>) -> exn::Result<Self, IoError> {
        let locations: Vec<String> = paths
            .into_iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        Self::open_locations(name, locations, StorageCredentials::default())
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn files_len(&self) -> usize {
        self.files.len()
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn first_file_key(&self) -> &str {
        &self.files[0].key
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn set_first_file_key(&mut self, key: String) {
        self.files[0].key = key;
    }

    /// Overrides the byte-range stripe size used to split files across parallel morsels.
    #[cfg(feature = "test-utils")]
    pub(crate) fn with_stripe_bytes(mut self, stripe_bytes: u64) -> Self {
        self.stripe_bytes = stripe_bytes.max(1);
        self
    }

    pub fn format(&self) -> TextFormat {
        self.format
    }

    pub fn keys(&self) -> &[String] {
        &self.keys
    }

    pub fn partition_columns(&self) -> Vec<String> {
        self.hive.fields.iter().map(|f| f.name.clone()).collect()
    }

    pub fn open_expanded(
        name: impl Into<String>,
        expanded: Vec<ExpandedFile>,
        credentials: StorageCredentials,
        stripe_bytes: u64,
    ) -> exn::Result<Self, IoError> {
        Self::open_expanded_with_format(name, expanded, None, credentials, stripe_bytes)
    }

    pub fn open_expanded_with_format(
        name: impl Into<String>,
        expanded: Vec<ExpandedFile>,
        forced_format: Option<TextFormat>,
        credentials: StorageCredentials,
        stripe_bytes: u64,
    ) -> exn::Result<Self, IoError> {
        Self::open_expanded_with_options(
            name,
            expanded,
            forced_format,
            TextScanOptions::default(),
            credentials,
            stripe_bytes,
        )
    }

    pub fn open_expanded_with_options(
        name: impl Into<String>,
        expanded: Vec<ExpandedFile>,
        forced_format: Option<TextFormat>,
        mut options: TextScanOptions,
        credentials: StorageCredentials,
        stripe_bytes: u64,
    ) -> exn::Result<Self, IoError> {
        if expanded.is_empty() {
            exn::bail!(IoError::table_not_found("No matching text files"));
        }
        let format = if let Some(fmt) = forced_format {
            fmt
        } else {
            let fmt = TextFormat::from_location(&expanded[0].uri).ok_or_else(|| {
                IoError::invalid_sql(format!(
                    "Unsupported text file extension for '{}'",
                    expanded[0].uri
                ))
            })?;
            for f in &expanded[1..] {
                let f_fmt = TextFormat::from_location(&f.uri).ok_or_else(|| {
                    IoError::invalid_sql(format!("Unsupported text file extension for '{}'", f.uri))
                })?;
                if f_fmt != fmt {
                    exn::bail!(IoError::invalid_sql(format!(
                        "Mixed text formats in a single scan: expected {fmt:?}, found {f_fmt:?} at '{}'",
                        f.uri
                    )));
                }
            }
            fmt
        };

        let store = expanded
            .iter()
            .find(|f| is_remote_uri(&f.uri))
            .map(|f| open_store_for_location(&f.uri, credentials.clone()))
            .transpose()?;
        let keys: Vec<String> = expanded.iter().map(|f| f.uri.clone()).collect();
        let mut files: Vec<TextFileEntry> = keys
            .iter()
            .map(|key| TextFileEntry {
                key: key.clone(),
                json_document: if format != TextFormat::Jsonl {
                    OnceLock::from(false)
                } else if TextCompression::location(key)
                    .0
                    .rsplit_once('.')
                    .is_some_and(|(_, e)| e.eq_ignore_ascii_case("json"))
                {
                    OnceLock::from(true)
                } else {
                    OnceLock::new()
                },
                file_len: OnceLock::new(),
                compression: OnceLock::new(),
                csv_stripes: Default::default(),
                csv_positions: OnceLock::new(),
            })
            .collect();

        let samples = expanded.len().min(8);
        let byte_budget = SCHEMA_INFER_SAMPLE_BYTES / samples;
        let mut fields: Vec<SampleField> = Vec::new();
        for n in 0..samples {
            let index = n * (expanded.len() - 1) / (samples - 1).max(1);
            let entry = &mut files[index];
            let Some(schema) = sample::sample_file(
                entry,
                store.as_ref(),
                format,
                &mut options,
                byte_budget,
                samples,
            )?
            else {
                continue;
            };
            // Match duplicate names by occurrence, preserving physical column order.
            let mut matched = vec![false; fields.len()];
            for mut field in schema {
                if let Some(i) = fields
                    .iter()
                    .enumerate()
                    .position(|(i, f)| !matched[i] && f.name == field.name)
                {
                    matched[i] = true;
                    let prior = &mut fields[i];
                    prior.nullable |= field.nullable;
                    prior.ty = prior.ty.merge_for(field.ty, format == TextFormat::Jsonl);
                } else {
                    field.nullable |= n > 0;
                    fields.push(field);
                    matched.push(true);
                }
            }
            for (field, present) in fields.iter_mut().zip(matched) {
                field.nullable |= !present;
            }
        }
        let physical_schema = sample_schema(fields, samples < expanded.len(), &options)?;

        let hive = discover_hive_partitions(&expanded, &physical_schema);
        let mut full_fields = physical_schema.fields.clone();
        full_fields.extend(hive.fields.iter().cloned());
        let schema = Schema::new(full_fields);
        options.validate_column_types(&schema)?;

        Ok(Self {
            name: name.into(),
            options: Arc::new(options),
            format,
            keys,
            stdin: None,
            files,
            physical_schema,
            schema,
            visible_schema: None,
            hive,
            stripe_bytes: stripe_bytes.max(1),
            store,
            storage_credentials: credentials,
            pre_pruned_files: 0,
        }
        .with_virtual_filename())
    }

    fn with_virtual_filename(mut self) -> Self {
        let visible = self.schema.clone();
        if self.hive.add_filename(&mut self.schema, &self.keys) && !self.options.filename {
            self.visible_schema = Some(visible);
        }
        self
    }

    fn resolve_csv_stripes(
        &self,
        entry: &TextFileEntry,
        target: u64,
    ) -> exn::Result<CsvStripes, IoError> {
        let mut cached = entry.csv_stripes.lock();
        if let Some(layout) = cached.as_ref().filter(|l| l.target == target) {
            return Ok(layout.clone());
        }
        let scan = compute_quote_safe_csv_stripes_streaming(
            &entry.key,
            self.store.as_ref(),
            target,
            CSV_SCAN_CHUNK_BYTES,
            self.options.delimiter_for(self.format),
            &self.options,
            self.options
                .skip_leading_records
                .saturating_add(usize::from(self.options.has_header())),
        )?;
        let _ = entry.file_len.set(scan.total_len);
        let layout = CsvStripes {
            target,
            ranges: scan.ranges,
            start_lines: Some(scan.start_lines),
        };
        *cached = Some(layout.clone());
        Ok(layout)
    }

    fn csv_positions(
        &self,
        entry: &TextFileEntry,
        stripes: &[(u64, u64)],
    ) -> exn::Result<CsvColumns, IoError> {
        if let Some(positions) = entry.csv_positions.get() {
            return Ok(positions.clone());
        }
        let delimiter = self.options.delimiter_for(self.format);
        if !self.options.has_header() {
            let mut row = Vec::new();
            for &(start, end) in stripes {
                let raw = read_byte_range(
                    &entry.key,
                    self.store.as_ref(),
                    start,
                    (end - start) as usize,
                )?;
                let mut cursor = CsvCursor::new(&raw, delimiter, &self.options);
                if cursor
                    .next_valid(&mut row, self.options.ignore_errors)
                    .map_err(|e| wrap_csv_error(&entry.key, Some(cursor.record_line), e))?
                {
                    break;
                }
            }
            let cols = CsvColumns::positional(self.physical_schema.len(), row.len());
            return Ok(entry.csv_positions.get_or_init(|| cols).clone());
        }
        let header_len = stripes
            .first()
            .map_or(resolve_file_len(entry, self.store.as_ref())?, |s| s.0);
        let raw = read_byte_range(&entry.key, self.store.as_ref(), 0, header_len as usize)?;
        let mut cursor = CsvCursor::new(&raw, delimiter, &self.options);
        cursor
            .skip_records(
                self.options.skip_leading_records,
                self.options.ignore_errors,
            )
            .map_err(|e| wrap_csv_error(&entry.key, Some(cursor.record_line), e))?;
        let names = csv_columns(&mut cursor, &self.options)
            .map_err(|e| wrap_csv_error(&entry.key, Some(cursor.record_line), e))?;
        let positions = map_csv_headers(&names, &self.physical_schema);
        Ok(entry
            .csv_positions
            .get_or_init(|| CsvColumns {
                positions,
                count: names.len(),
            })
            .clone())
    }

    fn build_morsel(
        &self,
        file: (&TextFileEntry, u64),
        span: (u64, u64, u64, bool),
        compression: TextCompression,
        columns: Option<&CsvColumns>,
        projection: Option<Vec<usize>>,
        hive_values: Vec<ScalarValue>,
    ) -> TextMorsel {
        let (entry, file_len) = file;
        let (stripe_idx, byte_start, byte_end, aligned_boundaries) = span;
        TextMorsel {
            file_key: entry.key.clone(),
            stripe_idx,
            byte_start,
            byte_end,
            format: self.format,
            compression,
            buffered_text: None,
            csv_prefix: None,
            csv_start_line: Some(1),
            json_document: entry.json_document.get().copied().unwrap_or(false),
            options: self.options.clone(),
            file_col_count: columns.map_or(0, |c| c.count),
            variant_fields: Vec::new(),
            leaves: Vec::new(),
            csv_positions: columns.map_or_else(|| Arc::from([]), |c| c.positions.clone()),
            physical_schema: self.physical_schema.clone(),
            full_schema: self.schema.clone(),
            projection,
            hive_values,
            aligned_boundaries,
            file_len,
        }
    }

    fn driver_stripe_bytes(&self, morsel_size: usize) -> u64 {
        let bytes = morsel_size
            .max(1)
            .saturating_mul(self.physical_schema.nominal_row_bytes());
        self.stripe_bytes.min(bytes as u64).max(1)
    }

    fn plan_stripes(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        stripe_bytes: u64,
        drivers: Option<usize>,
        defer_csv: bool,
    ) -> exn::Result<(Vec<TextMorsel>, ScanPlanStats, u64), IoError> {
        let mut stats = ScanPlanStats {
            total_files: self.files.len() + self.pre_pruned_files,
            pruned_files: self.pre_pruned_files,
            ..Default::default()
        };
        let mut morsels = Vec::new();
        let implicit;
        let projection = match projection {
            None if self.visible_schema.is_some() => {
                implicit = (0..self.schema().len()).collect::<Vec<_>>();
                Some(implicit.as_slice())
            }
            other => other,
        };
        let proj_opt = projection.map(|p| p.to_vec());
        let phys_len = self.physical_schema.len();

        let mut files = Vec::new();
        let mut splittable_bytes = 0u64;
        for (file_idx, entry) in self.files.iter().enumerate() {
            if self
                .hive
                .can_prune_file(file_idx, &self.schema, phys_len, filters)
            {
                stats.pruned_files += 1;
                continue;
            }
            let compression = resolve_compression(entry, self.store.as_ref())?;
            if self.format == TextFormat::Jsonl && entry.json_document.get().is_none() {
                // Schema sampling may skip this file. Check its framing only after Hive pruning.
                let len = resolve_file_len(entry, self.store.as_ref())?;
                let max_bytes = 8192;
                let (sample, _) = if compression == TextCompression::None {
                    read_sample_prefix(&entry.key, self.store.as_ref(), len, max_bytes)?
                } else {
                    read_prefix(
                        compression.decode(open_text_file(
                            &entry.key,
                            self.store.as_ref(),
                            len,
                        )?)?,
                        max_bytes,
                    )?
                };
                let _ = entry.json_document.set(document::detect(&sample));
            }
            if drivers.is_some() && self.stdin.is_none() && compression == TextCompression::None {
                splittable_bytes =
                    splittable_bytes.saturating_add(resolve_file_len(entry, self.store.as_ref())?);
            }
            files.push((file_idx, entry, compression));
        }
        let stripe_bytes = drivers.map_or(stripe_bytes, |d| {
            (splittable_bytes / (d.max(1) as u64).saturating_mul(4))
                .clamp(stripe_bytes.min(256 * 1024), stripe_bytes)
        });
        for (file_idx, entry, compression) in files {
            let hive_values = self
                .hive
                .per_file_values
                .get(file_idx)
                .cloned()
                .unwrap_or_default();

            if compression != TextCompression::None
                || self.stdin.is_some()
                || defer_csv
                || entry.json_document.get() == Some(&true)
            {
                let file_len = resolve_file_len(entry, self.store.as_ref())?;
                if file_len != 0 {
                    stats.total_row_groups += 1;
                    stats.bytes_scanned += file_len;
                    morsels.push(self.build_morsel(
                        (entry, file_len),
                        (0, 0, file_len, true),
                        compression,
                        None,
                        proj_opt.clone(),
                        hive_values,
                    ));
                }
                continue;
            }
            match self.format {
                TextFormat::Csv | TextFormat::Tsv => {
                    let layout = self.resolve_csv_stripes(entry, stripe_bytes)?;
                    let mut stripes = layout.ranges;
                    let mut start_lines = layout.start_lines;
                    let file_len = resolve_file_len(entry, self.store.as_ref())?;
                    // Stripe zero owns the skipped prefix even when there are no
                    // data records. Keep that debit on the worker doing the scan.
                    if file_len != 0 && stripes.is_empty() {
                        stripes.push((file_len, file_len));
                        if let Some(lines) = &mut start_lines {
                            lines.push(1);
                        }
                    }
                    stats.total_row_groups += stripes.len();
                    stats.bytes_scanned += file_len;
                    if file_len == 0 {
                        continue;
                    }
                    let columns = self.csv_positions(entry, &stripes)?;
                    for (stripe_idx, (start, end)) in stripes.into_iter().enumerate() {
                        let mut morsel = self.build_morsel(
                            (entry, file_len),
                            (stripe_idx as u64, start, end, true),
                            compression,
                            Some(&columns),
                            proj_opt.clone(),
                            hive_values.clone(),
                        );
                        morsel.csv_start_line = start_lines
                            .as_ref()
                            .and_then(|lines| lines.get(stripe_idx).copied())
                            .or_else(|| (start == 0).then_some(1));
                        morsels.push(morsel);
                    }
                }
                TextFormat::Jsonl => {
                    let file_len = resolve_file_len(entry, self.store.as_ref())?;
                    if file_len == 0 {
                        continue;
                    }
                    stats.bytes_scanned += file_len;
                    let mut start = 0u64;
                    let mut stripe_idx = 0u64;
                    while start < file_len {
                        let end = start.saturating_add(stripe_bytes).min(file_len);
                        stats.total_row_groups += 1;
                        morsels.push(self.build_morsel(
                            (entry, file_len),
                            (stripe_idx, start, end, start == 0 && end == file_len),
                            compression,
                            None,
                            proj_opt.clone(),
                            hive_values.clone(),
                        ));
                        start = end;
                        stripe_idx += 1;
                    }
                }
            }
        }

        Ok((morsels, stats, stripe_bytes))
    }

    pub(crate) fn from_stage_scan(
        name: &str,
        scan: crate::stage_scan::TextStageScan,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let format = TextFormat::from(scan.format);
        let physical_schema = scan.physical_schema.into_ir()?;
        let mut hive_fields = Vec::with_capacity(scan.hive_fields.len());
        for f in scan.hive_fields {
            hive_fields.push(f.into_ir()?);
        }
        let mut full_fields = physical_schema.fields.clone();
        full_fields.extend(hive_fields.iter().cloned());
        let schema = Schema::new(full_fields);
        let visible_schema = crate::stage_scan::without_hidden_virtual(
            &schema,
            hive_fields.len(),
            scan.hidden_virtual_cols,
        )?;

        let first_remote = scan
            .files
            .iter()
            .find(|f| is_remote_uri(&f.key))
            .map(|f| f.key.as_str());
        let store = if let Some(remote) = first_remote {
            Some(open_store_for_location(remote, credentials.clone())?)
        } else {
            None
        };

        let mut keys = Vec::with_capacity(scan.files.len());
        let mut files = Vec::with_capacity(scan.files.len());
        let mut per_file_values = Vec::with_capacity(scan.files.len());
        for f in scan.files {
            credentials.location_policy().check_read_path(&f.key)?;
            let mut hvals = Vec::with_capacity(f.hive_values.len());
            for ws in f.hive_values {
                hvals.push(ws.into_ir()?);
            }
            if !hive_fields.is_empty() {
                per_file_values.push(hvals);
            }
            let len_cell = OnceLock::new();
            if let Some(len) = f.file_len {
                let _ = len_cell.set(len);
            }
            let compression = OnceLock::new();
            if let Some(codec) = f.compression {
                let _ = compression.set(codec);
            }
            keys.push(f.key.clone());
            files.push(TextFileEntry {
                key: f.key,
                json_document: f.json_document.map(OnceLock::from).unwrap_or_default(),
                file_len: len_cell,
                compression,
                csv_stripes: parking_lot::Mutex::new(f.csv_stripes.map(|ranges| {
                    let start_lines = f
                        .csv_stripe_start_lines
                        .filter(|lines| lines.len() == ranges.len());
                    CsvStripes {
                        target: scan.stripe_bytes,
                        ranges,
                        start_lines,
                    }
                })),
                csv_positions: OnceLock::new(),
            });
        }

        let hive = HivePartitionSpec {
            fields: hive_fields,
            per_file_values,
        };
        Ok(Self {
            name: name.to_owned(),
            options: Arc::new(scan.options),
            format,
            keys,
            stdin: None,
            files,
            physical_schema,
            schema,
            visible_schema,
            hive,
            stripe_bytes: scan.stripe_bytes.max(1),
            store,
            storage_credentials: credentials,
            pre_pruned_files: scan.pre_pruned_files,
        })
    }
}

impl TableSource for TextTableSource {
    fn prefers_cache_affinity(&self) -> bool {
        true
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn supports_distributed_scan(&self) -> bool {
        self.stdin.is_none()
    }

    fn storage_credentials_wire(&self) -> Vec<goose_vector::WireGrantEntry> {
        self.storage_credentials.to_wire_entries()
    }

    fn encode_stage_source(&self, filters: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
        use crate::stage_scan::IoStageScanPayload;
        use crate::stage_scan::TextStageFile;
        use crate::stage_scan::TextStageScan;
        use crate::stage_scan::WireField;
        use crate::stage_scan::WireScalar;
        use crate::stage_scan::WireSchema;
        use crate::stage_scan::WireTextFormat;
        use crate::stage_scan::encode_io_stage_scan;

        if !self.supports_distributed_scan() {
            return Ok(None);
        }
        let phys_len = self.physical_schema.len();
        let mut stage_files = Vec::with_capacity(self.files.len());
        let mut pre_pruned_files = self.pre_pruned_files;
        for (file_idx, entry) in self.files.iter().enumerate() {
            if self
                .hive
                .can_prune_file(file_idx, &self.schema, phys_len, filters)
            {
                pre_pruned_files += 1;
                continue;
            }
            let hive_values = self
                .hive
                .per_file_values
                .get(file_idx)
                .map(|vals| vals.iter().map(WireScalar::from).collect())
                .unwrap_or_default();
            let (csv_stripes, csv_stripe_start_lines) = {
                let guard = entry.csv_stripes.lock();
                match guard.as_ref().filter(|l| l.target == self.stripe_bytes) {
                    Some(layout) => (Some(layout.ranges.clone()), layout.start_lines.clone()),
                    None => (None, None),
                }
            };
            stage_files.push(TextStageFile {
                key: entry.key.clone(),
                json_document: entry.json_document.get().copied(),
                file_len: entry.file_len.get().copied(),
                compression: entry.compression.get().copied(),
                csv_stripes,
                csv_stripe_start_lines,
                hive_values,
            });
        }
        let scan = TextStageScan {
            hidden_virtual_cols: self.schema.len() - self.schema().len(),
            format: WireTextFormat::from(self.format),
            options: (*self.options).clone(),
            physical_schema: WireSchema::from(&self.physical_schema),
            hive_fields: self.hive.fields.iter().map(WireField::from).collect(),
            stripe_bytes: self.stripe_bytes,
            files: stage_files,
            pre_pruned_files,
        };
        let encoded = encode_io_stage_scan(
            &IoStageScanPayload::Text(scan),
            &[],
            self.storage_credentials.location_policy().http,
        )?;
        Ok(Some(encoded))
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        self.visible_schema.as_ref().unwrap_or(&self.schema)
    }

    fn scan_schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        if let Some(bytes) = &self.stdin {
            return Some(bytes.len() as u64);
        }
        if self.store.is_some() {
            // Avoid eager HEAD calls across all remote files (preserves 0-GET pruning).
            return self.files.first().and_then(|f| f.file_len.get().copied());
        }
        let total: u64 = self
            .files
            .iter()
            .filter_map(|f| std::fs::metadata(&f.key).ok().map(|m| m.len()))
            .sum();
        Some(total)
    }

    fn estimated_scan_input_bytes(
        &self,
        _projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> Option<u64> {
        // Text readers consume every byte of a surviving file even for an empty projection.
        self.files
            .iter()
            .enumerate()
            .filter(|(i, _)| {
                !self
                    .hive
                    .can_prune_file(*i, &self.schema, self.physical_schema.len(), filters)
            })
            .try_fold(0u64, |total, (_, file)| {
                Some(total.saturating_add(*file.file_len.get()?))
            })
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        _morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let (morsels, stats, _) =
            self.plan_stripes(projection, filters, self.stripe_bytes, None, false)?;
        Ok((morsels.into_iter().map(IoMorsel::custom).collect(), stats))
    }

    fn estimated_split_count(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        morsel_size: usize,
    ) -> exn::Result<usize, IoError> {
        if (self.format == TextFormat::Jsonl && !self.has_compressed_input())
            || self.stdin.is_some()
        {
            return self
                .plan_morsels(projection, filters, morsel_size)
                .map(|(splits, _)| splits.len());
        }
        let (files, _, stripe_bytes) =
            self.plan_stripes(projection, filters, self.stripe_bytes, None, true)?;
        Ok(csv_scan::estimated_splits(&files, stripe_bytes))
    }

    fn plan_morsels_for_drivers(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        _runtime_filters: &[goose_vector::RuntimeFilter],
        morsel_size: usize,
        drivers: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let cap = self.driver_stripe_bytes(morsel_size);
        let (morsels, stats, _) =
            self.plan_stripes(projection, filters, cap, Some(drivers), false)?;
        Ok((morsels.into_iter().map(IoMorsel::custom).collect(), stats))
    }

    fn plan_local_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[goose_vector::RuntimeFilter],
        morsel_size: usize,
        drivers: usize,
    ) -> exn::Result<(goose_vector::ScanMorsels, ScanPlanStats), IoError> {
        if (self.format == TextFormat::Jsonl && !self.has_compressed_input())
            || self.stdin.is_some()
        {
            let (splits, stats) = self.plan_morsels_for_drivers(
                projection,
                filters,
                runtime_filters,
                morsel_size,
                drivers,
            )?;
            return Ok((goose_vector::ScanMorsels::Fixed(splits), stats));
        }
        let cap = self.driver_stripe_bytes(morsel_size);
        let (files, stats, stripe_bytes) =
            self.plan_stripes(projection, filters, cap, Some(drivers), true)?;
        if drivers > 1
            && (self.store.is_none()
                || files
                    .iter()
                    .any(|f| f.file_len > CSV_SCAN_CHUNK_BYTES as u64))
            && files.iter().all(|file| {
                file.format != TextFormat::Jsonl && file.compression == TextCompression::None
            })
        {
            let cursor = csv_scan::PositionalScan::new(files, stripe_bytes, self.store.clone());
            return Ok((goose_vector::ScanMorsels::Deferred(Box::new(cursor)), stats));
        }
        let scan = csv_scan::CsvScan::new(files, self.store.clone(), stripe_bytes, drivers);
        Ok((goose_vector::ScanMorsels::Deferred(Box::new(scan)), stats))
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        crate::table_source::collect_morsel(self, morsel, batch_size)
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        let Some(tm) = morsel.downcast_custom::<TextMorsel>() else {
            exn::bail!(IoError::data_corruption(
                "TextTableSource received non-Text morsel"
            ));
        };
        let sequential = tm.buffered_text.is_none()
            && (tm.compression != TextCompression::None
                || self.stdin.is_some()
                || tm.json_document);
        let max_record = (max_window_bytes / 4).clamp(1, MAX_TEXT_RECORD_BYTES);
        let mut output = TextOutput::new(
            tm,
            batch_size,
            if sequential {
                max_record
            } else {
                max_window_bytes
            },
            on_batch,
        )?;
        let delim = tm.options.delimiter_for(tm.format);
        let opts = &tm.options;

        if sequential {
            let input: Box<dyn Read + Send> = if let Some(bytes) = &self.stdin {
                Box::new(Cursor::new(bytes.clone()))
            } else {
                open_text_file(&tm.file_key, self.store.as_ref(), tm.file_len)?
            };
            // Remote reads charge ranges and compressed streams charge decoded
            // bytes. Local files and stdin replay charge the executing scan here.
            let input = if tm.compression == TextCompression::None
                && (self.stdin.is_some() || !is_remote_uri(&tm.file_key))
            {
                crate::text_stream::metered_reader(input)
            } else {
                input
            };
            let csv = (tm.format != TextFormat::Jsonl).then_some((
                delim,
                opts.quote,
                opts.escape.unwrap_or(opts.quote),
            ));
            let mut records =
                TextRecords::new(tm.compression.decode_with_window(input, max_record)?, csv)?;
            let mut record = Vec::new();
            if csv.is_none() {
                let mut objects =
                    document::DocumentRecords::new(records.into_inner(), tm.json_document);
                let mut skip = tm.options.skip_leading_records;
                while objects.next(&mut record, max_record, false)? {
                    if skip > 0 {
                        skip -= 1;
                        continue;
                    }
                    if !output.json_lines(std::iter::once((
                        record.len(),
                        std::str::from_utf8(&record),
                    )))? {
                        return Ok(());
                    }
                }
                output.flush()?;
                return Ok(());
            }
            let mut columns = None;
            let mut fields = CsvRecord::default();
            for _ in 0..tm.options.skip_leading_records {
                if !records.next(&mut record, max_record)? {
                    return Ok(());
                }
                output.advance_csv_lines(&record);
            }
            while records.next(&mut record, max_record)? {
                if !output.csv_records(&record, &mut fields, &mut columns)? {
                    return Ok(());
                }
            }
        } else if tm.format == TextFormat::Jsonl {
            let loaded;
            let raw = if let Some(buffer) = &tm.buffered_text {
                buffer.as_ref()
            } else {
                loaded = read_jsonl_aligned_stripe(
                    &tm.file_key,
                    self.store.as_ref(),
                    tm.byte_start,
                    tm.byte_end,
                    tm.file_len,
                    tm.aligned_boundaries,
                )?;
                &loaded
            };
            if !output.json_records(raw)? {
                return Ok(());
            }
        } else {
            let loaded;
            let raw = if let Some(bytes) = &tm.buffered_text {
                bytes.as_ref()
            } else {
                // Deferred stripes are charged while filling buffered_text. Fixed
                // stripes own disjoint ranges, including the header on stripe zero.
                let start = if tm.stripe_idx == 0 { 0 } else { tm.byte_start };
                let bytes = usize::try_from(tm.byte_end.saturating_sub(start))
                    .map_err(|_| IoError::overflow("CSV stripe exceeds address space"))?;
                goose_vector::ScanByteBudget::current().charge(bytes)?;
                if tm.byte_start == tm.byte_end {
                    return Ok(());
                }
                loaded = read_byte_range(
                    &tm.file_key,
                    self.store.as_ref(),
                    tm.byte_start,
                    tm.byte_end.saturating_sub(tm.byte_start) as usize,
                )?;
                &loaded
            };
            let mut columns = Some(CsvColumns {
                positions: tm.csv_positions.clone(),
                count: tm.file_col_count,
            });
            let mut fields = CsvRecord::default();
            if let Some(prefix) = &tm.csv_prefix
                && !output.csv_records(prefix, &mut fields, &mut columns)?
            {
                return Ok(());
            }
            if !output.csv_records(raw, &mut fields, &mut columns)? {
                return Ok(());
            }
        }
        output.flush()?;
        Ok(())
    }
}

struct TextOutput<'a> {
    morsel: &'a TextMorsel,
    schema: Arc<Schema>,
    projection: Vec<usize>,
    needed_phys: Vec<usize>,
    phys_pos_map: HashMap<usize, usize>,
    extra_leaves: Vec<(usize, usize)>,
    value_copies: usize,
    csv_validate: Vec<(usize, String)>,
    strict_inferred_int: Vec<bool>,
    csv_line: Option<usize>,
    csv_prev_cr: bool,
    json_validate: Vec<usize>,
    json_projection: jsonl::Projection,
    json_line: usize,
    variant_fields: Vec<Option<&'a goose_ir::variant::json::FieldProjection>>,
    builders: Vec<column::Column>,
    buffered_rows: usize,
    buffered_bytes: usize,
    batch_size: usize,
    batch_bytes: usize,
    emit: &'a mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
}

impl<'a> TextOutput<'a> {
    fn new(
        morsel: &'a TextMorsel,
        batch_size: usize,
        batch_bytes: usize,
        emit: &'a mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<Self, IoError> {
        let projection = morsel
            .projection
            .clone()
            .unwrap_or_else(|| (0..morsel.full_schema.len()).collect());
        let schema = morsel
            .full_schema
            .project(&projection)
            .map_err(IoError::from)?;
        let requested = morsel
            .leaves
            .iter()
            .map(|leaf| goose_vector::VariantLeaf {
                output: projection
                    .iter()
                    .position(|&physical| physical == leaf.output)
                    .expect("projected leaf root"),
                ..leaf.clone()
            })
            .collect::<Vec<_>>();
        let (schema, _) = goose_vector::VariantLeaf::projected_schema(&requested, schema)
            .ok_or_else(|| IoError::internal("Variant leaf root outside the projection"))?;
        // Disjoint leaves share the original raw row-byte bound. Reading both
        // an ancestor and a descendant can retain the same bytes more than once.
        let value_copies = requested
            .iter()
            .map(|leaf| {
                requested
                    .iter()
                    .filter(|other| {
                        other.output == leaf.output && leaf.path.starts_with(&other.path)
                    })
                    .count()
            })
            .max()
            .unwrap_or(1);
        let mut seen = HashMap::new();
        let mut extra_leaves = Vec::new();
        for leaf in &morsel.leaves {
            let ordinal = seen.entry(leaf.output).or_insert(0usize);
            if *ordinal != 0 {
                extra_leaves.push((leaf.output, *ordinal));
            }
            *ordinal += 1;
        }
        let schema = Arc::new(schema);
        let mut needed_phys = projection
            .iter()
            .copied()
            .filter(|&i| i < morsel.physical_schema.len())
            .collect::<Vec<_>>();
        needed_phys.sort_unstable();
        needed_phys.dedup();
        let phys_pos_map = needed_phys
            .iter()
            .enumerate()
            .map(|(p, &i)| (i, p))
            .collect();
        let builders = needed_phys
            .iter()
            .map(|&i| {
                let leaves: Vec<_> = morsel.leaves.iter().filter(|l| l.output == i).collect();
                if !leaves.is_empty() {
                    return column::Column::leaves(&leaves, batch_size.min(4096));
                }
                column::Column::new(
                    &morsel.physical_schema.fields[i].data_type,
                    batch_size.min(4096),
                )
            })
            .collect();
        // Projection must preserve the row set: invalid typed CSV fields reject
        // the whole record even for COUNT(*) with an empty projection.
        let csv_validate = (0..morsel.physical_schema.len())
            .filter(|i| {
                needed_phys.binary_search(i).is_err()
                    && !matches!(
                        morsel.physical_schema.fields[*i].data_type,
                        goose_ir::DataType::Null
                            | goose_ir::DataType::Utf8
                            | goose_ir::DataType::Variant
                    )
            })
            .map(|i| (i, String::new()))
            .collect();
        let strict_inferred_int: Vec<bool> = morsel
            .physical_schema
            .fields
            .iter()
            .enumerate()
            .map(|(phys, field)| {
                matches!(
                    field.data_type,
                    goose_ir::DataType::Int64 | goose_ir::DataType::UInt64
                ) && morsel
                    .options
                    .column_type_override(&field.name, phys)
                    .is_none()
            })
            .collect();
        let json_validate: Vec<_> = (0..morsel.physical_schema.len())
            .filter(|i| {
                needed_phys.binary_search(i).is_err()
                    && !matches!(
                        morsel.physical_schema.fields[*i].data_type,
                        goose_ir::DataType::Null
                            | goose_ir::DataType::Utf8
                            | goose_ir::DataType::Variant
                    )
            })
            .collect();
        let json_fields: Vec<_> = needed_phys.iter().chain(&json_validate).copied().collect();
        let variant_fields = needed_phys
            .iter()
            .map(|phys| {
                morsel
                    .variant_fields
                    .iter()
                    .find(|(index, _)| index == phys)
                    .map(|(_, keys)| keys.as_ref())
            })
            .collect();
        let json_projection = jsonl::Projection::new(&morsel.physical_schema, &json_fields);
        Ok(Self {
            morsel,
            schema,
            projection,
            needed_phys,
            phys_pos_map,
            extra_leaves,
            value_copies,
            csv_validate,
            strict_inferred_int,
            csv_line: morsel.csv_start_line.map(|line| line.max(1)),
            csv_prev_cr: false,
            json_validate,
            json_projection,
            json_line: 0,
            variant_fields,
            builders,

            buffered_rows: 0,
            buffered_bytes: 0,
            batch_size: batch_size.max(1),
            batch_bytes,
            emit,
        })
    }

    fn advance_csv_lines(&mut self, bytes: &[u8]) {
        let delta = csv::count_newlines(bytes, &mut self.csv_prev_cr);
        if let Some(line) = &mut self.csv_line {
            *line += delta;
        }
    }

    fn csv_records(
        &mut self,
        data: &[u8],
        fields: &mut CsvRecord,
        columns: &mut Option<CsvColumns>,
    ) -> exn::Result<bool, IoError> {
        let options = &self.morsel.options;
        let delimiter = options.delimiter_for(self.morsel.format);
        if let Some(columns) = columns.as_ref()
            && delimiter.is_ascii()
            && !data.contains(&options.quote)
            && let Ok(text) = std::str::from_utf8(data)
        {
            return csv::plain_records(text, delimiter, |start, ends, bytes| {
                let row_line = self.csv_line;
                if let Some(line) = &mut self.csv_line {
                    *line += 1;
                }
                self.csv_row(
                    ends.len(),
                    |i| {
                        let from = if i == 0 { start } else { ends[i - 1] + 1 };
                        Ok((&text[from..ends[i]], false))
                    },
                    columns,
                    bytes,
                    row_line,
                )
            });
        }
        let track_lines = self.csv_line.is_some();
        let mut cursor = CsvCursor::new(data, delimiter, options);
        cursor.pos = 0; // Framing has already removed the initial file BOM.
        cursor.line = self.csv_line.unwrap_or(1);
        cursor.record_line = cursor.line;
        cursor.line_prev_cr = self.csv_prev_cr;
        let mut start = 0;
        let result = loop {
            match cursor.next_fields(
                fields,
                options.ignore_errors && (columns.is_some() || !options.has_header()),
            ) {
                Ok(false) => break Ok(true),
                Err(err) => {
                    break Err(wrap_csv_error(
                        &self.morsel.file_key,
                        track_lines.then_some(cursor.record_line),
                        err,
                    ));
                }
                Ok(true) => {}
            }
            let row_bytes = cursor.pos - start;
            let row_line = track_lines.then_some(cursor.record_line);
            start = cursor.pos;
            if columns.is_none() {
                *columns = Some(CsvColumns::from_record(
                    data,
                    fields,
                    &self.morsel.physical_schema,
                    options.has_header(),
                )?);
                if options.has_header() {
                    continue;
                }
            }
            match self.csv_row(
                fields.len(),
                |i| Ok((fields.get(data, i)?, fields.quoted(i))),
                columns.as_ref().expect("CSV columns set"),
                row_bytes,
                row_line,
            ) {
                Ok(true) => {}
                other => break other,
            }
        };
        if track_lines {
            self.csv_line = Some(cursor.line);
        }
        self.csv_prev_cr = cursor.line_prev_cr;
        result
    }

    /// `field` yields the text of a field and whether it was quoted.
    fn csv_row<'r>(
        &mut self,
        count: usize,
        field: impl Fn(usize) -> exn::Result<(&'r str, bool), IoError>,
        columns: &CsvColumns,
        bytes: usize,
        row_line: Option<usize>,
    ) -> exn::Result<bool, IoError> {
        let opts = &self.morsel.options;
        if count == 1
            && columns.count > 1
            && field(0).map_err(|err| wrap_csv_error(&self.morsel.file_key, row_line, err))?
                == ("", false)
        {
            return Ok(true);
        }
        if count > columns.count || (!opts.null_padding && count < columns.count) {
            if opts.ignore_errors {
                return Ok(true);
            }
            exn::bail!(IoError::data_corruption(format_csv_error(
                &self.morsel.file_key,
                row_line,
                &format!("record has {} columns, expected {}", count, columns.count),
            )));
        }
        for (phys, previous) in &mut self.csv_validate {
            let phys = *phys;
            if let Some(pos) = columns.positions[phys].filter(|&i| i < count) {
                let (raw, _) = field(pos)
                    .map_err(|err| wrap_csv_error(&self.morsel.file_key, row_line, err))?;
                let dt = &self.morsel.physical_schema.fields[phys].data_type;
                // Dates and timestamps commonly repeat within a file. Reuse only a
                // successful validation, and bound the space retained per column.
                let cacheable = matches!(
                    dt,
                    goose_ir::DataType::Date32 | goose_ir::DataType::TimestampMicros
                ) && !raw.is_empty()
                    && raw.len() <= 64;
                if (cacheable && raw == previous) || infer::csv_value_fits(raw.as_bytes(), dt) {
                    continue;
                }
                let strict_col = self.strict_inferred_int[phys]
                    .then_some(self.morsel.physical_schema.fields[phys].name.as_str());
                match infer::csv_word_with_column(raw, dt, opts, strict_col, None) {
                    Err(_) if opts.ignore_errors => return Ok(true),
                    Err(err) => {
                        return Err(wrap_csv_error(&self.morsel.file_key, row_line, err));
                    }
                    Ok(_) => {}
                }
                if cacheable {
                    previous.clear();
                    previous.push_str(raw);
                }
            }
        }
        if !self.reserve_row(bytes)? {
            return Ok(false);
        }
        for (&phys, builder) in self.needed_phys.iter().zip(&mut self.builders) {
            let raw = columns.positions[phys]
                .filter(|&i| i < count)
                .map(&field)
                .transpose()
                .map_err(|err| wrap_csv_error(&self.morsel.file_key, row_line, err))?;
            let dt = &self.morsel.physical_schema.fields[phys].data_type;
            let (raw, quoted) = raw.unzip();
            let strict_col = self.strict_inferred_int[phys]
                .then_some(self.morsel.physical_schema.fields[phys].name.as_str());
            if let Err(error) = builder.csv(raw, quoted == Some(true), dt, opts, strict_col) {
                if opts.ignore_errors && error.code == goose_ir::ErrorCode::DataCorruption {
                    self.rollback_row();
                    return Ok(true);
                }
                return Err(wrap_csv_error(&self.morsel.file_key, row_line, error));
            }
        }
        self.finish_row(bytes)
    }

    fn json_records(&mut self, records: &[u8]) -> exn::Result<bool, IoError> {
        let records = records.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(records);
        self.json_lines(
            document::sequence(records, false).map(|raw| (raw.len(), std::str::from_utf8(raw))),
        )
    }

    fn json_lines<'r>(
        &mut self,
        lines: impl Iterator<Item = (usize, Result<&'r str, std::str::Utf8Error>)>,
    ) -> exn::Result<bool, IoError> {
        let mut cells: Vec<_> = (0..self.json_projection.cells)
            .map(|_| jsonl::Cell::default())
            .collect();
        let mut lower = String::new();
        let ignore = self.morsel.options.ignore_errors;
        let track_lines = self.morsel.stripe_idx == 0 && self.morsel.byte_start == 0;
        'records: for (len, line) in lines {
            self.json_line += 1;
            let line_number = track_lines.then_some(self.json_line);
            if line.is_ok_and(|s| s.as_bytes().iter().all(u8::is_ascii_whitespace)) {
                continue;
            }
            if len > MAX_TEXT_RECORD_BYTES {
                let msg = match line_number {
                    Some(n) => format!("JSONL record at line {n} exceeds the size limit"),
                    None => "JSONL record exceeds the size limit".to_owned(),
                };
                exn::bail!(IoError::data_corruption(msg));
            }
            let line = match line {
                Ok(line) => line,
                Err(_) if ignore => continue,
                Err(e) => {
                    let msg = match line_number {
                        Some(n) => format!("Invalid JSONL text at line {n}: {e}"),
                        None => format!("Invalid JSONL text: {e}"),
                    };
                    exn::bail!(IoError::data_corruption(msg));
                }
            };
            match self
                .json_projection
                .read_at(line, line_number, &mut cells, &mut lower)
            {
                Err(_) if ignore => continue,
                result => result?,
            }
            for (&phys, cell) in self
                .json_validate
                .iter()
                .zip(&cells[self.needed_phys.len()..])
            {
                if let Some(raw) = cell.get() {
                    let dt = &self.morsel.physical_schema.fields[phys].data_type;
                    let result = infer::json_word(raw.get(), dt, None);
                    match result {
                        Err(_) if ignore => continue 'records,
                        result => {
                            result?;
                        }
                    }
                }
            }
            let bytes = line.len();
            if !self.reserve_row(bytes)? {
                return Ok(false);
            }
            for (((&phys, builder), cell), fields) in self
                .needed_phys
                .iter()
                .zip(&mut self.builders)
                .zip(&cells)
                .zip(&self.variant_fields)
            {
                let dt = &self.morsel.physical_schema.fields[phys].data_type;
                if let Err(error) = builder.json(cell.get(), dt, *fields) {
                    if ignore && error.code == goose_ir::ErrorCode::DataCorruption {
                        self.rollback_row();
                        continue 'records;
                    }
                    return Err(error);
                }
            }
            if !self.finish_row(bytes)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    // A malformed value can follow fields already appended by the same record.
    fn rollback_row(&mut self) {
        for column in &mut self.builders {
            column.truncate(self.buffered_rows);
        }
    }

    fn row_bytes(&self, bytes: usize) -> usize {
        bytes.saturating_mul(self.value_copies).saturating_add(
            (self.needed_phys.len() + self.extra_leaves.len()) * std::mem::size_of::<ScalarValue>(),
        )
    }

    fn reserve_row(&mut self, bytes: usize) -> exn::Result<bool, IoError> {
        if self.buffered_bytes.saturating_add(self.row_bytes(bytes)) > self.batch_bytes {
            self.flush()
        } else {
            Ok(true)
        }
    }

    fn finish_row(&mut self, bytes: usize) -> exn::Result<bool, IoError> {
        let bytes = self.row_bytes(bytes);
        self.buffered_rows += 1;
        self.buffered_bytes = self.buffered_bytes.saturating_add(bytes);
        if self.buffered_rows == self.batch_size {
            self.flush()
        } else {
            Ok(true)
        }
    }

    fn flush(&mut self) -> exn::Result<bool, IoError> {
        if self.buffered_rows == 0 {
            return Ok(true);
        }
        let out_schema = &self.schema;
        let proj_indices = &self.projection;
        let phys_pos_map = &self.phys_pos_map;
        let builders = &mut self.builders;
        let hive_values = &self.morsel.hive_values;
        let phys_len = self.morsel.physical_schema.len();
        let num_rows = self.buffered_rows;
        let mut columns: Vec<Vector> = Vec::with_capacity(proj_indices.len());
        let mut built = vec![None::<Vector>; builders.len()];
        for (out_idx, &col_idx) in proj_indices.iter().enumerate() {
            let dt = &out_schema.fields[out_idx].data_type;
            if col_idx < phys_len {
                let b_idx = phys_pos_map[&col_idx];
                if built[b_idx].is_none() {
                    let values = builders[b_idx].take(dt, num_rows.min(4096));
                    built[b_idx] = Some(values);
                }
                columns.push(built[b_idx].as_ref().expect("batch column built").clone());
            } else {
                let h_idx = col_idx - phys_len;
                let sv = hive_values
                    .get(h_idx)
                    .cloned()
                    .unwrap_or_else(|| ScalarValue::Null(dt.clone()));
                columns.push(Vector::Constant(ConstantVector::new(sv, num_rows)));
            }
        }
        for &(phys, leaf) in &self.extra_leaves {
            let dt = &out_schema.field(columns.len()).data_type;
            columns.push(builders[phys_pos_map[&phys]].take_leaf(leaf, dt, num_rows.min(4096)));
        }
        let batch = RowVector::new_with_rows(Arc::clone(out_schema), columns, num_rows)
            .map_err(IoError::from_vector)?;
        self.buffered_rows = 0;
        self.buffered_bytes = 0;
        (self.emit)(batch)
    }
}

fn resolve_file_len(
    entry: &TextFileEntry,
    store: Option<&Arc<dyn ObjectStore>>,
) -> exn::Result<u64, IoError> {
    if let Some(&len) = entry.file_len.get() {
        return Ok(len);
    }
    let len = if let Some(store) = store.filter(|_| is_remote_uri(&entry.key)) {
        crate::object_store::admitted_file_len(store, &entry.key)?
    } else {
        std::fs::metadata(&entry.key)
            .map_err(|e| crate::local_access_error(Path::new(&entry.key), e))?
            .len()
    };
    let _ = entry.file_len.set(len);
    Ok(len)
}

fn resolve_compression(
    entry: &TextFileEntry,
    store: Option<&Arc<dyn ObjectStore>>,
) -> exn::Result<TextCompression, IoError> {
    if let Some(&compression) = entry.compression.get() {
        return Ok(compression);
    }
    let (_, mut compression) = TextCompression::location(&entry.key);
    if compression == TextCompression::None {
        let len = resolve_file_len(entry, store)?;
        let header = read_byte_range(&entry.key, store, 0, len.min(4) as usize)?;
        compression = TextCompression::detect(&header);
    }
    let _ = entry.compression.set(compression);
    Ok(compression)
}

pub(crate) fn open_text_file(
    key: &str,
    store: Option<&Arc<dyn ObjectStore>>,
    len: u64,
) -> exn::Result<Box<dyn Read + Send>, IoError> {
    if let Some(store) = store.filter(|_| is_remote_uri(key)) {
        Ok(Box::new(CachedObjectStream::new(
            CachedObjectReader::new(store.clone(), key).without_scan_byte_budget(),
            len,
        )))
    } else {
        Ok(Box::new(AdmittedFile::open(key).map_err(|e| {
            crate::local_access_error(Path::new(key), e)
        })?))
    }
}

fn read_sample_prefix(
    key: &str,
    store: Option<&Arc<dyn ObjectStore>>,
    file_len: u64,
    max_bytes: usize,
) -> exn::Result<(Vec<u8>, bool), IoError> {
    let raw = read_byte_range(key, store, 0, file_len.min(max_bytes as u64) as usize)?;
    Ok((raw, file_len > max_bytes as u64))
}

pub(crate) fn read_byte_range(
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
    let mut f =
        AdmittedFile::open(key).map_err(|e| crate::local_access_error(Path::new(key), e))?;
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
