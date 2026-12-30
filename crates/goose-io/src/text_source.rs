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
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::io::Cursor;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::source::TableStorage;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::dataset_layout::PartitionLayoutSpec;
use crate::dataset_layout::detect_partition_encoding;
use crate::glob_hive::ExpandedFile;
use crate::glob_hive::HivePartitionSpec;
use crate::glob_hive::discover_hive_partitions_with_overrides;
use crate::glob_hive::expand_locations_with_roots;
use crate::glob_hive::is_text_data_extension;
use crate::glob_hive::physical_hive_value;
use crate::object_store::ObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::open_store_for_location;
use crate::stage_scan::IoStageScanPayload;
use crate::stage_scan::TextStageFile;
use crate::stage_scan::TextStageScan;
use crate::stage_scan::WireField;
use crate::stage_scan::WireScalar;
use crate::stage_scan::WireSchema;
use crate::stage_scan::WireTextFormat;
use crate::stage_scan::encode_io_stage_scan;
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
mod deferred_scan;
mod document;
pub(crate) mod infer;
pub(crate) mod jsonl;
mod options;
mod output;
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
pub use options::StdinBuffer;
pub use options::TextFormat;
pub use options::TextScanOptions;
pub(crate) use options::capture_input;
use options::format_csv_error;
pub use options::is_stdin_location;
pub(crate) use options::open_text_file;
pub(crate) use options::read_byte_range;
use options::read_sample_prefix;
use options::wrap_csv_error;
use output::TextOutput;

/// Default byte-range stripe size for parallel CSV/TSV/JSONL scans (16 MiB).
pub const DEFAULT_TEXT_STRIPE_BYTES: u64 = 16 * 1024 * 1024;
pub(crate) const SCHEMA_INFER_MAX_RECORDS: usize = 8192;
const SCHEMA_INFER_SAMPLE_BYTES: usize = 2 * 1024 * 1024;
const SCHEMA_SAMPLE_FILES: usize = 8;
const STDIN_MAX_BYTES: usize = 64 * 1024 * 1024;
const CSV_SCAN_CHUNK_BYTES: usize = 2 * 1024 * 1024;

fn jsonl_records(raw: &[u8]) -> impl Iterator<Item = &[u8]> {
    document::sequence(raw.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(raw), false)
}

/// Path values of the physical columns of one file, by column index.
pub(crate) type PhysicalHiveValues = Arc<HashMap<usize, ScalarValue>>;

#[derive(Debug, Clone)]
pub(crate) enum TextMorselPayload {
    Csv {
        // Completed record spanning the preceding positional read, if any.
        prefix: Option<bytes::Bytes>,
        start_line: Option<usize>,
        file_col_count: usize,
        positions: Arc<[Option<usize>]>,
    },
    Jsonl {
        document: bool,
        leaves: Vec<goose_vector::VariantLeaf>,
        variant_fields: Vec<(usize, Arc<goose_ir::variant::json::FieldProjection>)>,
    },
}

#[derive(Debug, Clone)]
pub struct TextMorsel {
    pub file_key: String,
    pub stripe_idx: u64,
    pub byte_start: u64,
    pub byte_end: u64,
    pub format: TextFormat,
    compression: TextCompression,
    buffered_text: Option<bytes::Bytes>,
    pub(crate) payload: TextMorselPayload,
    pub(crate) options: Arc<TextScanOptions>,
    pub physical_schema: Schema,
    pub full_schema: Schema,
    pub projection: Option<Vec<usize>>,
    pub hive_values: Vec<ScalarValue>,
    /// Path values of physical columns, which a file may leave out.
    pub(crate) physical_hive_values: PhysicalHiveValues,
    /// True when `byte_start..byte_end` is already aligned to exact record boundaries (CSV/TSV
    /// or single-stripe JSONL); false for lazy JSONL mid-file byte ranges that trim the partial
    /// leading line and extend through the trailing newline.
    pub aligned_boundaries: bool,
    pub file_len: u64,
}

impl TextMorsel {
    pub(super) fn is_json_document(&self) -> bool {
        matches!(
            self.payload,
            TextMorselPayload::Jsonl { document: true, .. }
        )
    }

    pub(super) fn json_leaves(&self) -> &[goose_vector::VariantLeaf] {
        match &self.payload {
            TextMorselPayload::Jsonl { leaves, .. } => leaves,
            TextMorselPayload::Csv { .. } => &[],
        }
    }

    pub(super) fn json_variant_fields(
        &self,
    ) -> &[(usize, Arc<goose_ir::variant::json::FieldProjection>)] {
        match &self.payload {
            TextMorselPayload::Jsonl { variant_fields, .. } => variant_fields,
            TextMorselPayload::Csv { .. } => &[],
        }
    }

    pub(super) fn csv_start_line(&self) -> Option<usize> {
        match &self.payload {
            TextMorselPayload::Csv { start_line, .. } => *start_line,
            TextMorselPayload::Jsonl { .. } => None,
        }
    }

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
                (!self.physical_hive_values.contains_key(&phys)
                    && field.data_type == goose_ir::DataType::Variant
                    && !leaf.path.is_empty())
                .then(|| goose_vector::VariantLeaf {
                    output: phys,
                    ..leaf.clone()
                })
            })
            .collect()
    }
}

impl CustomMorsel for TextMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn project_variant_paths(&mut self, fields: &[(usize, Arc<[Vec<String>]>)]) {
        if let TextMorselPayload::Jsonl { variant_fields, .. } = &mut self.payload {
            *variant_fields = fields
                .iter()
                .filter_map(|(output, keys)| {
                    let phys = match &self.projection {
                        Some(projection) => *projection.get(*output)?,
                        None => *output,
                    };
                    // Duplicate output positions may have independent whole-object consumers, and
                    // physical Hive Variant columns need full-object decoding so omitted records
                    // receive their path value.
                    if keys.is_empty()
                        || self.physical_hive_values.contains_key(&phys)
                        || self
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

    fn with_variant_paths(
        &self,
        fields: &[(usize, Arc<[Vec<String>]>)],
    ) -> Option<Arc<dyn CustomMorsel>> {
        let mut cloned = self.clone();
        cloned.project_variant_paths(fields);
        Some(Arc::new(cloned))
    }

    fn supports_sibling_variant_leaves(&self) -> bool {
        true
    }

    fn with_variant_leaves(
        &self,
        leaves: &[goose_vector::VariantLeaf],
    ) -> Option<Arc<dyn CustomMorsel>> {
        let mapped = self.physical_leaves(leaves)?;
        let mut split = self.clone();
        if let TextMorselPayload::Jsonl { leaves: slot, .. } = &mut split.payload {
            *slot = mapped;
        }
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
        physical_hive: &HashMap<usize, ScalarValue>,
    ) -> exn::Result<Self, IoError> {
        let count = fields.len();
        if !header {
            return Self::positional_with_hive(schema.len(), count, physical_hive);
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

    fn positional_with_hive(
        schema_len: usize,
        count: usize,
        physical_hive: &HashMap<usize, ScalarValue>,
    ) -> exn::Result<Self, IoError> {
        if !physical_hive.is_empty() {
            if count + physical_hive.len() == schema_len {
                let mut next_col = 0usize;
                let positions = (0..schema_len)
                    .map(|i| {
                        if physical_hive.contains_key(&i) {
                            None
                        } else {
                            let col = next_col;
                            next_col += 1;
                            Some(col)
                        }
                    })
                    .collect();
                return Ok(Self { positions, count });
            }
            if count > 0 && count < schema_len {
                exn::bail!(IoError::data_corruption(format!(
                    "Ambiguous headerless CSV column count {count} for schema of {schema_len} columns with {} Hive partition column(s)",
                    physical_hive.len()
                )));
            }
        }
        Ok(Self::positional(schema_len, count))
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

impl TextFileEntry {
    fn new(key: &str, format: TextFormat) -> Self {
        Self {
            key: key.to_owned(),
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
        }
    }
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
    /// Without an encoding until [`Self::partition_layout`] samples a declared table.
    partition_columns: PartitionLayoutSpec,
    partition_layout: OnceLock<PartitionLayoutSpec>,
    physical_hive_values: Vec<PhysicalHiveValues>,
    pub(crate) stripe_bytes: u64,
    pub(crate) store: Option<Arc<dyn ObjectStore>>,
    storage_credentials: StorageCredentials,
    dataset_roots: Option<Arc<[String]>>,
    revision: Option<crate::object_store::FileStamps>,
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
        let dataset = expanded.iter().any(|file| file.scan_root.is_some());
        let mut source = Self::open_expanded_with_options(
            name,
            expanded,
            forced_format,
            options,
            credentials,
            DEFAULT_TEXT_STRIPE_BYTES,
        )?;
        source.dataset_roots = dataset.then(|| locations.into());
        Ok(source)
    }

    /// Opens a text dataset (`csv`, `tsv`, `jsonl`) using an authoritative declared [`Schema`]
    /// rather than sampling files for schema inference, succeeding cleanly even when the target
    /// directory is empty, `.jsonl` files are 0 bytes, or `.csv` files contain only a header row.
    pub fn open_locations_with_schema(
        name: impl Into<String>,
        locations: Vec<String>,
        forced_format: Option<TextFormat>,
        mut options: TextScanOptions,
        declared_schema: Schema,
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
        let expanded = match expand_locations_with_roots(&locations, &credentials, Some(filter)) {
            Ok(expanded) => expanded,
            Err(err) if err.code == goose_ir::ErrorCode::TableNotFound => Vec::new(),
            Err(err) => return Err(err),
        };
        let format = if let Some(fmt) = forced_format {
            fmt
        } else if let Some(first) = expanded.first() {
            let fmt = TextFormat::from_location(&first.uri).ok_or_else(|| {
                IoError::invalid_sql(format!(
                    "Unsupported text file extension for '{}'",
                    first.uri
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
        } else {
            locations
                .first()
                .and_then(|loc| TextFormat::from_location(loc))
                .ok_or_else(|| {
                    IoError::invalid_sql("Declared-schema text table requires an explicit format")
                })?
        };
        if options.positional_column_types.is_empty() && options.column_types.is_empty() {
            options.positional_column_types = declared_schema
                .fields()
                .iter()
                .map(|f| f.data_type.clone())
                .collect();
        }
        let store = expanded
            .iter()
            .find(|f| is_remote_uri(&f.uri))
            .map(|f| open_store_for_location(&f.uri, credentials.clone()))
            .transpose()?;
        let keys: Vec<String> = expanded.iter().map(|f| f.uri.clone()).collect();
        let files: Vec<TextFileEntry> = keys
            .iter()
            .map(|key| TextFileEntry::new(key, format))
            .collect();
        let hive = discover_text_hive(&expanded, &declared_schema, &options.column_types)?;
        let mut full_fields = declared_schema.fields.to_vec();
        full_fields.extend(hive.virtual_hive.fields.iter().cloned());
        let schema = Schema::new(full_fields);
        options.validate_column_types(&schema)?;
        let dataset = expanded.iter().any(|file| file.scan_root.is_some())
            || locations.iter().any(|loc| {
                crate::glob_hive::contains_glob(loc)
                    || loc.ends_with('/')
                    || (!is_remote_uri(loc) && std::path::Path::new(loc).is_dir())
            });
        Ok(Self {
            name: name.into(),
            options: Arc::new(options),
            format,
            keys,
            stdin: None,
            files,
            physical_schema: declared_schema,
            schema,
            visible_schema: None,
            hive: hive.virtual_hive,
            partition_columns: hive.partition_columns,
            partition_layout: OnceLock::new(),
            physical_hive_values: hive.physical_values,
            stripe_bytes: DEFAULT_TEXT_STRIPE_BYTES,
            store,
            storage_credentials: credentials,
            dataset_roots: dataset.then(|| locations.into()),
            revision: None,
            pre_pruned_files: 0,
        }
        .with_virtual_filename())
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
            partition_columns: PartitionLayoutSpec::default(),
            partition_layout: OnceLock::new(),
            physical_hive_values: Vec::new(),
            stripe_bytes: DEFAULT_TEXT_STRIPE_BYTES,
            store: None,
            storage_credentials: StorageCredentials::default(),
            dataset_roots: None,
            revision: None,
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

    /// Columns the files store. A partition column that only paths carry is not among them,
    /// unless the table declares it.
    pub fn physical_schema(&self) -> &Schema {
        &self.physical_schema
    }

    /// The partition columns and whether files store them. A table opened with a declared
    /// schema samples its files on the first call.
    pub fn partition_layout(&self) -> &PartitionLayoutSpec {
        self.partition_layout.get_or_init(|| {
            let mut layout = self.partition_columns.clone();
            if layout.encoding.is_none() && !layout.is_empty() {
                layout.encoding = self.sample_partition_encoding().unwrap_or_else(|error| {
                    log::warn!("Failed to sample the partition layout of a text table: {error}");
                    None
                });
            }
            layout
        })
    }

    fn sample_partition_encoding(
        &self,
    ) -> exn::Result<Option<crate::dataset_layout::PartitionColumnEncoding>, IoError> {
        let path_keys: Vec<String> = self
            .partition_columns
            .columns
            .iter()
            .filter(|name| {
                self.hive
                    .fields
                    .iter()
                    .any(|f| f.name.eq_ignore_ascii_case(name))
                    || self.physical_schema.index_of(name).is_some_and(|idx| {
                        self.physical_hive_values
                            .iter()
                            .any(|values| values.contains_key(&idx))
                    })
            })
            .cloned()
            .collect();
        if path_keys.is_empty() {
            return Ok(None);
        }
        let mut options = (*self.options).clone();
        let mut schemas = Vec::new();
        for index in sampled_indices(self.files.len()) {
            if let Some(fields) = sample::sample_file(
                &self.files[index],
                self.store.as_ref(),
                self.format,
                &mut options,
                SCHEMA_INFER_SAMPLE_BYTES / SCHEMA_SAMPLE_FILES,
                SCHEMA_SAMPLE_FILES,
            )? {
                schemas.push(sampled_names(&fields));
            }
        }
        Ok(detect_partition_encoding(
            &schemas.iter().collect::<Vec<_>>(),
            &path_keys,
        ))
    }

    pub fn with_declared_partition_columns(mut self, declared: &[String]) -> Self {
        self.partition_columns = self.merged_partition_columns(declared);
        self.partition_layout = OnceLock::new();
        self
    }

    fn merged_partition_columns(&self, declared: &[String]) -> PartitionLayoutSpec {
        PartitionLayoutSpec::merge(
            declared,
            &self.partition_columns(),
            self.partition_columns.encoding,
        )
    }

    pub fn clone_with_declared_partition_columns(&self, declared: &[String]) -> Self {
        let files = self
            .files
            .iter()
            .map(|f| TextFileEntry {
                key: f.key.clone(),
                file_len: f.file_len.clone(),
                compression: f.compression.clone(),
                json_document: f.json_document.clone(),
                csv_stripes: Default::default(),
                csv_positions: f.csv_positions.clone(),
            })
            .collect();
        Self {
            name: self.name.clone(),
            options: Arc::clone(&self.options),
            format: self.format,
            keys: self.keys.clone(),
            stdin: self.stdin.clone(),
            files,
            physical_schema: self.physical_schema.clone(),
            schema: self.schema.clone(),
            visible_schema: self.visible_schema.clone(),
            hive: self.hive.clone(),
            partition_columns: self.merged_partition_columns(declared),
            partition_layout: OnceLock::new(),
            physical_hive_values: self.physical_hive_values.clone(),
            stripe_bytes: self.stripe_bytes,
            store: self.store.clone(),
            storage_credentials: self.storage_credentials.clone(),
            dataset_roots: self.dataset_roots.clone(),
            revision: self.revision.clone(),
            pre_pruned_files: self.pre_pruned_files,
        }
    }

    pub fn partition_columns(&self) -> Vec<String> {
        let visible = self.schema();
        if !self.partition_columns.is_empty() {
            return self
                .partition_columns
                .columns
                .iter()
                .filter_map(|name| {
                    visible
                        .index_of(name)
                        .map(|idx| visible.field(idx).name.clone())
                })
                .collect();
        }
        self.hive
            .fields
            .iter()
            .filter(|f| visible.index_of(&f.name).is_some())
            .map(|f| f.name.clone())
            .collect()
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
            .map(|key| TextFileEntry::new(key, format))
            .collect();

        let (fields, file_schemas) =
            sample_dataset(&mut files, store.as_ref(), format, &mut options)?;
        let physical_schema =
            sample_schema(fields, expanded.len() > SCHEMA_SAMPLE_FILES, &options)?;

        let mut hive = discover_text_hive(&expanded, &physical_schema, &options.column_types)?;
        hive.partition_columns.encoding = detect_partition_encoding(
            &file_schemas.iter().collect::<Vec<_>>(),
            &hive.partition_columns.columns,
        );
        let mut full_fields = physical_schema.fields.to_vec();
        full_fields.extend(hive.virtual_hive.fields.iter().cloned());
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
            hive: hive.virtual_hive,
            partition_columns: hive.partition_columns,
            partition_layout: OnceLock::new(),
            physical_hive_values: hive.physical_values,
            stripe_bytes: stripe_bytes.max(1),
            store,
            storage_credentials: credentials,
            dataset_roots: None,
            revision: None,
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
        file_idx: usize,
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
            let empty_hive = HashMap::new();
            let physical_hive = self
                .physical_hive_values
                .get(file_idx)
                .map_or(&empty_hive, Arc::as_ref);
            let cols = CsvColumns::positional_with_hive(
                self.physical_schema.len(),
                row.len(),
                physical_hive,
            )?;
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
        (hive_values, physical_hive_values): (Vec<ScalarValue>, PhysicalHiveValues),
    ) -> TextMorsel {
        let (entry, file_len) = file;
        let (stripe_idx, byte_start, byte_end, aligned_boundaries) = span;
        let payload = if self.format == TextFormat::Jsonl {
            TextMorselPayload::Jsonl {
                document: entry.json_document.get().copied().unwrap_or(false),
                leaves: Vec::new(),
                variant_fields: Vec::new(),
            }
        } else {
            TextMorselPayload::Csv {
                prefix: None,
                start_line: Some(1),
                file_col_count: columns.map_or(0, |c| c.count),
                positions: columns.map_or_else(|| Arc::from([]), |c| c.positions.clone()),
            }
        };
        TextMorsel {
            file_key: entry.key.clone(),
            stripe_idx,
            byte_start,
            byte_end,
            format: self.format,
            compression,
            buffered_text: None,
            payload,
            options: self.options.clone(),
            physical_schema: self.physical_schema.clone(),
            full_schema: self.schema.clone(),
            projection,
            hive_values,
            physical_hive_values,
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

    fn can_prune_file(&self, file_idx: usize, filters: &[Expr]) -> bool {
        if self.options.ignore_errors {
            return self.hive.can_prune_file_with(
                file_idx,
                &self.schema,
                self.physical_schema.len(),
                filters,
                None,
            );
        }
        let filtered;
        let physical_hive = match self.physical_hive_values.get(file_idx) {
            Some(values)
                if values.keys().any(|&idx| {
                    self.physical_schema
                        .fields()
                        .get(idx)
                        .is_some_and(|f| f.data_type == goose_ir::DataType::Variant)
                }) =>
            {
                filtered = values
                    .iter()
                    .filter(|&(&idx, _)| {
                        self.physical_schema
                            .fields()
                            .get(idx)
                            .is_some_and(|f| f.data_type != goose_ir::DataType::Variant)
                    })
                    .map(|(&idx, value)| (idx, value.clone()))
                    .collect::<HashMap<_, _>>();
                Some(&filtered)
            }
            Some(values) => Some(values.as_ref()),
            None => None,
        };
        self.hive.can_prune_file_with(
            file_idx,
            &self.schema,
            self.physical_schema.len(),
            filters,
            physical_hive,
        )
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

        let mut files = Vec::new();
        let mut splittable_bytes = 0u64;
        for (file_idx, entry) in self.files.iter().enumerate() {
            if self.can_prune_file(file_idx, filters) {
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
            let hive_values = (
                self.hive
                    .per_file_values
                    .get(file_idx)
                    .cloned()
                    .unwrap_or_default(),
                self.physical_hive_values
                    .get(file_idx)
                    .cloned()
                    .unwrap_or_default(),
            );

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
                    let columns = self.csv_positions(file_idx, entry, &stripes)?;
                    for (stripe_idx, (start, end)) in stripes.into_iter().enumerate() {
                        let mut morsel = self.build_morsel(
                            (entry, file_len),
                            (stripe_idx as u64, start, end, true),
                            compression,
                            Some(&columns),
                            proj_opt.clone(),
                            hive_values.clone(),
                        );
                        if let TextMorselPayload::Csv { start_line, .. } = &mut morsel.payload {
                            *start_line = start_lines
                                .as_ref()
                                .and_then(|lines| lines.get(stripe_idx).copied())
                                .or_else(|| (start == 0).then_some(1));
                        }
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
                    let mut skip = self.options.skip_leading_records;
                    while start < file_len {
                        let mut end = start.saturating_add(stripe_bytes).min(file_len);
                        // A skipped prefix may span several independently scheduled stripes.
                        // Count only complete records and leave the final stripe lazy.
                        if skip > 0 && end < file_len {
                            end = end.min(start.saturating_add(64 * 1024));
                            let raw = read_jsonl_aligned_stripe(
                                &entry.key,
                                self.store.as_ref(),
                                start,
                                end,
                                file_len,
                                false,
                            )?;
                            let count = jsonl_records(&raw)
                                .filter(|r| !r.trim_ascii().is_empty())
                                .take(skip)
                                .count();
                            if count < skip {
                                skip -= count;
                                start = end;
                                continue;
                            }
                        }
                        stats.total_row_groups += 1;
                        let mut morsel = self.build_morsel(
                            (entry, file_len),
                            (stripe_idx, start, end, start == 0 && end == file_len),
                            compression,
                            None,
                            proj_opt.clone(),
                            hive_values.clone(),
                        );
                        if stripe_idx == 0 && skip != self.options.skip_leading_records {
                            Arc::make_mut(&mut morsel.options).skip_leading_records = skip;
                        }
                        morsels.push(morsel);
                        skip = 0;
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
        let mut full_fields = physical_schema.fields.to_vec();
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
        let mut physical_hive_values = Vec::with_capacity(scan.files.len());
        for f in scan.files {
            credentials.location_policy().check_read_path(&f.key)?;
            let mut hvals = Vec::with_capacity(f.hive_values.len());
            for ws in f.hive_values {
                hvals.push(ws.into_ir()?);
            }
            if !hive_fields.is_empty() {
                per_file_values.push(hvals);
            }
            let physical_values = f
                .physical_hive_values
                .into_iter()
                .map(|(idx, value)| {
                    if idx >= physical_schema.len() {
                        exn::bail!(IoError::data_corruption(
                            "Invalid partition column index in scan descriptor"
                        ));
                    }
                    Ok((idx, value.into_ir()?))
                })
                .collect::<exn::Result<HashMap<_, _>, IoError>>()?;
            physical_hive_values.push(Arc::new(physical_values));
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
            partition_columns: PartitionLayoutSpec::default(),
            partition_layout: OnceLock::new(),
            physical_hive_values,
            stripe_bytes: scan.stripe_bytes.max(1),
            store,
            storage_credentials: credentials,
            dataset_roots: None,
            revision: None,
            pre_pruned_files: scan.pre_pruned_files,
        })
    }
}

impl TableSource for TextTableSource {
    /// Rebuild file-dependent state together. The schema and parser settings
    /// belong to the registration, stripe boundaries and lengths to this scan.
    fn refresh_snapshot(
        &self,
        roots: Option<&[String]>,
    ) -> exn::Result<Option<Arc<dyn TableSource>>, IoError> {
        if self.stdin.is_some() {
            return Ok(None);
        }
        if let Some(roots) = roots.or(self.dataset_roots.as_deref()) {
            let expanded = expand_locations_with_roots(
                roots,
                &self.storage_credentials,
                Some(|path: &str| TextFormat::from_location(path) == Some(self.format)),
            )?;
            if expanded.iter().map(|f| &f.uri).ne(&self.keys) {
                let mut fresh = Self::open_locations_with_schema(
                    &self.name,
                    roots.to_vec(),
                    Some(self.format),
                    (*self.options).clone(),
                    self.physical_schema.clone(),
                    self.storage_credentials.clone(),
                )?;
                fresh.stripe_bytes = self.stripe_bytes;
                fresh.dataset_roots = Some(roots.into());
                if self.visible_schema.is_none() {
                    fresh.visible_schema = None;
                }
                if !self.partition_columns.columns.is_empty() {
                    fresh = fresh.with_declared_partition_columns(&self.partition_columns.columns);
                }
                return Ok(Some(Arc::new(fresh)));
            }
        }
        // Keep multi-file scans lazy so Hive pruning can exclude files before I/O.
        let revision = if self.keys.len() == 1 && self.dataset_roots.is_none() {
            crate::object_store::file_stamps(&self.keys, self.store.as_ref())?
        } else {
            None
        };
        if revision.is_some() && revision == self.revision {
            return Ok(None);
        }
        let mut fresh = self.clone_with_declared_partition_columns(&self.partition_columns.columns);
        for (index, file) in fresh.files.iter_mut().enumerate() {
            *file = TextFileEntry::new(&file.key, self.format);
            if let Some(stamps) = &revision {
                file.file_len = OnceLock::from(stamps[index].1);
            }
        }
        fresh.revision = revision;
        Ok(Some(Arc::new(fresh)))
    }

    fn snapshot_files(&self) -> Option<&[(String, u64, u64)]> {
        self.revision.as_deref()
    }

    fn storage(&self) -> TableStorage<'_> {
        match self.format() {
            TextFormat::Csv => TableStorage::Csv(self.keys()),
            TextFormat::Tsv => TableStorage::Tsv(self.keys()),
            TextFormat::Jsonl => TableStorage::Jsonl(self.keys()),
        }
    }

    fn partition_columns(&self) -> Vec<String> {
        self.partition_columns()
    }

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
        if !self.supports_distributed_scan() {
            return Ok(None);
        }
        let mut stage_files = Vec::with_capacity(self.files.len());
        let mut pre_pruned_files = self.pre_pruned_files;
        for (file_idx, entry) in self.files.iter().enumerate() {
            if self.can_prune_file(file_idx, filters) {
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
                physical_hive_values: self
                    .physical_hive_values
                    .get(file_idx)
                    .into_iter()
                    .flat_map(|values| values.iter())
                    .map(|(&idx, value)| (idx, WireScalar::from(value)))
                    .collect::<std::collections::BTreeMap<_, _>>()
                    .into_iter()
                    .collect(),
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
            .filter(|(i, _)| !self.can_prune_file(*i, filters))
            .try_fold(0u64, |total, (_, file)| {
                Some(total.saturating_add(*file.file_len.get()?))
            })
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let cap = match req.drivers {
            Some(_) => self.driver_stripe_bytes(req.morsel_size),
            None => self.stripe_bytes,
        };
        let (morsels, stats, _) =
            self.plan_stripes(req.projection, req.filters, cap, req.drivers, false)?;
        Ok((morsels.into_iter().map(IoMorsel::custom).collect(), stats))
    }

    fn estimated_split_count(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<usize, IoError> {
        if (self.format == TextFormat::Jsonl && !self.has_compressed_input())
            || self.stdin.is_some()
        {
            return self.plan_morsels(req).map(|(splits, _)| splits.len());
        }
        let (files, _, stripe_bytes) =
            self.plan_stripes(req.projection, req.filters, self.stripe_bytes, None, true)?;
        Ok(deferred_scan::estimated_splits(&files, stripe_bytes))
    }

    fn plan_local_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(goose_vector::ScanMorsels, ScanPlanStats), IoError> {
        if (self.format == TextFormat::Jsonl && !self.has_compressed_input())
            || self.stdin.is_some()
        {
            let (splits, stats) = self.plan_morsels(req)?;
            return Ok((goose_vector::ScanMorsels::Fixed(splits), stats));
        }
        let drivers = req.drivers.unwrap_or(1);
        let cap = self.driver_stripe_bytes(req.morsel_size);
        let (files, stats, stripe_bytes) =
            self.plan_stripes(req.projection, req.filters, cap, Some(drivers), true)?;
        if drivers > 1
            && (self.store.is_none()
                || files
                    .iter()
                    .any(|f| f.file_len > CSV_SCAN_CHUNK_BYTES as u64))
            && files.iter().all(|file| {
                file.format != TextFormat::Jsonl && file.compression == TextCompression::None
            })
        {
            let cursor =
                deferred_scan::PositionalScan::new(files, stripe_bytes, self.store.clone());
            return Ok((goose_vector::ScanMorsels::Deferred(Box::new(cursor)), stats));
        }
        let scan = deferred_scan::CsvScan::new(files, self.store.clone(), stripe_bytes, drivers);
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
                || tm.is_json_document());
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
                    document::DocumentRecords::new(records.into_inner(), tm.is_json_document());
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
            let TextMorselPayload::Csv {
                prefix,
                file_col_count,
                positions,
                ..
            } = &tm.payload
            else {
                exn::bail!(IoError::data_corruption(
                    "CSV scan received non-CSV morsel payload"
                ));
            };
            let mut columns = Some(CsvColumns {
                positions: positions.clone(),
                count: *file_col_count,
            });
            let mut fields = CsvRecord::default();
            if let Some(prefix) = prefix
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

/// Infers the columns of a dataset from a few of its files, and returns the names each of those
/// files stores.
fn sample_dataset(
    files: &mut [TextFileEntry],
    store: Option<&Arc<dyn ObjectStore>>,
    format: TextFormat,
    options: &mut TextScanOptions,
) -> exn::Result<(Vec<SampleField>, Vec<Schema>), IoError> {
    let samples = files.len().min(SCHEMA_SAMPLE_FILES);
    let byte_budget = SCHEMA_INFER_SAMPLE_BYTES / samples;
    let mut fields: Vec<SampleField> = Vec::new();
    let mut file_schemas = Vec::with_capacity(samples);
    for (n, index) in sampled_indices(files.len()).enumerate() {
        let entry = &mut files[index];
        let Some(schema) =
            sample::sample_file(entry, store, format, options, byte_budget, samples)?
        else {
            continue;
        };
        file_schemas.push(sampled_names(&schema));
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
    Ok((fields, file_schemas))
}

/// What the files of an existing text dataset show about its layout.
pub(crate) struct SampledTextLayout {
    /// Columns the files store. A column without any value has the type `Null`.
    pub(crate) physical: Schema,
    /// The physical columns and those only paths carry.
    pub(crate) logical: Schema,
    pub(crate) partitions: PartitionLayoutSpec,
}

/// Samples the dataset in directory `location`, or returns `None` when no file states a column
/// or partition layout.
pub(crate) fn sample_text_layout(
    location: &str,
    format: TextFormat,
    options: TextScanOptions,
    credentials: &StorageCredentials,
) -> exn::Result<Option<SampledTextLayout>, IoError> {
    let filter: fn(&str) -> bool = match format {
        TextFormat::Csv => |p| TextFormat::from_location(p) == Some(TextFormat::Csv),
        TextFormat::Tsv => |p| TextFormat::from_location(p) == Some(TextFormat::Tsv),
        TextFormat::Jsonl => |p| TextFormat::from_location(p) == Some(TextFormat::Jsonl),
    };
    let locations = [location.to_owned()];
    let expanded = match expand_locations_with_roots(&locations, credentials, Some(filter)) {
        Ok(expanded) if !expanded.is_empty() => expanded,
        Ok(_) => return Ok(None),
        Err(err) if err.code == goose_ir::ErrorCode::TableNotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    sample_text_layout_from_expanded(location, &expanded, format, options, credentials)
}

/// Samples an explicit list of already-discovered dataset keys relative to `location`, without
/// re-listing the remote prefix.
pub(crate) fn sample_text_layout_from_keys(
    location: &str,
    keys: &[String],
    format: TextFormat,
    options: TextScanOptions,
    credentials: &StorageCredentials,
) -> exn::Result<Option<SampledTextLayout>, IoError> {
    if keys.is_empty() {
        return Ok(None);
    }
    let expanded: Vec<ExpandedFile> = keys
        .iter()
        .map(|uri| ExpandedFile {
            uri: uri.clone(),
            scan_root: Some(location.to_owned()),
        })
        .collect();
    sample_text_layout_from_expanded(location, &expanded, format, options, credentials)
}

fn sample_text_layout_from_expanded(
    location: &str,
    expanded: &[ExpandedFile],
    format: TextFormat,
    mut options: TextScanOptions,
    credentials: &StorageCredentials,
) -> exn::Result<Option<SampledTextLayout>, IoError> {
    let store = is_remote_uri(location)
        .then(|| open_store_for_location(location, credentials.clone()))
        .transpose()?;
    let mut files: Vec<TextFileEntry> = expanded
        .iter()
        .map(|file| TextFileEntry::new(&file.uri, format))
        .collect();
    let (fields, file_schemas) = sample_dataset(&mut files, store.as_ref(), format, &mut options)?;
    if fields.is_empty() {
        let hive = discover_text_hive(expanded, &Schema::empty(), &options.column_types)?;
        if hive.partition_columns.is_empty() {
            return Ok(None);
        }
        return Ok(Some(SampledTextLayout {
            physical: Schema::empty(),
            logical: Schema::new(hive.virtual_hive.fields),
            partitions: hive.partition_columns,
        }));
    }
    let physical = Schema::new(
        fields
            .into_iter()
            .enumerate()
            .map(|(idx, field)| {
                let dt = options
                    .column_type_override(&field.name, idx)
                    .unwrap_or_else(|| field.ty.known_type());
                goose_ir::Field::new(field.name, dt, true)
            })
            .collect(),
    );
    let mut hive = discover_text_hive(expanded, &physical, &options.column_types)?;
    hive.partition_columns.encoding = detect_partition_encoding(
        &file_schemas.iter().collect::<Vec<_>>(),
        &hive.partition_columns.columns,
    );
    let mut logical = physical.fields.to_vec();
    logical.extend(hive.virtual_hive.fields);
    Ok(Some(SampledTextLayout {
        physical,
        logical: Schema::new(logical),
        partitions: hive.partition_columns,
    }))
}

/// Indices of the files whose schemas stand for a dataset of `len` files.
fn sampled_indices(len: usize) -> impl Iterator<Item = usize> {
    let samples = len.min(SCHEMA_SAMPLE_FILES);
    (0..samples).map(move |n| n * (len - 1) / (samples - 1).max(1))
}

fn sampled_names(fields: &[SampleField]) -> Schema {
    Schema::new(
        fields
            .iter()
            .map(|f| goose_ir::Field::new(f.name.clone(), goose_ir::DataType::Utf8, true))
            .collect(),
    )
}

struct TextHiveLayout {
    virtual_hive: HivePartitionSpec,
    partition_columns: PartitionLayoutSpec,
    physical_values: Vec<PhysicalHiveValues>,
}

/// Reads the partition directories of a dataset, which must agree on their keys.
fn discover_text_hive(
    files: &[ExpandedFile],
    physical_schema: &Schema,
    column_types: &std::collections::BTreeMap<String, goose_ir::DataType>,
) -> exn::Result<TextHiveLayout, IoError> {
    let discovered = discover_hive_partitions_with_overrides(files, physical_schema, column_types)?;
    let virtual_names: BTreeSet<String> = discovered
        .virtual_hive
        .fields
        .iter()
        .map(|f| f.name.to_ascii_lowercase())
        .collect();
    crate::dataset_layout::validate_hive_key_hierarchy(
        &discovered.per_file_key_order,
        &discovered.per_file_has_duplicate,
        &virtual_names,
    )?;
    let physical_values = files
        .iter()
        .zip(&discovered.raw_per_file)
        .map(|(file, raw)| {
            let mut values = HashMap::new();
            if !raw.is_empty() {
                for (idx, field) in physical_schema.fields().iter().enumerate() {
                    if let Some(value) = raw.get(&field.name.to_ascii_lowercase()) {
                        values.insert(
                            idx,
                            physical_hive_value(value.as_deref(), field, &file.uri)?,
                        );
                    }
                }
            }
            Ok(Arc::new(values))
        })
        .collect::<exn::Result<_, IoError>>()?;
    let canonical_path_keys: Vec<String> = discovered
        .all_path_keys
        .iter()
        .map(|key| {
            physical_schema
                .fields()
                .iter()
                .find(|field| field.name.eq_ignore_ascii_case(key))
                .map_or_else(|| key.clone(), |field| field.name.clone())
        })
        .collect();
    Ok(TextHiveLayout {
        virtual_hive: discovered.virtual_hive,
        partition_columns: PartitionLayoutSpec::merge(&[], &canonical_path_keys, None),
        physical_values,
    })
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
