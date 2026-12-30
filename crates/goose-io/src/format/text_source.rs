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
//! and quote/newline-safe byte-range parallel [`crate::table_source::CustomMorsel`] stripes.

use std::io::Cursor;
#[cfg(feature = "test-utils")]
use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_ir::Schema;

use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::dataset_layout::PartitionLayoutSpec;
use crate::dataset_layout::detect_partition_encoding;
use crate::glob_hive::ExpandedFile;
use crate::glob_hive::HivePartitionSpec;
use crate::glob_hive::expand_locations_with_roots;
use crate::glob_hive::is_text_data_extension;
use crate::object_store::ObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::open_store_for_location_for_host;
use crate::table_source::TableSource;
use crate::text_stream::TextCompression;
use crate::text_stream::read_prefix;

pub(crate) mod column;
pub(crate) mod csv;
pub(crate) mod deferred_scan;
pub(crate) mod document;
pub(crate) mod infer;
pub(crate) mod jsonl;
mod layout;
mod morsel;
pub(crate) mod options;
pub(crate) mod output;
pub(crate) mod sample;
mod stage;
mod table_source;

use csv::sniff_delimiter;
use infer::SampleField;
use infer::infer_schema_from_sample;
use infer::sample_schema;
use layout::discover_text_hive;
use layout::resolve_compression;
use layout::resolve_file_len;
use layout::sample_dataset;
pub(crate) use layout::sample_text_layout;
pub(crate) use layout::sample_text_layout_from_keys;
use layout::sampled_indices;
use layout::sampled_names;
use morsel::CsvColumns;
use morsel::CsvStripes;
use morsel::PhysicalHiveValues;
use morsel::TextFileEntry;
pub use morsel::TextMorsel;
use morsel::TextMorselPayload;
pub use options::StdinBuffer;
pub use options::TextFormat;
pub use options::TextScanOptions;
pub(crate) use options::capture_input;
use options::format_csv_error;
pub use options::is_stdin_location;
pub(crate) use options::open_text_file;
pub(crate) use options::open_text_file_in;
pub(crate) use options::read_byte_range;
pub(crate) use options::read_sample_prefix_in;
use options::wrap_csv_error;
use table_source::jsonl_records;

/// Default byte-range stripe size for parallel CSV/TSV/JSONL scans (16 MiB).
pub const DEFAULT_TEXT_STRIPE_BYTES: u64 = 16 * 1024 * 1024;
pub(crate) const SCHEMA_INFER_MAX_RECORDS: usize = 8192;
pub(crate) const SCHEMA_INFER_SAMPLE_BYTES: usize = 2 * 1024 * 1024;
pub(crate) const SCHEMA_SAMPLE_FILES: usize = 8;
const STDIN_MAX_BYTES: usize = 64 * 1024 * 1024;
pub(crate) const CSV_SCAN_CHUNK_BYTES: usize = 2 * 1024 * 1024;

pub(crate) fn ambient_host() -> Arc<goose_ir::GlobalContext> {
    crate::caching::ambient_host()
}

pub(crate) fn ambient_io() -> Arc<crate::IoGlobalContext> {
    crate::IoGlobalContext::of(&ambient_host())
}

/// Streaming, parallel RFC 4180 CSV/TSV and NDJSON/JSONL [`TableSource`].
pub struct TextTableSource {
    pub(crate) host: Arc<goose_ir::GlobalContext>,
    pub(crate) io: Arc<crate::IoGlobalContext>,
    pub(crate) name: String,
    pub(crate) options: Arc<TextScanOptions>,
    pub(crate) format: TextFormat,
    pub(crate) keys: Vec<String>,
    pub(crate) stdin: Option<Arc<[u8]>>,
    pub(crate) files: Vec<TextFileEntry>,
    pub(crate) physical_schema: Schema,
    pub(crate) schema: Schema,
    pub(crate) visible_schema: Option<Schema>,
    pub(crate) hive: HivePartitionSpec,
    /// Without an encoding until [`Self::partition_layout`] samples a declared table.
    pub(crate) partition_columns: PartitionLayoutSpec,
    pub(crate) partition_layout: OnceLock<PartitionLayoutSpec>,
    pub(crate) physical_hive_values: Vec<PhysicalHiveValues>,
    pub(crate) stripe_bytes: u64,
    pub(crate) store: Option<Arc<dyn ObjectStore>>,
    pub(crate) storage_credentials: StorageCredentials,
    pub(crate) dataset_roots: Option<Arc<[String]>>,
    pub(crate) revision: Option<crate::object_store::FileStamps>,
    pub(crate) pre_pruned_files: usize,
}

impl TextTableSource {
    pub fn open_locations_with_options(
        name: impl Into<String>,
        locations: Vec<String>,
        forced_format: Option<TextFormat>,
        options: TextScanOptions,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::open_locations_with_options_for_host(
            ambient_host(),
            name,
            locations,
            forced_format,
            options,
            credentials,
        )
    }

    pub fn open_locations_with_options_for_host(
        host: Arc<goose_ir::GlobalContext>,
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
        let mut source = Self::open_expanded_with_options_for_host(
            host,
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
        options: TextScanOptions,
        declared_schema: Schema,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        Self::open_locations_with_schema_for_host(
            ambient_host(),
            name,
            locations,
            forced_format,
            options,
            declared_schema,
            credentials,
        )
    }

    pub fn open_locations_with_schema_for_host(
        host: Arc<goose_ir::GlobalContext>,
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
        let io = crate::IoGlobalContext::of(&host);
        let store = expanded
            .iter()
            .find(|f| is_remote_uri(&f.uri))
            .map(|f| {
                open_store_for_location_for_host(Arc::clone(&host), &f.uri, credentials.clone())
            })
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
            host,
            io,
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
        options: TextScanOptions,
    ) -> exn::Result<Self, IoError> {
        Self::open_input_bytes_for_host(ambient_host(), name, bytes, format, options)
    }

    pub fn open_input_bytes_for_host(
        host: Arc<goose_ir::GlobalContext>,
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
        let io = crate::IoGlobalContext::of(&host);
        Ok(Self {
            host,
            io,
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
                (&self.host, &self.io),
                &self.files[index],
                self.store.as_ref(),
                self.format,
                &mut options,
                (
                    SCHEMA_INFER_SAMPLE_BYTES / SCHEMA_SAMPLE_FILES,
                    SCHEMA_SAMPLE_FILES,
                ),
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
            host: Arc::clone(&self.host),
            io: Arc::clone(&self.io),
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
        options: TextScanOptions,
        credentials: StorageCredentials,
        stripe_bytes: u64,
    ) -> exn::Result<Self, IoError> {
        Self::open_expanded_with_options_for_host(
            ambient_host(),
            name,
            expanded,
            forced_format,
            options,
            credentials,
            stripe_bytes,
        )
    }

    pub fn open_expanded_with_options_for_host(
        host: Arc<goose_ir::GlobalContext>,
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

        let io = crate::IoGlobalContext::of(&host);
        let store = expanded
            .iter()
            .find(|f| is_remote_uri(&f.uri))
            .map(|f| {
                open_store_for_location_for_host(Arc::clone(&host), &f.uri, credentials.clone())
            })
            .transpose()?;
        let keys: Vec<String> = expanded.iter().map(|f| f.uri.clone()).collect();
        let mut files: Vec<TextFileEntry> = keys
            .iter()
            .map(|key| TextFileEntry::new(key, format))
            .collect();

        let (fields, file_schemas) =
            sample_dataset(&host, &io, &mut files, store.as_ref(), format, &mut options)?;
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
            host,
            io,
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
}
