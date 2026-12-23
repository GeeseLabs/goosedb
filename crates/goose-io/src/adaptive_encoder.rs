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

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::path::Path;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;

use arrow_schema::DataType as ArrowDataType;
use arrow_schema::Schema as ArrowSchema;
use arrow_schema::TimeUnit;
use fastant::Instant;
use goose_ir::DataType;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use parquet::arrow::ArrowSchemaConverter;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_writer::ArrowWriterOptions;
use parquet::basic::Compression;
use parquet::basic::Encoding;
use parquet::basic::GzipLevel;
use parquet::basic::LogicalType;
use parquet::basic::Type as PhysicalType;
use parquet::basic::ZstdLevel;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;
use parquet::schema::types::SchemaDescriptor;
use parquet::schema::types::Type;
use serde::Deserialize;
use serde::Serialize;

use crate::arrow_batch::to_record_batch;
use crate::error::IoError;
use crate::iceberg::manifest::LAST_UPDATED_SEQUENCE;
use crate::iceberg::manifest::ROW_ID;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::stored_type::StoredType;
use crate::local_io::AdmittedFile;
use crate::parquet_writer::to_arrow_schema_with_field_ids;

mod budget;
pub(crate) mod parallel;

pub(crate) use budget::ParquetMemory;

const GROUP_BUFFER_MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_DICTIONARY_PAGE_BYTES: usize = 2 * 1024 * 1024;
const MIN_DATA_PAGE_BYTES: usize = 128 * 1024;
const MAX_DATA_PAGE_BYTES: usize = 1024 * 1024;
const MORSEL_ALIGNMENT: usize = 4_096;

/// High-level optimization profile for the adaptive Parquet encoder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum EncoderProfile {
    /// Snappy compression and row-group statistics.
    FastQuery,
    /// Zstd level 3 compression and page statistics.
    #[default]
    Balanced,
    /// Zstd level 3 and page statistics, with byte-stream-split fallback for floats.
    CompactArchive,
}

impl EncoderProfile {
    pub fn as_str(&self) -> &'static str {
        match self {
            EncoderProfile::FastQuery => "fast_query",
            EncoderProfile::Balanced => "balanced",
            EncoderProfile::CompactArchive => "compact_archive",
        }
    }
}

impl FromStr for EncoderProfile {
    type Err = IoError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "fast_query" | "fast-query" | "fast" => Ok(EncoderProfile::FastQuery),
            "balanced" | "default" => Ok(EncoderProfile::Balanced),
            "compact_archive" | "compact-archive" | "compact" | "archive" => {
                Ok(EncoderProfile::CompactArchive)
            }
            other => Err(IoError::invalid_sql(format!(
                "Unknown encoder profile '{other}' (expected 'fast_query', 'balanced', or 'compact_archive')"
            ))),
        }
    }
}

/// Configuration knobs for `AdaptiveParquetWriter` and `plan_parquet_encoding`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdaptiveEncoderConfig {
    pub profile: EncoderProfile,
    pub target_row_group_bytes: u64,
    pub target_column_chunk_bytes: u64,
    pub min_row_group_rows: usize,
    pub max_row_group_rows: usize,
    pub compression_override: Option<String>,
    #[serde(default)]
    pub column_encodings: BTreeMap<String, String>,
    #[serde(default)]
    pub column_compressions: BTreeMap<String, String>,
    pub row_group_rows_override: Option<usize>,
}

impl Default for AdaptiveEncoderConfig {
    fn default() -> Self {
        Self {
            profile: EncoderProfile::Balanced,
            target_row_group_bytes: 64 * 1024 * 1024,
            target_column_chunk_bytes: 8 * 1024 * 1024,
            min_row_group_rows: 32_768,
            max_row_group_rows: 524_288,
            compression_override: None,
            column_encodings: BTreeMap::new(),
            column_compressions: BTreeMap::new(),
            row_group_rows_override: None,
        }
    }
}

impl AdaptiveEncoderConfig {
    pub fn from_sink_options(options: &goose_ir::SinkOptions) -> Self {
        let mut cfg = Self::with_profile(match options.profile {
            goose_ir::ParquetEncoderProfile::FastQuery => EncoderProfile::FastQuery,
            goose_ir::ParquetEncoderProfile::Balanced => EncoderProfile::Balanced,
            goose_ir::ParquetEncoderProfile::CompactArchive => EncoderProfile::CompactArchive,
        });
        if let Some(bytes) = options.target_row_group_bytes {
            cfg.target_row_group_bytes = bytes;
        }
        if let Some(bytes) = options.target_column_chunk_bytes {
            cfg.target_column_chunk_bytes = bytes;
        }
        cfg.row_group_rows_override = options.row_group_rows;
        cfg.compression_override.clone_from(&options.compression);
        for (column, opts) in &options.column_options {
            if let Some(enc) = &opts.encoding {
                cfg.column_encodings.insert(column.clone(), enc.clone());
            }
            if let Some(codec) = &opts.compression {
                cfg.column_compressions
                    .insert(column.clone(), codec.clone());
            }
        }
        cfg
    }

    pub fn to_sink_options(&self) -> goose_ir::SinkOptions {
        let mut opts = goose_ir::SinkOptions {
            profile: match self.profile {
                EncoderProfile::FastQuery => goose_ir::ParquetEncoderProfile::FastQuery,
                EncoderProfile::Balanced => goose_ir::ParquetEncoderProfile::Balanced,
                EncoderProfile::CompactArchive => goose_ir::ParquetEncoderProfile::CompactArchive,
            },
            target_row_group_bytes: Some(self.target_row_group_bytes),
            target_column_chunk_bytes: Some(self.target_column_chunk_bytes),
            row_group_rows: self.row_group_rows_override,
            compression: self.compression_override.clone(),
            ..Default::default()
        };
        for (name, encoding) in &self.column_encodings {
            opts.column_options
                .entry(name.clone())
                .or_default()
                .encoding = Some(encoding.clone());
        }
        for (name, compression) in &self.column_compressions {
            opts.column_options
                .entry(name.clone())
                .or_default()
                .compression = Some(compression.clone());
        }
        opts
    }

    pub fn validate_for_schema(&self, schema: &Schema) -> exn::Result<(), IoError> {
        let field = |name: &str| {
            schema
                .index_of(name)
                .map(|idx| schema.field(idx))
                .ok_or_else(|| IoError::invalid_sql(format!("Unknown Parquet column '{name}'")))
        };
        if let Some(codec) = &self.compression_override {
            parse_codec_override(codec)?;
        }
        for (name, codec) in &self.column_compressions {
            field(name)?;
            parse_codec_override(codec)?;
        }
        for (name, value) in &self.column_encodings {
            column_encoding(name, &field(name)?.data_type, value)?;
        }
        Ok(())
    }

    pub fn with_profile(profile: EncoderProfile) -> Self {
        Self {
            profile,
            ..Self::default()
        }
    }
}

/// Column measurements carried by historical encode reports.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnProfile {
    pub name: String,
    pub data_type: String,
    pub sample_rows: usize,
    pub non_null_rows: usize,
    pub avg_row_bytes: f64,
    #[serde(default)]
    pub avg_non_null_bytes: f64,
    pub null_ratio: f64,
    pub ndv_sample: usize,
    pub ndv_saturated: bool,
    pub ndv_ratio: f64,
    pub is_sorted_asc: bool,
    pub is_sorted_desc: bool,
    pub avg_run_length: f64,
    pub probe_uncompressed_bytes: usize,
    pub snappy_ratio: f64,
    pub zstd1_ratio: f64,
    pub zstd3_ratio: f64,
}

/// Per-column physical Parquet encoding, compression, and page sizing decision.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnEncodeDecision {
    pub column: String,
    pub data_type: String,
    pub dictionary_enabled: bool,
    pub dictionary_page_size_limit: usize,
    pub encoding: String,
    pub fallback_encoding: String,
    pub compression: String,
    pub data_page_size_limit: usize,
    pub statistics: String,
    pub reason: String,
}

/// Physical Parquet encoding and row-group layout for a schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParquetEncodePlan {
    pub profile: EncoderProfile,
    pub chosen_row_group_rows: usize,
    pub estimated_row_group_bytes: u64,
    pub columns: Vec<ColumnEncodeDecision>,
}

/// White-box report summarizing adaptive encoding decisions and write performance.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParquetEncodeReport {
    pub profile: EncoderProfile,
    pub chosen_row_group_rows: usize,
    pub sample_rows_analyzed: usize,
    pub rows_written: u64,
    pub uncompressed_estimate_bytes: u64,
    pub bytes_written: u64,
    pub compression_ratio: f64,
    pub encode_time_ms: f64,
    pub throughput_mb_s: f64,
    pub columns: Vec<ColumnEncodeDecision>,
    pub column_profiles: Vec<ColumnProfile>,
}

/// Final summary returned when `AdaptiveParquetWriter::finish` closes a Parquet file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParquetFileWriteSummary {
    pub path: PathBuf,
    pub rows_written: u64,
    pub bytes_written: u64,
    pub encode_report: ParquetEncodeReport,
}

impl ParquetEncodePlan {
    /// Materializes this plan into `parquet::file::properties::WriterProperties`.
    pub fn to_writer_properties(&self) -> exn::Result<WriterProperties, IoError> {
        let default_stats = match self.profile {
            EncoderProfile::FastQuery => EnabledStatistics::Chunk,
            EncoderProfile::Balanced | EncoderProfile::CompactArchive => EnabledStatistics::Page,
        };
        let mut builder = WriterProperties::builder()
            .set_max_row_group_row_count(Some(self.chosen_row_group_rows.max(1)))
            .set_statistics_enabled(default_stats);

        for dec in &self.columns {
            let col_path = ColumnPath::from(dec.column.clone());
            let (codec, _) = parse_compression_spec(&dec.compression)?;
            let fallback_enc = parse_encoding_spec(&dec.fallback_encoding)?;
            let stats = match dec.statistics.as_str() {
                "CHUNK" => EnabledStatistics::Chunk,
                "PAGE" => EnabledStatistics::Page,
                _ => EnabledStatistics::None,
            };

            builder = builder
                .set_column_compression(col_path.clone(), codec)
                .set_column_dictionary_enabled(col_path.clone(), dec.dictionary_enabled)
                .set_column_encoding(col_path.clone(), fallback_enc)
                .set_column_data_page_size_limit(
                    col_path.clone(),
                    dec.data_page_size_limit.max(1024),
                )
                .set_column_statistics_enabled(col_path.clone(), stats);

            if dec.dictionary_enabled && dec.dictionary_page_size_limit > 0 {
                builder = builder.set_column_dictionary_page_size_limit(
                    col_path,
                    dec.dictionary_page_size_limit,
                );
            }
        }

        Ok(builder.build())
    }
}

/// Select the physical layout from schema widths, the profile and explicit overrides.
pub fn plan_parquet_encoding(
    schema: &Schema,
    config: &AdaptiveEncoderConfig,
) -> exn::Result<ParquetEncodePlan, IoError> {
    config.validate_for_schema(schema)?;
    let row_bytes = schema.nominal_row_bytes() as u64;
    let widest = schema
        .fields
        .iter()
        .map(|f| f.data_type.nominal_byte_width())
        .max()
        .unwrap_or(1) as u64;
    let chosen_row_group_rows = config.row_group_rows_override.map_or_else(
        || {
            let min = config.min_row_group_rows.max(1);
            let max = config.max_row_group_rows.max(min);
            let raw = (config.target_row_group_bytes / row_bytes)
                .min(config.target_column_chunk_bytes.saturating_mul(4) / widest);
            let rows = usize::try_from(raw).unwrap_or(usize::MAX).clamp(min, max);
            if rows < MORSEL_ALIGNMENT {
                rows
            } else {
                (rows.saturating_add(MORSEL_ALIGNMENT / 2) / MORSEL_ALIGNMENT * MORSEL_ALIGNMENT)
                    .clamp(min, max)
            }
        },
        |rows| rows.max(1),
    );

    let (codec, stats) = match config.profile {
        EncoderProfile::FastQuery => ("SNAPPY", "CHUNK"),
        EncoderProfile::Balanced | EncoderProfile::CompactArchive => ("ZSTD(3)", "PAGE"),
    };
    let mut columns = Vec::with_capacity(schema.len());
    for field in &schema.fields {
        let ty = &field.data_type;
        let explicit = config
            .column_encodings
            .get(&field.name)
            .map(|v| column_encoding(&field.name, ty, v))
            .transpose()?
            .flatten();
        let dictionary_enabled = explicit
            .map_or(!matches!(ty, DataType::Boolean | DataType::Null), |e| {
                e == Encoding::RLE_DICTIONARY
            });
        let fallback_encoding = explicit
            .filter(|e| *e != Encoding::RLE_DICTIONARY)
            .unwrap_or_else(|| {
                if config.profile == EncoderProfile::CompactArchive && ty.is_float() {
                    Encoding::BYTE_STREAM_SPLIT
                } else {
                    Encoding::PLAIN
                }
            });
        let compression = config
            .column_compressions
            .get(&field.name)
            .or(config.compression_override.as_ref())
            .map(|value| parse_codec_override(value))
            .transpose()?
            .flatten();
        let encoding = if dictionary_enabled {
            Encoding::RLE_DICTIONARY
        } else {
            fallback_encoding
        };
        let target_page = chosen_row_group_rows.saturating_mul(ty.nominal_byte_width()) / 8;
        let page = target_page.clamp(MIN_DATA_PAGE_BYTES, MAX_DATA_PAGE_BYTES);
        columns.push(ColumnEncodeDecision {
            column: field.name.clone(),
            data_type: ty.to_string(),
            dictionary_enabled,
            dictionary_page_size_limit: if dictionary_enabled {
                MAX_DICTIONARY_PAGE_BYTES
            } else {
                0
            },
            encoding: encoding.to_string(),
            fallback_encoding: fallback_encoding.to_string(),
            reason: format!(
                "encoding={}, compression={}",
                if explicit.is_some() {
                    "override"
                } else {
                    "profile"
                },
                if compression.is_some() {
                    "override"
                } else {
                    "profile"
                }
            ),
            compression: compression.unwrap_or_else(|| codec.to_owned()),
            data_page_size_limit: (page + 32 * 1024) / (64 * 1024) * (64 * 1024),
            statistics: stats.into(),
        });
    }
    Ok(ParquetEncodePlan {
        profile: config.profile,
        chosen_row_group_rows,
        estimated_row_group_bytes: (chosen_row_group_rows as u64).saturating_mul(row_bytes),
        columns,
    })
}

fn parse_codec_override(value: &str) -> exn::Result<Option<String>, IoError> {
    if value.trim().eq_ignore_ascii_case("auto") {
        return Ok(None);
    }
    Ok(Some(parse_compression_spec(value)?.1))
}

fn column_encoding(
    name: &str,
    ty: &DataType,
    value: &str,
) -> exn::Result<Option<Encoding>, IoError> {
    use DataType::*;
    let integer = ty.is_integer() || matches!(ty, Date32 | TimestampMicros);
    let bytes = matches!(ty, Utf8 | Binary | Variant);
    let enc = match value.trim().to_ascii_lowercase().as_str() {
        "auto" if *ty != Null => return Ok(None),
        "plain" if *ty != Null => Encoding::PLAIN,
        "dictionary" | "rle_dictionary" if !matches!(ty, Boolean | Null) => {
            Encoding::RLE_DICTIONARY
        }
        "delta" | "delta_binary_packed" if integer || matches!(ty, Decimal(1..=18, _)) => {
            Encoding::DELTA_BINARY_PACKED
        }
        "delta_length_byte_array" if bytes => Encoding::DELTA_LENGTH_BYTE_ARRAY,
        "delta_byte_array" if bytes || matches!(ty, Decimal(19..=38, _)) => {
            Encoding::DELTA_BYTE_ARRAY
        }
        "byte_stream_split" if integer || ty.is_float() || matches!(ty, Decimal(1..=38, _)) => {
            Encoding::BYTE_STREAM_SPLIT
        }
        "rle" if *ty == Boolean => Encoding::RLE,
        _ => exn::bail!(IoError::invalid_sql(format!(
            "Parquet encoding '{value}' is unsupported for column '{name}' ({ty})"
        ))),
    };
    Ok(Some(enc))
}

/// Parses a compression string (`UNCOMPRESSED`, `SNAPPY`, `ZSTD`, `ZSTD(1)`, `ZSTD(3)`, `GZIP`,
/// `LZ4_RAW`).
pub fn parse_compression_spec(spec: &str) -> exn::Result<(Compression, String), IoError> {
    let norm = spec.trim().to_ascii_uppercase();
    match norm.as_str() {
        "UNCOMPRESSED" | "NONE" => Ok((Compression::UNCOMPRESSED, "UNCOMPRESSED".to_string())),
        "SNAPPY" => Ok((Compression::SNAPPY, "SNAPPY".to_string())),
        "ZSTD" => {
            let lvl = ZstdLevel::try_new(3)
                .map_err(|e| IoError::invalid_sql(format!("Invalid ZSTD level: {e}")))?;
            Ok((Compression::ZSTD(lvl), "ZSTD(3)".to_string()))
        }
        "GZIP" => Ok((Compression::GZIP(GzipLevel::default()), "GZIP".to_string())),
        "LZ4" | "LZ4_RAW" => Ok((Compression::LZ4_RAW, "LZ4_RAW".to_string())),
        other => {
            if let Some(inner) = other
                .strip_prefix("ZSTD(")
                .and_then(|s| s.strip_suffix(')'))
            {
                let n: i32 = inner
                    .trim()
                    .parse()
                    .map_err(|_| IoError::invalid_sql(format!("Invalid ZSTD level in '{spec}'")))?;
                if !(1..=22).contains(&n) {
                    exn::bail!(IoError::invalid_sql(format!(
                        "Invalid ZSTD level {n} (expected 1..=22)"
                    )));
                }
                let lvl = ZstdLevel::try_new(n)
                    .map_err(|e| IoError::invalid_sql(format!("Invalid ZSTD level {n}: {e}")))?;
                return Ok((Compression::ZSTD(lvl), format!("ZSTD({n})")));
            }
            Err(exn::Exn::new(IoError::invalid_sql(format!(
                "Unsupported Parquet compression '{spec}'"
            ))))
        }
    }
}

fn parse_encoding_spec(spec: &str) -> exn::Result<Encoding, IoError> {
    match spec.trim().to_ascii_uppercase().as_str() {
        "PLAIN" => Ok(Encoding::PLAIN),
        "DELTA_BINARY_PACKED" => Ok(Encoding::DELTA_BINARY_PACKED),
        "BYTE_STREAM_SPLIT" => Ok(Encoding::BYTE_STREAM_SPLIT),
        "DELTA_LENGTH_BYTE_ARRAY" => Ok(Encoding::DELTA_LENGTH_BYTE_ARRAY),
        "DELTA_BYTE_ARRAY" => Ok(Encoding::DELTA_BYTE_ARRAY),
        "RLE" => Ok(Encoding::RLE),
        other => Err(exn::Exn::new(IoError::invalid_sql(format!(
            "Unsupported Parquet fallback encoding '{other}'"
        )))),
    }
}

enum AdaptiveTarget {
    Remote(Option<crate::parquet_writer::Upload>),
    File {
        path: PathBuf,
        exclusive_create: bool,
    },
    Memory,
}

enum ActiveAdaptiveArrowWriter {
    Remote(ArrowWriter<crate::parquet_writer::Upload>),
    File(ArrowWriter<AdmittedFile>),
    Memory(ArrowWriter<Vec<u8>>),
}

impl ActiveAdaptiveArrowWriter {
    fn write_record_batch(&mut self, rb: &arrow_array::RecordBatch) -> exn::Result<(), IoError> {
        match self {
            Self::Remote(w) => w.write(rb),
            Self::File(w) => w.write(rb),
            Self::Memory(w) => w.write(rb),
        }
        .map_err(|e| {
            crate::parquet_writer::storage_error(&e)
                .unwrap_or_else(|| IoError::data_corruption(format!("Parquet write error: {e}")))
                .into()
        })
    }

    fn bytes_written(&self) -> u64 {
        match self {
            Self::Remote(w) => (w.bytes_written() + w.in_progress_size()) as u64,
            Self::File(w) => (w.bytes_written() + w.in_progress_size()) as u64,
            Self::Memory(w) => (w.bytes_written() + w.in_progress_size()) as u64,
        }
    }
}

/// The Parquet schema of `arrow` with the UUID annotation on `uuid` columns, or `None` when
/// there are none.
fn annotate_uuids(
    arrow: &ArrowSchema,
    columns: &[IcebergField],
) -> exn::Result<Option<SchemaDescriptor>, IoError> {
    let is_uuid = |column: &IcebergField| column.stored_type() == Some(StoredType::Uuid);
    if !columns.iter().any(is_uuid) {
        return Ok(None);
    }
    let invalid = |e| IoError::internal(format!("Invalid Parquet UUID schema: {e}"));
    let converted = ArrowSchemaConverter::new()
        .convert(arrow)
        .map_err(invalid)?;
    let root = converted.root_schema();
    let fields = root
        .get_fields()
        .iter()
        .zip(columns)
        .map(|(field, column)| {
            if !is_uuid(column) {
                return Ok(Arc::clone(field));
            }
            let info = field.get_basic_info();
            Type::primitive_type_builder(field.name(), PhysicalType::FIXED_LEN_BYTE_ARRAY)
                .with_length(16)
                .with_repetition(info.repetition())
                .with_logical_type(Some(LogicalType::Uuid))
                .with_id(info.has_id().then(|| info.id()))
                .build()
                .map(Arc::new)
        })
        .collect::<parquet::errors::Result<Vec<_>>>()
        .map_err(invalid)?;
    let root = Type::group_type_builder(root.name())
        .with_fields(fields)
        .build()
        .map_err(invalid)?;
    Ok(Some(SchemaDescriptor::new(Arc::new(root))))
}

/// Streaming Parquet writer with deterministic schema and profile-based layout.
pub struct AdaptiveParquetWriter {
    target: AdaptiveTarget,
    schema: Schema,
    arrow_schema: Arc<ArrowSchema>,
    /// Set when a column needs an annotation that the Arrow schema cannot express.
    parquet_schema: Option<SchemaDescriptor>,
    config: AdaptiveEncoderConfig,
    start_instant: Instant,
    buffered_batches: Vec<RowVector>,
    buffered_rows: usize,
    buffered_est_bytes: usize,
    total_rows: u64,
    total_uncomp_est_bytes: u64,
    plan: ParquetEncodePlan,
    writer: Option<ActiveAdaptiveArrowWriter>,
    parallel: Option<parallel::ParallelGroups>,
    failed: bool,
    bounded_work_bytes: Option<usize>,
}

impl AdaptiveParquetWriter {
    /// Apply the Iceberg logical types before opening either a serial or a parallel writer.
    pub(crate) fn set_iceberg_types(
        &mut self,
        columns: &[IcebergField],
    ) -> exn::Result<(), IoError> {
        if columns.len() != self.arrow_schema.fields.len() {
            exn::bail!(IoError::internal(
                "Iceberg and Parquet schema widths differ"
            ));
        }
        if !columns.iter().any(|c| {
            c.stored_type().is_some() || matches!(c.primitive_type(), Some("time" | "timestamptz"))
        }) {
            return Ok(());
        }
        for column in columns {
            // Length-prefixed encodings do not apply to fixed-width storage.
            if matches!(
                column.stored_type(),
                Some(StoredType::Uuid | StoredType::Fixed(_))
            ) && let Some(decision) = self.plan.columns.iter().find(|c| c.column == column.name)
                && decision.fallback_encoding == Encoding::DELTA_LENGTH_BYTE_ARRAY.to_string()
            {
                exn::bail!(IoError::invalid_sql(format!(
                    "Parquet encoding '{}' is unsupported for Iceberg column '{}' ({})",
                    decision.fallback_encoding, column.name, column.field_type
                )));
            }
        }
        let schema = Arc::make_mut(&mut self.arrow_schema);
        let mut fields = schema.fields.to_vec();
        for (field, column) in fields.iter_mut().zip(columns) {
            let ty = match (column.primitive_type(), field.data_type()) {
                (Some(name), ty) if let Some(stored) = StoredType::parse(name) => {
                    match (stored, ty) {
                        (StoredType::Uuid, ArrowDataType::Utf8) => {
                            ArrowDataType::FixedSizeBinary(16)
                        }
                        (StoredType::Fixed(width), ArrowDataType::Binary) => {
                            ArrowDataType::FixedSizeBinary(width as i32)
                        }
                        (
                            StoredType::TimestampNanos { utc },
                            ArrowDataType::Timestamp(TimeUnit::Microsecond, _),
                        ) => ArrowDataType::Timestamp(
                            TimeUnit::Nanosecond,
                            utc.then(|| "UTC".into()),
                        ),
                        _ => exn::bail!(IoError::internal("Incompatible Iceberg column type")),
                    }
                }
                (Some("time"), ArrowDataType::Int64) => {
                    ArrowDataType::Time64(TimeUnit::Microsecond)
                }
                (Some("timestamptz"), ArrowDataType::Timestamp(TimeUnit::Microsecond, _)) => {
                    ArrowDataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
                }
                (Some("time" | "timestamptz"), _) => {
                    exn::bail!(IoError::internal("Incompatible Iceberg temporal column"))
                }
                _ => continue,
            };
            *field = Arc::new(field.as_ref().clone().with_data_type(ty));
        }
        schema.fields = fields.into();
        self.parquet_schema = annotate_uuids(&self.arrow_schema, columns)?;
        Ok(())
    }

    pub fn new(
        path: impl AsRef<Path>,
        schema: &Schema,
        config: AdaptiveEncoderConfig,
    ) -> exn::Result<Self, IoError> {
        Self::new_with_field_ids(path, schema, config, None)
    }

    pub(crate) fn new_remote(
        upload: crate::parquet_writer::Upload,
        schema: &Schema,
        config: AdaptiveEncoderConfig,
        field_ids: Option<&[i32]>,
    ) -> exn::Result<Self, IoError> {
        Self::with_target(
            AdaptiveTarget::Remote(Some(upload)),
            schema,
            config,
            field_ids,
        )
    }

    pub(crate) fn finish_remote(
        mut self,
    ) -> exn::Result<
        (
            String,
            ParquetFileWriteSummary,
            parquet::file::metadata::ParquetMetaData,
        ),
        IoError,
    > {
        if self.failed {
            exn::bail!(IoError::data_corruption(
                "Cannot finish a failed Parquet upload"
            ))
        }
        if self.parallel.is_some() {
            let parallel::Output::Remote(mut writer) = self.finish_parallel()? else {
                unreachable!("remote upload")
            };
            let metadata = writer
                .finish()
                .map_err(crate::parquet_writer::write_error)?;
            let uri = crate::parquet_writer::ObjectWriter::complete(writer.inner_mut())?;
            return Ok((
                uri,
                self.build_summary(PathBuf::new(), writer.bytes_written() as u64),
                metadata,
            ));
        }
        if self.writer.is_none() {
            self.initialize_writer(None)?;
        }
        let Some(ActiveAdaptiveArrowWriter::Remote(mut writer)) = self.writer.take() else {
            unreachable!("remote upload")
        };
        let metadata = writer
            .finish()
            .map_err(crate::parquet_writer::write_error)?;
        let uri = crate::parquet_writer::ObjectWriter::complete(writer.inner_mut())?;
        Ok((
            uri,
            self.build_summary(PathBuf::new(), writer.bytes_written() as u64),
            metadata,
        ))
    }

    /// Creates an in-memory adaptive Parquet writer that encodes directly into a `Vec<u8>` with
    /// zero local filesystem touches (`finish_to_vec`).
    pub fn new_in_memory(
        schema: &Schema,
        config: AdaptiveEncoderConfig,
        field_ids: Option<&[i32]>,
    ) -> exn::Result<Self, IoError> {
        Self::with_target(AdaptiveTarget::Memory, schema, config, field_ids)
    }

    /// Creates an adaptive Parquet writer that embeds explicit `PARQUET:field_id` metadata
    /// on each column (required for cross-engine Apache Iceberg interoperability).
    pub fn new_with_field_ids(
        path: impl AsRef<Path>,
        schema: &Schema,
        config: AdaptiveEncoderConfig,
        field_ids: Option<&[i32]>,
    ) -> exn::Result<Self, IoError> {
        Self::with_target(
            AdaptiveTarget::File {
                path: path.as_ref().to_path_buf(),
                exclusive_create: false,
            },
            schema,
            config,
            field_ids,
        )
    }

    fn with_target(
        target: AdaptiveTarget,
        schema: &Schema,
        config: AdaptiveEncoderConfig,
        field_ids: Option<&[i32]>,
    ) -> exn::Result<Self, IoError> {
        let arrow_schema = Arc::new(to_arrow_schema_with_field_ids(schema, field_ids)?);
        let plan = plan_parquet_encoding(schema, &config)?;
        Ok(Self {
            target,
            schema: schema.clone(),
            arrow_schema,
            parquet_schema: None,
            config,
            start_instant: Instant::now(),
            buffered_batches: Vec::new(),
            buffered_rows: 0,
            buffered_est_bytes: 0,
            total_rows: 0,
            total_uncomp_est_bytes: 0,
            plan,
            writer: None,
            parallel: None,
            failed: false,
            bounded_work_bytes: None,
        })
    }

    /// Atomically reserve a new shard when the first row group is flushed.
    pub(crate) fn require_new_file(mut self) -> Self {
        if let AdaptiveTarget::File {
            ref mut exclusive_create,
            ..
        } = self.target
        {
            *exclusive_create = true;
        }
        self
    }

    pub fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        if self.failed {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Adaptive Parquet writer previously failed",
            )));
        }
        if batch.columns.len() != self.schema.len()
            || batch
                .columns
                .iter()
                .zip(&self.schema.fields)
                .any(|(column, field)| column.data_type() != field.data_type)
        {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Parquet batch column types do not match the writer schema",
            )));
        }
        let compact = batch.compact();
        if compact.num_rows == 0 {
            return Ok(());
        }
        let rows = compact.num_rows;
        let est_bytes = estimate_batch_bytes(&compact);
        let rb = to_record_batch(&self.arrow_schema, &compact)?;
        let res = (|| {
            if self.writer.is_none() {
                self.initialize_writer(Some(&compact))?;
            }
            let writer = self.writer.as_mut().expect("writer initialized");
            // The native byte limit learns the row width from buffered rows. A leading
            // null could otherwise admit a whole wide batch before the next size check.
            let target = usize::try_from(self.config.target_row_group_bytes)
                .unwrap_or(usize::MAX)
                .max(1);
            if self.config.row_group_rows_override.is_none()
                && self.bounded_work_bytes.is_none()
                && est_bytes > target
            {
                let step = rows.div_ceil(est_bytes.div_ceil(target));
                for start in (0..rows).step_by(step) {
                    writer.write_record_batch(&rb.slice(start, step.min(rows - start)))?;
                }
                Ok(())
            } else {
                writer.write_record_batch(&rb)
            }
        })();
        if res.is_err() {
            self.failed = true;
        } else {
            self.total_rows += rows as u64;
            self.total_uncomp_est_bytes =
                self.total_uncomp_est_bytes.saturating_add(est_bytes as u64);
        }
        res
    }

    pub fn rows_written(&self) -> u64 {
        self.total_rows
    }

    /// Estimated output size, including pending row groups.
    pub fn estimated_bytes_written(&self) -> u64 {
        match &self.writer {
            Some(w) => w.bytes_written(),
            None => self.buffered_est_bytes as u64,
        }
    }

    pub fn path(&self) -> &Path {
        match &self.target {
            AdaptiveTarget::File { path, .. } => path.as_path(),
            AdaptiveTarget::Memory | AdaptiveTarget::Remote(_) => Path::new(""),
        }
    }

    // Sample once, before the file properties are frozen. Keep only hashes,
    // so a batch with large binary keys cannot pin a second copy of its data.
    fn properties_for(&self, sample: Option<&RowVector>) -> exn::Result<WriterProperties, IoError> {
        let props = self.plan.to_writer_properties()?;
        let Some(batch) =
            sample.filter(|b| b.num_rows >= 64 && self.plan.profile != EncoderProfile::FastQuery)
        else {
            return Ok(props);
        };
        let rows = batch.num_rows.min(256);
        // At the default 5% error rate the bitset takes at most two bytes
        // per key after rounding. Bound total filter space across wide schemas.
        let budget = self.bounded_work_bytes.map_or(8 << 20, |n| n / 16);
        let ndv = self
            .plan
            .chosen_row_group_rows
            .min(budget / self.schema.len().max(1) / 2);
        if ndv < 64 {
            return Ok(props);
        }
        let mut builder = parquet::file::properties::WriterPropertiesBuilder::from(props)
            .set_bloom_filter_for_dictionary_encoded_chunks(true);
        let mut seen = HashSet::with_capacity(rows);
        for (idx, (field, column)) in self.schema.fields.iter().zip(&batch.columns).enumerate() {
            // Lineage fields are not lookup keys. Dense row IDs in particular
            // compress to a few deltas but would pay for a full Bloom bitset.
            let id = self
                .arrow_schema
                .field(idx)
                .metadata()
                .get("PARQUET:field_id")
                .and_then(|id| id.parse::<i32>().ok());
            if matches!(id, Some(ROW_ID | LAST_UPDATED_SEQUENCE)) {
                continue;
            }
            if !field.data_type.is_integer()
                && !matches!(field.data_type, DataType::Utf8 | DataType::Binary)
            {
                continue;
            }
            seen.clear();
            for i in 0..rows {
                let row = i * batch.num_rows / rows;
                if !column.is_null(row) {
                    let mut h = DefaultHasher::new();
                    column.get_scalar(row).hash(&mut h);
                    seen.insert(h.finish());
                }
            }
            if seen.len() * 2 >= rows {
                let path = ColumnPath::from(field.name.clone());
                builder = builder.set_column_bloom_filter_max_ndv(path, ndv as u64);
            }
        }
        Ok(builder.build())
    }

    fn initialize_writer(&mut self, sample: Option<&RowVector>) -> exn::Result<(), IoError> {
        if let Some(work_bytes) = self.bounded_work_bytes {
            // Page indexes can retain one more set of variable statistics per page until
            // close. Bounded writers keep row-group pruning and use bounded footer statistics.
            for column in &mut self.plan.columns {
                // Emit compressed pages while there is still headroom in a small row group.
                column.data_page_size_limit = column
                    .data_page_size_limit
                    .min((work_bytes / self.schema.len().max(1) / 8).max(1024));
                // Tiny row groups cannot amortize a dictionary encoder's initial hash table.
                if work_bytes / self.schema.len().max(1) < 64 * 1024
                    && column.dictionary_enabled
                    && !self.config.column_encodings.contains_key(&column.column)
                {
                    column.dictionary_enabled = false;
                    column.dictionary_page_size_limit = 0;
                    column.encoding.clone_from(&column.fallback_encoding);
                    column.reason.push_str("; dict=off(memory limit)");
                }
                if column.statistics == "PAGE" {
                    column.statistics = "CHUNK".into();
                }
            }
        }
        let mut props = self.properties_for(sample)?;
        if self.bounded_work_bytes.is_none() && self.config.row_group_rows_override.is_none() {
            // Actual variable-width values can exceed the nominal schema width by orders of
            // magnitude.
            props = parquet::file::properties::WriterPropertiesBuilder::from(props)
                .set_max_row_group_bytes(Some(
                    usize::try_from(self.config.target_row_group_bytes)
                        .unwrap_or(usize::MAX)
                        .max(1),
                ))
                .build();
        } else if self.bounded_work_bytes.is_some() {
            props = parquet::file::properties::WriterPropertiesBuilder::from(props)
                .set_write_batch_size(64)
                .set_offset_index_disabled(true)
                .set_statistics_truncate_length(Some(64))
                .build();
        }

        self.writer = Some(self.open_writer(props)?);
        Ok(())
    }

    fn open_writer(
        &mut self,
        props: WriterProperties,
    ) -> exn::Result<ActiveAdaptiveArrowWriter, IoError> {
        let mut options = ArrowWriterOptions::new().with_properties(props);
        if let Some(schema) = &self.parquet_schema {
            options = options.with_parquet_schema(schema.clone());
        }
        Ok(match &mut self.target {
            AdaptiveTarget::Remote(upload) => ActiveAdaptiveArrowWriter::Remote(
                ArrowWriter::try_new_with_options(
                    upload.take().expect("initialize once"),
                    self.arrow_schema.clone(),
                    options,
                )
                .map_err(crate::parquet_writer::write_error)?,
            ),
            AdaptiveTarget::File {
                path,
                exclusive_create,
            } => {
                if let Some(parent) = path.parent()
                    && !parent.as_os_str().is_empty()
                {
                    std::fs::create_dir_all(parent).map_err(|e| {
                        IoError::internal(format!("Failed to create dir {}: {e}", parent.display()))
                    })?;
                }
                let file = AdmittedFile::create_with(&*path, *exclusive_create)
                    .map_err(|e| crate::local_access_error(path, e))?;
                let w = ArrowWriter::try_new_with_options(
                    file,
                    Arc::clone(&self.arrow_schema),
                    options,
                )
                .map_err(|e| {
                    crate::parquet_writer::storage_error(&e).unwrap_or_else(|| {
                        IoError::internal(format!("ArrowWriter init error: {e}"))
                    })
                })?;
                ActiveAdaptiveArrowWriter::File(w)
            }
            AdaptiveTarget::Memory => {
                let w = ArrowWriter::try_new_with_options(
                    Vec::new(),
                    Arc::clone(&self.arrow_schema),
                    options,
                )
                .map_err(|e| {
                    crate::parquet_writer::storage_error(&e).unwrap_or_else(|| {
                        IoError::internal(format!("ArrowWriter init error: {e}"))
                    })
                })?;
                ActiveAdaptiveArrowWriter::Memory(w)
            }
        })
    }

    fn build_summary(&mut self, path: PathBuf, bytes_written: u64) -> ParquetFileWriteSummary {
        let elapsed_secs = self.start_instant.elapsed().as_secs_f64();
        let encode_time_ms = elapsed_secs * 1_000.0;
        let compression_ratio = if bytes_written == 0 || self.total_uncomp_est_bytes == 0 {
            1.0
        } else {
            self.total_uncomp_est_bytes as f64 / bytes_written as f64
        };
        let throughput_mb_s = if elapsed_secs > 0.0 {
            (bytes_written as f64 / (1024.0 * 1024.0)) / elapsed_secs
        } else {
            0.0
        };

        let plan = &mut self.plan;
        let encode_report = ParquetEncodeReport {
            profile: plan.profile,
            chosen_row_group_rows: plan.chosen_row_group_rows,
            sample_rows_analyzed: 0,
            rows_written: self.total_rows,
            uncompressed_estimate_bytes: self.total_uncomp_est_bytes,
            bytes_written,
            compression_ratio,
            encode_time_ms,
            throughput_mb_s,
            columns: std::mem::take(&mut plan.columns),
            column_profiles: Vec::new(),
        };

        ParquetFileWriteSummary {
            path,
            rows_written: self.total_rows,
            bytes_written,
            encode_report,
        }
    }

    pub fn finish(mut self) -> exn::Result<ParquetFileWriteSummary, IoError> {
        if self.failed {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Cannot finish an adaptive Parquet writer after a write failure",
            )));
        }
        if self.parallel.is_some() {
            let output = self.finish_parallel()?;
            let bytes = match output {
                parallel::Output::File(file) => file
                    .metadata()
                    .map_err(|e| IoError::transport(format!("Cannot stat Parquet output: {e}")))?
                    .len(),
                parallel::Output::Memory(data) => data.len() as u64,
                parallel::Output::Remote(_) => unreachable!("remote uploads use finish_remote"),
            };
            return Ok(self.build_summary(self.path().to_owned(), bytes));
        }
        if self.writer.is_none() {
            self.initialize_writer(None)?;
        }
        let writer = self.writer.take().expect("writer initialized");
        let (path, bytes_written) = match (writer, &self.target) {
            (ActiveAdaptiveArrowWriter::File(w), AdaptiveTarget::File { path, .. }) => {
                w.close().map_err(|e| {
                    crate::parquet_writer::storage_error(&e).unwrap_or_else(|| {
                        IoError::data_corruption(format!("AdaptiveParquetWriter close error: {e}"))
                    })
                })?;
                let bytes_written = std::fs::metadata(path)
                    .map_err(|e| {
                        IoError::data_corruption(format!(
                            "Failed to stat written parquet {}: {e}",
                            path.display()
                        ))
                    })?
                    .len();
                (path.clone(), bytes_written)
            }
            (ActiveAdaptiveArrowWriter::Memory(w), AdaptiveTarget::Memory) => {
                let buf = w.into_inner().map_err(|e| {
                    crate::parquet_writer::storage_error(&e).unwrap_or_else(|| {
                        IoError::data_corruption(format!("AdaptiveParquetWriter close error: {e}"))
                    })
                })?;
                (PathBuf::new(), buf.len() as u64)
            }
            _ => unreachable!("target and writer variants always match"),
        };
        Ok(self.build_summary(path, bytes_written))
    }

    /// Finalizes an in-memory adaptive Parquet writer and returns the encoded Parquet bytes
    /// alongside its [`ParquetFileWriteSummary`] with zero local filesystem I/O.
    pub fn finish_to_vec(mut self) -> exn::Result<(Vec<u8>, ParquetFileWriteSummary), IoError> {
        if self.failed {
            return Err(exn::Exn::new(IoError::data_corruption(
                "Cannot finish an adaptive Parquet writer after a write failure",
            )));
        }
        if !matches!(self.target, AdaptiveTarget::Memory) {
            return Err(exn::Exn::new(IoError::internal(
                "finish_to_vec requires AdaptiveParquetWriter::new_in_memory",
            )));
        }
        if self.parallel.is_some() {
            let parallel::Output::Memory(data) = self.finish_parallel()? else {
                unreachable!("memory target checked")
            };
            let summary = self.build_summary(PathBuf::new(), data.len() as u64);
            return Ok((data, summary));
        }
        if self.writer.is_none() {
            self.initialize_writer(None)?;
        }
        let ActiveAdaptiveArrowWriter::Memory(w) = self.writer.take().expect("writer initialized")
        else {
            unreachable!("memory target always uses memory ArrowWriter");
        };
        let buf = w.into_inner().map_err(|e| {
            crate::parquet_writer::storage_error(&e).unwrap_or_else(|| {
                IoError::data_corruption(format!("AdaptiveParquetWriter close error: {e}"))
            })
        })?;
        let bytes_written = buf.len() as u64;
        let summary = self.build_summary(PathBuf::new(), bytes_written);
        Ok((buf, summary))
    }
}

/// Convenience helper: writes a slice of `RowVector` batches to a single Parquet file using
/// the adaptive encoder and returns the full `ParquetFileWriteSummary`.
pub fn write_adaptive_parquet_file(
    path: impl AsRef<Path>,
    schema: &Schema,
    batches: &[RowVector],
    config: AdaptiveEncoderConfig,
) -> exn::Result<ParquetFileWriteSummary, IoError> {
    let mut writer = AdaptiveParquetWriter::new(path, schema, config)?;
    for b in batches {
        writer.write_batch(b)?;
    }
    writer.finish()
}

fn estimate_batch_bytes(batch: &RowVector) -> usize {
    let mut total = 0usize;
    for col in &batch.columns {
        let flat = col.to_flat();
        total += match flat {
            FlatVector::Boolean { len, .. } => len,
            FlatVector::Int8 { values, .. } => values.len(),
            FlatVector::Int16 { values, .. } => values.len() * 2,
            FlatVector::UInt8 { values, .. } => values.len(),
            FlatVector::UInt16 { values, .. } => values.len() * 2,
            FlatVector::UInt32 { values, .. } => values.len() * 4,
            FlatVector::UInt64 { values, .. } => values.len() * 8,
            FlatVector::Binary { views, .. } => views.iter().map(|v| v.0.len as usize + 4).sum(),
            FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                values.len() * 4
            }
            FlatVector::Float32 { values, .. } => values.len() * 4,
            FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                values.len() * 8
            }
            FlatVector::Decimal128 { values, .. } => values.len() * 16,
            FlatVector::Float64 { values, .. } => values.len() * 8,
            FlatVector::Utf8 { views, .. } => {
                let str_bytes: usize = views.as_slice().iter().map(|v| v.len as usize + 4).sum();
                str_bytes
            }
            FlatVector::Variant { slices, .. } => {
                slices.as_slice().iter().map(|s| s.len as usize + 8).sum()
            }
        };
    }
    total
}
