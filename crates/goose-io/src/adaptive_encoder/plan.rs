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

//! Adaptive Parquet encoding configuration, sampling metrics, and per-column encoding planner.

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::path::PathBuf;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use parquet::basic::Compression;
use parquet::basic::Encoding;
use parquet::basic::GzipLevel;
use parquet::basic::ZstdLevel;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;
use serde::Deserialize;
use serde::Serialize;

use crate::IoError;
use crate::adaptive_encoder::EncoderProfile;
use crate::adaptive_encoder::MAX_DATA_PAGE_BYTES;
use crate::adaptive_encoder::MAX_DICTIONARY_PAGE_BYTES;
use crate::adaptive_encoder::MIN_DATA_PAGE_BYTES;
use crate::adaptive_encoder::MORSEL_ALIGNMENT;
use crate::adaptive_encoder::PROBE_BYTES;
use crate::adaptive_encoder::SAMPLE_BYTES;
use crate::adaptive_encoder::SAMPLE_ROWS;

pub(crate) mod encoder_profile_serde {
    #[derive(serde::Serialize, serde::Deserialize)]
    #[serde(remote = "crate::adaptive_encoder::EncoderProfile")]
    pub(crate) enum EncoderProfileDef {
        FastQuery,
        Balanced,
        CompactArchive,
    }

    pub(crate) fn serialize<S: serde::Serializer>(
        profile: &crate::adaptive_encoder::EncoderProfile,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        EncoderProfileDef::serialize(profile, serializer)
    }

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<crate::adaptive_encoder::EncoderProfile, D::Error> {
        EncoderProfileDef::deserialize(deserializer)
    }
}

/// Parses an encoder profile name (`fast_query`, `balanced`, `compact_archive`, and hyphenated
/// aliases).
pub fn parse_encoder_profile(s: &str) -> Result<EncoderProfile, IoError> {
    let normalized = s.trim().to_ascii_lowercase().replace('-', "_");
    EncoderProfile::from_str_name(&normalized).map_err(|_| {
        IoError::invalid_sql(format!(
            "Unknown encoder profile '{s}' (expected 'fast_query', 'balanced', or 'compact_archive')"
        ))
    })
}

/// Configuration knobs for `AdaptiveParquetWriter` and `plan_parquet_encoding`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdaptiveEncoderConfig {
    #[serde(with = "encoder_profile_serde")]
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
        let mut cfg = Self::with_profile(options.profile);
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
            profile: self.profile,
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

/// Measurements of non-null values in the initial sample window.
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
    pub ndv_ratio: f64,
    pub is_sorted_asc: bool,
    pub is_sorted_desc: bool,
    pub avg_run_length: f64,
    pub probe_uncompressed_bytes: usize,
    pub zstd1_ratio: f64,
}

// Select one bounded prefix across batch boundaries, even when the first input
// alone is larger than the window.
pub(crate) fn sample_rows(batches: &[RowVector]) -> usize {
    let mut rows = 0;
    let mut remaining = SAMPLE_BYTES;
    for batch in batches {
        let mut n = batch.num_rows.min(SAMPLE_ROWS - rows);
        let mut size = batch.decoded_bytes_in_range(0..n);
        while size > remaining {
            n /= 2;
            size = batch.decoded_bytes_in_range(0..n);
        }
        rows += n;
        if n < batch.num_rows || rows == SAMPLE_ROWS {
            break;
        }
        remaining -= size;
    }
    rows
}

pub(crate) fn measure(
    batches: &[RowVector],
    rows: usize,
    index: usize,
    field: &goose_ir::Field,
    uuid: bool,
) -> exn::Result<(ColumnProfile, bool), IoError> {
    let sample_rows = rows.min(2048);
    let mut seen = HashSet::with_capacity(sample_rows);
    let mut probe = Vec::with_capacity(PROBE_BYTES);
    let mut bytes = 0;
    let mut runs = 0;
    let mut non_null = 0usize;
    let mut asc = true;
    let mut desc = true;
    let mut prefix = 0;
    let mut previous = None;
    let mut batches = batches.iter();
    let mut batch = batches.next().expect("nonempty sample");
    let mut base = 0;
    for i in 0..sample_rows {
        // Stride over pairs so runs and prefixes see adjacent values even at half density.
        let row = (i & !1) * rows / sample_rows + i % 2;
        while row >= base + batch.num_rows {
            base += batch.num_rows;
            batch = batches.next().expect("sample within buffered rows");
        }
        let value = batch.column(index).get_scalar(row - base);
        if value.is_null() {
            continue;
        }
        non_null += 1;
        let mut h = DefaultHasher::new();
        value.hash(&mut h);
        seen.insert(h.finish());
        if let Some(prev) = &previous {
            asc &= prev <= &value;
            desc &= prev >= &value;
            let adjacent = match (prev, &value) {
                (ScalarValue::Utf8(a), ScalarValue::Utf8(b)) => Some((a.as_bytes(), b.as_bytes())),
                (ScalarValue::Binary(a), ScalarValue::Binary(b)) => {
                    Some((a.as_slice(), b.as_slice()))
                }
                _ => None,
            };
            if let Some((a, b)) = adjacent {
                prefix += a.iter().zip(b).take_while(|(x, y)| x == y).count();
            }
        }
        runs += usize::from(previous.as_ref() != Some(&value));
        let mut append = |data: &[u8]| {
            bytes += data.len();
            probe.extend_from_slice(&data[..data.len().min(PROBE_BYTES - probe.len())]);
        };
        goose_vector::match_primitive_types!(|Kind, Prim| match &value {
            #(ScalarValue::Kind(n) => append(&n.to_le_bytes()),)*
            ScalarValue::Decimal128(n, ..) => append(&n.to_le_bytes()),
            ScalarValue::Boolean(b) => append(&[u8::from(*b)]),
            ScalarValue::Utf8(s) if uuid => {
                let id = crate::iceberg::stored_type::parse_uuid(s)
                    .ok_or_else(|| IoError::data_corruption("Invalid UUID in Parquet sample"))?;
                append(&id);
            }
            ScalarValue::Utf8(s) => append(s.as_bytes()),
            ScalarValue::Binary(b) => append(b),
            ScalarValue::Variant(v) => append(v.to_json_string().as_bytes()),
            _ => unreachable!("supported non-null scalar"),
        });
        previous = Some(value);
    }
    let ratio = if probe.is_empty() {
        0.0
    } else {
        let compressed = zstd::bulk::compress(&probe, 1)
            .map_err(|e| IoError::internal(format!("Parquet compression probe: {e}")))?;
        probe.len() as f64 / compressed.len() as f64
    };
    let count = non_null.max(1) as f64;
    Ok((
        ColumnProfile {
            name: field.name.clone(),
            data_type: field.data_type.to_string(),
            sample_rows,
            non_null_rows: non_null,
            avg_row_bytes: bytes as f64 / sample_rows as f64,
            avg_non_null_bytes: bytes as f64 / count,
            null_ratio: (sample_rows - non_null) as f64 / sample_rows as f64,
            ndv_sample: seen.len(),
            ndv_ratio: seen.len() as f64 / count,
            is_sorted_asc: asc,
            is_sorted_desc: desc,
            avg_run_length: non_null as f64 / runs.max(1) as f64,
            probe_uncompressed_bytes: probe.len(),
            zstd1_ratio: ratio,
        },
        non_null > 1 && prefix >= 4 * (non_null - 1),
    ))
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
    #[serde(with = "encoder_profile_serde")]
    pub profile: EncoderProfile,
    pub chosen_row_group_rows: usize,
    pub estimated_row_group_bytes: u64,
    pub columns: Vec<ColumnEncodeDecision>,
}

/// White-box report summarizing adaptive encoding decisions and write performance.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParquetEncodeReport {
    #[serde(with = "encoder_profile_serde")]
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
            .set_created_by("GooseDB".to_owned())
            .set_offset_index_disabled(default_stats == EnabledStatistics::Chunk)
            .set_write_page_header_statistics(false)
            .set_write_batch_size(2048)
            .set_data_page_row_count_limit(65_536)
            .set_statistics_truncate_length(Some(64))
            .set_column_index_truncate_length(Some(64))
            .set_bloom_filter_for_dictionary_encoded_chunks(false)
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

pub(crate) fn group_rows(config: &AdaptiveEncoderConfig, row_bytes: u64, widest: u64) -> usize {
    if let Some(rows) = config.row_group_rows_override {
        return rows.max(1);
    }
    let min = config.min_row_group_rows.max(1);
    let max = config.max_row_group_rows.max(min);
    let raw = (config.target_row_group_bytes / row_bytes)
        .min(config.target_column_chunk_bytes.saturating_mul(4) / widest);
    let rows = usize::try_from(raw).unwrap_or(usize::MAX).clamp(min, max);
    let first = min.div_ceil(MORSEL_ALIGNMENT);
    let last = max / MORSEL_ALIGNMENT;
    if first > last || rows < MORSEL_ALIGNMENT {
        return rows;
    }
    let groups = rows.saturating_add(MORSEL_ALIGNMENT / 2) / MORSEL_ALIGNMENT;
    groups.clamp(first, last) * MORSEL_ALIGNMENT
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
    let chosen_row_group_rows = group_rows(config, row_bytes, widest);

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

pub(crate) fn parse_codec_override(value: &str) -> exn::Result<Option<String>, IoError> {
    if value.trim().eq_ignore_ascii_case("auto") {
        return Ok(None);
    }
    Ok(Some(parse_compression_spec(value)?.1))
}

pub(crate) fn column_encoding(
    name: &str,
    ty: &DataType,
    value: &str,
) -> exn::Result<Option<Encoding>, IoError> {
    let integer = ty.is_integer() || matches!(ty, DataType::Date32 | DataType::TimestampMicros);
    let bytes = matches!(ty, DataType::Utf8 | DataType::Binary | DataType::Variant);
    let enc = match value.trim().to_ascii_lowercase().as_str() {
        "auto" if *ty != DataType::Null => return Ok(None),
        "plain" if *ty != DataType::Null => Encoding::PLAIN,
        "dictionary" | "rle_dictionary" if !matches!(ty, DataType::Boolean | DataType::Null) => {
            Encoding::RLE_DICTIONARY
        }
        "delta" | "delta_binary_packed" if integer || ty.is_narrow_decimal() => {
            Encoding::DELTA_BINARY_PACKED
        }
        "delta_length_byte_array" if bytes => Encoding::DELTA_LENGTH_BYTE_ARRAY,
        "delta_byte_array" if bytes || matches!(ty, DataType::Decimal(19..=38, _)) => {
            Encoding::DELTA_BYTE_ARRAY
        }
        "byte_stream_split"
            if integer || ty.is_float() || matches!(ty, DataType::Decimal(1..=38, _)) =>
        {
            Encoding::BYTE_STREAM_SPLIT
        }
        "rle" if *ty == DataType::Boolean => Encoding::RLE,
        _ => exn::bail!(IoError::invalid_sql(format!(
            "Parquet encoding '{value}' is unsupported for column '{name}' ({ty})"
        ))),
    };
    Ok(Some(enc))
}

/// Parses a compression string (`UNCOMPRESSED`, `SNAPPY`, `ZSTD`, `ZSTD(1)`, `ZSTD(3)`, `GZIP`,
/// `LZ4_RAW`).
pub(crate) fn parse_compression_spec(spec: &str) -> exn::Result<(Compression, String), IoError> {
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

pub(crate) fn parse_encoding_spec(spec: &str) -> exn::Result<Encoding, IoError> {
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
