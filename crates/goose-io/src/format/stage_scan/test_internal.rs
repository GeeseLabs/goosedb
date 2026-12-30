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

//! Serde wire types for pre-pruned Parquet, Iceberg, text, Goose, and Range stage scans.

use std::collections::HashMap;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use serde::Deserialize;
use serde::Serialize;

use crate::IoError;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::reader::TrackedFile;
use crate::stage_scan::custom::CustomStageScan;
use crate::text_source::TextFormat;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireDataType {
    Boolean,
    Int32,
    Int64,
    Float32,
    Float64,
    Utf8,
    Date32,
    TimestampMicros,
    Decimal(u8, i8),
    Variant,
    Null,
    Int8,
    Int16,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Binary,
}

impl From<&DataType> for WireDataType {
    fn from(dt: &DataType) -> Self {
        match dt {
            DataType::Boolean => Self::Boolean,
            DataType::Int32 => Self::Int32,
            DataType::Int64 => Self::Int64,
            DataType::Float32 => Self::Float32,
            DataType::Float64 => Self::Float64,
            DataType::Utf8 => Self::Utf8,
            DataType::Date32 => Self::Date32,
            DataType::TimestampMicros => Self::TimestampMicros,
            DataType::Decimal(p, s) => Self::Decimal(*p, *s),
            DataType::Variant => Self::Variant,
            DataType::Null => Self::Null,
            DataType::Int8 => Self::Int8,
            DataType::Int16 => Self::Int16,
            DataType::UInt8 => Self::UInt8,
            DataType::UInt16 => Self::UInt16,
            DataType::UInt32 => Self::UInt32,
            DataType::UInt64 => Self::UInt64,
            DataType::Binary => Self::Binary,
            _ => unreachable!("unsupported DataType: {dt:?}"),
        }
    }
}

impl WireDataType {
    pub fn into_ir(self) -> exn::Result<DataType, IoError> {
        match self {
            Self::Boolean => Ok(DataType::Boolean),
            Self::Int32 => Ok(DataType::Int32),
            Self::Int64 => Ok(DataType::Int64),
            Self::Float32 => Ok(DataType::Float32),
            Self::Float64 => Ok(DataType::Float64),
            Self::Utf8 => Ok(DataType::Utf8),
            Self::Date32 => Ok(DataType::Date32),
            Self::TimestampMicros => Ok(DataType::TimestampMicros),
            Self::Decimal(p, s) => {
                goose_ir::decimal::decimal_type(p.into(), s.into()).map_err(|e| {
                    exn::Exn::new(IoError::data_corruption(format!(
                        "Invalid decimal type in stage scan: {e}"
                    )))
                })
            }
            Self::Variant => Ok(DataType::Variant),
            Self::Null => Ok(DataType::Null),
            Self::Int8 => Ok(DataType::Int8),
            Self::Int16 => Ok(DataType::Int16),
            Self::UInt8 => Ok(DataType::UInt8),
            Self::UInt16 => Ok(DataType::UInt16),
            Self::UInt32 => Ok(DataType::UInt32),
            Self::UInt64 => Ok(DataType::UInt64),
            Self::Binary => Ok(DataType::Binary),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireField {
    pub name: String,
    pub data_type: WireDataType,
    pub nullable: bool,
}

impl From<&Field> for WireField {
    fn from(f: &Field) -> Self {
        Self {
            name: f.name.clone(),
            data_type: WireDataType::from(&f.data_type),
            nullable: f.nullable,
        }
    }
}

impl WireField {
    pub fn into_ir(self) -> exn::Result<Field, IoError> {
        Ok(Field::new(
            self.name,
            self.data_type.into_ir()?,
            self.nullable,
        ))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireSchema {
    pub fields: Vec<WireField>,
}

impl From<&Schema> for WireSchema {
    fn from(s: &Schema) -> Self {
        Self {
            fields: s.fields.iter().map(WireField::from).collect(),
        }
    }
}

impl WireSchema {
    pub fn into_ir(self) -> exn::Result<Schema, IoError> {
        let mut fields = Vec::with_capacity(self.fields.len());
        for f in self.fields {
            fields.push(f.into_ir()?);
        }
        Ok(Schema::new(fields))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireScalar {
    Null(WireDataType),
    Boolean(bool),
    Int32(i32),
    Int64(i64),
    Float32(u32),
    Float64(u64),
    Utf8(String),
    Date32(i32),
    TimestampMicros(i64),
    Decimal128(i128, u8, i8),
    Variant(Vec<u8>),
    Int8(i8),
    Int16(i16),
    UInt8(u8),
    UInt16(u16),
    UInt32(u32),
    UInt64(u64),
    Binary(Vec<u8>),
}

impl From<&ScalarValue> for WireScalar {
    fn from(sv: &ScalarValue) -> Self {
        match sv {
            ScalarValue::Null(dt) => Self::Null(WireDataType::from(dt)),
            ScalarValue::Boolean(v) => Self::Boolean(*v),
            ScalarValue::Int32(v) => Self::Int32(*v),
            ScalarValue::Int8(v) => Self::Int8(*v),
            ScalarValue::Int16(v) => Self::Int16(*v),
            ScalarValue::UInt8(v) => Self::UInt8(*v),
            ScalarValue::UInt16(v) => Self::UInt16(*v),
            ScalarValue::UInt32(v) => Self::UInt32(*v),
            ScalarValue::UInt64(v) => Self::UInt64(*v),
            ScalarValue::Binary(v) => Self::Binary(v.clone()),
            ScalarValue::Int64(v) => Self::Int64(*v),
            ScalarValue::Float32(v) => Self::Float32(v.to_bits()),
            ScalarValue::Float64(v) => Self::Float64(v.to_bits()),
            ScalarValue::Utf8(s) => Self::Utf8(s.clone()),
            ScalarValue::Date32(v) => Self::Date32(*v),
            ScalarValue::TimestampMicros(v) => Self::TimestampMicros(*v),
            ScalarValue::Decimal128(v, p, s) => Self::Decimal128(*v, *p, *s),
            ScalarValue::Variant(v) => Self::Variant(v.as_bytes().to_vec()),
            _ => unreachable!("unsupported ScalarValue: {sv:?}"),
        }
    }
}

impl WireScalar {
    pub fn into_ir(self) -> exn::Result<ScalarValue, IoError> {
        Ok(match self {
            Self::Null(dt) => ScalarValue::Null(dt.into_ir()?),
            Self::Boolean(v) => ScalarValue::Boolean(v),
            Self::Int32(v) => ScalarValue::Int32(v),
            Self::Int8(v) => ScalarValue::Int8(v),
            Self::Int16(v) => ScalarValue::Int16(v),
            Self::UInt8(v) => ScalarValue::UInt8(v),
            Self::UInt16(v) => ScalarValue::UInt16(v),
            Self::UInt32(v) => ScalarValue::UInt32(v),
            Self::UInt64(v) => ScalarValue::UInt64(v),
            Self::Binary(v) => ScalarValue::Binary(v),

            Self::Int64(v) => ScalarValue::Int64(v),
            Self::Float32(bits) => ScalarValue::Float32(f32::from_bits(bits)),
            Self::Float64(bits) => ScalarValue::Float64(f64::from_bits(bits)),
            Self::Utf8(s) => ScalarValue::Utf8(s),
            Self::Date32(v) => ScalarValue::Date32(v),
            Self::TimestampMicros(v) => ScalarValue::TimestampMicros(v),
            Self::Decimal128(v, p, s) => {
                let _ = goose_ir::decimal::decimal_type(p.into(), s.into()).map_err(|e| {
                    exn::Exn::new(IoError::data_corruption(format!(
                        "Invalid decimal scalar in stage scan: {e}"
                    )))
                })?;
                ScalarValue::Decimal128(v, p, s)
            }
            Self::Variant(bytes) => {
                let val = goose_ir::VariantValue::from_bytes(&bytes).map_err(|e| {
                    exn::Exn::new(IoError::data_corruption(format!(
                        "Invalid variant scalar in stage scan: {e}"
                    )))
                })?;
                val.as_ref().validate_deep().map_err(|e| {
                    exn::Exn::new(IoError::data_corruption(format!(
                        "Corrupt variant scalar in stage scan: {e}"
                    )))
                })?;
                ScalarValue::Variant(val)
            }
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParquetStageFile {
    pub key: String,
    pub hive_values: Vec<WireScalar>,
    pub file_size: Option<u64>,
    #[serde(default)]
    pub file_rows: Option<u64>,
    pub footer_blob_idx: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ParquetStageScan {
    #[serde(default)]
    pub hidden_virtual_cols: usize,
    pub physical_schema: WireSchema,
    pub hive_fields: Vec<WireField>,
    pub files: Vec<ParquetStageFile>,
    #[serde(default)]
    pub pre_pruned_files: usize,
    #[serde(default)]
    pub fallback_rows_per_file: u64,
    #[serde(default)]
    pub fallback_bytes_per_file: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireDataFileEntry {
    pub content: i32,
    pub file_path: String,
    pub file_format: String,
    pub partition: Vec<(String, Option<WireScalar>)>,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
    // Each worker receives every surviving entry, so empty metrics are omitted; a decoded
    // entry without one has none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub column_sizes: Vec<(i32, i64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub value_counts: Vec<(i32, i64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub null_value_counts: Vec<(i32, i64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub nan_value_counts: Vec<(i32, i64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lower_bounds: Vec<(i32, Vec<u8>)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub upper_bounds: Vec<(i32, Vec<u8>)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub split_offsets: Vec<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub equality_ids: Vec<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub referenced_data_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_offset: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_size_in_bytes: Option<i64>,
}

impl From<&DataFileEntry> for WireDataFileEntry {
    fn from(df: &DataFileEntry) -> Self {
        let mut partition: Vec<(String, Option<WireScalar>)> = df
            .partition
            .iter()
            .map(|(k, v)| (k.clone(), v.as_ref().map(WireScalar::from)))
            .collect();
        partition.sort_by(|a, b| a.0.cmp(&b.0));
        let mut column_sizes: Vec<(i32, i64)> =
            df.column_sizes.iter().map(|(&k, &v)| (k, v)).collect();
        column_sizes.sort_by_key(|(k, _)| *k);
        let mut value_counts: Vec<(i32, i64)> =
            df.value_counts.iter().map(|(&k, &v)| (k, v)).collect();
        value_counts.sort_by_key(|(k, _)| *k);
        let mut null_value_counts: Vec<(i32, i64)> =
            df.null_value_counts.iter().map(|(&k, &v)| (k, v)).collect();
        null_value_counts.sort_by_key(|(k, _)| *k);
        let mut nan_value_counts: Vec<_> =
            df.nan_value_counts.iter().map(|(&k, &v)| (k, v)).collect();
        nan_value_counts.sort_unstable();
        let mut lower_bounds: Vec<(i32, Vec<u8>)> = df
            .lower_bounds
            .iter()
            .map(|(&k, v)| (k, v.clone()))
            .collect();
        lower_bounds.sort_by_key(|(k, _)| *k);
        let mut upper_bounds: Vec<(i32, Vec<u8>)> = df
            .upper_bounds
            .iter()
            .map(|(&k, v)| (k, v.clone()))
            .collect();
        upper_bounds.sort_by_key(|(k, _)| *k);
        Self {
            content: df.content,
            file_path: df.file_path.clone(),
            file_format: df.file_format.clone(),
            partition,
            record_count: df.record_count,
            file_size_in_bytes: df.file_size_in_bytes,
            column_sizes,
            value_counts,
            null_value_counts,
            nan_value_counts,
            lower_bounds,
            upper_bounds,
            split_offsets: df.split_offsets.clone(),
            equality_ids: df.equality_ids.clone(),
            referenced_data_file: df.referenced_data_file.clone(),
            content_offset: df.content_offset,
            content_size_in_bytes: df.content_size_in_bytes,
        }
    }
}

impl WireDataFileEntry {
    pub fn into_entry(self) -> exn::Result<DataFileEntry, IoError> {
        let mut partition = HashMap::with_capacity(self.partition.len());
        for (k, v) in self.partition {
            let decoded = match v {
                Some(ws) => Some(ws.into_ir()?),
                None => None,
            };
            partition.insert(k, decoded);
        }
        Ok(DataFileEntry {
            content: self.content,
            file_path: self.file_path,
            file_format: self.file_format,
            partition,
            record_count: self.record_count,
            file_size_in_bytes: self.file_size_in_bytes,
            column_sizes: self.column_sizes.into_iter().collect(),
            value_counts: self.value_counts.into_iter().collect(),
            null_value_counts: self.null_value_counts.into_iter().collect(),
            nan_value_counts: self.nan_value_counts.into_iter().collect(),
            lower_bounds: self.lower_bounds.into_iter().collect(),
            upper_bounds: self.upper_bounds.into_iter().collect(),
            split_offsets: self.split_offsets,
            equality_ids: self.equality_ids,
            referenced_data_file: self.referenced_data_file,
            content_offset: self.content_offset,
            content_size_in_bytes: self.content_size_in_bytes,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireTrackedFile {
    pub file: WireDataFileEntry,
    pub spec_id: i32,
    pub sequence_number: i64,
    pub legacy_mixed_manifest: bool,
}

impl From<&TrackedFile> for WireTrackedFile {
    fn from(tf: &TrackedFile) -> Self {
        Self {
            file: WireDataFileEntry::from(&tf.file),
            spec_id: tf.spec_id,
            sequence_number: tf.sequence_number,
            legacy_mixed_manifest: tf.legacy_mixed_manifest,
        }
    }
}

impl WireTrackedFile {
    pub fn into_tracked(self) -> exn::Result<TrackedFile, IoError> {
        Ok(TrackedFile {
            file: self.file.into_entry()?,
            spec_id: self.spec_id,
            sequence_number: self.sequence_number,
            legacy_mixed_manifest: self.legacy_mixed_manifest,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcebergStageDataEntry {
    pub tracked: WireTrackedFile,
    pub first_row_id: Option<i64>,
    pub sequence_number: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IcebergStageScan {
    pub table_dir: String,
    pub table_location: String,
    pub format_version: i32,
    pub current_snapshot_id: Option<i64>,
    pub next_row_id: Option<i64>,
    pub ice_fields: Vec<IcebergField>,
    pub all_schemas: Vec<IcebergSchema>,
    #[serde(default)]
    pub name_mapping: Option<Vec<(String, i32)>>,
    pub default_spec_id: i32,
    pub partition_specs: Vec<(i32, PartitionSpec)>,
    pub surviving_data: Vec<IcebergStageDataEntry>,
    pub applicable_pos_deletes: Vec<WireTrackedFile>,
    pub applicable_eq_deletes: Vec<WireTrackedFile>,
    #[serde(default)]
    pub pre_pruned_files: usize,
    #[serde(default)]
    pub file_counts_incomplete: bool,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum WireTextFormat {
    Csv,
    Tsv,
    Jsonl,
}

impl From<TextFormat> for WireTextFormat {
    fn from(f: TextFormat) -> Self {
        match f {
            TextFormat::Csv => Self::Csv,
            TextFormat::Tsv => Self::Tsv,
            TextFormat::Jsonl => Self::Jsonl,
        }
    }
}

impl From<WireTextFormat> for TextFormat {
    fn from(f: WireTextFormat) -> Self {
        match f {
            WireTextFormat::Csv => Self::Csv,
            WireTextFormat::Tsv => Self::Tsv,
            WireTextFormat::Jsonl => Self::Jsonl,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TextStageFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub json_document: Option<bool>,
    #[serde(default)]
    pub compression: Option<crate::TextCompression>,
    pub key: String,
    pub file_len: Option<u64>,
    pub csv_stripes: Option<Vec<(u64, u64)>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub csv_stripe_start_lines: Option<Vec<usize>>,
    pub hive_values: Vec<WireScalar>,
    /// Path values of physical columns, by column index.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub physical_hive_values: Vec<(usize, WireScalar)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TextStageScan {
    #[serde(default)]
    pub hidden_virtual_cols: usize,
    #[serde(default)]
    pub options: crate::TextScanOptions,
    pub format: WireTextFormat,
    pub physical_schema: WireSchema,
    pub hive_fields: Vec<WireField>,
    pub stripe_bytes: u64,
    pub files: Vec<TextStageFile>,
    #[serde(default)]
    pub pre_pruned_files: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum IoStageScanPayload {
    Parquet(ParquetStageScan),
    Iceberg(IcebergStageScan),
    Text(TextStageScan),
    Goose(crate::goose_db::GooseStageScan),
    Range(crate::range_source::RangeStageScan),
    // Custom driver descriptors use dedicated bounded binary tags only.
    #[serde(skip)]
    Custom(CustomStageScan),
}
