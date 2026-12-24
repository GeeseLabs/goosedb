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

//! Compact, self-contained, pre-pruned stage scan descriptors for shipping `Parquet`, `Iceberg`,
//! text, and custom scan splits directly inside `WireMessage::RunStage*` / `RunSinkStage*`
//! so workers execute with zero catalog state, zero manifest reads, and zero REST catalog calls.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::TableSource;
use goose_vector::WireGrantEntry;
use serde::Deserialize;
use serde::Serialize;

use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::format_spi::FormatRegistry;
use crate::format_spi::FormatStageContext;
use crate::iceberg::IcebergTableSource;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::reader::TrackedFile;
use crate::parquet_reader::ParquetTableSource;
use crate::text_source::TextFormat;
use crate::text_source::TextTableSource;

pub(crate) mod custom {
    use std::collections::BTreeMap;

    use bytes::Bytes;

    use super::CUSTOM_STAGE_SCAN;
    use super::STAGE_HEADER_LEN;
    use super::stage_scan_header;
    use crate::HttpUrlPolicy;
    use crate::error::IoError;
    use crate::format_spi::validate_driver_name;

    const MAX_CUSTOM_DRIVER_NAME_LEN: usize = 64;
    pub const MAX_CUSTOM_LOCATION_LEN: usize = 16 * 1024;
    pub const MAX_CUSTOM_OPTIONS: usize = 128;
    pub const MAX_CUSTOM_STAGE_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;
    pub const MAX_CUSTOM_STAGE_BLOBS: usize = 1024;
    const MAX_CUSTOM_STAGE_WIRE_BYTES: usize = 32 * 1024 * 1024;

    #[derive(Debug, Clone)]
    pub struct CustomStageScan {
        pub driver: String,
        pub location: Option<String>,
        pub options: BTreeMap<String, String>,
        pub payload: Bytes,
    }

    /// Encodes a custom source for distributed execution without options or companion blobs.
    pub fn encode_custom_stage_source(
        driver: &str,
        location: Option<&str>,
        payload: &[u8],
        http: HttpUrlPolicy,
    ) -> exn::Result<Vec<u8>, IoError> {
        encode_custom_stage_source_with_options(
            driver,
            location,
            &BTreeMap::new(),
            payload,
            &[],
            http,
        )
    }

    /// Encodes a custom source, its options, and companion blobs for distributed execution.
    ///
    /// The decoder validates all framing before a driver receives the descriptor. Drivers own
    /// validation of their opaque payload and blobs. Keep credentials in the worker grant channel.
    pub fn encode_custom_stage_source_with_options(
        driver: &str,
        location: Option<&str>,
        options: &BTreeMap<String, String>,
        payload: &[u8],
        blobs: &[Bytes],
        http: HttpUrlPolicy,
    ) -> exn::Result<Vec<u8>, IoError> {
        validate_driver_name(driver)?;
        if location.is_some_and(str::is_empty) {
            exn::bail!(IoError::invalid_sql(
                "Custom stage scan location cannot be empty when specified"
            ));
        }
        let location = location.unwrap_or_default();
        if location.len() > MAX_CUSTOM_LOCATION_LEN
            || options.len() > MAX_CUSTOM_OPTIONS
            || payload.len() > MAX_CUSTOM_STAGE_PAYLOAD_BYTES
            || blobs.len() > MAX_CUSTOM_STAGE_BLOBS
        {
            exn::bail!(IoError::overflow(
                "Custom stage scan field exceeds its wire limit"
            ));
        }
        // Five u32s delimit the three variable fields and the two lists. Every option
        // adds two u32s, and every blob adds one.
        let fixed_size = STAGE_HEADER_LEN + 5 * 4 + options.len() * 8 + blobs.len() * 4;
        let wire_size = [driver.len(), location.len(), payload.len()]
            .into_iter()
            .chain(options.iter().flat_map(|(k, v)| [k.len(), v.len()]))
            .chain(blobs.iter().map(Bytes::len))
            .try_fold(fixed_size, |size, len| {
                size.checked_add(len)
                    .filter(|&end| end <= MAX_CUSTOM_STAGE_WIRE_BYTES)
            })
            .ok_or_else(|| {
                IoError::overflow("Custom stage scan exceeds its cumulative wire limit")
            })?;

        let mut out = Vec::with_capacity(wire_size);
        out.extend_from_slice(&stage_scan_header(CUSTOM_STAGE_SCAN, http));
        put_bytes(&mut out, driver.as_bytes());
        put_bytes(&mut out, location.as_bytes());
        put_len(&mut out, options.len());
        for (key, value) in options {
            put_bytes(&mut out, key.as_bytes());
            put_bytes(&mut out, value.as_bytes());
        }
        put_bytes(&mut out, payload);
        put_len(&mut out, blobs.len());
        for blob in blobs {
            put_bytes(&mut out, blob);
        }
        Ok(out)
    }

    // Every caller has already limited the full descriptor to 32 MiB.
    pub fn put_len(out: &mut Vec<u8>, len: usize) {
        out.extend_from_slice(&(len as u32).to_le_bytes());
    }

    pub fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
        put_len(out, bytes.len());
        out.extend_from_slice(bytes);
    }

    pub fn decode_custom_stage_scan(
        bytes: &[u8],
    ) -> exn::Result<(CustomStageScan, Vec<Bytes>), IoError> {
        if bytes.len() > MAX_CUSTOM_STAGE_WIRE_BYTES - STAGE_HEADER_LEN {
            exn::bail!(IoError::data_corruption(
                "Custom stage scan exceeds its cumulative wire limit"
            ));
        }
        let mut input = CustomWireInput(bytes);
        let driver = input.text(MAX_CUSTOM_DRIVER_NAME_LEN)?;
        validate_driver_name(driver)
            .map_err(|_| IoError::data_corruption("Invalid custom stage driver name"))?;
        let location = input.text(MAX_CUSTOM_LOCATION_LEN)?;
        let option_count = input.count(MAX_CUSTOM_OPTIONS, 8)?;
        let mut options = BTreeMap::new();
        for _ in 0..option_count {
            let key = input.text(MAX_CUSTOM_STAGE_WIRE_BYTES)?;
            let value = input.text(MAX_CUSTOM_STAGE_WIRE_BYTES)?;
            if options.insert(key.to_owned(), value.to_owned()).is_some() {
                exn::bail!(IoError::data_corruption("Duplicate custom stage option"));
            }
        }
        let payload = input.bytes(MAX_CUSTOM_STAGE_PAYLOAD_BYTES)?;
        let blob_count = input.count(MAX_CUSTOM_STAGE_BLOBS, 4)?;
        let mut blobs = Vec::with_capacity(blob_count);
        for _ in 0..blob_count {
            blobs.push(Bytes::copy_from_slice(
                input.bytes(MAX_CUSTOM_STAGE_WIRE_BYTES)?,
            ));
        }
        if !input.0.is_empty() {
            exn::bail!(IoError::data_corruption(
                "Trailing bytes in custom stage scan"
            ));
        }
        Ok((
            CustomStageScan {
                driver: driver.to_owned(),
                location: (!location.is_empty()).then(|| location.to_owned()),
                options,
                payload: Bytes::copy_from_slice(payload),
            },
            blobs,
        ))
    }

    struct CustomWireInput<'a>(&'a [u8]);

    impl<'a> CustomWireInput<'a> {
        fn take(&mut self, len: usize) -> exn::Result<&'a [u8], IoError> {
            let (value, remaining) = self
                .0
                .split_at_checked(len)
                .ok_or_else(|| IoError::data_corruption("Truncated custom stage scan"))?;
            self.0 = remaining;
            Ok(value)
        }

        fn read_len(&mut self) -> exn::Result<usize, IoError> {
            Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()) as usize)
        }

        fn count(&mut self, limit: usize, min_entry_bytes: usize) -> exn::Result<usize, IoError> {
            let count = self.read_len()?;
            if count > limit || count > self.0.len() / min_entry_bytes {
                exn::bail!(IoError::data_corruption(
                    "Invalid custom stage scan entry count"
                ));
            }
            Ok(count)
        }

        fn bytes(&mut self, limit: usize) -> exn::Result<&'a [u8], IoError> {
            let len = self.read_len()?;
            if len > limit {
                exn::bail!(IoError::data_corruption(
                    "Custom stage scan field exceeds its wire limit"
                ));
            }
            self.take(len)
        }

        fn text(&mut self, limit: usize) -> exn::Result<&'a str, IoError> {
            std::str::from_utf8(self.bytes(limit)?).map_err(|_| {
                exn::Exn::new(IoError::data_corruption(
                    "Invalid UTF-8 in custom stage scan",
                ))
            })
        }
    }
}

use custom::CustomStageScan;
use custom::decode_custom_stage_scan;
pub use custom::encode_custom_stage_source;
pub use custom::encode_custom_stage_source_with_options;

const STAGE_SCAN_FORMAT_VERSION: u8 = 1;
const BUILTIN_STAGE_SCAN: u8 = 0;
pub(crate) const CUSTOM_STAGE_SCAN: u8 = 1;
const SAMPLE_STAGE_SCAN: u8 = goose_sample::SAMPLE_STAGE_SCAN_KIND;
pub(crate) const STAGE_HEADER_LEN: usize = 3;

fn stage_scan_header(kind: u8, http: crate::HttpUrlPolicy) -> [u8; STAGE_HEADER_LEN] {
    let policy = match http {
        crate::HttpUrlPolicy::BlockMetadataAndLinkLocal => 0,
        crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback => 1,
    };
    [STAGE_SCAN_FORMAT_VERSION, kind, policy]
}

pub(crate) mod test_internal {
    use super::*;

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
}
pub(crate) use test_internal::*;

pub(crate) fn without_hidden_virtual(
    schema: &Schema,
    virtual_cols: usize,
    hidden_cols: usize,
) -> exn::Result<Option<Schema>, IoError> {
    if hidden_cols > virtual_cols || hidden_cols > schema.len() {
        exn::bail!(IoError::data_corruption(
            "Invalid hidden column count in scan descriptor"
        ));
    }
    Ok(
        (hidden_cols > 0)
            .then(|| Schema::new(schema.fields[..schema.len() - hidden_cols].to_vec())),
    )
}

pub(crate) fn encode_io_stage_scan(
    payload: &IoStageScanPayload,
    footer_blobs: &[Bytes],
    http_policy: crate::HttpUrlPolicy,
) -> exn::Result<Vec<u8>, IoError> {
    let json = serde_json::to_vec(payload).map_err(|e| {
        exn::Exn::new(IoError::internal(format!(
            "Failed to serialize stage scan descriptor: {e}"
        )))
    })?;
    let extra: usize = footer_blobs.iter().map(|b| 4 + b.len()).sum();
    let mut out = Vec::with_capacity(STAGE_HEADER_LEN + 4 + json.len() + 4 + extra);
    out.extend_from_slice(&stage_scan_header(BUILTIN_STAGE_SCAN, http_policy));
    let json_len = u32::try_from(json.len())
        .map_err(|_| IoError::overflow("Stage scan JSON exceeds 4 GiB wire limit"))?;
    out.extend_from_slice(&json_len.to_le_bytes());
    out.extend_from_slice(&json);
    let blob_count = u32::try_from(footer_blobs.len())
        .map_err(|_| IoError::overflow("Stage scan footer blob count exceeds wire limit"))?;
    out.extend_from_slice(&blob_count.to_le_bytes());
    for blob in footer_blobs {
        let blen = u32::try_from(blob.len())
            .map_err(|_| IoError::overflow("Parquet footer blob exceeds wire limit"))?;
        out.extend_from_slice(&blen.to_le_bytes());
        out.extend_from_slice(blob);
    }
    Ok(out)
}

pub(crate) fn decode_io_stage_scan(
    bytes: &[u8],
) -> exn::Result<(IoStageScanPayload, Vec<Bytes>, crate::HttpUrlPolicy), IoError> {
    let Some((&[version, kind, policy], bytes)) = bytes.split_first_chunk::<STAGE_HEADER_LEN>()
    else {
        exn::bail!(IoError::data_corruption("Truncated stage scan header"));
    };
    if version != STAGE_SCAN_FORMAT_VERSION {
        exn::bail!(IoError::data_corruption(format!(
            "Unsupported stage scan format version {version}"
        )));
    }
    let http_policy = match policy {
        0 => crate::HttpUrlPolicy::BlockMetadataAndLinkLocal,
        1 => crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback,
        _ => exn::bail!(IoError::data_corruption("Invalid stage scan HTTP policy")),
    };
    match kind {
        CUSTOM_STAGE_SCAN => {
            let (scan, blobs) = decode_custom_stage_scan(bytes)?;
            return Ok((IoStageScanPayload::Custom(scan), blobs, http_policy));
        }
        BUILTIN_STAGE_SCAN => {}
        _ => exn::bail!(IoError::data_corruption("Invalid stage scan kind")),
    }
    if bytes.len() < 8 {
        exn::bail!(IoError::data_corruption("Truncated stage scan payload"));
    }
    let json_len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let json_end = 4usize
        .checked_add(json_len)
        .filter(|&end| end + 4 <= bytes.len())
        .ok_or_else(|| IoError::data_corruption("Truncated stage scan JSON payload"))?;
    let payload: IoStageScanPayload = serde_json::from_slice(&bytes[4..json_end]).map_err(|e| {
        exn::Exn::new(IoError::data_corruption(format!(
            "Invalid stage scan JSON payload: {e}"
        )))
    })?;
    let blob_count = u32::from_le_bytes(bytes[json_end..json_end + 4].try_into().unwrap()) as usize;
    let mut pos = json_end + 4;
    if blob_count > (bytes.len() - pos) / 4 {
        exn::bail!(IoError::data_corruption("Invalid stage scan footer count"));
    }
    let mut blobs = Vec::with_capacity(blob_count);
    for _ in 0..blob_count {
        if pos + 4 > bytes.len() {
            exn::bail!(IoError::data_corruption(
                "Truncated stage scan footer length"
            ));
        }
        let blen = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;
        let end = pos
            .checked_add(blen)
            .filter(|&e| e <= bytes.len())
            .ok_or_else(|| IoError::data_corruption("Truncated stage scan footer bytes"))?;
        blobs.push(Bytes::copy_from_slice(&bytes[pos..end]));
        pos = end;
    }
    Ok((payload, blobs, http_policy))
}

/// Decodes a self-contained `goose-io` stage scan payload into a live worker [`TableSource`]
/// without reading any catalog state, Iceberg metadata/manifests, or remote REST endpoints.
pub fn decode_stage_source(
    name: &str,
    schema: &Schema,
    payload: &[u8],
    credentials: Vec<WireGrantEntry>,
) -> exn::Result<Arc<dyn TableSource>, IoError> {
    decode_stage_source_with_registry(
        name,
        schema,
        payload,
        credentials,
        None,
        &StorageCredentials::default(),
    )
}

pub(crate) fn decode_stage_source_with_registry(
    name: &str,
    schema: &Schema,
    payload: &[u8],
    credentials: Vec<WireGrantEntry>,
    registry: Option<&FormatRegistry>,
    provider_credentials: &StorageCredentials,
) -> exn::Result<Arc<dyn TableSource>, IoError> {
    if let Some((&[version, kind, _policy], body)) = payload.split_first_chunk::<STAGE_HEADER_LEN>()
        && version == STAGE_SCAN_FORMAT_VERSION
        && kind == SAMPLE_STAGE_SCAN
    {
        return goose_sample::decode_stage_source_body(name, body);
    }
    let (decoded, footer_blobs, http) = decode_io_stage_scan(payload)?;
    let is_custom = matches!(decoded, IoStageScanPayload::Custom(_));
    let mut policy = provider_credentials.location_policy().clone();
    if http == crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback {
        policy.http = http;
    }
    let creds = if is_custom && credentials.is_empty() {
        provider_credentials.clone()
    } else {
        StorageCredentials::from_wire_entries(credentials)?
    };
    let creds = creds.with_location_policy(policy);
    match decoded {
        IoStageScanPayload::Range(scan) => {
            let src = crate::RangeTableSource::from_stage(name, scan)?;
            Ok(Arc::new(src))
        }
        IoStageScanPayload::Goose(scan) => {
            let src = crate::GooseTableSource::from_stage(name, schema, scan, creds)?;
            Ok(Arc::new(src))
        }
        IoStageScanPayload::Parquet(scan) => Ok(ParquetTableSource::from_stage_scan(
            name,
            scan,
            &footer_blobs,
            creds,
        )?),
        IoStageScanPayload::Iceberg(scan) => {
            let src = IcebergTableSource::from_stage_scan(name, schema.clone(), scan, creds)?;
            Ok(Arc::new(src))
        }
        IoStageScanPayload::Text(scan) => {
            let src = TextTableSource::from_stage_scan(name, scan, creds)?;
            Ok(Arc::new(src))
        }
        IoStageScanPayload::Custom(scan) => {
            if let Some(location) = scan.location.as_deref() {
                creds.location_policy().check_read_path(location)?;
            }
            let driver = registry
                .and_then(|registry| registry.get(&scan.driver))
                .or_else(|| {
                    crate::IoGlobalContext::current()
                        .format_registry()
                        .get(&scan.driver)
                })
                .ok_or_else(|| {
                    IoError::invalid_sql(format!("Unknown custom stage format {}", scan.driver))
                })?;
            let context = FormatStageContext::new(
                name,
                schema,
                scan.location.as_deref(),
                &scan.options,
                &footer_blobs,
                &creds,
            );
            driver.decode_stage_source(&scan.payload, &context)
        }
    }
}
