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

//! Lakehouse stage-scan wire types (`Iceberg`, `.goose`) and unified stage-source decoder
//! wrapping [`goose_io::stage_scan`].

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use goose_io::HttpUrlPolicy;
use goose_io::IoError;
use goose_io::ParquetTableSource;
use goose_io::RangeTableSource;
use goose_io::TextTableSource;
use goose_io::credentials::StorageCredentials;
pub use goose_io::stage_scan::CUSTOM_STAGE_SCAN;
pub use goose_io::stage_scan::IoStageScanPayload;
pub use goose_io::stage_scan::ParquetStageFile;
pub use goose_io::stage_scan::ParquetStageScan;
pub use goose_io::stage_scan::RawStageJson;
pub use goose_io::stage_scan::SAMPLE_STAGE_SCAN;
pub use goose_io::stage_scan::STAGE_HEADER_LEN;
pub use goose_io::stage_scan::STAGE_SCAN_FORMAT_VERSION;
pub use goose_io::stage_scan::TextStageFile;
pub use goose_io::stage_scan::TextStageScan;
pub use goose_io::stage_scan::WireField;
pub use goose_io::stage_scan::WireScalar;
pub use goose_io::stage_scan::WireSchema;
pub use goose_io::stage_scan::WireTextFormat;
pub use goose_io::stage_scan::custom;
pub use goose_io::stage_scan::decode_io_stage_scan;
pub use goose_io::stage_scan::encode_custom_stage_source;
pub use goose_io::stage_scan::encode_custom_stage_source_with_options;
pub use goose_io::stage_scan::encode_io_stage_scan;
use goose_ir::Schema;
use goose_vector::TableSource;
use goose_vector::WireGrantEntry;
use serde::Deserialize;
use serde::Serialize;

use crate::FormatRegistry;
use crate::FormatStageContext;
use crate::GooseTableSource;
use crate::IcebergTableSource;
use crate::LakehouseGlobalContext;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::reader::TrackedFile;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireDataFileEntry {
    pub content: i32,
    pub file_path: String,
    pub file_format: String,
    pub partition: Vec<(String, Option<WireScalar>)>,
    pub record_count: i64,
    pub file_size_in_bytes: i64,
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

pub fn encode_iceberg_stage_scan(
    scan: &IcebergStageScan,
    footer_blobs: &[Bytes],
    http_policy: HttpUrlPolicy,
) -> exn::Result<Vec<u8>, IoError> {
    let raw = RawStageJson::from_serialize(scan)?;
    encode_io_stage_scan(&IoStageScanPayload::Iceberg(raw), footer_blobs, http_policy)
}

pub fn decode_iceberg_stage_scan(raw: &RawStageJson) -> exn::Result<IcebergStageScan, IoError> {
    raw.deserialize()
}

pub fn encode_goose_stage_scan(
    scan: &crate::goose_db::GooseStageScan,
    footer_blobs: &[Bytes],
    http_policy: HttpUrlPolicy,
) -> exn::Result<Vec<u8>, IoError> {
    let raw = RawStageJson::from_serialize(scan)?;
    encode_io_stage_scan(&IoStageScanPayload::Goose(raw), footer_blobs, http_policy)
}

#[cfg(feature = "test-utils")]
pub fn decode_stage_source(
    name: &str,
    schema: &Schema,
    payload: &[u8],
    credentials: Vec<WireGrantEntry>,
) -> exn::Result<Arc<dyn TableSource>, IoError> {
    let host = goose_io::object_store::ambient_host();
    let lh = LakehouseGlobalContext::of(&host);
    decode_stage_source_with_registry(
        &lh,
        name,
        schema,
        payload,
        credentials,
        None,
        &StorageCredentials::default(),
    )
}

pub(crate) fn decode_stage_source_with_registry(
    lh: &LakehouseGlobalContext,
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
    if http == HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback {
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
            let src = RangeTableSource::from_stage(name, scan)?;
            Ok(Arc::new(src))
        }
        IoStageScanPayload::Goose(raw) => {
            let scan: crate::goose_db::GooseStageScan = raw.deserialize()?;
            let src = GooseTableSource::from_stage(name, schema, scan, creds)?;
            Ok(Arc::new(src))
        }
        IoStageScanPayload::Parquet(scan) => Ok(ParquetTableSource::from_stage_scan(
            name,
            scan,
            &footer_blobs,
            creds,
        )?),
        IoStageScanPayload::Iceberg(raw) => {
            let scan: IcebergStageScan = raw.deserialize()?;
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
                .or_else(|| lh.format_registry().get(&scan.driver))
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
