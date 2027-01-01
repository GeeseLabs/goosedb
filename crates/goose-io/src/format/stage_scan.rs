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

use std::sync::Arc;

use bytes::Bytes;
use goose_ir::Schema;
use goose_vector::TableSource;
use goose_vector::WireGrantEntry;

use crate::GooseTableSource;
use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::parquet_reader::ParquetTableSource;
use crate::text_source::TextTableSource;

pub mod custom;
pub mod test_internal;

use custom::decode_custom_stage_scan;
pub use custom::encode_custom_stage_source;
pub use custom::encode_custom_stage_source_with_options;

pub const STAGE_SCAN_FORMAT_VERSION: u8 = 1;
const STAGE_SCAN_FORMAT_VERSION_V2: u8 = 2;
const BUILTIN_STAGE_SCAN: u8 = 0;
pub const CUSTOM_STAGE_SCAN: u8 = 1;
pub const SAMPLE_STAGE_SCAN: u8 = goose_sample::SAMPLE_STAGE_SCAN_KIND;
pub const ICEBERG_STAGE_SCAN: u8 = 3;
pub const STAGE_HEADER_LEN: usize = 3;

fn stage_scan_header(kind: u8, http: crate::HttpUrlPolicy) -> [u8; STAGE_HEADER_LEN] {
    stage_scan_header_with_version(STAGE_SCAN_FORMAT_VERSION, kind, http)
}

fn stage_scan_header_with_version(
    version: u8,
    kind: u8,
    http: crate::HttpUrlPolicy,
) -> [u8; STAGE_HEADER_LEN] {
    let policy = match http {
        crate::HttpUrlPolicy::BlockMetadataAndLinkLocal => 0,
        crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback => 1,
    };
    [version, kind, policy]
}

pub use test_internal::IoStageScanPayload;
pub use test_internal::ParquetStageFile;
pub use test_internal::ParquetStageScan;
pub use test_internal::TextStageFile;
pub use test_internal::TextStageScan;
pub use test_internal::WireField;
pub use test_internal::WireScalar;
pub use test_internal::WireSchema;
pub use test_internal::WireTextFormat;

pub fn without_hidden_virtual(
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

pub fn encode_framed_json_stage_scan<T: serde::Serialize>(
    kind: u8,
    version: u8,
    payload: &T,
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
    out.extend_from_slice(&stage_scan_header_with_version(version, kind, http_policy));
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

pub fn decode_framed_json_stage_scan<T: serde::de::DeserializeOwned>(
    expected_kind: u8,
    bytes: &[u8],
) -> exn::Result<(T, Vec<Bytes>, crate::HttpUrlPolicy), IoError> {
    let Some((&[version, kind, policy], body)) = bytes.split_first_chunk::<STAGE_HEADER_LEN>()
    else {
        exn::bail!(IoError::data_corruption("Truncated stage scan header"));
    };
    let supported = version == STAGE_SCAN_FORMAT_VERSION
        || (version == STAGE_SCAN_FORMAT_VERSION_V2 && kind == BUILTIN_STAGE_SCAN);
    if !supported {
        exn::bail!(IoError::data_corruption(format!(
            "Unsupported stage scan format version {version}"
        )));
    }
    if kind != expected_kind {
        exn::bail!(IoError::data_corruption("Invalid stage scan kind"));
    }
    let http_policy = match policy {
        0 => crate::HttpUrlPolicy::BlockMetadataAndLinkLocal,
        1 => crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback,
        _ => exn::bail!(IoError::data_corruption("Invalid stage scan HTTP policy")),
    };
    decode_json_and_blobs(body, http_policy)
}

fn decode_json_and_blobs<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
    http_policy: crate::HttpUrlPolicy,
) -> exn::Result<(T, Vec<Bytes>, crate::HttpUrlPolicy), IoError> {
    if bytes.len() < 8 {
        exn::bail!(IoError::data_corruption("Truncated stage scan payload"));
    }
    let json_len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let json_end = 4usize
        .checked_add(json_len)
        .filter(|&end| end + 4 <= bytes.len())
        .ok_or_else(|| IoError::data_corruption("Truncated stage scan JSON payload"))?;
    let payload: T = serde_json::from_slice(&bytes[4..json_end]).map_err(|e| {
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

pub fn encode_io_stage_scan(
    payload: &IoStageScanPayload,
    footer_blobs: &[Bytes],
    http_policy: crate::HttpUrlPolicy,
) -> exn::Result<Vec<u8>, IoError> {
    let version = match payload {
        IoStageScanPayload::Text(scan)
            if scan
                .files
                .iter()
                .any(|file| !file.physical_hive_values.is_empty()) =>
        {
            STAGE_SCAN_FORMAT_VERSION_V2
        }
        _ => STAGE_SCAN_FORMAT_VERSION,
    };
    encode_framed_json_stage_scan(
        BUILTIN_STAGE_SCAN,
        version,
        payload,
        footer_blobs,
        http_policy,
    )
}

pub fn decode_io_stage_scan(
    bytes: &[u8],
) -> exn::Result<(IoStageScanPayload, Vec<Bytes>, crate::HttpUrlPolicy), IoError> {
    let Some((&[version, kind, policy], bytes)) = bytes.split_first_chunk::<STAGE_HEADER_LEN>()
    else {
        exn::bail!(IoError::data_corruption("Truncated stage scan header"));
    };
    let supported = version == STAGE_SCAN_FORMAT_VERSION
        || (version == STAGE_SCAN_FORMAT_VERSION_V2 && kind == BUILTIN_STAGE_SCAN);
    if !supported {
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
    decode_json_and_blobs(bytes, http_policy)
}

/// Decodes a core `goose-io` stage scan payload (`Range`, `Goose`, `Parquet`, `Text`, `Sample`).
/// Upper-layer payloads (`Iceberg`, `Custom`) are decoded by `goose-lakehouse`.
pub fn decode_core_stage_source(
    name: &str,
    schema: &Schema,
    payload: &[u8],
    credentials: Vec<WireGrantEntry>,
    provider_credentials: &StorageCredentials,
) -> exn::Result<Arc<dyn TableSource>, IoError> {
    if let Some((&[version, kind, _policy], body)) = payload.split_first_chunk::<STAGE_HEADER_LEN>()
        && version == STAGE_SCAN_FORMAT_VERSION
        && kind == SAMPLE_STAGE_SCAN
    {
        return goose_sample::decode_stage_source_body(name, body);
    }
    let (decoded, footer_blobs, http) = decode_io_stage_scan(payload)?;
    let mut policy = provider_credentials.location_policy().clone();
    if http == crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback {
        policy.http = http;
    }
    let creds = StorageCredentials::from_wire_entries(credentials)?.with_location_policy(policy);
    match decoded {
        IoStageScanPayload::Range(scan) => {
            let src = crate::RangeTableSource::from_stage(name, scan)?;
            Ok(Arc::new(src))
        }
        IoStageScanPayload::Goose(scan) => {
            let src = GooseTableSource::from_stage(name, schema, scan, creds)?;
            Ok(Arc::new(src))
        }
        IoStageScanPayload::Parquet(scan) => Ok(ParquetTableSource::from_stage_scan(
            name,
            scan,
            &footer_blobs,
            creds,
        )?),
        IoStageScanPayload::Text(scan) => {
            let src = TextTableSource::from_stage_scan(name, scan, creds)?;
            Ok(Arc::new(src))
        }
        IoStageScanPayload::Custom(_) => {
            exn::bail!(IoError::internal(
                "Custom stage scan requires goose-lakehouse decoder"
            ))
        }
    }
}
