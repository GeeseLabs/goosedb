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

//! Custom format driver stage-scan wire encoding and decoding.

use std::collections::BTreeMap;

use bytes::Bytes;

use crate::HttpUrlPolicy;
use crate::IoError;
use crate::stage_scan::CUSTOM_STAGE_SCAN;
use crate::stage_scan::STAGE_HEADER_LEN;
use crate::stage_scan::stage_scan_header;

pub fn validate_driver_name(name: &str) -> exn::Result<(), IoError> {
    if !goose_ir::SinkFormat::from_str_or_custom(name)
        .is_ok_and(|format| format.custom_driver() == Some(name))
    {
        exn::bail!(IoError::invalid_sql(
            "Invalid or reserved format driver name"
        ));
    }
    Ok(())
}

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
    encode_custom_stage_source_with_options(driver, location, &BTreeMap::new(), payload, &[], http)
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
        .ok_or_else(|| IoError::overflow("Custom stage scan exceeds its cumulative wire limit"))?;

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
