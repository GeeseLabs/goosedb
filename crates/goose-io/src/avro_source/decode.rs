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

//! Apache Avro OCF header/block decompression and record-to-scalar/JSON decoding.

use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Read;

use bytes::Bytes;
use goose_ir::DataType;
use goose_ir::ScalarValue;

use crate::CachedObjectReader;
use crate::IoError;
use crate::avro_source::AVRO_MAGIC;
use crate::avro_source::MAX_DECOMPRESSED_BLOCK_BYTES;
use crate::avro_source::MAX_EXPANDED_SCHEMA_NODES;
use crate::avro_source::MAX_JSON_ZERO_WIDTH_ITEMS_PER_BLOCK;
use crate::avro_source::SYNC_MARKER_LEN;
use crate::avro_source::schema::AvroCodec;
use crate::avro_source::schema::AvroFileHeader;
use crate::avro_source::schema::AvroType;
use crate::avro_source::schema::ByteCursor;
use crate::avro_source::schema::parse_avro_schema;

pub(crate) struct RangeCursor<'a> {
    pub(crate) reader: &'a CachedObjectReader,
    pub(crate) pos: u64,
    pub(crate) end: u64,
    pub(crate) prefetch: usize,
    pub(crate) base: u64,
    pub(crate) buf: Bytes,
}

impl<'a> RangeCursor<'a> {
    pub(crate) fn new(reader: &'a CachedObjectReader, pos: u64, end: u64, prefetch: usize) -> Self {
        Self {
            reader,
            pos,
            end,
            prefetch,
            base: pos,
            buf: Bytes::new(),
        }
    }

    pub(crate) fn remaining(&self) -> u64 {
        self.end - self.pos
    }

    pub(crate) fn skip(&mut self, len: usize) -> exn::Result<(), IoError> {
        if len as u64 > self.remaining() {
            exn::bail!(IoError::data_corruption("Unexpected end of Avro input"));
        }
        self.pos += len as u64;
        Ok(())
    }

    pub(crate) fn peek(&mut self, len: usize) -> exn::Result<Bytes, IoError> {
        if len as u64 > self.remaining() {
            exn::bail!(IoError::data_corruption("Unexpected end of Avro input"));
        }
        if self.pos + len as u64 > self.base + self.buf.len() as u64 {
            let request = self.remaining().min(self.prefetch.max(len) as u64) as usize;
            self.buf = self.reader.read_range_sync(self.pos, request)?;
            self.base = self.pos;
        }
        let start = (self.pos - self.base) as usize;
        Ok(self.buf.slice(start..start + len))
    }

    pub(crate) fn read_exact(&mut self, len: usize) -> exn::Result<Bytes, IoError> {
        let bytes = self.peek(len)?;
        self.pos += len as u64;
        Ok(bytes)
    }

    pub(crate) fn read_long(&mut self) -> exn::Result<i64, IoError> {
        let data = self.peek(self.remaining().min(10) as usize)?;
        let mut cur = ByteCursor::new(&data);
        let value = cur.read_long()?;
        self.pos += cur.pos as u64;
        Ok(value)
    }

    pub(crate) fn read_len(&mut self) -> exn::Result<usize, IoError> {
        let n = self.read_long()?;
        usize::try_from(n).map_err(|_| {
            IoError::data_corruption(format!("Negative or oversized Avro length: {n}")).into()
        })
    }

    pub(crate) fn block_header(&mut self) -> exn::Result<(u64, usize), IoError> {
        let count = self.read_long()?;
        if count < 0 {
            exn::bail!(IoError::data_corruption(format!(
                "Negative Avro block record count: {count}"
            )));
        }
        let len = self.read_len()?;
        if len > MAX_DECOMPRESSED_BLOCK_BYTES {
            exn::bail!(IoError::data_corruption(
                "Avro block exceeds maximum encoded size"
            ));
        }
        Ok((count as u64, len))
    }
}

pub(crate) fn parse_ocf_header(cur: &mut RangeCursor<'_>) -> exn::Result<AvroFileHeader, IoError> {
    let magic = cur.read_exact(4)?;
    if magic.as_ref() != AVRO_MAGIC {
        exn::bail!(IoError::data_corruption(
            "Invalid Avro file: missing Obj\\x01 magic header"
        ));
    }
    let mut metadata = HashMap::new();
    loop {
        let count = cur.read_long()?;
        if count == 0 {
            break;
        }
        let entries = if count < 0 {
            let block_bytes = cur.read_long()?;
            if block_bytes < 0 {
                exn::bail!(IoError::data_corruption(format!(
                    "Negative Avro header map block byte size: {block_bytes}"
                )));
            }
            count.unsigned_abs()
        } else {
            count as u64
        };
        if entries > cur.remaining() / 2 {
            exn::bail!(IoError::data_corruption(
                "Avro header metadata entry count exceeds remaining input"
            ));
        }
        for _ in 0..entries {
            let key_len = cur.read_len()?;
            let key_bytes = cur.read_exact(key_len)?;
            let key = std::str::from_utf8(&key_bytes).map_err(|e| {
                IoError::data_corruption(format!("Invalid UTF-8 in Avro string: {e}"))
            })?;
            let val_len = cur.read_len()?;
            if matches!(key, "avro.schema" | "avro.codec") {
                metadata.insert(key.to_owned(), cur.read_exact(val_len)?);
            } else {
                cur.skip(val_len)?;
            }
        }
    }
    let sync_slice = cur.read_exact(SYNC_MARKER_LEN)?;
    let mut sync_marker = [0u8; SYNC_MARKER_LEN];
    sync_marker.copy_from_slice(&sync_slice);

    let schema_bytes = metadata
        .get("avro.schema")
        .ok_or_else(|| IoError::data_corruption("Avro header missing 'avro.schema'"))?;
    let schema_json: serde_json::Value = serde_json::from_slice(schema_bytes)
        .map_err(|e| IoError::data_corruption(format!("Invalid JSON in 'avro.schema': {e}")))?;
    let mut named = HashMap::new();
    let root = parse_avro_schema(&schema_json, None, &mut named, 0)?;
    let mut remaining_nodes = MAX_EXPANDED_SCHEMA_NODES;
    root.check_expansion(0, &mut remaining_nodes)?;
    let AvroType::Record { fields } = root else {
        exn::bail!(IoError::data_corruption(
            "Avro top-level schema must be a record"
        ));
    };

    let codec = match metadata.get("avro.codec").map(Bytes::as_ref) {
        None | Some(b"null") => AvroCodec::Null,
        Some(b"deflate") => AvroCodec::Deflate,
        Some(b"snappy") => AvroCodec::Snappy,
        Some(b"zstandard") => AvroCodec::Zstandard,
        Some(other) => {
            let name = String::from_utf8_lossy(other);
            exn::bail!(IoError::data_corruption(format!(
                "Unsupported Avro codec '{name}'"
            )));
        }
    };

    Ok(AvroFileHeader {
        fields,
        codec,
        sync_marker,
        data_offset: cur.pos,
    })
}

pub(crate) fn decompress_block<'a>(
    codec: &AvroCodec,
    compressed: &'a [u8],
) -> exn::Result<Cow<'a, [u8]>, IoError> {
    match codec {
        AvroCodec::Null => Ok(Cow::Borrowed(compressed)),
        AvroCodec::Deflate => {
            let decoder = flate2::read::DeflateDecoder::new(compressed);
            let mut out = Vec::new();
            decoder
                .take((MAX_DECOMPRESSED_BLOCK_BYTES + 1) as u64)
                .read_to_end(&mut out)
                .map_err(|e| {
                    IoError::data_corruption(format!("Avro deflate decompression failed: {e}"))
                })?;
            if out.len() > MAX_DECOMPRESSED_BLOCK_BYTES {
                exn::bail!(IoError::data_corruption(
                    "Avro deflate block exceeds maximum decoded size"
                ));
            }
            Ok(Cow::Owned(out))
        }
        AvroCodec::Snappy => {
            if compressed.len() < 4 {
                exn::bail!(IoError::data_corruption(
                    "Avro snappy block missing trailing CRC32 checksum"
                ));
            }
            let (payload, crc_bytes) = compressed.split_at(compressed.len() - 4);
            let expected_crc = u32::from_be_bytes(crc_bytes.try_into().unwrap());
            let decoded_len = snap::raw::decompress_len(payload).map_err(|e| {
                IoError::data_corruption(format!("Invalid Avro snappy block header: {e}"))
            })?;
            if decoded_len > MAX_DECOMPRESSED_BLOCK_BYTES {
                exn::bail!(IoError::data_corruption(
                    "Avro snappy block exceeds maximum decoded size"
                ));
            }
            let out = snap::raw::Decoder::new()
                .decompress_vec(payload)
                .map_err(|e| {
                    IoError::data_corruption(format!("Avro snappy decompression failed: {e}"))
                })?;
            let actual_crc = crc32fast::hash(&out);
            if actual_crc != expected_crc {
                exn::bail!(IoError::data_corruption("Avro snappy block CRC32 mismatch"));
            }
            Ok(Cow::Owned(out))
        }
        AvroCodec::Zstandard => {
            let decoder = zstd::stream::read::Decoder::new(compressed).map_err(|e| {
                IoError::data_corruption(format!("Avro zstandard decoder init failed: {e}"))
            })?;
            let mut out = Vec::new();
            decoder
                .take((MAX_DECOMPRESSED_BLOCK_BYTES + 1) as u64)
                .read_to_end(&mut out)
                .map_err(|e| {
                    IoError::data_corruption(format!("Avro zstandard decompression failed: {e}"))
                })?;
            if out.len() > MAX_DECOMPRESSED_BLOCK_BYTES {
                exn::bail!(IoError::data_corruption(
                    "Avro zstandard block exceeds maximum decoded size"
                ));
            }
            Ok(Cow::Owned(out))
        }
    }
}

fn decode_decimal(bytes: &[u8], precision: u8, scale: i8) -> exn::Result<i128, IoError> {
    goose_ir::decimal::from_be_bytes(bytes)
        .and_then(|value| goose_ir::decimal::checked_coefficient(value, precision, scale))
        .map_err(|err| IoError::data_corruption(format!("Invalid Avro decimal: {err}")).into())
}

fn decode_json_value(
    cur: &mut ByteCursor<'_>,
    ty: &AvroType,
    zero_width_budget: &mut usize,
) -> exn::Result<serde_json::Value, IoError> {
    Ok(match ty {
        AvroType::Null => serde_json::Value::Null,
        AvroType::Boolean => serde_json::Value::Bool(cur.read_byte()? != 0),
        AvroType::Int | AvroType::Date => serde_json::Value::Number(cur.read_int()?.into()),
        AvroType::Long | AvroType::TimestampMillis | AvroType::TimestampMicros => {
            serde_json::Value::Number(cur.read_long()?.into())
        }
        AvroType::Float => {
            let bits = u32::from_le_bytes(cur.read_exact(4)?.try_into().unwrap());
            let f = f32::from_bits(bits);
            serde_json::Number::from_f64(f64::from(f))
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null)
        }
        AvroType::Double => {
            let bits = u64::from_le_bytes(cur.read_exact(8)?.try_into().unwrap());
            let f = f64::from_bits(bits);
            serde_json::Number::from_f64(f)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null)
        }
        AvroType::Bytes => {
            let bytes = cur.read_bytes()?;
            serde_json::Value::String(String::from_utf8_lossy(bytes).into_owned())
        }
        AvroType::DecimalBytes { scale, precision } => {
            let bytes = cur.read_bytes()?;
            let unscaled = decode_decimal(bytes, *precision, *scale)?;
            serde_json::Value::String(goose_ir::decimal::format(unscaled, *scale))
        }
        AvroType::Fixed { size } => {
            let bytes = cur.read_exact(*size)?;
            serde_json::Value::String(String::from_utf8_lossy(bytes).into_owned())
        }
        AvroType::DecimalFixed {
            size,
            scale,
            precision,
        } => {
            let bytes = cur.read_exact(*size)?;
            let unscaled = decode_decimal(bytes, *precision, *scale)?;
            serde_json::Value::String(goose_ir::decimal::format(unscaled, *scale))
        }
        AvroType::String => serde_json::Value::String(cur.read_string()?),
        AvroType::Enum { symbols } => {
            let idx = cur.read_len()?;
            let sym = symbols.get(idx).ok_or_else(|| {
                IoError::data_corruption(format!("Avro enum index {idx} out of range"))
            })?;
            serde_json::Value::String(sym.clone())
        }
        AvroType::Array(elem) => {
            let mut items = Vec::new();
            let zero_width_elem = elem.has_zero_byte_encoding();
            loop {
                let count = cur.read_long()?;
                if count == 0 {
                    break;
                }
                let n = if count < 0 {
                    let byte_size = cur.read_long()?;
                    if byte_size < 0 {
                        exn::bail!(IoError::data_corruption(format!(
                            "Negative Avro array block byte size: {byte_size}"
                        )));
                    }
                    count.unsigned_abs()
                } else {
                    count as u64
                };
                if zero_width_elem {
                    let Some(c) = usize::try_from(n).ok().filter(|&c| c <= *zero_width_budget)
                    else {
                        exn::bail!(IoError::data_corruption(format!(
                            "Avro zero-width array elements exceed block budget ({MAX_JSON_ZERO_WIDTH_ITEMS_PER_BLOCK})"
                        )));
                    };
                    *zero_width_budget -= c;
                } else if n > cur.remaining() as u64 {
                    exn::bail!(IoError::data_corruption(
                        "Avro array item count exceeds remaining input bytes"
                    ));
                }
                for _ in 0..n {
                    items.push(decode_json_value(cur, elem, zero_width_budget)?);
                }
            }
            serde_json::Value::Array(items)
        }
        AvroType::Map(val_ty) => {
            let mut map = serde_json::Map::new();
            loop {
                let count = cur.read_long()?;
                if count == 0 {
                    break;
                }
                let n = if count < 0 {
                    let byte_size = cur.read_long()?;
                    if byte_size < 0 {
                        exn::bail!(IoError::data_corruption(format!(
                            "Negative Avro map block byte size: {byte_size}"
                        )));
                    }
                    count.unsigned_abs()
                } else {
                    count as u64
                };
                if n > cur.remaining() as u64 {
                    exn::bail!(IoError::data_corruption(
                        "Avro map entry count exceeds remaining input bytes"
                    ));
                }
                for _ in 0..n {
                    let k = cur.read_string()?;
                    let v = decode_json_value(cur, val_ty, zero_width_budget)?;
                    map.insert(k, v);
                }
            }
            serde_json::Value::Object(map)
        }
        AvroType::Record { fields } => {
            let mut map = serde_json::Map::new();
            for field in fields.iter() {
                let v = decode_json_value(cur, &field.ty, zero_width_budget)?;
                map.insert(field.name.clone(), v);
            }
            serde_json::Value::Object(map)
        }
        AvroType::Union(branches) => {
            let idx = cur.read_len()?;
            let branch = branches.get(idx).ok_or_else(|| {
                IoError::data_corruption(format!("Avro union branch index {idx} out of range"))
            })?;
            decode_json_value(cur, branch, zero_width_budget)?
        }
    })
}

pub(crate) fn decode_scalar(
    cur: &mut ByteCursor<'_>,
    ty: &AvroType,
    target_dt: &DataType,
    zero_width_budget: &mut usize,
) -> exn::Result<ScalarValue, IoError> {
    if let AvroType::Union(branches) = ty
        && branches.len() == 2
        && (matches!(branches[0], AvroType::Null) ^ matches!(branches[1], AvroType::Null))
    {
        let idx = cur.read_len()?;
        let branch = branches.get(idx).ok_or_else(|| {
            IoError::data_corruption(format!("Avro union branch index {idx} out of range"))
        })?;
        if matches!(branch, AvroType::Null) {
            return Ok(ScalarValue::Null(target_dt.clone()));
        }
        return decode_scalar(cur, branch, target_dt, zero_width_budget);
    }

    Ok(match ty {
        AvroType::Null => ScalarValue::Null(target_dt.clone()),
        AvroType::Boolean => ScalarValue::Boolean(cur.read_byte()? != 0),
        AvroType::Int => ScalarValue::Int32(cur.read_int()?),
        AvroType::Date => ScalarValue::Date32(cur.read_int()?),
        AvroType::Long => ScalarValue::Int64(cur.read_long()?),
        AvroType::TimestampMillis => {
            let ms = cur.read_long()?;
            let us = ms.checked_mul(1000).ok_or_else(|| {
                IoError::data_corruption("Avro timestamp-millis overflows microseconds")
            })?;
            ScalarValue::TimestampMicros(us)
        }
        AvroType::TimestampMicros => ScalarValue::TimestampMicros(cur.read_long()?),
        AvroType::Float => {
            let bits = u32::from_le_bytes(cur.read_exact(4)?.try_into().unwrap());
            ScalarValue::Float32(f32::from_bits(bits))
        }
        AvroType::Double => {
            let bits = u64::from_le_bytes(cur.read_exact(8)?.try_into().unwrap());
            ScalarValue::Float64(f64::from_bits(bits))
        }
        AvroType::Bytes => ScalarValue::Binary(cur.read_bytes()?.to_vec()),
        AvroType::DecimalBytes { precision, scale } => {
            let raw = cur.read_bytes()?;
            ScalarValue::Decimal128(decode_decimal(raw, *precision, *scale)?, *precision, *scale)
        }
        AvroType::Fixed { size } => ScalarValue::Binary(cur.read_exact(*size)?.to_vec()),
        AvroType::DecimalFixed {
            size,
            precision,
            scale,
        } => {
            let raw = cur.read_exact(*size)?;
            ScalarValue::Decimal128(decode_decimal(raw, *precision, *scale)?, *precision, *scale)
        }
        AvroType::String => ScalarValue::Utf8(cur.read_string()?),
        AvroType::Enum { symbols } => {
            let idx = cur.read_len()?;
            let sym = symbols.get(idx).ok_or_else(|| {
                IoError::data_corruption(format!("Avro enum index {idx} out of range"))
            })?;
            ScalarValue::Utf8(sym.clone())
        }
        AvroType::Array(_) | AvroType::Map(_) | AvroType::Record { .. } | AvroType::Union(_) => {
            let json = decode_json_value(cur, ty, zero_width_budget)?;
            let raw = serde_json::to_string(&json).map_err(|e| {
                IoError::data_corruption(format!("Failed to serialize Avro complex value: {e}"))
            })?;
            let variant = goose_ir::variant::parse_json(&raw).map_err(|e| {
                IoError::data_corruption(format!("Failed to encode Avro Variant value: {e}"))
            })?;
            ScalarValue::Variant(variant)
        }
    })
}
