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

//! Native Apache Avro Object Container File (OCF) table source.
//!
//! Supports `null`, `deflate`, `snappy`, and `zstandard` codecs, primitive and logical
//! types (`date`, `timestamp-millis`, `timestamp-micros`, `local-timestamp-millis`,
//! `local-timestamp-micros`, `decimal`, `uuid`), nullable unions, and complex types
//! (`record`, `array`, `map`, multi-branch `union`) projected into `Variant`.

use std::any::Any;
use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Read;
use std::sync::Arc;

use bytes::Bytes;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;
use parking_lot::Mutex;

use crate::CachedObjectReader;
use crate::IoError;
use crate::credentials::StorageCredentials;
use crate::glob_hive;
use crate::opendal_store::uri::is_remote_uri;
use crate::table_source::CustomMorsel;
use crate::table_source::IoMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;

const AVRO_MAGIC: &[u8; 4] = b"Obj\x01";
const SYNC_MARKER_LEN: usize = 16;
const MAX_DECOMPRESSED_BLOCK_BYTES: usize = 256 * 1024 * 1024;
const MAX_HEADER_BYTES: u64 = 16 * 1024 * 1024;
const SPLIT_BYTES: u64 = 2 * 1024 * 1024;
const MAX_SCHEMA_DEPTH: usize = 64;
const MAX_EXPANDED_SCHEMA_NODES: usize = 1 << 20;
const MAX_ZERO_WIDTH_RECORDS_PER_BLOCK: u64 = 1_048_576;
const MAX_ZERO_WIDTH_RECORDS_PER_FILE: u64 = 4_194_304;
const MAX_JSON_ZERO_WIDTH_ITEMS_PER_BLOCK: usize = 1_048_576;

#[derive(Debug, Clone)]
enum AvroCodec {
    Null,
    Deflate,
    Snappy,
    Zstandard,
}

#[derive(Debug, Clone)]
enum AvroType {
    Null,
    Boolean,
    Int,
    Date,
    Long,
    TimestampMillis,
    TimestampMicros,
    Float,
    Double,
    Bytes,
    DecimalBytes {
        precision: u8,
        scale: i8,
    },
    Fixed {
        size: usize,
    },
    DecimalFixed {
        size: usize,
        precision: u8,
        scale: i8,
    },
    String,
    Enum {
        symbols: Arc<[String]>,
    },
    Array(Box<AvroType>),
    Map(Box<AvroType>),
    Record {
        fields: Arc<[AvroField]>,
    },
    Union(Vec<AvroType>),
}

#[derive(Debug, Clone)]
struct AvroField {
    name: String,
    ty: AvroType,
}

impl AvroType {
    fn unwrap_nullable(&self) -> (&AvroType, bool) {
        if let Self::Union(branches) = self
            && branches.len() == 2
        {
            if matches!(branches[0], Self::Null) && !matches!(branches[1], Self::Null) {
                return (&branches[1], true);
            }
            if matches!(branches[1], Self::Null) && !matches!(branches[0], Self::Null) {
                return (&branches[0], true);
            }
        }
        (self, matches!(self, Self::Null | Self::Union(_)))
    }

    fn to_goose_type(&self) -> (DataType, bool) {
        let (inner, nullable) = self.unwrap_nullable();
        let dt = match inner {
            Self::Null => DataType::Null,
            Self::Boolean => DataType::Boolean,
            Self::Int => DataType::Int32,
            Self::Date => DataType::Date32,
            Self::Long => DataType::Int64,
            Self::TimestampMillis | Self::TimestampMicros => DataType::TimestampMicros,
            Self::Float => DataType::Float32,
            Self::Double => DataType::Float64,
            Self::Bytes | Self::Fixed { .. } => DataType::Binary,
            Self::DecimalBytes { precision, scale }
            | Self::DecimalFixed {
                precision, scale, ..
            } => DataType::Decimal(*precision, *scale),
            Self::String | Self::Enum { .. } => DataType::Utf8,
            Self::Array(_) | Self::Map(_) | Self::Record { .. } | Self::Union(_) => {
                DataType::Variant
            }
        };
        (dt, nullable)
    }

    // Named records share storage, but decoding visits each occurrence. Bound
    // both the expanded tree and its depth before walking it for any rows.
    fn check_expansion(&self, depth: usize, remaining: &mut usize) -> exn::Result<(), IoError> {
        if depth > MAX_SCHEMA_DEPTH || *remaining == 0 {
            exn::bail!(IoError::data_corruption(
                "Expanded Avro schema exceeds limit"
            ));
        }
        *remaining -= 1;
        match self {
            Self::Array(item) | Self::Map(item) => item.check_expansion(depth + 1, remaining)?,
            Self::Record { fields } => {
                for field in fields.iter() {
                    field.ty.check_expansion(depth + 1, remaining)?;
                }
            }
            Self::Union(branches) => {
                for branch in branches {
                    branch.check_expansion(depth + 1, remaining)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn has_zero_byte_encoding(&self) -> bool {
        match self {
            Self::Null => true,
            Self::Fixed { size } | Self::DecimalFixed { size, .. } => *size == 0,
            Self::Record { fields } => fields.iter().all(|f| f.ty.has_zero_byte_encoding()),
            _ => false,
        }
    }
}

#[derive(Debug)]
struct AvroFileHeader {
    fields: Arc<[AvroField]>,
    codec: AvroCodec,
    sync_marker: [u8; SYNC_MARKER_LEN],
    data_offset: u64,
}

struct ByteCursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ByteCursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn read_byte(&mut self) -> exn::Result<u8, IoError> {
        let b = *self
            .buf
            .get(self.pos)
            .ok_or_else(|| IoError::data_corruption("Unexpected end of Avro input"))?;
        self.pos += 1;
        Ok(b)
    }

    fn read_exact(&mut self, len: usize) -> exn::Result<&'a [u8], IoError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or_else(|| IoError::data_corruption("Avro slice length overflow"))?;
        let slice = self
            .buf
            .get(self.pos..end)
            .ok_or_else(|| IoError::data_corruption("Unexpected end of Avro input"))?;
        self.pos = end;
        Ok(slice)
    }

    fn read_varint_u64(&mut self) -> exn::Result<u64, IoError> {
        let mut result = 0u64;
        let mut shift = 0u32;
        for _ in 0..10 {
            let b = self.read_byte()?;
            if shift == 63 && b > 1 {
                exn::bail!(IoError::data_corruption("Avro varint overflow"));
            }
            result |= u64::from(b & 0x7F) << shift;
            if b & 0x80 == 0 {
                return Ok(result);
            }
            shift += 7;
        }
        exn::bail!(IoError::data_corruption("Avro varint exceeds 10 bytes"))
    }

    fn read_long(&mut self) -> exn::Result<i64, IoError> {
        let raw = self.read_varint_u64()?;
        Ok(((raw >> 1) as i64) ^ (-((raw & 1) as i64)))
    }

    fn read_int(&mut self) -> exn::Result<i32, IoError> {
        let v = self.read_long()?;
        i32::try_from(v)
            .map_err(|_| IoError::data_corruption("Avro int out of 32-bit range").into())
    }

    fn read_len(&mut self) -> exn::Result<usize, IoError> {
        let n = self.read_long()?;
        usize::try_from(n).map_err(|_| {
            IoError::data_corruption(format!("Negative or oversized Avro length: {n}")).into()
        })
    }

    fn read_bytes(&mut self) -> exn::Result<&'a [u8], IoError> {
        let len = self.read_len()?;
        self.read_exact(len)
    }

    fn read_string(&mut self) -> exn::Result<String, IoError> {
        let bytes = self.read_bytes()?;
        std::str::from_utf8(bytes).map(str::to_owned).map_err(|e| {
            IoError::data_corruption(format!("Invalid UTF-8 in Avro string: {e}")).into()
        })
    }
}

fn qualify_name(name: &str, namespace: Option<&str>) -> String {
    if name.contains('.') {
        name.to_owned()
    } else if let Some(ns) = namespace.filter(|ns| !ns.is_empty()) {
        format!("{ns}.{name}")
    } else {
        name.to_owned()
    }
}

fn parse_avro_schema(
    value: &serde_json::Value,
    namespace: Option<&str>,
    named: &mut HashMap<String, AvroType>,
    depth: usize,
) -> exn::Result<AvroType, IoError> {
    if depth > MAX_SCHEMA_DEPTH {
        exn::bail!(IoError::data_corruption(
            "Avro schema nesting exceeds limit"
        ));
    }
    match value {
        serde_json::Value::String(s) => match s.as_str() {
            "null" => Ok(AvroType::Null),
            "boolean" => Ok(AvroType::Boolean),
            "int" => Ok(AvroType::Int),
            "long" => Ok(AvroType::Long),
            "float" => Ok(AvroType::Float),
            "double" => Ok(AvroType::Double),
            "bytes" => Ok(AvroType::Bytes),
            "string" => Ok(AvroType::String),
            other => {
                let full = qualify_name(other, namespace);
                named
                    .get(&full)
                    .or_else(|| named.get(other))
                    .cloned()
                    .ok_or_else(|| {
                        IoError::data_corruption(format!("Unknown Avro type reference '{other}'"))
                            .into()
                    })
            }
        },
        serde_json::Value::Array(items) => {
            if items.is_empty() {
                exn::bail!(IoError::data_corruption("Avro union cannot be empty"));
            }
            let mut branches = Vec::with_capacity(items.len());
            for item in items {
                branches.push(parse_avro_schema(item, namespace, named, depth + 1)?);
            }
            Ok(AvroType::Union(branches))
        }
        serde_json::Value::Object(map) => {
            let ty_val = map
                .get("type")
                .ok_or_else(|| IoError::data_corruption("Avro schema object missing 'type'"))?;
            let Some(ty_str) = ty_val.as_str() else {
                return parse_avro_schema(ty_val, namespace, named, depth + 1);
            };
            let logical = map.get("logicalType").and_then(|v| v.as_str());
            let obj_ns = map.get("namespace").and_then(|v| v.as_str()).or(namespace);
            match ty_str {
                "null" => Ok(AvroType::Null),
                "boolean" => Ok(AvroType::Boolean),
                "int" => match logical {
                    Some("date") => Ok(AvroType::Date),
                    _ => Ok(AvroType::Int),
                },
                "long" => match logical {
                    Some("timestamp-millis" | "local-timestamp-millis") => {
                        Ok(AvroType::TimestampMillis)
                    }
                    Some("timestamp-micros" | "local-timestamp-micros") => {
                        Ok(AvroType::TimestampMicros)
                    }
                    _ => Ok(AvroType::Long),
                },
                "float" => Ok(AvroType::Float),
                "double" => Ok(AvroType::Double),
                "string" => Ok(AvroType::String),
                "bytes" => {
                    if logical == Some("decimal") {
                        let (precision, scale) = parse_decimal_logical(map)?;
                        return Ok(AvroType::DecimalBytes { precision, scale });
                    }
                    Ok(AvroType::Bytes)
                }
                "fixed" => {
                    let size = map
                        .get("size")
                        .and_then(|v| v.as_u64())
                        .and_then(|n| usize::try_from(n).ok())
                        .ok_or_else(|| {
                            IoError::data_corruption("Avro fixed type requires integer 'size'")
                        })?;
                    let parsed = if logical == Some("decimal") {
                        let (precision, scale) = parse_decimal_logical(map)?;
                        AvroType::DecimalFixed {
                            size,
                            precision,
                            scale,
                        }
                    } else {
                        AvroType::Fixed { size }
                    };
                    if let Some(name) = map.get("name").and_then(|v| v.as_str()) {
                        named.insert(qualify_name(name, obj_ns), parsed.clone());
                    }
                    Ok(parsed)
                }
                "enum" => {
                    let symbols = map
                        .get("symbols")
                        .and_then(|v| v.as_array())
                        .ok_or_else(|| {
                            IoError::data_corruption("Avro enum requires 'symbols' array")
                        })?
                        .iter()
                        .map(|s| {
                            s.as_str().map(str::to_owned).ok_or_else(|| {
                                IoError::data_corruption("Avro enum symbol must be a string").into()
                            })
                        })
                        .collect::<exn::Result<Vec<_>, IoError>>()?;
                    let parsed = AvroType::Enum {
                        symbols: symbols.into(),
                    };
                    if let Some(name) = map.get("name").and_then(|v| v.as_str()) {
                        named.insert(qualify_name(name, obj_ns), parsed.clone());
                    }
                    Ok(parsed)
                }
                "array" => {
                    let items = map.get("items").ok_or_else(|| {
                        IoError::data_corruption("Avro array schema missing 'items'")
                    })?;
                    Ok(AvroType::Array(Box::new(parse_avro_schema(
                        items,
                        obj_ns,
                        named,
                        depth + 1,
                    )?)))
                }
                "map" => {
                    let values = map.get("values").ok_or_else(|| {
                        IoError::data_corruption("Avro map schema missing 'values'")
                    })?;
                    Ok(AvroType::Map(Box::new(parse_avro_schema(
                        values,
                        obj_ns,
                        named,
                        depth + 1,
                    )?)))
                }
                "record" => {
                    let raw_fields =
                        map.get("fields")
                            .and_then(|v| v.as_array())
                            .ok_or_else(|| {
                                IoError::data_corruption("Avro record schema missing 'fields'")
                            })?;
                    let mut fields = Vec::with_capacity(raw_fields.len());
                    for field in raw_fields {
                        let f_obj = field.as_object().ok_or_else(|| {
                            IoError::data_corruption("Avro record field must be an object")
                        })?;
                        let fname = f_obj
                            .get("name")
                            .and_then(|v| v.as_str())
                            .ok_or_else(|| {
                                IoError::data_corruption("Avro record field missing 'name'")
                            })?
                            .to_owned();
                        let ftype = f_obj.get("type").ok_or_else(|| {
                            IoError::data_corruption("Avro record field missing 'type'")
                        })?;
                        let ty = parse_avro_schema(ftype, obj_ns, named, depth + 1)?;
                        fields.push(AvroField { name: fname, ty });
                    }
                    let parsed = AvroType::Record {
                        fields: fields.into(),
                    };
                    if let Some(name) = map.get("name").and_then(|v| v.as_str()) {
                        named.insert(qualify_name(name, obj_ns), parsed.clone());
                    }
                    Ok(parsed)
                }
                other => {
                    let full = qualify_name(other, obj_ns);
                    named
                        .get(&full)
                        .or_else(|| named.get(other))
                        .cloned()
                        .ok_or_else(|| {
                            IoError::data_corruption(format!("Unsupported Avro type '{other}'"))
                                .into()
                        })
                }
            }
        }
        _ => exn::bail!(IoError::data_corruption("Invalid Avro schema JSON node")),
    }
}

fn parse_decimal_logical(
    map: &serde_json::Map<String, serde_json::Value>,
) -> exn::Result<(u8, i8), IoError> {
    let precision = map
        .get("precision")
        .and_then(|v| v.as_u64())
        .filter(|p| (1..=38).contains(p))
        .ok_or_else(|| IoError::data_corruption("Invalid Avro decimal precision"))?;
    let scale = map
        .get("scale")
        .map_or(Some(0), |v| v.as_u64())
        .filter(|s| *s <= precision)
        .ok_or_else(|| IoError::data_corruption("Invalid Avro decimal scale"))?;
    Ok((precision as u8, scale as i8))
}

// OCF has no footer index. Walk just the framing varints when planning, skipping
// payloads by length. A bounded window amortizes requests for adjacent small blocks.
struct RangeCursor<'a> {
    reader: &'a CachedObjectReader,
    pos: u64,
    end: u64,
    prefetch: usize,
    base: u64,
    buf: Bytes,
}

impl<'a> RangeCursor<'a> {
    fn new(reader: &'a CachedObjectReader, pos: u64, end: u64, prefetch: usize) -> Self {
        Self {
            reader,
            pos,
            end,
            prefetch,
            base: pos,
            buf: Bytes::new(),
        }
    }

    fn remaining(&self) -> u64 {
        self.end - self.pos
    }

    fn skip(&mut self, len: usize) -> exn::Result<(), IoError> {
        if len as u64 > self.remaining() {
            exn::bail!(IoError::data_corruption("Unexpected end of Avro input"));
        }
        self.pos += len as u64;
        Ok(())
    }

    fn peek(&mut self, len: usize) -> exn::Result<Bytes, IoError> {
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

    fn read_exact(&mut self, len: usize) -> exn::Result<Bytes, IoError> {
        let bytes = self.peek(len)?;
        self.pos += len as u64;
        Ok(bytes)
    }

    fn read_long(&mut self) -> exn::Result<i64, IoError> {
        let data = self.peek(self.remaining().min(10) as usize)?;
        let mut cur = ByteCursor::new(&data);
        let value = cur.read_long()?;
        self.pos += cur.pos as u64;
        Ok(value)
    }

    fn read_len(&mut self) -> exn::Result<usize, IoError> {
        let n = self.read_long()?;
        usize::try_from(n).map_err(|_| {
            IoError::data_corruption(format!("Negative or oversized Avro length: {n}")).into()
        })
    }

    fn block_header(&mut self) -> exn::Result<(u64, usize), IoError> {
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

fn parse_ocf_header(cur: &mut RangeCursor<'_>) -> exn::Result<AvroFileHeader, IoError> {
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

fn decompress_block<'a>(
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

fn decode_scalar(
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

#[derive(Debug)]
struct AvroFile {
    reader: CachedObjectReader,
    length: u64,
    header: AvroFileHeader,
}

impl AvroFile {
    fn open(location: &str, credentials: &StorageCredentials) -> exn::Result<Self, IoError> {
        let reader = CachedObjectReader::open(location, credentials.clone())?;
        let metadata = reader.file_metadata_sync()?;
        let reader = reader
            .with_pinned_metadata(metadata)
            .without_scan_byte_budget();
        let mut cur = RangeCursor::new(&reader, 0, metadata.length.min(MAX_HEADER_BYTES), 8192);
        let header = parse_ocf_header(&mut cur)?;
        Ok(Self {
            reader,
            length: metadata.length,
            header,
        })
    }
}

/// Table source backed by one or more Apache Avro Object Container Files (`.avro`).
pub struct AvroTableSource {
    name: String,
    locations: Vec<String>,
    sizes: Vec<u64>,
    first: Arc<AvroFile>,
    schema: Schema,
    scan_schema: Schema,
    include_filename: bool,
    credentials: StorageCredentials,
}

impl AvroTableSource {
    /// Opens one or more Avro files (local paths, globs, directories, or remote URIs).
    pub fn open_locations(
        name: impl Into<String>,
        locations: Vec<String>,
        credentials: StorageCredentials,
        include_filename: bool,
    ) -> exn::Result<Self, IoError> {
        let mut listed_sizes = HashMap::new();
        let expanded = glob_hive::expand_with_listed_sizes(
            &locations,
            &credentials,
            Some(glob_hive::is_avro_extension),
            Some(&mut listed_sizes),
        )?;
        if expanded.is_empty() {
            exn::bail!(IoError::table_not_found("No Avro files matched location"));
        }
        let uris: Vec<String> = expanded.iter().map(|f| f.uri.clone()).collect();
        let mut sizes: Vec<u64> = uris
            .iter()
            .map(|u| listed_sizes.get(u).copied().unwrap_or(0))
            .collect();

        let first = Arc::new(AvroFile::open(&uris[0], &credentials)?);
        sizes[0] = first.length;
        let header = &first.header;

        let multi_file = uris.len() > 1;
        let mut fields: Vec<Field> = header
            .fields
            .iter()
            .map(|f| {
                let (dt, nullable) = f.ty.to_goose_type();
                Field::new(f.name.clone(), dt, nullable || multi_file)
            })
            .collect();
        let has_filename_col = fields
            .iter()
            .any(|f| f.name.eq_ignore_ascii_case("filename"));
        let mut scan_fields = fields.clone();
        if !has_filename_col {
            let filename_field = Field::new("filename", DataType::Utf8, false);
            scan_fields.push(filename_field.clone());
            if include_filename {
                fields.push(filename_field);
            }
        }
        Ok(Self {
            name: name.into(),
            locations: uris,
            sizes,
            first,
            schema: Schema::new(fields),
            scan_schema: Schema::new(scan_fields),
            include_filename,
            credentials,
        })
    }

    pub fn open_expanded(
        name: impl Into<String>,
        expanded: Vec<glob_hive::ExpandedFile>,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let locations: Vec<String> = expanded.into_iter().map(|f| f.uri).collect();
        Self::open_locations(name, locations, credentials, false)
    }

    fn read_blocks(
        &self,
        split: &AvroMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        let location = &self.locations[split.file_idx];
        let header = &split.file.header;
        let projection = split.projection.as_deref();
        let out_indices: Vec<usize> = match projection {
            Some(proj) => proj.to_vec(),
            None => (0..self.schema.len()).collect(),
        };
        let out_fields: Vec<Field> = out_indices
            .iter()
            .map(|&idx| self.scan_schema.fields[idx].clone())
            .collect();
        let out_schema = Arc::new(Schema::new(out_fields.clone()));
        let filename_idx = if self.scan_schema.len() > self.schema.len() || self.include_filename {
            self.scan_schema
                .fields
                .iter()
                .position(|f| f.name == "filename")
        } else {
            None
        };

        // Map each Avro record field index to its output column index (if projected).
        let mut file_field_to_out = vec![Vec::new(); header.fields.len()];
        let mut projected_from_file = vec![false; out_indices.len()];
        for (out_pos, &schema_idx) in out_indices.iter().enumerate() {
            if Some(schema_idx) == filename_idx
                && !header
                    .fields
                    .iter()
                    .any(|f| f.name.eq_ignore_ascii_case("filename"))
            {
                continue;
            }
            let target_field = &self.scan_schema.fields[schema_idx];
            if let Some(avro_pos) = header
                .fields
                .iter()
                .position(|f| f.name == target_field.name)
            {
                file_field_to_out[avro_pos].push(out_pos);
                projected_from_file[out_pos] = true;
            }
        }

        let zero_width_record = header.fields.iter().all(|f| f.ty.has_zero_byte_encoding());
        let row_bytes = out_fields
            .len()
            .max(1)
            .saturating_mul(size_of::<ScalarValue>());
        let batch_bytes = max_window_bytes.min(SPLIT_BYTES as usize);
        let step = batch_size.min(batch_bytes / row_bytes).clamp(1, 4096);
        let mut buffered_bytes = 0usize;
        let mut columns: Vec<Vec<ScalarValue>> = (0..out_fields.len())
            .map(|_| Vec::with_capacity(step))
            .collect();
        let mut buffered_rows = 0usize;
        let display_filename = crate::redact_uri(location);

        let mut flush = |columns: &mut Vec<Vec<ScalarValue>>,
                         buffered: &mut usize|
         -> exn::Result<bool, IoError> {
            if *buffered == 0 {
                return Ok(true);
            }
            let vecs = out_fields
                .iter()
                .zip(columns.iter())
                .map(|(field, vals)| {
                    Vector::from_scalars(&field.data_type, vals).map_err(IoError::from_vector)
                })
                .collect::<exn::Result<Vec<_>, _>>()?;
            let rv = RowVector::new_with_rows(Arc::clone(&out_schema), vecs, *buffered)
                .map_err(IoError::from_vector)?;
            for col in columns.iter_mut() {
                col.clear();
            }
            *buffered = 0;
            on_batch(rv)
        };

        // Charge the logical range once. A block straddling two read-ahead
        // windows may need to be fetched contiguously for decompression.
        goose_vector::ScanByteBudget::current().charge(split.bytes_hint() as usize)?;
        let mut cur = RangeCursor::new(
            &split.file.reader,
            split.start,
            split.end,
            max_window_bytes.clamp(1, SPLIT_BYTES as usize),
        );
        cur.buf = split.buffered.clone();
        let mut total_zero_width_records = split.prior_rows;
        while cur.remaining() > 0 {
            let (record_count, block_bytes) = cur.block_header()?;
            let framed = cur.read_exact(block_bytes + SYNC_MARKER_LEN)?;
            let (compressed, sync) = framed.split_at(block_bytes);
            if sync != header.sync_marker {
                exn::bail!(IoError::data_corruption("Avro block sync marker mismatch"));
            }
            if record_count == 0 {
                continue;
            }
            let raw_block = decompress_block(&header.codec, compressed)?;
            if zero_width_record {
                if record_count > MAX_ZERO_WIDTH_RECORDS_PER_BLOCK {
                    exn::bail!(IoError::data_corruption(format!(
                        "Avro zero-width block record count {record_count} exceeds limit ({MAX_ZERO_WIDTH_RECORDS_PER_BLOCK})"
                    )));
                }
                total_zero_width_records = total_zero_width_records.saturating_add(record_count);
                if total_zero_width_records > MAX_ZERO_WIDTH_RECORDS_PER_FILE {
                    exn::bail!(IoError::data_corruption(format!(
                        "Avro zero-width file record count exceeds limit ({MAX_ZERO_WIDTH_RECORDS_PER_FILE})"
                    )));
                }
            } else if record_count > raw_block.len() as u64 {
                exn::bail!(IoError::data_corruption(
                    "Avro block record count exceeds decompressed payload bytes"
                ));
            }
            let mut block_cur = ByteCursor::new(&raw_block);
            let mut zero_width_budget = MAX_JSON_ZERO_WIDTH_ITEMS_PER_BLOCK;
            for _ in 0..record_count {
                for (avro_idx, field) in header.fields.iter().enumerate() {
                    if let Some((&out_pos, extra)) = file_field_to_out[avro_idx].split_first() {
                        let val = decode_scalar(
                            &mut block_cur,
                            &field.ty,
                            &out_fields[out_pos].data_type,
                            &mut zero_width_budget,
                        )?;
                        let payload = match &val {
                            ScalarValue::Utf8(s) => s.len(),
                            ScalarValue::Binary(b) => b.len(),
                            ScalarValue::Variant(v) => v.as_bytes().len(),
                            _ => 0,
                        };
                        buffered_bytes += payload * (extra.len() + 1);
                        for &duplicate in extra {
                            columns[duplicate].push(val.clone());
                        }
                        columns[out_pos].push(val);
                    } else {
                        let (dt, _) = field.ty.to_goose_type();
                        let _ =
                            decode_scalar(&mut block_cur, &field.ty, &dt, &mut zero_width_budget)?;
                    }
                }
                for (out_pos, &schema_idx) in out_indices.iter().enumerate() {
                    if projected_from_file[out_pos] {
                        continue;
                    }
                    if Some(schema_idx) == filename_idx {
                        buffered_bytes += display_filename.len();
                        columns[out_pos].push(ScalarValue::Utf8(display_filename.clone()));
                    } else {
                        columns[out_pos]
                            .push(ScalarValue::Null(out_fields[out_pos].data_type.clone()));
                    }
                }
                buffered_rows += 1;
                buffered_bytes += row_bytes;
                if buffered_rows >= step || buffered_bytes >= batch_bytes {
                    if !flush(&mut columns, &mut buffered_rows)? {
                        return Ok(());
                    }
                    buffered_bytes = 0;
                }
            }
            if block_cur.remaining() != 0 {
                exn::bail!(IoError::data_corruption(format!(
                    "Avro block has {} trailing unread bytes",
                    block_cur.remaining()
                )));
            }
        }
        flush(&mut columns, &mut buffered_rows)?;
        Ok(())
    }
}

#[derive(Debug)]
struct AvroMorsel {
    file_idx: usize,
    file: Arc<AvroFile>,
    projection: Option<Arc<[usize]>>,
    start: u64,
    end: u64,
    rows: u64,
    prior_rows: u64,
    buffered: Bytes,
}

impl AvroMorsel {
    fn bytes_hint(&self) -> u64 {
        if self.start == self.file.header.data_offset {
            self.end
        } else {
            self.end - self.start
        }
    }
}

impl CustomMorsel for AvroMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn estimated_rows(&self) -> usize {
        usize::try_from(self.rows).unwrap_or(usize::MAX)
    }

    fn planned_scan_bytes(&self) -> Option<u64> {
        Some(self.bytes_hint())
    }

    fn locality_sub_id(&self) -> u64 {
        (self.file_idx as u64).rotate_left(32) ^ self.start
    }
}

struct FileScan {
    file_idx: usize,
    file: Arc<AvroFile>,
    projection: Option<Arc<[usize]>>,
    next: u64,
    prior_rows: u64,
}

impl FileScan {
    fn claim(
        &mut self,
        cur: &mut RangeCursor<'_>,
        target_rows: u64,
        min_bytes: u64,
        buffered: bool,
    ) -> exn::Result<(AvroMorsel, usize), IoError> {
        let start = self.next;
        let mut rows = 0_u64;
        let mut blocks = 0;
        loop {
            let (count, len) = cur.block_header()?;
            cur.skip(len + SYNC_MARKER_LEN)?;
            blocks += 1;
            rows = rows.saturating_add(count);
            let bytes = cur.pos - start;
            // A pair of framing varints fits in 20 bytes. Hand this window to
            // the driver before peeking into the next one would evict it.
            if cur.remaining() == 0
                || bytes >= SPLIT_BYTES
                || (buffered && bytes + 20 > cur.buf.len() as u64)
                || (rows >= target_rows && bytes >= min_bytes)
            {
                break;
            }
        }
        let split = AvroMorsel {
            file_idx: self.file_idx,
            file: self.file.clone(),
            projection: self.projection.clone(),
            start,
            end: cur.pos,
            rows,
            prior_rows: self.prior_rows,
            buffered: if buffered && cur.base == start {
                std::mem::take(&mut cur.buf)
            } else {
                Bytes::new()
            },
        };
        self.next = cur.pos;
        self.prior_rows = self.prior_rows.saturating_add(rows);
        Ok((split, blocks))
    }
}

// Local drivers claim one window at a time. Only framing is serialized per
// file. Codec work and record decoding run after releasing the claim lock.
struct AvroScan {
    files: Vec<Mutex<FileScan>>,
    window: usize,
    splits: usize,
}

impl goose_vector::MorselCursor for AvroScan {
    fn estimated_splits(&self) -> usize {
        self.splits
    }

    fn next(
        &self,
        driver: usize,
        max_window_bytes: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> exn::Result<Option<(IoMorsel, usize)>, IoError> {
        for n in 0..self.files.len() {
            let mut scan = self.files[(driver + n) % self.files.len()].lock();
            if cancelled() {
                exn::bail!(IoError::new(
                    goose_ir::ErrorCode::Cancelled,
                    "Avro scan cancelled"
                ));
            }
            let file = scan.file.clone();
            if scan.next == file.length {
                continue;
            }
            let window = self.window.min((max_window_bytes / 2).max(1));
            let mut cur = RangeCursor::new(&file.reader, scan.next, file.length, window);
            let (split, _) = scan.claim(&mut cur, u64::MAX, u64::MAX, true)?;
            let bytes = split.buffered.len();
            return Ok(Some((IoMorsel::custom(split), bytes)));
        }
        Ok(None)
    }
}

impl AvroTableSource {
    fn scans(
        &self,
        projection: Option<&[usize]>,
    ) -> exn::Result<(Vec<FileScan>, ScanPlanStats), IoError> {
        if projection.is_some_and(|p| p.iter().any(|&idx| idx >= self.scan_schema.len())) {
            exn::bail!(IoError::invalid_sql("Avro projection index out of bounds"));
        }
        let projection = projection.map(Arc::<[usize]>::from);
        let mut scans = Vec::with_capacity(self.locations.len());
        let mut stats = ScanPlanStats {
            total_files: self.locations.len(),
            ..Default::default()
        };
        for (file_idx, location) in self.locations.iter().enumerate() {
            let file = if file_idx == 0 {
                self.first.clone()
            } else {
                Arc::new(AvroFile::open(location, &self.credentials)?)
            };
            stats.bytes_scanned = stats.bytes_scanned.saturating_add(file.length);
            scans.push(FileScan {
                file_idx,
                next: file.header.data_offset,
                file,
                projection: projection.clone(),
                prior_rows: 0,
            });
        }
        Ok((scans, stats))
    }
}

impl TableSource for AvroTableSource {
    fn supports_stable_rescan(&self) -> bool {
        true
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn scan_schema(&self) -> &Schema {
        &self.scan_schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        let total: u64 = self.sizes.iter().sum();
        (total > 0).then_some(total)
    }

    fn estimated_split_count(
        &self,
        _projection: Option<&[usize]>,
        _filters: &[Expr],
        _morsel_size: usize,
    ) -> exn::Result<usize, IoError> {
        Ok(self
            .sizes
            .iter()
            .map(|size| size.div_ceil(SPLIT_BYTES).max(1) as usize)
            .sum())
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let (scans, mut stats) = self.scans(projection)?;
        let mut morsels = Vec::with_capacity(scans.len());
        for mut scan in scans {
            let file = scan.file.clone();
            let remote = is_remote_uri(&self.locations[scan.file_idx]);
            let probe = if remote { 128 * 1024 } else { 4096 };
            let mut cur = RangeCursor::new(&file.reader, scan.next, file.length, probe);
            while cur.remaining() > 0 {
                let (split, blocks) = scan.claim(
                    &mut cur,
                    morsel_size.max(1) as u64,
                    if remote { probe as u64 } else { 0 },
                    false,
                )?;
                stats.total_row_groups += blocks;
                morsels.push(IoMorsel::custom(split));
            }
        }
        Ok((morsels, stats))
    }

    fn plan_local_morsels(
        &self,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _runtime_filters: &[goose_vector::RuntimeFilter],
        _morsel_size: usize,
        drivers: usize,
    ) -> exn::Result<(goose_vector::ScanMorsels, ScanPlanStats), IoError> {
        let (scans, stats) = self.scans(projection)?;
        let window = stats
            .bytes_scanned
            .div_ceil(drivers.max(1) as u64)
            .clamp(128 * 1024, SPLIT_BYTES);
        let splits = scans
            .iter()
            .map(|s| s.file.length.div_ceil(window) as usize)
            .sum();
        let scan = AvroScan {
            files: scans.into_iter().map(Mutex::new).collect(),
            window: window as usize,
            splits,
        };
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
        let IoMorsel::Custom(custom) = morsel else {
            exn::bail!(IoError::invalid_sql("AvroTableSource requires AvroMorsel"));
        };
        let Some(avro) = custom.as_any().downcast_ref::<AvroMorsel>() else {
            exn::bail!(IoError::invalid_sql("AvroTableSource requires AvroMorsel"));
        };
        self.read_blocks(avro, batch_size, max_window_bytes, on_batch)
    }
}
