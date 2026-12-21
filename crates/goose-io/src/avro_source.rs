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
use std::collections::HashMap;
use std::io::Read;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::IoError;
use crate::OpenDalObjectStore;
use crate::credentials::StorageCredentials;
use crate::glob_hive;
use crate::opendal_store::uri::is_remote_uri;
use crate::opendal_store::uri::local_path_from_location;
use crate::table_source::CustomMorsel;
use crate::table_source::IoMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;

const AVRO_MAGIC: &[u8; 4] = b"Obj\x01";
const SYNC_MARKER_LEN: usize = 16;
const MAX_DECOMPRESSED_BLOCK_BYTES: usize = 256 * 1024 * 1024;
const MAX_SCHEMA_DEPTH: usize = 64;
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
        symbols: Vec<String>,
    },
    Array(Box<AvroType>),
    Map(Box<AvroType>),
    Record {
        fields: Vec<AvroField>,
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

    fn has_zero_byte_encoding(&self) -> bool {
        match self {
            Self::Null => true,
            Self::Fixed { size } | Self::DecimalFixed { size, .. } => *size == 0,
            Self::Record { fields } => fields.iter().all(|f| f.ty.has_zero_byte_encoding()),
            _ => false,
        }
    }
}

struct AvroFileHeader {
    fields: Vec<AvroField>,
    codec: AvroCodec,
    sync_marker: [u8; SYNC_MARKER_LEN],
    data_offset: usize,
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
                    if logical == Some("decimal")
                        && let Some((precision, scale)) = parse_decimal_logical(map)?
                    {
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
                    let parsed = if logical == Some("decimal")
                        && let Some((precision, scale)) = parse_decimal_logical(map)?
                    {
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
                    let parsed = AvroType::Enum { symbols };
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
                    let parsed = AvroType::Record { fields };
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
) -> exn::Result<Option<(u8, i8)>, IoError> {
    let Some(precision) = map.get("precision").and_then(|v| v.as_u64()) else {
        return Ok(None);
    };
    let scale = map.get("scale").and_then(|v| v.as_u64()).unwrap_or(0);
    if precision == 0 || precision > 38 || scale > precision {
        return Ok(None);
    }
    Ok(Some((precision as u8, scale as i8)))
}

fn parse_ocf_header(bytes: &[u8]) -> exn::Result<AvroFileHeader, IoError> {
    let mut cur = ByteCursor::new(bytes);
    let magic = cur.read_exact(4)?;
    if magic != AVRO_MAGIC {
        exn::bail!(IoError::data_corruption(
            "Invalid Avro file: missing Obj\\x01 magic header"
        ));
    }
    let mut metadata: HashMap<String, Vec<u8>> = HashMap::new();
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
        if entries > (cur.remaining() / 2) as u64 {
            exn::bail!(IoError::data_corruption(
                "Avro header metadata entry count exceeds remaining input"
            ));
        }
        for _ in 0..entries {
            let key = cur.read_string()?;
            let val = cur.read_bytes()?.to_vec();
            metadata.insert(key, val);
        }
    }
    let sync_slice = cur.read_exact(SYNC_MARKER_LEN)?;
    let mut sync_marker = [0u8; SYNC_MARKER_LEN];
    sync_marker.copy_from_slice(sync_slice);

    let schema_bytes = metadata
        .get("avro.schema")
        .ok_or_else(|| IoError::data_corruption("Avro header missing 'avro.schema'"))?;
    let schema_json: serde_json::Value = serde_json::from_slice(schema_bytes)
        .map_err(|e| IoError::data_corruption(format!("Invalid JSON in 'avro.schema': {e}")))?;
    let mut named = HashMap::new();
    let root = parse_avro_schema(&schema_json, None, &mut named, 0)?;
    let AvroType::Record { fields } = root else {
        exn::bail!(IoError::data_corruption(
            "Avro top-level schema must be a record"
        ));
    };

    let codec = match metadata.get("avro.codec").map(|b| b.as_slice()) {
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

fn decompress_block(codec: &AvroCodec, compressed: &[u8]) -> exn::Result<Vec<u8>, IoError> {
    match codec {
        AvroCodec::Null => Ok(compressed.to_vec()),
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
            Ok(out)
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
            Ok(out)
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
            Ok(out)
        }
    }
}

fn decode_big_endian_i128(bytes: &[u8]) -> exn::Result<i128, IoError> {
    if bytes.is_empty() || bytes.len() > 16 {
        exn::bail!(IoError::data_corruption(format!(
            "Avro decimal byte width {} out of i128 range",
            bytes.len()
        )));
    }
    let sign_byte = if bytes[0] & 0x80 != 0 { 0xFF } else { 0x00 };
    let mut padded = [sign_byte; 16];
    padded[16 - bytes.len()..].copy_from_slice(bytes);
    Ok(i128::from_be_bytes(padded))
}

fn format_decimal_i128(unscaled: i128, scale: i8) -> String {
    if scale <= 0 {
        return unscaled.to_string();
    }
    let scale = scale as usize;
    let neg = unscaled < 0;
    let digits = unscaled.unsigned_abs().to_string();
    let mut out = String::with_capacity(digits.len() + scale + 3);
    if neg {
        out.push('-');
    }
    if digits.len() <= scale {
        out.push_str("0.");
        for _ in 0..(scale - digits.len()) {
            out.push('0');
        }
        out.push_str(&digits);
    } else {
        let split = digits.len() - scale;
        out.push_str(&digits[..split]);
        out.push('.');
        out.push_str(&digits[split..]);
    }
    out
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
        AvroType::DecimalBytes { scale, .. } => {
            let bytes = cur.read_bytes()?;
            let unscaled = decode_big_endian_i128(bytes)?;
            serde_json::Value::String(format_decimal_i128(unscaled, *scale))
        }
        AvroType::Fixed { size } => {
            let bytes = cur.read_exact(*size)?;
            serde_json::Value::String(String::from_utf8_lossy(bytes).into_owned())
        }
        AvroType::DecimalFixed { size, scale, .. } => {
            let bytes = cur.read_exact(*size)?;
            let unscaled = decode_big_endian_i128(bytes)?;
            serde_json::Value::String(format_decimal_i128(unscaled, *scale))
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
            for field in fields {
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
            ScalarValue::Decimal128(decode_big_endian_i128(raw)?, *precision, *scale)
        }
        AvroType::Fixed { size } => ScalarValue::Binary(cur.read_exact(*size)?.to_vec()),
        AvroType::DecimalFixed {
            size,
            precision,
            scale,
        } => {
            let raw = cur.read_exact(*size)?;
            ScalarValue::Decimal128(decode_big_endian_i128(raw)?, *precision, *scale)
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

fn read_location_bytes(
    location: &str,
    credentials: &StorageCredentials,
) -> exn::Result<Vec<u8>, IoError> {
    if is_remote_uri(location) {
        let store: Arc<dyn crate::ObjectStore> =
            Arc::new(OpenDalObjectStore::from_uri(location, credentials.clone())?);
        let bytes = crate::caching::hot_bytes_from_store(&store, location)?;
        Ok(bytes.to_vec())
    } else {
        let path = local_path_from_location(location)?;
        let mut file = crate::caching::hot_reader(&path)?;
        let mut buf = Vec::new();
        file.read_to_end(&mut buf)
            .map_err(|e| crate::local_access_error(&path, e))?;
        Ok(buf)
    }
}

/// Table source backed by one or more Apache Avro Object Container Files (`.avro`).
pub struct AvroTableSource {
    name: String,
    locations: Vec<String>,
    sizes: Vec<u64>,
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
        let sizes: Vec<u64> = uris
            .iter()
            .map(|u| listed_sizes.get(u).copied().unwrap_or(0))
            .collect();

        let first_bytes = read_location_bytes(&uris[0], &credentials)?;
        let header = parse_ocf_header(&first_bytes)?;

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

    fn read_file_batches(
        &self,
        file_idx: usize,
        projection: Option<&[usize]>,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let location = &self.locations[file_idx];
        let bytes = read_location_bytes(location, &self.credentials)?;
        let header = parse_ocf_header(&bytes)?;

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
        let mut file_field_to_out: Vec<Option<(usize, DataType)>> = vec![None; header.fields.len()];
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
                file_field_to_out[avro_pos] = Some((out_pos, target_field.data_type.clone()));
                projected_from_file[out_pos] = true;
            }
        }

        let zero_width_record = header.fields.iter().all(|f| f.ty.has_zero_byte_encoding());
        let step = batch_size.max(1);
        let mut columns: Vec<Vec<ScalarValue>> = (0..out_fields.len())
            .map(|_| Vec::with_capacity(step.min(4096)))
            .collect();
        let mut buffered_rows = 0usize;
        let mut batches = Vec::new();
        let display_filename = crate::redact_uri(location);

        let flush = |columns: &mut Vec<Vec<ScalarValue>>,
                     buffered: &mut usize,
                     batches: &mut Vec<RowVector>|
         -> exn::Result<(), IoError> {
            if *buffered == 0 {
                return Ok(());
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
            batches.push(rv);
            for col in columns.iter_mut() {
                col.clear();
            }
            *buffered = 0;
            Ok(())
        };

        let mut cur = ByteCursor::new(&bytes[header.data_offset..]);
        let mut total_zero_width_records: u64 = 0;
        while cur.remaining() > 0 {
            let count = cur.read_long()?;
            if count < 0 {
                exn::bail!(IoError::data_corruption(format!(
                    "Negative Avro block record count: {count}"
                )));
            }
            let block_bytes = cur.read_len()?;
            let compressed = cur.read_exact(block_bytes)?;
            let sync = cur.read_exact(SYNC_MARKER_LEN)?;
            if sync != header.sync_marker {
                exn::bail!(IoError::data_corruption("Avro block sync marker mismatch"));
            }
            if count == 0 {
                continue;
            }
            let raw_block = decompress_block(&header.codec, compressed)?;
            let record_count = count as u64;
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
                    if let Some((out_pos, ref target_dt)) = file_field_to_out[avro_idx] {
                        let val = decode_scalar(
                            &mut block_cur,
                            &field.ty,
                            target_dt,
                            &mut zero_width_budget,
                        )?;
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
                        columns[out_pos].push(ScalarValue::Utf8(display_filename.clone()));
                    } else {
                        columns[out_pos]
                            .push(ScalarValue::Null(out_fields[out_pos].data_type.clone()));
                    }
                }
                buffered_rows += 1;
                if buffered_rows >= step {
                    flush(&mut columns, &mut buffered_rows, &mut batches)?;
                }
            }
            if block_cur.remaining() != 0 {
                exn::bail!(IoError::data_corruption(format!(
                    "Avro block has {} trailing unread bytes",
                    block_cur.remaining()
                )));
            }
        }
        flush(&mut columns, &mut buffered_rows, &mut batches)?;
        Ok(batches)
    }
}

#[derive(Debug)]
struct AvroMorsel {
    file_idx: usize,
    projection: Option<Vec<usize>>,
    bytes_hint: u64,
}

impl CustomMorsel for AvroMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn estimated_rows(&self) -> usize {
        1024
    }

    fn planned_scan_bytes(&self) -> Option<u64> {
        (self.bytes_hint > 0).then_some(self.bytes_hint)
    }

    fn locality_sub_id(&self) -> u64 {
        self.file_idx as u64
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

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        _filters: &[Expr],
        _morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let mut morsels = Vec::with_capacity(self.locations.len());
        for (idx, size) in self.sizes.iter().enumerate() {
            morsels.push(IoMorsel::Custom(Arc::new(AvroMorsel {
                file_idx: idx,
                projection: projection.map(ToOwned::to_owned),
                bytes_hint: *size,
            })));
        }
        let stats = ScanPlanStats {
            total_files: self.locations.len(),
            ..Default::default()
        };
        Ok((morsels, stats))
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        let IoMorsel::Custom(custom) = morsel else {
            exn::bail!(IoError::invalid_sql("AvroTableSource requires AvroMorsel"));
        };
        let Some(avro) = custom.as_any().downcast_ref::<AvroMorsel>() else {
            exn::bail!(IoError::invalid_sql("AvroTableSource requires AvroMorsel"));
        };
        self.read_file_batches(avro.file_idx, avro.projection.as_deref(), batch_size)
    }
}
