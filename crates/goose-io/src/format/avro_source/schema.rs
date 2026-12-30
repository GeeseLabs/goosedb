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

//! Apache Avro schema AST, binary primitive cursor, and schema-to-IR translation.

use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::DataType;

use crate::IoError;
use crate::avro_source::MAX_SCHEMA_DEPTH;
use crate::avro_source::SYNC_MARKER_LEN;

#[derive(Debug, Clone)]
pub(crate) enum AvroCodec {
    Null,
    Deflate,
    Snappy,
    Zstandard,
}

#[derive(Debug, Clone)]
pub(crate) enum AvroType {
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
pub(crate) struct AvroField {
    pub(crate) name: String,
    pub(crate) ty: AvroType,
}

impl AvroType {
    pub(crate) fn unwrap_nullable(&self) -> (&AvroType, bool) {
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

    pub(crate) fn to_goose_type(&self) -> (DataType, bool) {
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
    pub(crate) fn check_expansion(
        &self,
        depth: usize,
        remaining: &mut usize,
    ) -> exn::Result<(), IoError> {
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

    pub(crate) fn has_zero_byte_encoding(&self) -> bool {
        match self {
            Self::Null => true,
            Self::Fixed { size } | Self::DecimalFixed { size, .. } => *size == 0,
            Self::Record { fields } => fields.iter().all(|f| f.ty.has_zero_byte_encoding()),
            _ => false,
        }
    }
}

#[derive(Debug)]
pub(crate) struct AvroFileHeader {
    pub(crate) fields: Arc<[AvroField]>,
    pub(crate) codec: AvroCodec,
    pub(crate) sync_marker: [u8; SYNC_MARKER_LEN],
    pub(crate) data_offset: u64,
}

pub(crate) struct ByteCursor<'a> {
    buf: &'a [u8],
    pub(crate) pos: usize,
}

impl<'a> ByteCursor<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub(crate) fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    pub(crate) fn read_byte(&mut self) -> exn::Result<u8, IoError> {
        let b = *self
            .buf
            .get(self.pos)
            .ok_or_else(|| IoError::data_corruption("Unexpected end of Avro input"))?;
        self.pos += 1;
        Ok(b)
    }

    pub(crate) fn read_exact(&mut self, len: usize) -> exn::Result<&'a [u8], IoError> {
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

    pub(crate) fn read_varint_u64(&mut self) -> exn::Result<u64, IoError> {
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

    pub(crate) fn read_long(&mut self) -> exn::Result<i64, IoError> {
        let raw = self.read_varint_u64()?;
        Ok(((raw >> 1) as i64) ^ (-((raw & 1) as i64)))
    }

    pub(crate) fn read_int(&mut self) -> exn::Result<i32, IoError> {
        let v = self.read_long()?;
        i32::try_from(v)
            .map_err(|_| IoError::data_corruption("Avro int out of 32-bit range").into())
    }

    pub(crate) fn read_len(&mut self) -> exn::Result<usize, IoError> {
        let n = self.read_long()?;
        usize::try_from(n).map_err(|_| {
            IoError::data_corruption(format!("Negative or oversized Avro length: {n}")).into()
        })
    }

    pub(crate) fn read_bytes(&mut self) -> exn::Result<&'a [u8], IoError> {
        let len = self.read_len()?;
        self.read_exact(len)
    }

    pub(crate) fn read_string(&mut self) -> exn::Result<String, IoError> {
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

pub(crate) fn parse_avro_schema(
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
