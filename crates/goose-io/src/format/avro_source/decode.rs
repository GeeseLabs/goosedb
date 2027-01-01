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
use goose_ir::VariantBuilder;
use goose_vector::BinaryViewBuilder;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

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

fn read_avro_block_count(
    cur: &mut ByteCursor<'_>,
    kind: &str,
) -> exn::Result<Option<(u64, Option<usize>)>, IoError> {
    let count = cur.read_long()?;
    if count == 0 {
        return Ok(None);
    }
    if count < 0 {
        let byte_size = cur.read_long()?;
        let byte_size = usize::try_from(byte_size).map_err(|_| {
            IoError::data_corruption(format!("Negative Avro {kind} block byte size: {byte_size}"))
        })?;
        Ok(Some((count.unsigned_abs(), Some(byte_size))))
    } else {
        Ok(Some((count as u64, None)))
    }
}

fn check_zero_width_items(n: u64, zero_width_budget: &mut usize) -> exn::Result<(), IoError> {
    let Some(c) = usize::try_from(n).ok().filter(|&c| c <= *zero_width_budget) else {
        exn::bail!(IoError::data_corruption(format!(
            "Avro zero-width array elements exceed block budget ({MAX_JSON_ZERO_WIDTH_ITEMS_PER_BLOCK})"
        )));
    };
    *zero_width_budget -= c;
    Ok(())
}

/// Advances `cur` past one Avro value without allocating heap storage.
pub(crate) fn skip_value(
    cur: &mut ByteCursor<'_>,
    ty: &AvroType,
    zero_width_budget: &mut usize,
) -> exn::Result<(), IoError> {
    match ty {
        AvroType::Null => Ok(()),
        AvroType::Boolean => {
            cur.read_byte()?;
            Ok(())
        }
        AvroType::Int | AvroType::Date => {
            cur.read_int()?;
            Ok(())
        }
        AvroType::Long | AvroType::TimestampMillis | AvroType::TimestampMicros => {
            cur.read_long()?;
            Ok(())
        }
        AvroType::Float => {
            cur.read_exact(4)?;
            Ok(())
        }
        AvroType::Double => {
            cur.read_exact(8)?;
            Ok(())
        }
        AvroType::Bytes | AvroType::DecimalBytes { .. } => {
            cur.read_bytes()?;
            Ok(())
        }
        AvroType::String => {
            cur.read_str()?;
            Ok(())
        }
        AvroType::Fixed { size } | AvroType::DecimalFixed { size, .. } => {
            cur.read_exact(*size)?;
            Ok(())
        }
        AvroType::Enum { symbols } => {
            let idx = cur.read_len()?;
            if idx >= symbols.len() {
                exn::bail!(IoError::data_corruption(format!(
                    "Avro enum index {idx} out of range"
                )));
            }
            Ok(())
        }
        AvroType::Array(elem) => {
            let zero_width_elem = elem.has_zero_byte_encoding();
            while let Some((n, block_bytes)) = read_avro_block_count(cur, "array")? {
                if zero_width_elem {
                    check_zero_width_items(n, zero_width_budget)?;
                } else if let Some(bytes) = block_bytes {
                    cur.read_exact(bytes)?;
                    continue;
                } else if n > cur.remaining() as u64 {
                    exn::bail!(IoError::data_corruption(
                        "Avro array item count exceeds remaining input bytes"
                    ));
                }
                for _ in 0..n {
                    skip_value(cur, elem, zero_width_budget)?;
                }
            }
            Ok(())
        }
        AvroType::Map(val_ty) => {
            while let Some((n, block_bytes)) = read_avro_block_count(cur, "map")? {
                if let Some(bytes) = block_bytes {
                    cur.read_exact(bytes)?;
                    continue;
                }
                if n > cur.remaining() as u64 {
                    exn::bail!(IoError::data_corruption(
                        "Avro map entry count exceeds remaining input bytes"
                    ));
                }
                for _ in 0..n {
                    cur.read_str()?;
                    skip_value(cur, val_ty, zero_width_budget)?;
                }
            }
            Ok(())
        }
        AvroType::Record { fields } => {
            for field in fields.iter() {
                skip_value(cur, &field.ty, zero_width_budget)?;
            }
            Ok(())
        }
        AvroType::Union(branches) => {
            let idx = cur.read_len()?;
            let branch = branches.get(idx).ok_or_else(|| {
                IoError::data_corruption(format!("Avro union branch index {idx} out of range"))
            })?;
            skip_value(cur, branch, zero_width_budget)
        }
    }
}

fn decode_into_variant(
    cur: &mut ByteCursor<'_>,
    ty: &AvroType,
    vb: &mut VariantBuilder,
    zero_width_budget: &mut usize,
) -> exn::Result<(), IoError> {
    match ty {
        AvroType::Null => vb.add_json_null(),
        AvroType::Boolean => vb.add_bool(cur.read_byte()? != 0),
        AvroType::Int | AvroType::Date => vb.add_i64(i64::from(cur.read_int()?)),
        AvroType::Long | AvroType::TimestampMillis | AvroType::TimestampMicros => {
            vb.add_i64(cur.read_long()?)
        }
        AvroType::Float => {
            let bits = u32::from_le_bytes(cur.read_exact(4)?.try_into().unwrap());
            let f = f64::from(f32::from_bits(bits));
            if f.is_finite() {
                vb.add_f64(f);
            } else {
                vb.add_json_null();
            }
        }
        AvroType::Double => {
            let bits = u64::from_le_bytes(cur.read_exact(8)?.try_into().unwrap());
            let f = f64::from_bits(bits);
            if f.is_finite() {
                vb.add_f64(f);
            } else {
                vb.add_json_null();
            }
        }
        AvroType::Bytes => {
            let s = String::from_utf8_lossy(cur.read_bytes()?);
            vb.add_string(&s).map_err(IoError::from)?;
        }
        AvroType::DecimalBytes { scale, precision } => {
            let bytes = cur.read_bytes()?;
            let unscaled = decode_decimal(bytes, *precision, *scale)?;
            vb.add_string(&goose_ir::decimal::format(unscaled, *scale))
                .map_err(IoError::from)?;
        }
        AvroType::Fixed { size } => {
            let s = String::from_utf8_lossy(cur.read_exact(*size)?);
            vb.add_string(&s).map_err(IoError::from)?;
        }
        AvroType::DecimalFixed {
            size,
            scale,
            precision,
        } => {
            let bytes = cur.read_exact(*size)?;
            let unscaled = decode_decimal(bytes, *precision, *scale)?;
            vb.add_string(&goose_ir::decimal::format(unscaled, *scale))
                .map_err(IoError::from)?;
        }
        AvroType::String => {
            vb.add_string(cur.read_str()?).map_err(IoError::from)?;
        }
        AvroType::Enum { symbols } => {
            let idx = cur.read_len()?;
            let sym = symbols.get(idx).ok_or_else(|| {
                IoError::data_corruption(format!("Avro enum index {idx} out of range"))
            })?;
            vb.add_string(sym).map_err(IoError::from)?;
        }
        AvroType::Array(elem) => {
            vb.begin_array();
            let zero_width_elem = elem.has_zero_byte_encoding();
            while let Some((n, _)) = read_avro_block_count(cur, "array")? {
                if zero_width_elem {
                    check_zero_width_items(n, zero_width_budget)?;
                } else if n > cur.remaining() as u64 {
                    exn::bail!(IoError::data_corruption(
                        "Avro array item count exceeds remaining input bytes"
                    ));
                }
                for _ in 0..n {
                    decode_into_variant(cur, elem, vb, zero_width_budget)?;
                }
            }
            vb.end_array().map_err(IoError::from)?;
        }
        AvroType::Map(val_ty) => {
            vb.begin_object();
            while let Some((n, _)) = read_avro_block_count(cur, "map")? {
                if n > cur.remaining() as u64 {
                    exn::bail!(IoError::data_corruption(
                        "Avro map entry count exceeds remaining input bytes"
                    ));
                }
                for _ in 0..n {
                    let key = cur.read_str()?;
                    vb.add_string(key).map_err(IoError::from)?;
                    decode_into_variant(cur, val_ty, vb, zero_width_budget)?;
                }
            }
            vb.end_object().map_err(IoError::from)?;
        }
        AvroType::Record { fields } => {
            vb.begin_object();
            for field in fields.iter() {
                vb.add_string(&field.name).map_err(IoError::from)?;
                decode_into_variant(cur, &field.ty, vb, zero_width_budget)?;
            }
            vb.end_object().map_err(IoError::from)?;
        }
        AvroType::Union(branches) => {
            let idx = cur.read_len()?;
            let branch = branches.get(idx).ok_or_else(|| {
                IoError::data_corruption(format!("Avro union branch index {idx} out of range"))
            })?;
            decode_into_variant(cur, branch, vb, zero_width_budget)?;
        }
    }
    Ok(())
}

pub(crate) enum ColumnBuilder {
    Null {
        len: usize,
    },
    Boolean {
        values: MutableBitmap,
        nulls: Option<MutableBitmap>,
        len: usize,
        cap: usize,
    },
    Int32 {
        values: MutableBuffer<i32>,
        nulls: Option<MutableBitmap>,
        cap: usize,
    },
    Date32 {
        values: MutableBuffer<i32>,
        nulls: Option<MutableBitmap>,
        cap: usize,
    },
    Int64 {
        values: MutableBuffer<i64>,
        nulls: Option<MutableBitmap>,
        cap: usize,
    },
    TimestampMicros {
        values: MutableBuffer<i64>,
        nulls: Option<MutableBitmap>,
        cap: usize,
    },
    Float32 {
        values: MutableBuffer<f32>,
        nulls: Option<MutableBitmap>,
        cap: usize,
    },
    Float64 {
        values: MutableBuffer<f64>,
        nulls: Option<MutableBitmap>,
        cap: usize,
    },
    Decimal128 {
        values: MutableBuffer<i128>,
        precision: u8,
        scale: i8,
        nulls: Option<MutableBitmap>,
        cap: usize,
    },
    Utf8 {
        builder: StringViewBuilder,
        cap: usize,
    },
    Binary {
        builder: BinaryViewBuilder,
        cap: usize,
    },
    Variant {
        builder: VariantVectorBuilder,
        scratch: VariantBuilder,
        cap: usize,
    },
}

fn push_validity(nulls: &mut Option<MutableBitmap>, len_before: usize, valid: bool) {
    if let Some(bm) = nulls {
        bm.push(valid);
    } else if !valid {
        let mut bm = MutableBitmap::new_all_set(len_before);
        bm.push(false);
        *nulls = Some(bm);
    }
}

impl ColumnBuilder {
    pub(crate) fn new(dt: &DataType, cap: usize) -> exn::Result<Self, IoError> {
        Ok(match *dt {
            DataType::Null => Self::Null { len: 0 },
            DataType::Boolean => Self::Boolean {
                values: MutableBitmap::with_capacity(cap),
                nulls: None,
                len: 0,
                cap,
            },
            DataType::Int32 => Self::Int32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: None,
                cap,
            },
            DataType::Date32 => Self::Date32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: None,
                cap,
            },
            DataType::Int64 => Self::Int64 {
                values: MutableBuffer::with_capacity(cap),
                nulls: None,
                cap,
            },
            DataType::TimestampMicros => Self::TimestampMicros {
                values: MutableBuffer::with_capacity(cap),
                nulls: None,
                cap,
            },
            DataType::Float32 => Self::Float32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: None,
                cap,
            },
            DataType::Float64 => Self::Float64 {
                values: MutableBuffer::with_capacity(cap),
                nulls: None,
                cap,
            },
            DataType::Decimal(precision, scale) => Self::Decimal128 {
                values: MutableBuffer::with_capacity(cap),
                precision,
                scale,
                nulls: None,
                cap,
            },
            DataType::Utf8 => Self::Utf8 {
                builder: StringViewBuilder::with_capacity(cap),
                cap,
            },
            DataType::Binary => Self::Binary {
                builder: BinaryViewBuilder::with_capacity(cap),
                cap,
            },
            DataType::Variant => Self::Variant {
                builder: VariantVectorBuilder::with_capacity(cap),
                scratch: VariantBuilder::new(),
                cap,
            },
            _ => exn::bail!(IoError::data_corruption(format!(
                "Unsupported Avro target DataType: {dt:?}"
            ))),
        })
    }

    pub(crate) fn push_null(&mut self) {
        match self {
            Self::Null { len } => *len += 1,
            Self::Boolean {
                values, nulls, len, ..
            } => {
                push_validity(nulls, *len, false);
                values.push(false);
                *len += 1;
            }
            Self::Int32 { values, nulls, .. } | Self::Date32 { values, nulls, .. } => {
                push_validity(nulls, values.len(), false);
                values.push(0);
            }
            Self::Int64 { values, nulls, .. } | Self::TimestampMicros { values, nulls, .. } => {
                push_validity(nulls, values.len(), false);
                values.push(0);
            }
            Self::Float32 { values, nulls, .. } => {
                push_validity(nulls, values.len(), false);
                values.push(0.0);
            }
            Self::Float64 { values, nulls, .. } => {
                push_validity(nulls, values.len(), false);
                values.push(0.0);
            }
            Self::Decimal128 { values, nulls, .. } => {
                push_validity(nulls, values.len(), false);
                values.push(0);
            }
            Self::Utf8 { builder, .. } => builder.append_null(),
            Self::Binary { builder, .. } => builder.append_null(),
            Self::Variant { builder, .. } => builder.append_null(),
        }
    }

    pub(crate) fn finish_and_reset(&mut self) -> Vector {
        match self {
            Self::Null { len } => {
                let n = std::mem::take(len);
                Vector::new_null(DataType::Null, n)
            }
            Self::Boolean {
                values,
                nulls,
                len,
                cap,
            } => {
                let v = std::mem::replace(values, MutableBitmap::with_capacity(*cap)).freeze();
                let n = nulls.take().map(MutableBitmap::freeze);
                *len = 0;
                Vector::Flat(FlatVector::Boolean {
                    values: v,
                    nulls: n,
                })
            }
            Self::Int32 { values, nulls, cap } => {
                let v = std::mem::replace(values, MutableBuffer::with_capacity(*cap)).freeze();
                Vector::Flat(FlatVector::Int32 {
                    values: v,
                    nulls: nulls.take().map(MutableBitmap::freeze),
                })
            }
            Self::Date32 { values, nulls, cap } => {
                let v = std::mem::replace(values, MutableBuffer::with_capacity(*cap)).freeze();
                Vector::Flat(FlatVector::Date32 {
                    values: v,
                    nulls: nulls.take().map(MutableBitmap::freeze),
                })
            }
            Self::Int64 { values, nulls, cap } => {
                let v = std::mem::replace(values, MutableBuffer::with_capacity(*cap)).freeze();
                Vector::Flat(FlatVector::Int64 {
                    values: v,
                    nulls: nulls.take().map(MutableBitmap::freeze),
                })
            }
            Self::TimestampMicros { values, nulls, cap } => {
                let v = std::mem::replace(values, MutableBuffer::with_capacity(*cap)).freeze();
                Vector::Flat(FlatVector::TimestampMicros {
                    values: v,
                    nulls: nulls.take().map(MutableBitmap::freeze),
                })
            }
            Self::Float32 { values, nulls, cap } => {
                let v = std::mem::replace(values, MutableBuffer::with_capacity(*cap)).freeze();
                Vector::Flat(FlatVector::Float32 {
                    values: v,
                    nulls: nulls.take().map(MutableBitmap::freeze),
                })
            }
            Self::Float64 { values, nulls, cap } => {
                let v = std::mem::replace(values, MutableBuffer::with_capacity(*cap)).freeze();
                Vector::Flat(FlatVector::Float64 {
                    values: v,
                    nulls: nulls.take().map(MutableBitmap::freeze),
                })
            }
            Self::Decimal128 {
                values,
                precision,
                scale,
                nulls,
                cap,
            } => {
                let v = std::mem::replace(values, MutableBuffer::with_capacity(*cap)).freeze();
                Vector::Flat(FlatVector::Decimal128 {
                    values: v,
                    precision: *precision,
                    scale: *scale,
                    nulls: nulls.take().map(MutableBitmap::freeze),
                })
            }
            Self::Utf8 { builder, cap } => {
                let b = std::mem::replace(builder, StringViewBuilder::with_capacity(*cap));
                Vector::Flat(b.finish())
            }
            Self::Binary { builder, cap } => {
                let b = std::mem::replace(builder, BinaryViewBuilder::with_capacity(*cap));
                Vector::Flat(b.finish())
            }
            Self::Variant { builder, cap, .. } => {
                let b = std::mem::replace(builder, VariantVectorBuilder::with_capacity(*cap));
                Vector::Flat(b.finish())
            }
        }
    }
}

/// Decodes one Avro value directly into `builder`, returning any variable-width payload bytes
/// appended for batch-size accounting.
pub(crate) fn decode_into_builder(
    cur: &mut ByteCursor<'_>,
    ty: &AvroType,
    builder: &mut ColumnBuilder,
    zero_width_budget: &mut usize,
) -> exn::Result<usize, IoError> {
    if let AvroType::Union(branches) = ty
        && branches.len() == 2
        && (matches!(branches[0], AvroType::Null) ^ matches!(branches[1], AvroType::Null))
    {
        let idx = cur.read_len()?;
        let branch = branches.get(idx).ok_or_else(|| {
            IoError::data_corruption(format!("Avro union branch index {idx} out of range"))
        })?;
        if matches!(branch, AvroType::Null) {
            builder.push_null();
            return Ok(0);
        }
        return decode_into_builder(cur, branch, builder, zero_width_budget);
    }

    match (ty, builder) {
        (AvroType::Null, builder) => {
            builder.push_null();
            Ok(0)
        }
        (
            AvroType::Boolean,
            ColumnBuilder::Boolean {
                values, nulls, len, ..
            },
        ) => {
            push_validity(nulls, *len, true);
            values.push(cur.read_byte()? != 0);
            *len += 1;
            Ok(0)
        }
        (AvroType::Int, ColumnBuilder::Int32 { values, nulls, .. })
        | (AvroType::Date, ColumnBuilder::Date32 { values, nulls, .. }) => {
            let v = cur.read_int()?;
            push_validity(nulls, values.len(), true);
            values.push(v);
            Ok(0)
        }
        (AvroType::Long, ColumnBuilder::Int64 { values, nulls, .. })
        | (AvroType::TimestampMicros, ColumnBuilder::TimestampMicros { values, nulls, .. }) => {
            let v = cur.read_long()?;
            push_validity(nulls, values.len(), true);
            values.push(v);
            Ok(0)
        }
        (AvroType::TimestampMillis, ColumnBuilder::TimestampMicros { values, nulls, .. }) => {
            let ms = cur.read_long()?;
            let us = ms.checked_mul(1000).ok_or_else(|| {
                IoError::data_corruption("Avro timestamp-millis overflows microseconds")
            })?;
            push_validity(nulls, values.len(), true);
            values.push(us);
            Ok(0)
        }
        (AvroType::Float, ColumnBuilder::Float32 { values, nulls, .. }) => {
            let bits = u32::from_le_bytes(cur.read_exact(4)?.try_into().unwrap());
            push_validity(nulls, values.len(), true);
            values.push(f32::from_bits(bits));
            Ok(0)
        }
        (AvroType::Double, ColumnBuilder::Float64 { values, nulls, .. }) => {
            let bits = u64::from_le_bytes(cur.read_exact(8)?.try_into().unwrap());
            push_validity(nulls, values.len(), true);
            values.push(f64::from_bits(bits));
            Ok(0)
        }
        (AvroType::Bytes, ColumnBuilder::Binary { builder, .. }) => {
            let raw = cur.read_bytes()?;
            builder.try_append(raw).map_err(IoError::from_vector)?;
            Ok(raw.len())
        }
        (AvroType::Fixed { size }, ColumnBuilder::Binary { builder, .. }) => {
            let raw = cur.read_exact(*size)?;
            builder.try_append(raw).map_err(IoError::from_vector)?;
            Ok(raw.len())
        }
        (
            AvroType::DecimalBytes { precision, scale },
            ColumnBuilder::Decimal128 {
                values,
                precision: target_p,
                scale: target_s,
                nulls,
                ..
            },
        ) if *precision == *target_p && *scale == *target_s => {
            let raw = cur.read_bytes()?;
            let v = decode_decimal(raw, *precision, *scale)?;
            push_validity(nulls, values.len(), true);
            values.push(v);
            Ok(0)
        }
        (
            AvroType::DecimalFixed {
                size,
                precision,
                scale,
            },
            ColumnBuilder::Decimal128 {
                values,
                precision: target_p,
                scale: target_s,
                nulls,
                ..
            },
        ) if *precision == *target_p && *scale == *target_s => {
            let raw = cur.read_exact(*size)?;
            let v = decode_decimal(raw, *precision, *scale)?;
            push_validity(nulls, values.len(), true);
            values.push(v);
            Ok(0)
        }
        (AvroType::String, ColumnBuilder::Utf8 { builder, .. }) => {
            let text = cur.read_str()?;
            builder.try_append_str(text).map_err(IoError::from_vector)?;
            Ok(text.len())
        }
        (AvroType::Enum { symbols }, ColumnBuilder::Utf8 { builder, .. }) => {
            let idx = cur.read_len()?;
            let sym = symbols.get(idx).ok_or_else(|| {
                IoError::data_corruption(format!("Avro enum index {idx} out of range"))
            })?;
            builder.try_append_str(sym).map_err(IoError::from_vector)?;
            Ok(sym.len())
        }
        (
            AvroType::Array(_) | AvroType::Map(_) | AvroType::Record { .. } | AvroType::Union(_),
            ColumnBuilder::Variant {
                builder, scratch, ..
            },
        ) => {
            scratch.clear();
            let start_pos = cur.pos;
            decode_into_variant(cur, ty, scratch, zero_width_budget)?;
            let bytes = cur.pos.saturating_sub(start_pos);
            builder
                .try_append_builder(scratch)
                .map_err(IoError::from_vector)?;
            Ok(bytes)
        }
        _ => exn::bail!(IoError::data_corruption(
            "Avro column type mismatch against target schema"
        )),
    }
}
