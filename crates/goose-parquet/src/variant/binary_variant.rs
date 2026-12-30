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

use std::collections::HashMap;

use arrow_array::Array;
use arrow_array::BinaryArray;
use arrow_array::StructArray;
use arrow_array::cast::AsArray;
use arrow_schema::DataType as ArrowType;
use goose_ir::VariantBuilder;
use goose_ir::VariantRef;

use super::arrow_convert::LogicalLayout;
use crate::IoError;

fn size(n: usize) -> Result<[u8; 4], IoError> {
    u32::try_from(n)
        .map(u32::to_le_bytes)
        .map_err(|_| IoError::overflow("Parquet VARIANT exceeds 32-bit offsets"))
}

/// Append one unshredded VARIANT(1) to the two binary column buffers.
pub fn encode_variant(
    input: VariantRef<'_>,
    metadata: &mut Vec<u8>,
    value: &mut Vec<u8>,
) -> Result<(), IoError> {
    let mut keys = HashMap::new();
    encode_value(input, &mut keys, value, 0)?;
    if keys.is_empty() {
        metadata.extend([1, 0, 0]);
        return Ok(());
    }
    // Dictionary IDs follow first occurrence. Backfill offsets in ID order.
    let mut names = vec![""; keys.len()];
    for (key, id) in keys {
        names[id] = key;
    }
    metadata.push(1 | (3 << 6)); // version 1, four-byte offsets
    metadata.extend(size(names.len())?);
    let mut offset = 0;
    metadata.extend(size(offset)?);
    for name in &names {
        offset += name.len();
        metadata.extend(size(offset)?);
    }
    for name in names {
        metadata.extend_from_slice(name.as_bytes());
    }
    Ok(())
}

fn encode_value<'a>(
    input: VariantRef<'a>,
    keys: &mut HashMap<&'a str, usize>,
    out: &mut Vec<u8>,
    depth: usize,
) -> Result<(), IoError> {
    if depth > 128 {
        return Err(IoError::invalid_sql(
            "Parquet VARIANT exceeds nesting limit",
        ));
    }
    let mut primitive = |kind: u8, payload: &[u8]| {
        out.push(kind << 2);
        out.extend_from_slice(payload);
    };
    match input {
        VariantRef::JsonNull => primitive(0, &[]),
        VariantRef::Boolean(b) => primitive(if b { 1 } else { 2 }, &[]),
        VariantRef::Int(n) => primitive(6, &n.to_le_bytes()),
        VariantRef::UInt(n) => match i64::try_from(n) {
            Ok(n) => primitive(6, &n.to_le_bytes()),
            Err(_) => {
                primitive(10, &[0]);
                out.extend(i128::from(n).to_le_bytes());
            }
        },
        VariantRef::Float(n) => primitive(7, &n.to_le_bytes()),
        VariantRef::Decimal(n, scale) => {
            goose_ir::decimal::check_unbounded(n, scale).map_err(IoError::from)?;
            primitive(10, &[scale as u8]);
            out.extend(n.to_le_bytes());
        }
        VariantRef::Date32(n) => primitive(11, &n.to_le_bytes()),
        VariantRef::TimestampMicros(n) => primitive(13, &n.to_le_bytes()),
        VariantRef::Binary(bytes) => {
            primitive(15, &size(bytes.len())?);
            out.extend_from_slice(bytes);
        }
        VariantRef::String(s) => {
            if s.len() <= 63 {
                out.push((s.len() as u8) << 2 | 1);
            } else {
                primitive(16, &size(s.len())?);
            }
            out.extend_from_slice(s.as_bytes());
        }
        // Four-byte counts, IDs and offsets allow a single pass over the payload.
        VariantRef::Array(a) => {
            out.push(3 | (7 << 2));
            out.extend(size(a.len())?);
            encode_children(a.iter(), keys, out, depth)?;
        }
        VariantRef::Object(o) => {
            out.push(2 | (31 << 2));
            out.extend(size(o.len())?);
            for (name, _) in o.iter() {
                let next = keys.len();
                out.extend(size(*keys.entry(name).or_insert(next))?);
            }
            encode_children(o.iter().map(|(_, child)| child), keys, out, depth)?;
        }
    }
    Ok(())
}

fn encode_children<'a>(
    children: impl ExactSizeIterator<Item = VariantRef<'a>>,
    keys: &mut HashMap<&'a str, usize>,
    out: &mut Vec<u8>,
    depth: usize,
) -> Result<(), IoError> {
    let offsets = out.len();
    let start = offsets + (children.len() + 1) * 4;
    out.resize(start, 0);
    for (i, child) in children.enumerate() {
        encode_value(child, keys, out, depth + 1)?;
        let end = size(out.len() - start)?;
        let pos = offsets + (i + 1) * 4;
        out[pos..pos + 4].copy_from_slice(&end);
    }
    Ok(())
}

fn invalid() -> IoError {
    IoError::data_corruption("Invalid Parquet VARIANT binary encoding")
}

pub(super) fn decode_row(
    data: &StructArray,
    row: usize,
    value: &mut VariantBuilder,
    layout: Option<&LogicalLayout>,
) -> exn::Result<(), IoError> {
    let metadata = data
        .column_by_name("metadata")
        .and_then(|a| a.as_any().downcast_ref::<BinaryArray>())
        .filter(|a| a.is_valid(row))
        .ok_or_else(invalid)?;
    let dictionary = Dictionary::read(metadata.value(row))?;
    if !decode_shredded(data, row, &dictionary, value, layout, 0)? {
        value.add_json_null();
    }
    Ok(())
}

// A field missing from an object is omitted. A missing array element or root
// instead encodes a JSON null, so callers decide how to handle an absent value.
fn decode_shredded(
    data: &StructArray,
    row: usize,
    keys: &Dictionary<'_>,
    out: &mut VariantBuilder,
    uuid: Option<&LogicalLayout>,
    depth: usize,
) -> exn::Result<bool, IoError> {
    if depth > 128 {
        return Err(invalid().into());
    }
    let raw = data
        .column_by_name("value")
        .map(|col| {
            col.as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(invalid)
        })
        .transpose()?;
    let typed_index = data.fields().find("typed_value").map(|(i, _)| i);
    if raw.is_none() && typed_index.is_none() {
        return Err(invalid().into());
    }
    if data.is_null(row) {
        return Ok(false);
    }
    let raw = raw.filter(|a| a.is_valid(row)).map(|a| a.value(row));
    let Some(index) = typed_index.filter(|i| data.column(*i).is_valid(row)) else {
        if let Some(raw) = raw {
            decode_value(raw, keys, out, depth)?;
            return Ok(true);
        }
        return Ok(false);
    };
    let typed = data.column(index).as_ref();
    let uuid = LogicalLayout::child(uuid, index);
    if let ArrowType::Struct(_) = typed.data_type() {
        let object = typed.as_struct();
        out.begin_object();
        if let Some(raw) = raw {
            let mut residual = VariantBuilder::new();
            decode_value(raw, keys, &mut residual, depth)?;
            let residual = residual.finish().map_err(IoError::from)?;
            let fields = residual.as_ref().as_object().ok_or_else(invalid)?;
            for (key, value) in fields.iter() {
                if object.column_by_name(key).is_some() {
                    return Err(invalid().into());
                }
                out.add_string(key).map_err(IoError::from)?;
                out.add_value(value).map_err(IoError::from)?;
            }
        }
        for (i, field) in object.fields().iter().enumerate() {
            let wrapper = object
                .column(i)
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(invalid)?;
            // Examine null slots before writing the key so absent members leave no entry.
            if wrapper.is_valid(row) && wrapper.columns().iter().any(|c| c.is_valid(row)) {
                out.add_string(field.name()).map_err(IoError::from)?;
                if !decode_shredded(
                    wrapper,
                    row,
                    keys,
                    out,
                    LogicalLayout::child(uuid, i),
                    depth + 1,
                )? {
                    return Err(invalid().into());
                }
            }
        }
        out.end_object().map_err(IoError::from)?;
    } else {
        if raw.is_some() {
            return Err(invalid().into());
        }
        let elements = match typed.data_type() {
            ArrowType::List(_) => Some(typed.as_list::<i32>().value(row)),
            ArrowType::LargeList(_) => Some(typed.as_list::<i64>().value(row)),
            ArrowType::FixedSizeList(_, _) => Some(typed.as_fixed_size_list().value(row)),
            _ => None,
        };
        if let Some(elements) = elements {
            let wrappers = elements
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(invalid)?;
            out.begin_array();
            for i in 0..wrappers.len() {
                if !decode_shredded(
                    wrappers,
                    i,
                    keys,
                    out,
                    LogicalLayout::child(uuid, 0),
                    depth + 1,
                )? {
                    out.add_json_null();
                }
            }
            out.end_array().map_err(IoError::from)?;
        } else {
            super::arrow_convert::encode_arrow_row(typed, row, out, uuid)?;
        }
    }
    Ok(true)
}

fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8], IoError> {
    let (part, rest) = input.split_at_checked(n).ok_or_else(invalid)?;
    *input = rest;
    Ok(part)
}

fn unsigned(bytes: &[u8]) -> usize {
    let mut word = [0; 4];
    word[..bytes.len()].copy_from_slice(bytes);
    u32::from_le_bytes(word) as usize
}
fn word<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], IoError> {
    take(input, N)?.try_into().map_err(|_| invalid())
}
fn text(bytes: &[u8]) -> Result<&str, IoError> {
    std::str::from_utf8(bytes).map_err(|_| invalid())
}

pub struct Dictionary<'a> {
    widths: usize,
    offsets: &'a [u8],
    strings: &'a [u8],
}
impl<'a> Dictionary<'a> {
    pub fn read(mut bytes: &'a [u8]) -> Result<Self, IoError> {
        let [header] = word(&mut bytes)?;
        if header & 15 != 1 {
            return Err(invalid());
        }
        let widths = usize::from(header >> 6) + 1;
        let n = unsigned(take(&mut bytes, widths)?);
        if n == 0 && bytes.is_empty() {
            return Ok(Self {
                widths,
                offsets: &[],
                strings: &[],
            });
        }
        let offsets = offsets(&mut bytes, n, widths)?;
        if unsigned(&offsets[..widths]) != 0
            || unsigned(&offsets[offsets.len() - widths..]) != bytes.len()
        {
            return Err(invalid());
        }
        Ok(Self {
            widths,
            offsets,
            strings: bytes,
        })
    }
    pub fn key(&self, id: usize) -> Result<&str, IoError> {
        let pos = id.checked_mul(self.widths).ok_or_else(invalid)?;
        let pair = self
            .offsets
            .get(pos..)
            .and_then(|s| s.get(..self.widths * 2))
            .ok_or_else(invalid)?;
        text(
            self.strings
                .get(unsigned(&pair[..self.widths])..unsigned(&pair[self.widths..]))
                .ok_or_else(invalid)?,
        )
    }
}

fn offsets<'a>(bytes: &mut &'a [u8], n: usize, width: usize) -> Result<&'a [u8], IoError> {
    take(
        bytes,
        n.checked_add(1)
            .and_then(|n| n.checked_mul(width))
            .ok_or_else(invalid)?,
    )
}

pub fn decode_value(
    mut bytes: &[u8],
    keys: &Dictionary<'_>,
    out: &mut VariantBuilder,
    depth: usize,
) -> exn::Result<(), IoError> {
    if depth > 128 {
        return Err(invalid().into());
    }
    let [tag] = word(&mut bytes)?;
    let kind = tag & 3;
    let header = tag >> 2;
    match kind {
        0 => primitive(header, &mut bytes, out)?,
        1 => out
            .add_string(text(take(&mut bytes, usize::from(header))?)?)
            .map_err(IoError::from)?,
        _ => {
            let object = kind == 2;
            let width = usize::from(header & 3) + 1;
            let large = if object { 16 } else { 4 };
            let n = unsigned(take(&mut bytes, if header & large != 0 { 4 } else { 1 })?);
            let id_width = usize::from((header >> 2) & 3) + 1;
            let ids = if object {
                take(&mut bytes, n.checked_mul(id_width).ok_or_else(invalid)?)?
            } else {
                &[]
            };
            let offsets = offsets(&mut bytes, n, width)?;
            let end = unsigned(&offsets[offsets.len() - width..]);
            let payload = take(&mut bytes, end)?;
            if object {
                out.begin_object();
                let mut fields = Vec::with_capacity(n);
                let mut prev = None;
                for (id, offset) in ids.chunks_exact(id_width).zip(offsets.chunks_exact(width)) {
                    let name = keys.key(unsigned(id))?;
                    if prev.is_some_and(|p| p >= name) {
                        return Err(invalid().into());
                    }
                    prev = Some(name);
                    fields.push((unsigned(offset), name));
                }
                // Field IDs are ordered by key. Their physical payloads can be in any order.
                fields.sort_unstable_by_key(|(offset, _)| *offset);
                if fields.first().map_or(end, |f| f.0) != 0 {
                    return Err(invalid().into());
                }
                for (i, &(start, key)) in fields.iter().enumerate() {
                    let stop = fields.get(i + 1).map_or(end, |f| f.0);
                    out.add_string(key).map_err(IoError::from)?;
                    decode_value(
                        payload.get(start..stop).ok_or_else(invalid)?,
                        keys,
                        out,
                        depth + 1,
                    )?;
                }
                out.end_object().map_err(IoError::from)?;
            } else {
                if unsigned(&offsets[..width]) != 0 {
                    return Err(invalid().into());
                }
                out.begin_array();
                for i in 0..n {
                    let pair = &offsets[i * width..(i + 2) * width];
                    decode_value(
                        payload
                            .get(unsigned(&pair[..width])..unsigned(&pair[width..]))
                            .ok_or_else(invalid)?,
                        keys,
                        out,
                        depth + 1,
                    )?;
                }
                out.end_array().map_err(IoError::from)?;
            }
        }
    }
    if !bytes.is_empty() {
        return Err(invalid().into());
    }
    Ok(())
}

fn primitive(kind: u8, bytes: &mut &[u8], out: &mut VariantBuilder) -> exn::Result<(), IoError> {
    match kind {
        0 => out.add_json_null(),
        1 | 2 => out.add_bool(kind == 1),
        3 => out.add_i64(i64::from(i8::from_le_bytes(word(bytes)?))),
        4 => out.add_i64(i64::from(i16::from_le_bytes(word(bytes)?))),
        5 => out.add_i64(i64::from(i32::from_le_bytes(word(bytes)?))),
        6 => out.add_i64(i64::from_le_bytes(word(bytes)?)),
        7 => out.add_f64(f64::from_le_bytes(word(bytes)?)),
        8..=10 => {
            let [scale] = word(bytes)?;
            if scale > 38 {
                return Err(invalid().into());
            }
            let n = match kind {
                8 => i128::from(i32::from_le_bytes(word(bytes)?)),
                9 => i128::from(i64::from_le_bytes(word(bytes)?)),
                _ => i128::from_le_bytes(word(bytes)?),
            };
            goose_ir::decimal::check_unbounded(n, scale as i8).map_err(|_| invalid())?;
            out.add_decimal128(n, scale as i8);
        }
        11 => out.add_date32(i32::from_le_bytes(word(bytes)?)),
        12 | 13 => out.add_timestamp_micros(i64::from_le_bytes(word(bytes)?)),
        14 => out.add_f32(f32::from_le_bytes(word(bytes)?)),
        15 | 16 => {
            let n = unsigned(take(bytes, 4)?);
            let raw = take(bytes, n)?;
            if kind == 15 {
                out.add_binary(raw)
            } else {
                out.add_string(text(raw)?)
            }
            .map_err(IoError::from)?;
        }
        17 => out.add_i64(crate::schema::checked_time_micros(i64::from_le_bytes(
            word(bytes)?,
        ))?),
        18 | 19 => out.add_timestamp_micros(i64::from_le_bytes(word(bytes)?).div_euclid(1000)),
        20 => {
            let id = crate::schema::uuid_text(take(bytes, 16)?)?;
            out.add_string(text(&id)?).map_err(IoError::from)?;
        }
        _ => return Err(invalid().into()),
    }
    Ok(())
}
