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

//! VariantShredded page layout (little endian). A u8 count precedes the columns,
//! each stored as kind:u8, name length:u8, UTF-8 name, body length:u32, body.
//! String lanes prefix the validity header with a u32 dictionary size and
//! that many sidecar bytes (zero for plain strings). Other lanes start with
//! the validity header. An optional suffix holds
//! a u16 count, sorted u16 page row numbers and one dense residual plain Variant page.
//! An absent residual means an empty object. A missing scalar lane contributes
//! no key, so an explicit JSON null or a different type can reside in the residual.

use std::collections::BTreeMap;

use exn::Result;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::VariantBuilder;
use goose_ir::VariantRef;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::IoError;
use crate::paged::ColumnDecodeContext;
use crate::paged::PageCodec;
use crate::paged::PageDecodeScratch;
use crate::paged::PageEncoding;
use crate::paged::PageEntry;
use crate::paged::PageLayout;
use crate::paged::bitpack::encode_null_header;
use crate::paged::decode_bytes::SharedDict;
use crate::paged::decode_bytes::decode_dict_vector;
use crate::paged::decode_page;
use crate::paged::decode_page_selected;
use crate::paged::encode::page_len;
use crate::paged::encode_bytes::encode_dict_codes_body;
use crate::paged::encode_bytes::encode_dict_sidecar;
use crate::paged::encode_bytes::encode_utf8_plain_body;
use crate::paged::int_like::encode_i64_for_body;
use crate::schema::PhysicalType;

const MAX_COLUMNS: usize = 8;
const MAX_ROWS: usize = 4096;

// Each tag denotes the original Variant subtype, independent of its physical lane.
const INT: u8 = 1;
const UINT: u8 = 2;
const FLOAT: u8 = 3;
const BOOL: u8 = 4;
const STRING: u8 = 5;
const DECIMAL: u8 = 6;

fn kind(v: VariantRef<'_>) -> Option<u8> {
    Some(match v {
        VariantRef::Int(_) => INT,
        VariantRef::UInt(_) => UINT,
        VariantRef::Float(_) => FLOAT,
        VariantRef::Boolean(_) => BOOL,
        VariantRef::String(_) => STRING,
        VariantRef::Decimal(..) => DECIMAL,
        _ => return None,
    })
}

fn frequent_fields(vector: &Vector) -> Vec<(&str, u8)> {
    let samples = vector.len().min(128);
    let mut counts = BTreeMap::new();
    for i in 0..samples {
        if let Some(VariantRef::Object(object)) = vector.variant_at(i * vector.len() / samples) {
            for (key, v) in object.iter().take(64) {
                if key.len() <= u8::MAX as usize
                    && let Some(tag) = kind(v)
                {
                    *counts.entry((key, tag)).or_insert(0usize) += 1;
                }
            }
        }
    }
    // One dominant subtype per key. Stable ties follow the sorted key/tag order.
    let mut ranked: Vec<_> = counts
        .into_iter()
        .filter(|(_, n)| n * 4 >= samples)
        .collect();
    ranked.sort_by_key(|(_, n)| std::cmp::Reverse(*n));
    let mut chosen = Vec::new();
    for ((key, tag), _) in ranked {
        if !chosen.iter().any(|&(k, _)| k == key) {
            chosen.push((key, tag));
            if chosen.len() == MAX_COLUMNS {
                break;
            }
        }
    }
    chosen.sort_unstable();
    chosen
}

struct StringDictionary {
    bytes: Vec<u8>,
    codes: Vec<u32>,
}

fn string_dictionary(
    values: &[Option<VariantRef<'_>>],
) -> Result<Option<StringDictionary>, IoError> {
    let mut entries = Vec::new();
    let mut codes = Vec::with_capacity(values.len());
    let mut index = std::collections::HashMap::new();
    let mut valid = 0;
    for value in values {
        if let Some(VariantRef::String(text)) = value {
            let id = index.entry(*text).or_insert_with(|| {
                entries.push(text.as_bytes());
                (entries.len() - 1) as u32
            });
            if entries.len() > 256 {
                return Ok(None);
            }
            codes.push(*id);
            valid += 1;
        } else {
            codes.push(0);
        }
    }
    if entries.len() * 2 > valid || entries.is_empty() {
        return Ok(None);
    }
    Ok(Some(StringDictionary {
        bytes: encode_dict_sidecar(&entries, None)?,
        codes,
    }))
}

fn encode_column(
    tag: u8,
    values: &[Option<VariantRef<'_>>],
    out: &mut Vec<u8>,
) -> Result<(), IoError> {
    let mut valid = MutableBitmap::with_capacity(values.len());
    for v in values {
        valid.push(v.is_some());
    }
    let valid = valid.freeze();
    if tag == STRING {
        if let Some(StringDictionary {
            bytes: dictionary,
            codes,
        }) = string_dictionary(values)?
        {
            out.extend_from_slice(&page_len(dictionary.len())?.to_le_bytes());
            out.extend_from_slice(&dictionary);
            encode_null_header(values.len(), Some(&valid), 0, out);
            encode_dict_codes_body(&codes, out);
            return Ok(());
        }
        out.extend_from_slice(&0u32.to_le_bytes());
    }
    encode_null_header(values.len(), Some(&valid), 0, out);
    match tag {
        STRING => encode_utf8_plain_body(
            values.len(),
            |i| values[i]?.as_str().map(str::as_bytes),
            out,
        ),
        DECIMAL => {
            let mut bytes = vec![[0u8; 17]; values.len()];
            for (slot, v) in bytes.iter_mut().zip(values) {
                if let Some(VariantRef::Decimal(value, scale)) = v {
                    slot[..16].copy_from_slice(&value.to_le_bytes());
                    slot[16] = *scale as u8;
                }
            }
            encode_utf8_plain_body(
                values.len(),
                |i| values[i].map(|_| bytes[i].as_slice()),
                out,
            );
        }
        _ => {
            let ints: Vec<_> = values
                .iter()
                .map(|v| match v {
                    Some(VariantRef::Int(i)) => *i,
                    Some(VariantRef::UInt(i)) => *i as i64,
                    Some(VariantRef::Float(f)) => f.to_bits() as i64,
                    Some(VariantRef::Boolean(b)) => i64::from(*b),
                    _ => 0,
                })
                .collect();
            encode_i64_for_body(&ints, Some(&valid), 0, out);
        }
    }
    Ok(())
}

pub(crate) fn encode(vector: &Vector) -> Result<Option<Vec<u8>>, IoError> {
    let n = vector.len();
    if !(16..=MAX_ROWS).contains(&n) {
        return Ok(None);
    }
    let fields = frequent_fields(vector);
    if fields.is_empty() {
        return Ok(None);
    }

    let mut columns = vec![vec![None; n]; fields.len()];
    let mut residual = VariantVectorBuilder::with_capacity_and_bytes(n, 0);
    let mut rows = Vec::new();
    let mut builder = VariantBuilder::new();
    let mut objects = 0;
    let input = (0..n).map(|i| vector.variant_at(i));
    for (row, value) in input.enumerate() {
        match value {
            Some(VariantRef::Object(object)) => {
                objects += 1;
                let mut cold = false;
                for (key, v) in object.iter() {
                    if let Ok(index) = fields.binary_search_by_key(&key, |&(name, _)| name)
                        && kind(v) == Some(fields[index].1)
                    {
                        columns[index][row] = Some(v);
                        continue;
                    }
                    if !cold {
                        builder.begin_object();
                        cold = true;
                    }
                    builder.add_string(key).map_err(IoError::from)?;
                    builder.add_value(v).map_err(IoError::from)?;
                }
                if !cold {
                    continue;
                }
                builder.end_object().map_err(IoError::from)?;
                residual
                    .try_append_builder(&mut builder)
                    .map_err(IoError::from_vector)?;
            }
            Some(v) => residual
                .try_append_variant(v)
                .map_err(IoError::from_vector)?,
            None => residual.append_null(),
        }
        rows.push(row as u16);
    }
    if objects * 2 <= n {
        return Ok(None);
    }

    let mut out = vec![fields.len() as u8];
    for ((key, tag), values) in fields.into_iter().zip(columns) {
        out.extend_from_slice(&[tag, key.len() as u8]);
        out.extend_from_slice(key.as_bytes());
        let pos = out.len();
        out.extend_from_slice(&[0; 4]);
        encode_column(tag, &values, &mut out)?;
        let len = page_len(out.len() - pos - 4)?;
        out[pos..pos + 4].copy_from_slice(&len.to_le_bytes());
    }
    if !rows.is_empty() {
        out.extend_from_slice(&(rows.len() as u16).to_le_bytes());
        for row in rows {
            out.extend_from_slice(&row.to_le_bytes());
        }
        let residual_flat = residual.finish();
        let FlatVector::Variant {
            slices,
            arena,
            nulls,
        } = &residual_flat
        else {
            unreachable!("VariantVectorBuilder produces FlatVector::Variant");
        };
        let rlen = slices.len();
        let rnulls = encode_null_header(rlen, nulls.as_ref(), 0, &mut out);
        if (rnulls as usize) < rlen {
            encode_utf8_plain_body(
                rlen,
                |i| {
                    nulls.as_ref().is_none_or(|b| b.is_set(i)).then(|| {
                        let s = slices[i];
                        let start = s.offset as usize;
                        &arena[start..start + s.len as usize]
                    })
                },
                &mut out,
            );
        }
    }
    Ok(Some(out))
}

fn invalid() -> IoError {
    IoError::data_corruption("Invalid Goose shredded Variant page")
}

fn take<'a>(raw: &mut &'a [u8], len: usize) -> Result<&'a [u8], IoError> {
    let (bytes, rest) = raw.split_at_checked(len).ok_or_else(invalid)?;
    *raw = rest;
    Ok(bytes)
}

struct Column<'a> {
    key: &'a str,
    tag: u8,
    values: Vector,
}

impl Column<'_> {
    fn append(&self, row: usize, builder: &mut VariantBuilder) -> Result<(), IoError> {
        builder.add_string(self.key).map_err(IoError::from)?;
        match &self.values {
            Vector::Flat(FlatVector::Int64 { values, .. }) => {
                let v = values.as_slice()[row];
                match self.tag {
                    INT => builder.add_i64(v),
                    UINT => builder.add_u64(v as u64),
                    FLOAT => builder.add_f64(f64::from_bits(v as u64)),
                    BOOL if matches!(v, 0 | 1) => builder.add_bool(v != 0),
                    _ => exn::bail!(invalid()),
                }
            }
            Vector::Flat(FlatVector::Utf8 { views, buffers, .. }) => {
                builder
                    .add_string(views.as_slice()[row].as_str(buffers))
                    .map_err(IoError::from)?;
            }
            Vector::Flat(FlatVector::Binary { views, buffers, .. }) => {
                let bytes = views.as_slice()[row].0.as_bytes(buffers);
                if bytes.len() != 17 {
                    exn::bail!(invalid());
                }
                let value = i128::from_le_bytes(bytes[..16].try_into().unwrap());
                let scale = bytes[16] as i8;
                goose_ir::decimal::check_unbounded(value, scale).map_err(|_| invalid())?;
                builder.add_decimal128(value, scale);
            }
            _ => exn::bail!(invalid()),
        }
        Ok(())
    }
}

pub(crate) fn decode(
    mut raw: &[u8],
    entry: &PageEntry,
    field: &Field,
    active: Option<&[u32]>,
    scratch: &mut PageDecodeScratch,
) -> Result<Vector, IoError> {
    let n = entry.num_rows as usize;
    let count = take(&mut raw, 1)?[0] as usize;
    if field.data_type != DataType::Variant
        || !(1..=MAX_ROWS).contains(&n)
        || !(1..=MAX_COLUMNS).contains(&count)
        || active.is_some_and(|rows| rows.iter().any(|&row| row as usize >= n))
    {
        exn::bail!(invalid());
    }

    let mut columns: Vec<Column<'_>> = Vec::with_capacity(count);
    for _ in 0..count {
        let header = take(&mut raw, 2)?;
        let tag = header[0];
        let key =
            std::str::from_utf8(take(&mut raw, header[1] as usize)?).map_err(|_| invalid())?;
        if columns.last().is_some_and(|c| c.key >= key) {
            exn::bail!(invalid());
        }
        let len = u32::from_le_bytes(take(&mut raw, 4)?.try_into().unwrap());
        let mut body = take(&mut raw, len as usize)?;
        let mut dictionary = None;
        let (encoding, ty) = match tag {
            INT | UINT | FLOAT | BOOL => (PageEncoding::ForBitPack, DataType::Int64),
            STRING => {
                let len = u32::from_le_bytes(take(&mut body, 4)?.try_into().unwrap());
                if len == 0 {
                    (PageEncoding::Plain, DataType::Utf8)
                } else {
                    dictionary = Some(SharedDict::from_vector(decode_dict_vector(
                        take(&mut body, len as usize)?,
                        &DataType::Utf8,
                        false,
                    )?));
                    (PageEncoding::DictBitPack, DataType::Utf8)
                }
            }
            DECIMAL => (PageEncoding::Plain, DataType::Binary),
            _ => exn::bail!(invalid()),
        };
        let lane = PageEntry {
            layout: PageLayout::Single {
                encoding,
                codec: PageCodec::None,
            },
            ..entry.clone()
        };
        let scalar = Field::new(key, ty, true);
        let ctx = ColumnDecodeContext {
            field: &scalar,
            physical_type: crate::schema::physical_type_for_ir(&scalar.data_type),
            emit_narrow_i64: false,
            dict: dictionary.as_ref(),
            fsst: None,
            page_offsets: None,
        };
        let values = match active {
            Some(rows) => decode_page_selected(body, &lane, ctx, rows, scratch)?,
            None => decode_page(body, &lane, ctx, scratch)?,
        };
        let values = if dictionary.is_some() {
            Vector::Flat(values.to_flat())
        } else {
            values
        };
        columns.push(Column { key, tag, values });
    }

    // Mount the residual once, then visit just the requested rows. A sparse
    // lookup distinguishes SQL NULL in the frame from an omitted object.
    let mut offsets = vec![None; n];
    let residual = if raw.is_empty() {
        None
    } else {
        let count = u16::from_le_bytes(take(&mut raw, 2)?.try_into().unwrap());
        if count == 0 || count as usize > n {
            exn::bail!(invalid());
        }
        let mut previous = None;
        for offset in 0..count {
            let row = u16::from_le_bytes(take(&mut raw, 2)?.try_into().unwrap()) as usize;
            if row >= n || previous.is_some_and(|prev| prev >= row) {
                exn::bail!(invalid());
            }
            offsets[row] = Some(offset);
            previous = Some(row);
        }
        let residual_page = PageEntry {
            layout: PageLayout::Single {
                encoding: PageEncoding::Plain,
                codec: PageCodec::None,
            },
            num_rows: u32::from(count),
            ..entry.clone()
        };
        let residual_ctx = ColumnDecodeContext {
            field,
            physical_type: PhysicalType::Binary,
            emit_narrow_i64: false,
            dict: None,
            fsst: None,
            page_offsets: None,
        };
        Some(decode_page(raw, &residual_page, residual_ctx, scratch)?)
    };

    let len = active.map_or(n, <[u32]>::len);
    let mut result = VariantVectorBuilder::with_capacity_and_bytes(len, 0);
    let mut builder = VariantBuilder::new();
    for i in 0..len {
        let row = active.map_or(i, |rows| rows[i] as usize);
        let mut keys = 0;
        if let (Some(frame), Some(offset)) = (&residual, offsets[row]) {
            let value = frame.variant_at(offset as usize);
            let Some(VariantRef::Object(object)) = value else {
                if columns.iter().any(|c| !c.values.is_null(i)) {
                    exn::bail!(invalid());
                }
                match value {
                    Some(v) => result.try_append_variant(v).map_err(IoError::from_vector)?,
                    None => result.append_null(),
                }
                continue;
            };
            builder.begin_object();
            for (key, v) in object.iter() {
                builder.add_string(key).map_err(IoError::from)?;
                builder.add_value(v).map_err(IoError::from)?;
                keys += 1;
            }
        } else {
            builder.begin_object();
        }
        for column in &columns {
            if !column.values.is_null(i) {
                column.append(i, &mut builder)?;
                keys += 1;
            }
        }
        if builder.end_object_with_key_count().map_err(IoError::from)? != keys {
            exn::bail!(invalid());
        }
        result
            .try_append_builder(&mut builder)
            .map_err(IoError::from_vector)?;
    }
    Ok(Vector::Flat(result.finish()))
}
