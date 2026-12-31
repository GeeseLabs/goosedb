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
use goose_ir::VariantBuilder;
use goose_ir::VariantRef;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::IoError;
use crate::paged::bitpack::encode_null_header;
use crate::paged::encode::page_len;
use crate::paged::encode_bytes::encode_dict_codes_body;
use crate::paged::encode_bytes::encode_dict_sidecar;
use crate::paged::encode_bytes::encode_utf8_plain_body;
use crate::paged::int_like::encode_i64_for_body;

pub const MAX_COLUMNS: usize = 8;
pub const MAX_ROWS: usize = 4096;

// Each tag denotes the original Variant subtype, independent of its physical lane.
pub const INT: u8 = 1;
pub const UINT: u8 = 2;
pub const FLOAT: u8 = 3;
pub const BOOL: u8 = 4;
pub const STRING: u8 = 5;
pub const DECIMAL: u8 = 6;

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
