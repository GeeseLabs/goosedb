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

//! Portable `.goose` `VariantShredded` page encoder and decoder (zero `goose-variant` dependency).

use std::collections::BTreeMap;
use std::collections::HashMap;

use exn::Result;

use crate::FormatError;
use crate::paged::BitSlice;
use crate::paged::decode::decode_for_i64_into;
use crate::paged::decode_bytes::decode_dict_header;
use crate::paged::decode_dict_codes_into;
use crate::paged::decode_dict_codes_selected_into;
use crate::paged::decode_null_header_selected_words;
use crate::paged::decode_null_header_words;
use crate::paged::encode_bytes::encode_dict_codes_body;
use crate::paged::encode_dict_sidecar;
use crate::paged::encode_i64_for_body;
use crate::paged::encode_null_header_with;
use crate::paged::encode_utf8_plain_body;
use crate::paged::page_len;
use crate::paged::visit_dict_bytes;
use crate::paged::visit_plain_bytes;

pub const VARIANT_SHRED_MAX_COLUMNS: usize = 8;
pub const VARIANT_SHRED_MAX_ROWS: usize = 4096;

/// Subtype tag stored on disk for each shredded Variant object field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum ShredTag {
    Int = 1,
    UInt = 2,
    Float = 3,
    Bool = 4,
    String = 5,
    Decimal = 6,
}

impl ShredTag {
    fn from_byte(b: u8) -> Result<Self, FormatError> {
        Ok(match b {
            1 => Self::Int,
            2 => Self::UInt,
            3 => Self::Float,
            4 => Self::Bool,
            5 => Self::String,
            6 => Self::Decimal,
            _ => exn::bail!(invalid()),
        })
    }
}

/// Portable scalar value extracted from a Variant object field for shredded encoding.
#[derive(Clone, Copy, Debug)]
pub enum ShredScalar<'a> {
    Int(i64),
    UInt(u64),
    Float(f64),
    Bool(bool),
    String(&'a str),
    Decimal(i128, i8),
}

impl ShredScalar<'_> {
    #[inline]
    pub const fn tag(&self) -> ShredTag {
        match self {
            Self::Int(_) => ShredTag::Int,
            Self::UInt(_) => ShredTag::UInt,
            Self::Float(_) => ShredTag::Float,
            Self::Bool(_) => ShredTag::Bool,
            Self::String(_) => ShredTag::String,
            Self::Decimal(..) => ShredTag::Decimal,
        }
    }
}

/// Selects up to `VARIANT_SHRED_MAX_COLUMNS` frequent `(key, tag)` pairs from up to 128 sampled
/// Variant object rows, sorted by `(key, tag)`.
pub fn select_frequent_shred_fields<'a>(
    n: usize,
    mut visit_sample_row: impl FnMut(usize, &mut dyn FnMut(&'a str, ShredTag)),
) -> Vec<(&'a str, ShredTag)> {
    let samples = n.min(128);
    if samples == 0 {
        return Vec::new();
    }
    let mut counts = BTreeMap::new();
    for i in 0..samples {
        let row = i * n / samples;
        let mut seen_in_row = 0usize;
        visit_sample_row(row, &mut |key, tag| {
            if seen_in_row < 64 && key.len() <= u8::MAX as usize {
                *counts.entry((key, tag)).or_insert(0usize) += 1;
            }
            seen_in_row += 1;
        });
    }
    let mut ranked: Vec<_> = counts
        .into_iter()
        .filter(|(_, c)| c * 4 >= samples)
        .collect();
    ranked.sort_by_key(|(_, c)| std::cmp::Reverse(*c));
    let mut chosen = Vec::new();
    for ((key, tag), _) in ranked {
        if !chosen.iter().any(|&(k, _)| k == key) {
            chosen.push((key, tag));
            if chosen.len() == VARIANT_SHRED_MAX_COLUMNS {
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
    values: &[Option<ShredScalar<'_>>],
) -> Result<Option<StringDictionary>, FormatError> {
    let mut entries = Vec::new();
    let mut codes = Vec::with_capacity(values.len());
    let mut index = HashMap::new();
    let mut valid = 0;
    for value in values {
        if let Some(ShredScalar::String(text)) = value {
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

fn encode_shred_column(
    tag: ShredTag,
    values: &[Option<ShredScalar<'_>>],
    out: &mut Vec<u8>,
) -> Result<(), FormatError> {
    let len = values.len();
    let has_nulls = values.iter().any(Option::is_none);
    if tag == ShredTag::String {
        if let Some(StringDictionary {
            bytes: dictionary,
            codes,
        }) = string_dictionary(values)?
        {
            out.extend_from_slice(&page_len(dictionary.len())?.to_le_bytes());
            out.extend_from_slice(&dictionary);
            encode_null_header_with(len, has_nulls, |i| values[i].is_some(), out);
            encode_dict_codes_body(&codes, out);
            return Ok(());
        }
        out.extend_from_slice(&0u32.to_le_bytes());
    }
    encode_null_header_with(len, has_nulls, |i| values[i].is_some(), out);
    match tag {
        ShredTag::String => encode_utf8_plain_body(
            len,
            |i| match values[i] {
                Some(ShredScalar::String(s)) => Some(s.as_bytes()),
                _ => None,
            },
            out,
        ),
        ShredTag::Decimal => {
            let mut bytes = vec![[0u8; 17]; len];
            for (slot, v) in bytes.iter_mut().zip(values) {
                if let Some(ShredScalar::Decimal(value, scale)) = v {
                    slot[..16].copy_from_slice(&value.to_le_bytes());
                    slot[16] = *scale as u8;
                }
            }
            encode_utf8_plain_body(len, |i| values[i].map(|_| bytes[i].as_slice()), out);
        }
        _ => {
            let ints: Vec<i64> = values
                .iter()
                .map(|v| match v {
                    Some(ShredScalar::Int(i)) => *i,
                    Some(ShredScalar::UInt(i)) => *i as i64,
                    Some(ShredScalar::Float(f)) => f.to_bits() as i64,
                    Some(ShredScalar::Bool(b)) => i64::from(*b),
                    _ => 0,
                })
                .collect();
            encode_i64_for_body(&ints, |i| values[i].is_some(), out);
        }
    }
    Ok(())
}

/// Serializes shredded Variant columns and optional residual rows into `.goose` `VariantShredded`
/// wire format.
pub fn encode_shredded_variant_page<'a>(
    fields: &[(&str, ShredTag)],
    columns: &[Vec<Option<ShredScalar<'_>>>],
    residual_rows: &[u16],
    residual_nulls: Option<BitSlice<'_>>,
    residual_bytes: impl Fn(usize) -> &'a [u8],
) -> Result<Vec<u8>, FormatError> {
    let mut out = vec![fields.len() as u8];
    for (&(key, tag), values) in fields.iter().zip(columns) {
        out.extend_from_slice(&[tag as u8, key.len() as u8]);
        out.extend_from_slice(key.as_bytes());
        let pos = out.len();
        out.extend_from_slice(&[0; 4]);
        encode_shred_column(tag, values, &mut out)?;
        let len = page_len(out.len() - pos - 4)?;
        out[pos..pos + 4].copy_from_slice(&len.to_le_bytes());
    }
    if !residual_rows.is_empty() {
        let rlen = residual_rows.len();
        out.extend_from_slice(&(rlen as u16).to_le_bytes());
        for &row in residual_rows {
            out.extend_from_slice(&row.to_le_bytes());
        }
        let rnulls = encode_null_header_with(
            rlen,
            residual_nulls.is_some(),
            |i| residual_nulls.is_none_or(|b| b.is_set(i)),
            &mut out,
        );
        if (rnulls as usize) < rlen {
            encode_utf8_plain_body(
                rlen,
                |i| {
                    residual_nulls
                        .is_none_or(|b| b.is_set(i))
                        .then(|| residual_bytes(i))
                },
                &mut out,
            );
        }
    }
    Ok(out)
}

fn invalid() -> FormatError {
    FormatError::data_corruption("Invalid Goose shredded Variant page")
}

fn take<'a>(raw: &mut &'a [u8], len: usize) -> Result<&'a [u8], FormatError> {
    let (bytes, rest) = raw.split_at_checked(len).ok_or_else(invalid)?;
    *raw = rest;
    Ok(bytes)
}

/// Decoded payload of one shredded Variant sub-column.
pub enum DecodedShredValues<'a> {
    AllNull,
    Int64(Vec<i64>),
    Utf8Plain(Vec<&'a str>),
    Utf8Dict { dict: Vec<String>, codes: Vec<u32> },
    Decimal128(Vec<(i128, i8)>),
}

/// One decoded shredded Variant sub-column aligned to the output rows (`0..out_len`).
pub struct DecodedShredColumn<'a> {
    pub key: &'a str,
    pub tag: ShredTag,
    pub nulls: Option<Vec<u64>>,
    pub values: DecodedShredValues<'a>,
}

impl<'a> DecodedShredColumn<'a> {
    #[inline]
    pub fn is_null(&self, row: usize) -> bool {
        if matches!(self.values, DecodedShredValues::AllNull) {
            return true;
        }
        self.nulls
            .as_ref()
            .is_some_and(|words| ((words[row >> 6] >> (row & 63)) & 1) == 0)
    }

    /// Returns the decoded scalar at non-null `row`.
    pub fn value_at(&self, row: usize) -> Result<ShredScalar<'_>, FormatError> {
        match (&self.values, self.tag) {
            (DecodedShredValues::Int64(vals), ShredTag::Int) => Ok(ShredScalar::Int(vals[row])),
            (DecodedShredValues::Int64(vals), ShredTag::UInt) => {
                Ok(ShredScalar::UInt(vals[row] as u64))
            }
            (DecodedShredValues::Int64(vals), ShredTag::Float) => {
                Ok(ShredScalar::Float(f64::from_bits(vals[row] as u64)))
            }
            (DecodedShredValues::Int64(vals), ShredTag::Bool) if matches!(vals[row], 0 | 1) => {
                Ok(ShredScalar::Bool(vals[row] != 0))
            }
            (DecodedShredValues::Utf8Plain(vals), ShredTag::String) => {
                Ok(ShredScalar::String(vals[row]))
            }
            (DecodedShredValues::Utf8Dict { dict, codes }, ShredTag::String) => {
                Ok(ShredScalar::String(&dict[codes[row] as usize]))
            }
            (DecodedShredValues::Decimal128(vals), ShredTag::Decimal) => {
                let (v, s) = vals[row];
                Ok(ShredScalar::Decimal(v, s))
            }
            _ => exn::bail!(invalid()),
        }
    }
}

/// Fully parsed and decoded `.goose` `VariantShredded` page ready for `VariantBuilder` assembly.
pub struct DecodedShreddedVariantPage<'a> {
    pub columns: Vec<DecodedShredColumn<'a>>,
    pub residual_offsets: Vec<Option<u16>>,
    pub residual_rows: Vec<Option<&'a [u8]>>,
}

/// Decodes a `.goose` `VariantShredded` page (full or `active` row subset) with zero
/// `goose-variant` dependency.
pub fn decode_shredded_variant_page<'a>(
    mut raw: &'a [u8],
    num_rows: usize,
    active: Option<&[u32]>,
    tmp_u64: &mut Vec<u64>,
) -> Result<DecodedShreddedVariantPage<'a>, FormatError> {
    let count = take(&mut raw, 1)?[0] as usize;
    if !(1..=VARIANT_SHRED_MAX_ROWS).contains(&num_rows)
        || !(1..=VARIANT_SHRED_MAX_COLUMNS).contains(&count)
        || active.is_some_and(|rows| rows.iter().any(|&row| row as usize >= num_rows))
    {
        exn::bail!(invalid());
    }
    let out_rows = active.map_or(num_rows, <[u32]>::len);
    let mut columns: Vec<DecodedShredColumn<'a>> = Vec::with_capacity(count);

    for _ in 0..count {
        let header = take(&mut raw, 2)?;
        let tag = ShredTag::from_byte(header[0])?;
        let key =
            std::str::from_utf8(take(&mut raw, header[1] as usize)?).map_err(|_| invalid())?;
        if columns.last().is_some_and(|c| c.key >= key) {
            exn::bail!(invalid());
        }
        let len = u32::from_le_bytes(take(&mut raw, 4)?.try_into().unwrap());
        let mut body = take(&mut raw, len as usize)?;

        let dict_entries = if tag == ShredTag::String {
            let dlen = u32::from_le_bytes(take(&mut body, 4)?.try_into().unwrap());
            if dlen == 0 {
                None
            } else {
                let dbytes = take(&mut body, dlen as usize)?;
                let (dcount, dbody) = decode_dict_header(dbytes)?;
                let mut entries = Vec::with_capacity(dcount);
                visit_dict_bytes(&dbody, dcount, "Utf8", |entry| {
                    let s = std::str::from_utf8(entry)
                        .map_err(|_| FormatError::data_corruption("Invalid UTF-8 in Goose dict"))?;
                    entries.push(s.to_owned());
                    Ok(())
                })?;
                Some(entries)
            }
        } else {
            None
        };

        let (nulls, body_start, all_null) = match active {
            None => decode_null_header_words(body, num_rows)?,
            Some(rows) => decode_null_header_selected_words(body, num_rows, rows)?,
        };
        let payload = &body[body_start..];
        let values = if all_null {
            DecodedShredValues::AllNull
        } else {
            let null_slice = nulls
                .as_deref()
                .map(|w| BitSlice::from_raw_parts(w, 0, out_rows));
            match tag {
                ShredTag::Int | ShredTag::UInt | ShredTag::Float | ShredTag::Bool => {
                    let mut vals = vec![0i64; out_rows];
                    decode_for_i64_into(payload, num_rows, active, &mut vals, |v| v)?;
                    DecodedShredValues::Int64(vals)
                }
                ShredTag::String => {
                    if let Some(dict) = dict_entries {
                        let mut codes = vec![0u32; out_rows];
                        match active {
                            None => {
                                decode_dict_codes_into(payload, num_rows, dict.len(), &mut codes)?
                            }
                            Some(rows) => decode_dict_codes_selected_into(
                                payload,
                                num_rows,
                                dict.len(),
                                rows,
                                &mut codes,
                            )?,
                        }
                        DecodedShredValues::Utf8Dict { dict, codes }
                    } else {
                        let mut vals = Vec::with_capacity(out_rows);
                        visit_plain_bytes(payload, num_rows, null_slice, active, tmp_u64, |row| {
                            match row {
                                None => vals.push(""),
                                Some(b) => {
                                    let s = std::str::from_utf8(b).map_err(|_| {
                                        FormatError::data_corruption("Invalid UTF-8 in Goose page")
                                    })?;
                                    vals.push(s);
                                }
                            }
                            Ok(())
                        })?;
                        DecodedShredValues::Utf8Plain(vals)
                    }
                }
                ShredTag::Decimal => {
                    let mut vals = Vec::with_capacity(out_rows);
                    visit_plain_bytes(payload, num_rows, null_slice, active, tmp_u64, |row| {
                        match row {
                            None => vals.push((0, 0)),
                            Some(b) => {
                                if b.len() != 17 {
                                    exn::bail!(invalid());
                                }
                                let value = i128::from_le_bytes(b[..16].try_into().unwrap());
                                let scale = b[16] as i8;
                                vals.push((value, scale));
                            }
                        }
                        Ok(())
                    })?;
                    DecodedShredValues::Decimal128(vals)
                }
            }
        };
        columns.push(DecodedShredColumn {
            key,
            tag,
            nulls,
            values,
        });
    }

    let mut residual_offsets = vec![None; num_rows];
    let mut residual_rows = Vec::new();
    if !raw.is_empty() {
        let rcount = u16::from_le_bytes(take(&mut raw, 2)?.try_into().unwrap());
        if rcount == 0 || rcount as usize > num_rows {
            exn::bail!(invalid());
        }
        let mut previous = None;
        for offset in 0..rcount {
            let row = u16::from_le_bytes(take(&mut raw, 2)?.try_into().unwrap()) as usize;
            if row >= num_rows || previous.is_some_and(|prev| prev >= row) {
                exn::bail!(invalid());
            }
            residual_offsets[row] = Some(offset);
            previous = Some(row);
        }
        let rlen = usize::from(rcount);
        let (rnulls, rbody_start, rall_null) = decode_null_header_words(raw, rlen)?;
        residual_rows.reserve(rlen);
        if rall_null {
            residual_rows.resize(rlen, None);
        } else {
            let null_slice = rnulls
                .as_deref()
                .map(|w| BitSlice::from_raw_parts(w, 0, rlen));
            visit_plain_bytes(
                &raw[rbody_start..],
                rlen,
                null_slice,
                None,
                tmp_u64,
                |row| {
                    residual_rows.push(row);
                    Ok(())
                },
            )?;
        }
    }

    Ok(DecodedShreddedVariantPage {
        columns,
        residual_offsets,
        residual_rows,
    })
}
