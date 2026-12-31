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

//! Decoder for `PageEncoding::VariantShredded` pages into `goose_vector::Vector`.

use exn::Result;
use goose_format::paged::PageCodec;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageEntry;
use goose_format::paged::PageLayout;
use goose_format::paged::VARIANT_SHREDDED_BOOL;
use goose_format::paged::VARIANT_SHREDDED_DECIMAL;
use goose_format::paged::VARIANT_SHREDDED_FLOAT;
use goose_format::paged::VARIANT_SHREDDED_INT;
use goose_format::paged::VARIANT_SHREDDED_MAX_COLUMNS;
use goose_format::paged::VARIANT_SHREDDED_MAX_ROWS;
use goose_format::paged::VARIANT_SHREDDED_STRING;
use goose_format::paged::VARIANT_SHREDDED_UINT;
use goose_format::schema::PhysicalType;
use goose_format::schema::physical_type_for_ir;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::VariantBuilder;
use goose_ir::VariantRef;
use goose_vector::FlatVector;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::decode::ColumnDecodeContext;
use crate::goose_db::codec::decode::PageDecodeScratch;
use crate::goose_db::codec::decode::decode_page;
use crate::goose_db::codec::decode::decode_page_selected;
use crate::goose_db::codec::decode_bytes::SharedDict;
use crate::goose_db::codec::decode_bytes::decode_dict_vector;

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
                    VARIANT_SHREDDED_INT => builder.add_i64(v),
                    VARIANT_SHREDDED_UINT => builder.add_u64(v as u64),
                    VARIANT_SHREDDED_FLOAT => builder.add_f64(f64::from_bits(v as u64)),
                    VARIANT_SHREDDED_BOOL if matches!(v, 0 | 1) => builder.add_bool(v != 0),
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
        || !(1..=VARIANT_SHREDDED_MAX_ROWS).contains(&n)
        || !(1..=VARIANT_SHREDDED_MAX_COLUMNS).contains(&count)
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
            VARIANT_SHREDDED_INT
            | VARIANT_SHREDDED_UINT
            | VARIANT_SHREDDED_FLOAT
            | VARIANT_SHREDDED_BOOL => (PageEncoding::ForBitPack, DataType::Int64),
            VARIANT_SHREDDED_STRING => {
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
            VARIANT_SHREDDED_DECIMAL => (PageEncoding::Plain, DataType::Binary),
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
            physical_type: physical_type_for_ir(&scalar.data_type),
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
