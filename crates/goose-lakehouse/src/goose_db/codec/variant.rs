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

//! Thin `goose_vector::Vector` <-> `goose_format::paged` `VariantShredded` bridge.

use exn::Result;
use goose_format::FormatError;
use goose_format::paged::DecodedShreddedVariantPage;
use goose_format::paged::ShredScalar;
use goose_format::paged::VARIANT_SHRED_MAX_ROWS;
use goose_format::paged::encode_shredded_variant_page;
use goose_format::paged::select_frequent_shred_fields;
use goose_ir::VariantBuilder;
use goose_ir::VariantRef;
use goose_vector::FlatVector;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::encode::bit_slice;
use crate::goose_db::codec::error::FormatResultExt as _;

fn to_shred_scalar(v: VariantRef<'_>) -> Option<ShredScalar<'_>> {
    Some(match v {
        VariantRef::Int(i) => ShredScalar::Int(i),
        VariantRef::UInt(u) => ShredScalar::UInt(u),
        VariantRef::Float(f) => ShredScalar::Float(f),
        VariantRef::Boolean(b) => ShredScalar::Bool(b),
        VariantRef::String(s) => ShredScalar::String(s),
        VariantRef::Decimal(v, s) => ShredScalar::Decimal(v, s),
        _ => return None,
    })
}

pub(crate) fn encode(vector: &Vector) -> Result<Option<Vec<u8>>, IoError> {
    let n = vector.len();
    if !(16..=VARIANT_SHRED_MAX_ROWS).contains(&n) {
        return Ok(None);
    }
    let fields = select_frequent_shred_fields(n, |row, emit| {
        if let Some(VariantRef::Object(object)) = vector.variant_at(row) {
            for (key, v) in object.iter().take(64) {
                if let Some(scalar) = to_shred_scalar(v) {
                    emit(key, scalar.tag());
                }
            }
        }
    });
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
                        && let Some(scalar) = to_shred_scalar(v)
                        && scalar.tag() == fields[index].1
                    {
                        columns[index][row] = Some(scalar);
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

    let residual_flat = residual.finish();
    let FlatVector::Variant {
        slices,
        arena,
        nulls,
    } = &residual_flat
    else {
        unreachable!("VariantVectorBuilder produces FlatVector::Variant");
    };
    let out = encode_shredded_variant_page(
        &fields,
        &columns,
        &rows,
        nulls.as_ref().map(bit_slice),
        |i| {
            let s = slices[i];
            let start = s.offset as usize;
            &arena[start..start + s.len as usize]
        },
    )
    .into_io()?;
    Ok(Some(out))
}

fn invalid_fmt() -> FormatError {
    FormatError::data_corruption("Invalid Goose shredded Variant page")
}

pub(crate) fn assemble_shredded(
    decoded: DecodedShreddedVariantPage<'_>,
    num_rows: usize,
    active: Option<&[u32]>,
) -> Result<Vector, FormatError> {
    let len = active.map_or(num_rows, <[u32]>::len);
    let mut result = VariantVectorBuilder::with_capacity_and_bytes(len, 0);
    let mut builder = VariantBuilder::new();
    for i in 0..len {
        let row = active.map_or(i, |rows| rows[i] as usize);
        let mut keys = 0;
        if let Some(offset) = decoded.residual_offsets[row] {
            let raw_residual = decoded.residual_rows[offset as usize];
            let parsed = raw_residual
                .map(|b| VariantRef::from_bytes(b).map_err(|_| invalid_fmt()))
                .transpose()?;
            let Some(VariantRef::Object(object)) = parsed else {
                if decoded.columns.iter().any(|c| !c.is_null(i)) {
                    exn::bail!(invalid_fmt());
                }
                match parsed {
                    Some(v) => result
                        .try_append_variant(v)
                        .map_err(|e| FormatError::internal(e.to_string()))?,
                    None => result.append_null(),
                }
                continue;
            };
            builder.begin_object();
            for (key, v) in object.iter() {
                builder
                    .add_string(key)
                    .map_err(|e| FormatError::internal(e.to_string()))?;
                builder
                    .add_value(v)
                    .map_err(|e| FormatError::internal(e.to_string()))?;
                keys += 1;
            }
        } else {
            builder.begin_object();
        }
        for column in &decoded.columns {
            if !column.is_null(i) {
                builder
                    .add_string(column.key)
                    .map_err(|e| FormatError::internal(e.to_string()))?;
                match column.value_at(i)? {
                    ShredScalar::Int(v) => builder.add_i64(v),
                    ShredScalar::UInt(v) => builder.add_u64(v),
                    ShredScalar::Float(v) => builder.add_f64(v),
                    ShredScalar::Bool(v) => builder.add_bool(v),
                    ShredScalar::String(s) => builder
                        .add_string(s)
                        .map_err(|e| FormatError::internal(e.to_string()))?,
                    ShredScalar::Decimal(value, scale) => {
                        goose_ir::decimal::check_unbounded(value, scale)
                            .map_err(|_| invalid_fmt())?;
                        builder.add_decimal128(value, scale);
                    }
                }
                keys += 1;
            }
        }
        if builder
            .end_object_with_key_count()
            .map_err(|e| FormatError::internal(e.to_string()))?
            != keys
        {
            exn::bail!(invalid_fmt());
        }
        result
            .try_append_builder(&mut builder)
            .map_err(|e| FormatError::internal(e.to_string()))?;
    }
    Ok(Vector::Flat(result.finish()))
}
