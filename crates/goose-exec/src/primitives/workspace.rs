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

//! Shared vector slicing and workspace memory accounting helpers.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;

/// Byte footprint of `len` flat column descriptors (excluding variable-width payload slabs).
pub(crate) fn descriptor_bytes(ty: &DataType, len: usize) -> usize {
    match ty {
        DataType::Boolean => len.div_ceil(8),
        DataType::Int8 | DataType::UInt8 => len,
        DataType::Int16 | DataType::UInt16 => len.saturating_mul(2),
        DataType::Int32 | DataType::UInt32 | DataType::Float32 | DataType::Date32 => {
            len.saturating_mul(4)
        }
        DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::TimestampMicros => {
            len.saturating_mul(8)
        }
        DataType::Decimal(..) => len.saturating_mul(16),
        DataType::Null | DataType::Utf8 | DataType::Binary => {
            len.saturating_mul(std::mem::size_of::<goose_vector::StringView>())
        }
        DataType::Variant => len.saturating_mul(std::mem::size_of::<goose_vector::VariantSlice>()),
        _ => len.saturating_mul(ty.nominal_byte_width()),
    }
}

/// Heap bytes owned by a slice of [`ScalarValue`]s, including both the slice entries and
/// variable-width backing buffers.
pub fn scalar_slice_bytes(vals: &[ScalarValue]) -> usize {
    let base = vals
        .len()
        .saturating_mul(std::mem::size_of::<ScalarValue>());
    let heap = vals.iter().fold(0usize, |acc, v| match v {
        ScalarValue::Utf8(s) => acc.saturating_add(s.capacity()),
        ScalarValue::Variant(value) => acc.saturating_add(value.as_bytes().len()),
        ScalarValue::Binary(value) => acc.saturating_add(value.capacity()),
        _ => acc,
    });
    base.saturating_add(heap)
}

/// Heap bytes `get_scalar(row)` allocates for a variable-width value, read from the vector
/// without copying the value.
pub fn value_heap_bytes(vector: &Vector, row: usize) -> usize {
    match vector.decoded_row(row) {
        Some(goose_vector::DecodedRow::Constant(constant)) => {
            scalar_slice_bytes(std::slice::from_ref(constant))
                .saturating_sub(std::mem::size_of::<ScalarValue>())
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, .. }, i)) => {
            views[i].len as usize
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Binary { views, .. }, i)) => {
            views[i].0.len as usize
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Variant { slices, .. }, i)) => {
            slices[i].len as usize
        }
        _ => 0,
    }
}

pub(crate) fn constant_payload_bytes(vec: &Vector) -> usize {
    let Vector::Constant(c) = vec else {
        return 0;
    };
    match c.value() {
        ScalarValue::Utf8(s) if s.len() > 12 => s.len(),
        ScalarValue::Binary(b) if b.len() > 12 => b.len(),
        ScalarValue::Variant(v) => v.as_bytes().len(),
        _ => 0,
    }
}

/// Estimates temporary workspace bytes required to flatten `vec` into a flat vector.
pub fn flatten_workspace_bytes(vec: &Vector) -> usize {
    match vec {
        Vector::Flat(_) => 0,
        Vector::Constant(c) => {
            let desc = descriptor_bytes(&c.value().data_type(), c.len);
            let nulls = if c.value().is_null() {
                c.len.div_ceil(8)
            } else {
                0
            };
            desc.saturating_add(nulls)
                .saturating_add(constant_payload_bytes(vec))
        }
        Vector::Dictionary(_) => vec.dictionary_decode_bytes(vec.len().div_ceil(8)),
    }
}

/// Estimates temporary workspace bytes required to concatenate `parts` into a single vector.
pub fn concat_workspace_bytes(parts: &[Vector]) -> usize {
    if parts.is_empty() {
        return 0;
    }
    let total_len: usize = parts.iter().map(|p| p.len()).sum();
    let ty = parts[0].data_type();
    if let Vector::Constant(first) = &parts[0]
        && parts
            .iter()
            .all(|p| matches!(p, Vector::Constant(c) if first.same_value(c)))
    {
        return 0;
    }
    if let Vector::Dictionary(first) = &parts[0]
        && parts
            .iter()
            .all(|p| matches!(p, Vector::Dictionary(d) if Arc::ptr_eq(&first.values, &d.values)))
    {
        return total_len
            .saturating_mul(size_of::<u32>())
            .saturating_add(total_len.div_ceil(8));
    }
    let desc = descriptor_bytes(&ty, total_len);
    let any_null = parts.iter().any(|p| p.may_have_nulls());
    let nulls = if any_null { total_len.div_ceil(8) } else { 0 };
    let peak_part_flat = parts
        .iter()
        .map(|p| {
            let flat = flatten_workspace_bytes(p);
            // Byte-view concat retains these copies in the output slabs
            // accounted for below. Only descriptors are temporary.
            if matches!(ty, DataType::Utf8 | DataType::Binary) {
                flat.saturating_sub(constant_payload_bytes(p))
            } else {
                flat
            }
        })
        .max()
        .unwrap_or(0);
    if ty == DataType::Variant {
        // `VariantVectorBuilder::finish` copies its arena once during finalization.
        let variant_payload = parts
            .iter()
            .fold(0usize, |n, p| n.saturating_add(p.decoded_bytes()));
        return desc
            .saturating_add(nulls)
            .saturating_add(variant_payload.saturating_mul(3))
            .saturating_add(peak_part_flat);
    }
    // Byte-view concatenation remaps every source buffer, even if only
    // one view in the branch is selected. Include mapping, backing Vec
    // growth and the identity table with spare buckets during a rehash.
    let mut remap = 0usize;
    if matches!(ty, DataType::Utf8 | DataType::Binary) {
        let per_buffer = size_of::<u32>()
            + 4 * size_of::<goose_vector::StringBuffer>()
            + 4 * (size_of::<((usize, usize), u32)>() + 1);
        for part in parts {
            let count = match part {
                Vector::Flat(
                    FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. },
                ) => buffers.len(),
                Vector::Dictionary(dict) => match dict.values.as_ref() {
                    FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. } => {
                        buffers.len()
                    }
                    _ => 0,
                },
                Vector::Constant(_) => usize::from(constant_payload_bytes(part) != 0),
                _ => 0,
            };
            remap = remap.saturating_add(count.saturating_mul(per_buffer));
        }
    }
    let const_payload: usize = parts.iter().map(constant_payload_bytes).sum();
    desc.saturating_add(nulls)
        .saturating_add(remap)
        .saturating_add(const_payload)
        .saturating_add(peak_part_flat)
}

/// Slices only referenced columns of `batch` while keeping physical column indices stable
/// without cloning unrelated broadcasts.
pub(crate) fn slice_referenced_columns(
    batch: &RowVector,
    start: usize,
    len: usize,
    referenced: &[bool],
    memory: &mut MemoryReservation,
) -> exn::Result<RowVector, ExecError> {
    if len == batch.num_rows {
        return Ok(batch.clone());
    }
    let mut columns = Vec::with_capacity(batch.columns.len());
    for (idx, col) in batch.columns.iter().enumerate() {
        let used = referenced.get(idx).copied().unwrap_or(false);
        columns.push(if used {
            memory.try_grow(constant_payload_bytes(col))?;
            col.slice(start, len)
        } else {
            Vector::new_null(col.data_type(), len)
        });
    }
    Ok(RowVector {
        schema: batch.schema.clone(),
        columns,
        num_rows: len,
        selection: batch
            .selection
            .as_ref()
            .map(|s| s.slice(start, len))
            .filter(|s| !s.is_all_selected()),
    })
}
