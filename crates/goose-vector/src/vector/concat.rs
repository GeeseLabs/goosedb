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

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::hash::TableMap;

use crate::VectorError;
use crate::bitmap::Bitmap;
use crate::bitmap::MutableBitmap;
use crate::buffer::AlignedBuffer;
use crate::buffer::MutableBuffer;
use crate::vector::BinaryView;
use crate::vector::ConstantVector;
use crate::vector::DictionaryVector;
use crate::vector::FlatVector;
use crate::vector::StringBuffer;
use crate::vector::StringView;
use crate::vector::VariantSlice;
use crate::vector::VariantVectorBuilder;
use crate::vector::Vector;
use crate::vector::string_view::checked_vector_u32;

fn map_byte_buffers(
    buffers: &[StringBuffer],
    backing: &mut Vec<StringBuffer>,
    known: &mut TableMap<(usize, usize), u32>,
    overflow_msg: &'static str,
) -> exn::Result<Vec<u32>, VectorError> {
    let mut mapping = Vec::with_capacity(buffers.len());
    for buf in buffers {
        let id = match known.entry(buf.identity_key()) {
            std::collections::hash_map::Entry::Occupied(e) => *e.get(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let id = u32::try_from(backing.len())
                    .map_err(|_| VectorError::overflow(overflow_msg))?;
                backing.push(buf.clone());
                *e.insert(id)
            }
        };
        mapping.push(id);
    }
    Ok(mapping)
}

type ByteViewParts<'a, V> = (
    &'a AlignedBuffer<V>,
    &'a Arc<Vec<StringBuffer>>,
    &'a Option<Bitmap>,
);

type ConcatByteViews<V> = (AlignedBuffer<V>, Arc<Vec<StringBuffer>>, Option<Bitmap>);

fn concat_byte_views<V>(
    vectors: &[&Vector],
    total_len: usize,
    nulls_mb: &mut Option<MutableBitmap>,
    overflow_msg: &'static str,
    extract_parts: impl Fn(&FlatVector) -> Option<ByteViewParts<'_, V>>,
    as_view_mut: impl Fn(&mut V) -> &mut StringView,
) -> exn::Result<ConcatByteViews<V>, VectorError>
where
    V: Copy + Default + Send + Sync + 'static,
{
    let mut out = MutableBuffer::with_capacity(total_len);
    let mut backing = Vec::new();
    let mut known = TableMap::default();
    for v in vectors {
        if let Vector::Dictionary(d) = *v
            && let Some((dict_views, buffers, val_nulls)) = extract_parts(d.values.as_ref())
        {
            let mapping = map_byte_buffers(buffers, &mut backing, &mut known, overflow_msg)?;
            let identity = mapping.iter().enumerate().all(|(i, &j)| i == j as usize);
            let dict_slice = dict_views.as_slice();
            let indices = d.indices.as_slice();
            let outer_nulls = d.nulls.as_ref();
            let inner_nulls = val_nulls.as_ref();
            for (row, &idx) in indices.iter().enumerate() {
                let outer_valid = outer_nulls.is_none_or(|bm| bm.is_set(row));
                let i = idx as usize;
                if !outer_valid {
                    if let Some(nmb) = nulls_mb {
                        nmb.push(false);
                    }
                    out.push(V::default());
                    continue;
                }
                if i >= dict_slice.len() {
                    exn::bail!(VectorError::data_corruption(
                        "Dictionary index out of bounds during concat"
                    ));
                }
                let inner_valid = inner_nulls.is_none_or(|bm| bm.is_set(i));
                if let Some(nmb) = nulls_mb {
                    nmb.push(inner_valid);
                }
                if !inner_valid {
                    out.push(V::default());
                    continue;
                }
                let mut view = dict_slice[i];
                if !identity {
                    let sv = as_view_mut(&mut view);
                    if !sv.is_inline() {
                        let (id, _) = sv.out_of_line_loc();
                        sv.set_buf_idx(mapping[id as usize]);
                    }
                }
                out.push(view);
            }
            continue;
        }
        let flat = v.try_to_flat_shared()?;
        let Some((views, buffers, nulls)) = extract_parts(&flat) else {
            exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
        };
        if let Some(nmb) = nulls_mb {
            nmb.append_range(nulls.as_ref(), views.len());
        }
        let mapping = map_byte_buffers(buffers, &mut backing, &mut known, overflow_msg)?;
        if mapping.iter().enumerate().all(|(i, &j)| i == j as usize) {
            out.extend_from_slice(views.as_slice());
        } else {
            for mut view in views.as_slice().iter().copied() {
                let sv = as_view_mut(&mut view);
                if !sv.is_inline() {
                    let (id, _) = sv.out_of_line_loc();
                    sv.set_buf_idx(mapping[id as usize]);
                }
                out.push(view);
            }
        }
    }
    Ok((
        out.freeze(),
        Arc::new(backing),
        nulls_mb.take().map(MutableBitmap::freeze),
    ))
}

fn append_dedup_variant_slice(
    builder: &mut VariantVectorBuilder,
    seen: &mut TableMap<(usize, u32, u32), VariantSlice>,
    seen_guard: &mut crate::eval_memory::EvalScratchGuard,
    arena_ptr: usize,
    arena_bytes: &[u8],
    slice: VariantSlice,
) -> exn::Result<(), VectorError> {
    let key = (arena_ptr, slice.offset, slice.len);
    if let Some(&dest) = seen.get(&key) {
        return builder.try_append_slice(dest);
    }
    let dest = builder.try_append_variant_bytes_slice(slice.as_bytes(arena_bytes))?;
    if crate::eval_memory::is_active() && seen.len() == seen.capacity() {
        let next_cap = seen.capacity().max(8).saturating_mul(2);
        seen_guard.try_reserve_total(
            next_cap.saturating_mul(size_of::<((usize, u32, u32), VariantSlice)>() + 8),
        )?;
    }
    seen.insert(key, dest);
    Ok(())
}

fn concat_variant_vectors(
    vectors: &[&Vector],
    total_len: usize,
) -> exn::Result<FlatVector, VectorError> {
    let mut builder = VariantVectorBuilder::try_with_capacity(total_len)?;
    let mut seen: TableMap<(usize, u32, u32), VariantSlice> = TableMap::default();
    let mut seen_guard = crate::eval_memory::EvalScratchGuard::default();
    for v in vectors {
        match *v {
            Vector::Constant(c) => {
                if v.data_type() != DataType::Variant {
                    exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                }
                if c.len == 0 {
                    continue;
                }
                match c.value() {
                    ScalarValue::Null(_) => {
                        for _ in 0..c.len {
                            builder.append_null();
                        }
                    }
                    ScalarValue::Variant(vv) => {
                        let bytes = vv.as_bytes();
                        let len = checked_vector_u32(bytes.len(), "Variant payload")?;
                        let key = (bytes.as_ptr() as usize, 0, len);
                        let (dest, remaining) = if let Some(&dest) = seen.get(&key) {
                            (dest, c.len)
                        } else {
                            let dest = builder.try_append_variant_bytes_slice(bytes)?;
                            if crate::eval_memory::is_active() && seen.len() == seen.capacity() {
                                let next_cap = seen.capacity().max(8).saturating_mul(2);
                                seen_guard.try_reserve_total(next_cap.saturating_mul(
                                    size_of::<((usize, u32, u32), VariantSlice)>() + 8,
                                ))?;
                            }
                            seen.insert(key, dest);
                            (dest, c.len - 1)
                        };
                        for _ in 0..remaining {
                            builder.try_append_slice(dest)?;
                        }
                    }
                    _ => exn::bail!(VectorError::type_mismatch("Type mismatch during concat")),
                }
            }
            Vector::Dictionary(d) => {
                let FlatVector::Variant {
                    slices,
                    arena,
                    nulls: val_nulls,
                } = d.values.as_ref()
                else {
                    exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                };
                let arena_ptr = arena.as_ptr() as usize;
                let arena_bytes = arena.as_slice();
                let dict_slices = slices.as_slice();
                let outer_nulls = d.nulls.as_ref();
                let inner_nulls = val_nulls.as_ref();
                for (row, &idx) in d.indices.as_slice().iter().enumerate() {
                    if outer_nulls.is_some_and(|n| !n.is_set(row)) {
                        builder.append_null();
                        continue;
                    }
                    let i = idx as usize;
                    if i >= dict_slices.len() {
                        exn::bail!(VectorError::data_corruption(
                            "Dictionary index out of bounds during concat"
                        ));
                    }
                    if inner_nulls.is_some_and(|n| !n.is_set(i)) {
                        builder.append_null();
                        continue;
                    }
                    append_dedup_variant_slice(
                        &mut builder,
                        &mut seen,
                        &mut seen_guard,
                        arena_ptr,
                        arena_bytes,
                        dict_slices[i],
                    )?;
                }
            }
            Vector::Flat(FlatVector::Variant {
                slices,
                arena,
                nulls,
            }) => {
                let arena_ptr = arena.as_ptr() as usize;
                let arena_bytes = arena.as_slice();
                for (i, &slice) in slices.as_slice().iter().enumerate() {
                    if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                        builder.append_null();
                    } else {
                        append_dedup_variant_slice(
                            &mut builder,
                            &mut seen,
                            &mut seen_guard,
                            arena_ptr,
                            arena_bytes,
                            slice,
                        )?;
                    }
                }
            }
            Vector::Flat(_) => {
                exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
            }
        }
    }
    drop(seen);
    drop(seen_guard);
    builder.try_finish()
}

impl Vector {
    pub fn from_scalars(
        data_type: &DataType,
        scalars: &[ScalarValue],
    ) -> exn::Result<Self, VectorError> {
        if crate::eval_memory::is_active() {
            match data_type {
                DataType::Utf8 => {
                    let mut builder = crate::StringViewBuilder::try_with_capacity(scalars.len())?;
                    for scalar in scalars {
                        match scalar {
                            ScalarValue::Null(_) => builder.append_null(),
                            ScalarValue::Utf8(s) => builder.try_append_str(s)?,
                            other => {
                                return Err(VectorError::type_mismatch(format!(
                                    "Expected Utf8 scalar, got {other:?}"
                                ))
                                .into());
                            }
                        }
                    }
                    return Ok(Vector::Flat(builder.finish()));
                }
                DataType::Binary => {
                    let mut builder = crate::BinaryViewBuilder::try_with_capacity(scalars.len())?;
                    for scalar in scalars {
                        match scalar {
                            ScalarValue::Null(_) => builder.append_null(),
                            ScalarValue::Binary(b) => builder.try_append(b)?,
                            other => {
                                return Err(VectorError::type_mismatch(format!(
                                    "Expected Binary scalar, got {other:?}"
                                ))
                                .into());
                            }
                        }
                    }
                    return Ok(Vector::Flat(builder.finish()));
                }
                DataType::Variant => {
                    let mut bytes = 0usize;
                    let mut has_nulls = false;
                    for scalar in scalars {
                        match scalar {
                            ScalarValue::Null(_) => has_nulls = true,
                            ScalarValue::Variant(v) => {
                                bytes = bytes.saturating_add(v.as_bytes().len())
                            }
                            _ => exn::bail!(VectorError::type_mismatch("Expected Variant scalar")),
                        }
                    }
                    checked_vector_u32(bytes, "Variant arena")?;
                    let n = scalars.len();
                    let null_bytes = if has_nulls { n.div_ceil(8) } else { 0 };
                    crate::eval_memory::try_reserve_eval_bytes(
                        n.saturating_mul(size_of::<VariantSlice>())
                            .saturating_add(bytes)
                            .saturating_add(null_bytes),
                    )?;
                    let mut arena = MutableBuffer::with_capacity(bytes);
                    let mut nulls = has_nulls.then(|| MutableBitmap::new_all_unset(n));
                    let slices = AlignedBuffer::from_fn(n, |i| {
                        let ScalarValue::Variant(value) = &scalars[i] else {
                            return VariantSlice::default();
                        };
                        if let Some(valid) = &mut nulls {
                            valid.set(i);
                        }
                        let slice = VariantSlice {
                            offset: arena.len() as u32,
                            len: value.as_bytes().len() as u32,
                        };
                        arena.extend_from_slice(value.as_bytes());
                        slice
                    });
                    return Ok(Vector::Flat(FlatVector::Variant {
                        slices,
                        arena: arena.freeze(),
                        nulls: nulls.map(MutableBitmap::freeze),
                    }));
                }
                _ => {
                    let n = scalars.len();
                    let values = match data_type {
                        DataType::Null => n.saturating_mul(size_of::<StringView>()),
                        DataType::Boolean => n.div_ceil(8),
                        _ => n.saturating_mul(data_type.nominal_byte_width()),
                    };
                    crate::eval_memory::try_reserve_eval_bytes(
                        values.saturating_add(n.div_ceil(8)),
                    )?;
                }
            }
        }
        // A materialized input already knows its payload length. Reserving these slabs
        // exactly avoids charging unused capacity to a subsequent bounded operator.
        let bytes = match data_type {
            DataType::Utf8 => scalars
                .iter()
                .filter_map(|s| match s {
                    ScalarValue::Utf8(s) if s.len() > StringView::INLINE_MAX => Some(s.len()),
                    _ => None,
                })
                .sum(),
            DataType::Binary => scalars
                .iter()
                .filter_map(|s| match s {
                    ScalarValue::Binary(s) if s.len() > StringView::INLINE_MAX => Some(s.len()),
                    _ => None,
                })
                .sum(),
            _ => 0,
        };
        let mut builder = crate::ColumnBuilder::with_byte_capacity(
            data_type,
            scalars.len(),
            bytes.min(1024 * 1024),
        );
        for scalar in scalars {
            builder.append_scalar(scalar)?;
        }
        Ok(builder.finish())
    }

    /// Concat multiple vectors of the same DataType, preserving an identical `Vector::Constant`
    /// or a shared `Vector::Dictionary` when every non-empty input qualifies.
    pub fn concat(data_type: &DataType, vectors: &[&Vector]) -> exn::Result<Vector, VectorError> {
        let total_len: usize = vectors.iter().map(|v| v.len()).sum();
        if total_len == 0 {
            return Ok(Vector::new_null(data_type.clone(), 0));
        }
        // Fast path: when all non-empty inputs are Constant vectors with the exact same
        // type and bit-identical scalar value, return a single Constant vector without allocating.
        let mut shared_const: Option<&ConstantVector> = None;
        let mut all_same_const = true;
        for v in vectors {
            if v.is_empty() {
                if v.data_type() != *data_type {
                    all_same_const = false;
                    break;
                }
                continue;
            }
            match *v {
                Vector::Constant(c) if v.data_type() == *data_type => match shared_const {
                    None => shared_const = Some(c),
                    Some(first) if first.same_value(c) => {}
                    Some(_) => {
                        all_same_const = false;
                        break;
                    }
                },
                _ => {
                    all_same_const = false;
                    break;
                }
            }
        }
        if all_same_const && let Some(first) = shared_const {
            return Ok(Vector::Constant(first.with_len(total_len)));
        }
        // Fast path: when all non-empty inputs are Dictionary vectors sharing the exact same
        // `Arc<FlatVector>` values allocation (and matching `data_type`), concatenate only indices
        // and outer nulls instead of flattening strings/values.
        let mut shared_dict_values: Option<&Arc<FlatVector>> = None;
        let mut all_shared_dict = true;
        for v in vectors {
            if v.is_empty() {
                if v.data_type() != *data_type {
                    all_shared_dict = false;
                    break;
                }
                continue;
            }
            match *v {
                Vector::Dictionary(d) if d.values.data_type() == *data_type => {
                    match shared_dict_values {
                        None => shared_dict_values = Some(&d.values),
                        Some(first) if Arc::ptr_eq(first, &d.values) => {}
                        Some(_) => {
                            all_shared_dict = false;
                            break;
                        }
                    }
                }
                _ => {
                    all_shared_dict = false;
                    break;
                }
            }
        }
        if all_shared_dict && let Some(shared_values) = shared_dict_values {
            let dict_len = shared_values.len();
            let mut out_indices = MutableBuffer::<u32>::with_capacity(total_len);
            let any_outer_null = vectors.iter().any(|v| {
                matches!(
                    v,
                    Vector::Dictionary(d) if !d.indices.is_empty() && d.nulls.is_some()
                )
            });
            let mut out_nulls = any_outer_null.then(|| MutableBitmap::with_capacity(total_len));
            for v in vectors {
                if v.is_empty() {
                    continue;
                }
                let Vector::Dictionary(d) = *v else {
                    unreachable!("checked shared dictionary fast path");
                };
                let indices = d.indices.as_slice();
                let outer_nulls = d.nulls.as_ref();
                for (row, &idx) in indices.iter().enumerate() {
                    if (idx as usize) >= dict_len && outer_nulls.is_none_or(|bm| bm.is_set(row)) {
                        exn::bail!(VectorError::data_corruption(
                            "Dictionary index out of bounds during concat"
                        ));
                    }
                }
                out_indices.extend_from_slice(indices);
                if let Some(nmb) = &mut out_nulls {
                    nmb.append_range(outer_nulls, indices.len());
                }
            }
            return Ok(Vector::Dictionary(DictionaryVector {
                indices: out_indices.freeze(),
                values: Arc::clone(shared_values),
                nulls: out_nulls.map(|b| b.freeze()),
            }));
        }
        let any_null = vectors.iter().any(|v| v.may_have_nulls());
        let mut nulls_mb = if any_null {
            Some(MutableBitmap::with_capacity(total_len))
        } else {
            None
        };

        macro_rules! concat_prim {
            ($variant:ident, $ty:ty $(, $field:ident=$extra:expr)*) => {{
                let mut out = MutableBuffer::<$ty>::with_capacity(total_len);
                for v in vectors {
                    let flat = v.to_flat();
                    if let FlatVector::$variant { values, nulls, .. } = flat {
                        if v.data_type() != *data_type {
                            exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                        }
                        out.extend_from_slice(values.as_slice());
                        if let Some(nmb) = &mut nulls_mb {
                            nmb.append_range(nulls.as_ref(), values.len());
                        }
                    } else {
                        exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                    }
                }
                FlatVector::$variant {
                    values: out.freeze(),
                    $($field:$extra,)*
                    nulls: nulls_mb.map(|b| b.freeze()),
                }
            }};
        }

        let flat = match data_type {
            DataType::Boolean => {
                let mut out = MutableBitmap::with_capacity(total_len);
                for v in vectors {
                    let flat = v.to_flat();
                    if let FlatVector::Boolean { values, nulls } = flat {
                        let len = values.len();
                        out.append_range(Some(&values), len);
                        if let Some(nmb) = &mut nulls_mb {
                            nmb.append_range(nulls.as_ref(), len);
                        }
                    } else {
                        exn::bail!(VectorError::type_mismatch("Type mismatch during concat"));
                    }
                }
                FlatVector::Boolean {
                    values: out.freeze(),
                    nulls: nulls_mb.map(|b| b.freeze()),
                }
            }
            DataType::Int32 => concat_prim!(Int32, i32),
            DataType::Int8 => concat_prim!(Int8, i8),
            DataType::Int16 => concat_prim!(Int16, i16),
            DataType::UInt8 => concat_prim!(UInt8, u8),
            DataType::UInt16 => concat_prim!(UInt16, u16),
            DataType::UInt32 => concat_prim!(UInt32, u32),
            DataType::UInt64 => concat_prim!(UInt64, u64),
            DataType::Int64 => concat_prim!(Int64, i64),
            DataType::Float32 => concat_prim!(Float32, f32),
            DataType::Decimal(p, s) => concat_prim!(Decimal128, i128, precision = *p, scale = *s),
            DataType::Float64 => concat_prim!(Float64, f64),
            DataType::Date32 => concat_prim!(Date32, i32),
            DataType::TimestampMicros => concat_prim!(TimestampMicros, i64),
            DataType::Utf8 => {
                let mut all_ascii = true;
                for v in vectors {
                    all_ascii &= match *v {
                        Vector::Flat(FlatVector::Utf8 { is_ascii, .. }) => *is_ascii,
                        Vector::Dictionary(d) => {
                            matches!(d.values.as_ref(), FlatVector::Utf8 { is_ascii: true, .. })
                        }
                        Vector::Constant(c) => match c.value() {
                            ScalarValue::Utf8(s) => s.is_ascii(),
                            ScalarValue::Null(_) => true,
                            _ => false,
                        },
                        _ => false,
                    };
                }
                let (views, buffers, nulls) = concat_byte_views(
                    vectors,
                    total_len,
                    &mut nulls_mb,
                    "Too many UTF-8 backing buffers",
                    |flat| match flat {
                        FlatVector::Utf8 {
                            views,
                            buffers,
                            nulls,
                            ..
                        } => Some((views, buffers, nulls)),
                        _ => None,
                    },
                    |view| view,
                )?;
                FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls,
                    is_ascii: all_ascii,
                }
            }
            DataType::Binary => {
                let (views, buffers, nulls) = concat_byte_views(
                    vectors,
                    total_len,
                    &mut nulls_mb,
                    "Too many Binary backing buffers",
                    |flat| match flat {
                        FlatVector::Binary {
                            views,
                            buffers,
                            nulls,
                        } => Some((views, buffers, nulls)),
                        _ => None,
                    },
                    |view: &mut BinaryView| &mut view.0,
                )?;
                FlatVector::Binary {
                    views,
                    buffers,
                    nulls,
                }
            }
            DataType::Variant => concat_variant_vectors(vectors, total_len)?,
            DataType::Null => return Ok(Vector::new_null(DataType::Null, total_len)),
            _ => exn::bail!(VectorError::type_mismatch(format!(
                "Unsupported DataType during concat: {data_type:?}"
            ))),
        };
        Ok(Vector::Flat(flat))
    }
}
