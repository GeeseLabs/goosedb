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

use crate::bitmap::Bitmap;
use crate::bitmap::MutableBitmap;
use crate::buffer::AlignedBuffer;
use crate::buffer::MutableBuffer;
use crate::vector::BinaryView;
use crate::vector::BinaryViewBuilder;
use crate::vector::StringBuffer;
use crate::vector::StringView;
use crate::vector::StringViewBuilder;
use crate::vector::VariantSlice;
use crate::vector::VariantVectorBuilder;

#[derive(Clone, Debug)]
pub enum FlatVector {
    Boolean {
        values: Bitmap,
        nulls: Option<Bitmap>,
    },
    Int32 {
        values: AlignedBuffer<i32>,
        nulls: Option<Bitmap>,
    },
    Int8 {
        values: AlignedBuffer<i8>,
        nulls: Option<Bitmap>,
    },
    Int16 {
        values: AlignedBuffer<i16>,
        nulls: Option<Bitmap>,
    },
    UInt8 {
        values: AlignedBuffer<u8>,
        nulls: Option<Bitmap>,
    },
    UInt16 {
        values: AlignedBuffer<u16>,
        nulls: Option<Bitmap>,
    },
    UInt32 {
        values: AlignedBuffer<u32>,
        nulls: Option<Bitmap>,
    },
    UInt64 {
        values: AlignedBuffer<u64>,
        nulls: Option<Bitmap>,
    },
    Int64 {
        values: AlignedBuffer<i64>,
        nulls: Option<Bitmap>,
    },
    Float32 {
        values: AlignedBuffer<f32>,
        nulls: Option<Bitmap>,
    },
    Decimal128 {
        values: AlignedBuffer<i128>,
        precision: u8,
        scale: i8,
        nulls: Option<Bitmap>,
    },
    Float64 {
        values: AlignedBuffer<f64>,
        nulls: Option<Bitmap>,
    },
    Date32 {
        values: AlignedBuffer<i32>,
        nulls: Option<Bitmap>,
    },
    TimestampMicros {
        values: AlignedBuffer<i64>,
        nulls: Option<Bitmap>,
    },
    Utf8 {
        views: AlignedBuffer<StringView>,
        buffers: Arc<Vec<StringBuffer>>,
        nulls: Option<Bitmap>,
        /// Monotone sound invariant: when `true`, every non-null string in this vector is
        /// guaranteed to consist exclusively of ASCII bytes (`< 0x80`). `false` means unknown or
        /// contains non-ASCII UTF-8.
        is_ascii: bool,
    },
    Binary {
        views: AlignedBuffer<BinaryView>,
        buffers: Arc<Vec<StringBuffer>>,
        nulls: Option<Bitmap>,
    },
    Variant {
        slices: AlignedBuffer<VariantSlice>,
        arena: AlignedBuffer<u8>,
        nulls: Option<Bitmap>,
    },
}

/// Minimum retained slab/arena/buffer size before sparse slices are repacked so small slices
/// never pin multi-MB scan buffers.
pub(crate) const SPARSE_REPACK_MIN_BYTES: usize = 64 * 1024;

fn shrink_nulls(nulls: &Option<Bitmap>, tight: bool) -> Option<Option<Bitmap>> {
    nulls
        .as_ref()
        .and_then(|n| {
            if tight {
                n.detach_if_oversized()
            } else {
                n.shrink_if_sparse(SPARSE_REPACK_MIN_BYTES)
            }
        })
        .map(Some)
}

fn shrink_aligned<T: Copy + Default + Send + Sync + 'static>(
    buf: &AlignedBuffer<T>,
    tight: bool,
) -> Option<AlignedBuffer<T>> {
    if tight {
        buf.detach_if_oversized()
    } else {
        buf.shrink_if_sparse(SPARSE_REPACK_MIN_BYTES)
    }
}

fn sparse_live_bytes<T>(
    items: &[T],
    total_bytes: usize,
    nulls: Option<&Bitmap>,
    min_utilization_divisor: usize,
    tight: bool,
    mut ool_len: impl FnMut(&T) -> usize,
) -> Option<usize> {
    if !tight && total_bytes <= SPARSE_REPACK_MIN_BYTES {
        return None;
    }
    let mut live_bytes = 0usize;
    for (i, item) in items.iter().enumerate() {
        if nulls.is_some_and(|n| !n.is_set(i)) {
            continue;
        }
        live_bytes += ool_len(item);
    }
    let repacks = if tight {
        (live_bytes == 0 && total_bytes > 0) || total_bytes > live_bytes.saturating_add(4 * 1024)
    } else {
        live_bytes == 0 || live_bytes.saturating_mul(min_utilization_divisor) < total_bytes
    };
    repacks.then_some(live_bytes)
}

/// Repacks out-of-line `StringView`/`BinaryView` slabs when retained slab memory exceeds 64 KiB
/// and live referenced out-of-line bytes account for less than 25% of the retained slab bytes
/// (or whenever oversized backing memory exceeds live bytes by > 4 KiB when `tight` is true).
fn repack_byte_views_mode_opt<V>(
    views: &AlignedBuffer<V>,
    buffers: &Arc<Vec<StringBuffer>>,
    nulls: Option<&Bitmap>,
    tight: bool,
    as_view: impl Fn(&V) -> &StringView,
    wrap_empty: impl FnOnce(AlignedBuffer<V>, Arc<Vec<StringBuffer>>, Option<Bitmap>) -> FlatVector,
    mut repack_live: impl FnMut(&[V], usize) -> Option<FlatVector>,
) -> Option<FlatVector>
where
    V: Copy + Default + Send + Sync + 'static,
{
    let total_slab_bytes = if tight {
        let mut seen = goose_ir::hash::TableSet::default();
        let mut sum = 0usize;
        for b in buffers.iter() {
            b.visit_allocation(&mut |id, sz| {
                if seen.insert(id) {
                    sum = sum.saturating_add(sz);
                }
            });
        }
        sum
    } else {
        buffers.iter().map(|b| b.len()).sum()
    };
    let slice = views.as_slice();
    let live_ool_bytes = sparse_live_bytes(slice, total_slab_bytes, nulls, 4, tight, |v| {
        let sv = as_view(v);
        if sv.is_inline() { 0 } else { sv.len as usize }
    })?;
    if live_ool_bytes == 0 {
        let clean_views = if let Some(n) = nulls {
            let mut out = MutableBuffer::with_capacity(slice.len());
            for (i, view) in slice.iter().enumerate() {
                out.push(if n.is_set(i) { *view } else { V::default() });
            }
            out.freeze()
        } else {
            shrink_aligned(views, tight).unwrap_or_else(|| views.clone())
        };
        return Some(wrap_empty(
            clean_views,
            Arc::new(Vec::new()),
            shrink_nulls(&nulls.cloned(), tight)
                .flatten()
                .or_else(|| nulls.cloned()),
        ));
    }
    repack_live(slice, live_ool_bytes)
}

fn repack_utf8_mode_opt(
    views: &AlignedBuffer<StringView>,
    buffers: &Arc<Vec<StringBuffer>>,
    nulls: Option<&Bitmap>,
    is_ascii: bool,
    tight: bool,
) -> Option<FlatVector> {
    repack_byte_views_mode_opt(
        views,
        buffers,
        nulls,
        tight,
        |v| v,
        |views, buffers, nulls| FlatVector::Utf8 {
            views,
            buffers,
            nulls,
            is_ascii,
        },
        |slice, live_ool_bytes| {
            let mut builder =
                StringViewBuilder::with_capacity_and_bytes(slice.len(), live_ool_bytes);
            for (i, view) in slice.iter().enumerate() {
                if nulls.is_some_and(|n| !n.is_set(i)) {
                    builder.append_null();
                } else {
                    builder
                        .try_append_str(view.try_as_str(buffers).ok()?)
                        .ok()?;
                }
            }
            Some(builder.finish())
        },
    )
}

pub(crate) fn repack_sparse_utf8_opt(
    views: &AlignedBuffer<StringView>,
    buffers: &Arc<Vec<StringBuffer>>,
    nulls: Option<&Bitmap>,
    is_ascii: bool,
) -> Option<FlatVector> {
    repack_utf8_mode_opt(views, buffers, nulls, is_ascii, false)
}

pub(crate) fn repack_sparse_utf8(
    views: AlignedBuffer<StringView>,
    buffers: Arc<Vec<StringBuffer>>,
    nulls: Option<Bitmap>,
    is_ascii: bool,
) -> FlatVector {
    repack_sparse_utf8_opt(&views, &buffers, nulls.as_ref(), is_ascii).unwrap_or(FlatVector::Utf8 {
        views,
        buffers,
        nulls,
        is_ascii,
    })
}

fn repack_binary_mode_opt(
    views: &AlignedBuffer<BinaryView>,
    buffers: &Arc<Vec<StringBuffer>>,
    nulls: Option<&Bitmap>,
    tight: bool,
) -> Option<FlatVector> {
    repack_byte_views_mode_opt(
        views,
        buffers,
        nulls,
        tight,
        |v| &v.0,
        |views, buffers, nulls| FlatVector::Binary {
            views,
            buffers,
            nulls,
        },
        |slice, live_ool_bytes| {
            let mut builder =
                BinaryViewBuilder::with_capacity_and_bytes(slice.len(), live_ool_bytes);
            for (row, view) in slice.iter().enumerate() {
                if nulls.is_some_and(|n| !n.is_set(row)) {
                    builder.append_null();
                } else {
                    builder.try_append(view.0.as_bytes(buffers)).ok()?;
                }
            }
            Some(builder.finish())
        },
    )
}

/// Repacks sparse `Variant` arenas when retained arena memory exceeds 64 KiB and live bytes account
/// for less than 50% of the retained arena bytes (or whenever oversized backing memory exceeds
/// live bytes by > 4 KiB when `tight` is true).
fn repack_variant_mode_opt(
    slices: &AlignedBuffer<VariantSlice>,
    arena: &AlignedBuffer<u8>,
    nulls: Option<&Bitmap>,
    tight: bool,
) -> Option<FlatVector> {
    let s = slices.as_slice();
    let arena_bytes_total = if tight {
        arena.allocated_bytes()
    } else {
        arena.len()
    };
    let live_bytes = sparse_live_bytes(s, arena_bytes_total, nulls, 2, tight, |slice| {
        slice.len as usize
    })?;
    if live_bytes == 0 {
        return Some(FlatVector::Variant {
            slices: AlignedBuffer::new_filled(VariantSlice::default(), s.len()),
            arena: AlignedBuffer::empty(),
            nulls: shrink_nulls(&nulls.cloned(), tight)
                .flatten()
                .or_else(|| nulls.cloned()),
        });
    }
    let arena_bytes = arena.as_slice();
    let mut builder = VariantVectorBuilder::with_capacity_and_bytes(s.len(), live_bytes);
    let mut seen: goose_ir::hash::TableMap<(u32, u32), VariantSlice> =
        goose_ir::hash::TableMap::default();
    for (i, &slice) in s.iter().enumerate() {
        if nulls.is_some_and(|n| !n.is_set(i)) {
            builder.append_null();
        } else if let Some(&dest) = seen.get(&(slice.offset, slice.len)) {
            builder.try_append_slice(dest).ok()?;
        } else {
            let dest = builder
                .try_append_variant_bytes_slice(slice.as_bytes(arena_bytes))
                .ok()?;
            seen.insert((slice.offset, slice.len), dest);
        }
    }
    Some(builder.finish())
}

pub(crate) fn repack_sparse_variant_opt(
    slices: &AlignedBuffer<VariantSlice>,
    arena: &AlignedBuffer<u8>,
    nulls: Option<&Bitmap>,
) -> Option<FlatVector> {
    repack_variant_mode_opt(slices, arena, nulls, false)
}

pub(crate) fn repack_sparse_variant(
    slices: AlignedBuffer<VariantSlice>,
    arena: AlignedBuffer<u8>,
    nulls: Option<Bitmap>,
) -> FlatVector {
    repack_sparse_variant_opt(&slices, &arena, nulls.as_ref()).unwrap_or(FlatVector::Variant {
        slices,
        arena,
        nulls,
    })
}

#[inline]
pub(crate) fn take_aligned<T: Copy + Default + Send + Sync + 'static>(
    src: &AlignedBuffer<T>,
    indices: &[u32],
) -> AlignedBuffer<T> {
    AlignedBuffer::from_take(src.as_slice(), indices)
}

impl FlatVector {
    /// Allocation for one fresh values buffer, including slab rounding. Variable-width
    /// values use a row descriptor here. Payload storage and validity are separate.
    pub fn values_buffer_bytes(ty: &DataType, rows: usize) -> usize {
        match ty {
            DataType::Boolean => {
                MutableBuffer::<u64>::allocation_bytes_for_capacity(rows.div_ceil(64))
            }
            DataType::Utf8 => MutableBuffer::<StringView>::allocation_bytes_for_capacity(rows),
            DataType::Binary => MutableBuffer::<BinaryView>::allocation_bytes_for_capacity(rows),
            DataType::Variant => MutableBuffer::<VariantSlice>::allocation_bytes_for_capacity(rows),
            DataType::Null => 0,
            _ => MutableBuffer::<u8>::allocation_bytes_for_capacity(
                rows.saturating_mul(ty.nominal_byte_width()),
            ),
        }
    }

    pub fn visit_allocations(&self, visit: &mut impl FnMut(usize, usize)) {
        self.visit_backing_classified(false, &mut |id, bytes, _| visit(id, bytes));
    }

    pub(crate) fn visit_backing_classified(
        &self,
        parent_exclusive: bool,
        visit: &mut impl FnMut(usize, usize, bool),
    ) {
        if let Some(n) = self.nulls() {
            n.visit_backing_classified(parent_exclusive, visit);
        }
        crate::match_primitive_types!(|Kind, Prim| {
            match self {
                #(FlatVector::Kind { values, .. } => values.visit_backing_classified(parent_exclusive, visit),)*
                FlatVector::Boolean { values, .. } => values.visit_backing_classified(parent_exclusive, visit),
                FlatVector::Decimal128 { values, .. } => values.visit_backing_classified(parent_exclusive, visit),
                FlatVector::Utf8 { views, buffers, .. } => {
                    views.visit_backing_classified(parent_exclusive, visit);
                    let bufs_exclusive = parent_exclusive && Arc::strong_count(buffers) == 1;
                    for b in buffers.iter() {
                        b.visit_backing_classified(bufs_exclusive, visit);
                    }
                }
                FlatVector::Binary { views, buffers, .. } => {
                    views.visit_backing_classified(parent_exclusive, visit);
                    let bufs_exclusive = parent_exclusive && Arc::strong_count(buffers) == 1;
                    for b in buffers.iter() {
                        b.visit_backing_classified(bufs_exclusive, visit);
                    }
                }
                FlatVector::Variant { slices, arena, .. } => {
                    slices.visit_backing_classified(parent_exclusive, visit);
                    arena.visit_backing_classified(parent_exclusive, visit);
                }
            }
        })
    }

    fn repack_slabs_mode_opt(&self, tight: bool) -> Option<Self> {
        crate::match_primitive_types!(|Kind, Prim| {
            match self {
                #(FlatVector::Kind { values, nulls } => {
                    let v = shrink_aligned(values, tight);
                    let n = shrink_nulls(nulls, tight);
                    (v.is_some() || n.is_some()).then(|| FlatVector::Kind {
                        values: v.unwrap_or_else(|| values.clone()),
                        nulls: n.unwrap_or_else(|| nulls.clone()),
                    })
                })*
                FlatVector::Boolean { values, nulls } => {
                    let v = if tight {
                        values.detach_if_oversized()
                    } else {
                        values.shrink_if_sparse(SPARSE_REPACK_MIN_BYTES)
                    };
                    let n = shrink_nulls(nulls, tight);
                    (v.is_some() || n.is_some()).then(|| FlatVector::Boolean {
                        values: v.unwrap_or_else(|| values.clone()),
                        nulls: n.unwrap_or_else(|| nulls.clone()),
                    })
                }
                FlatVector::Decimal128 {
                    values,
                    precision,
                    scale,
                    nulls,
                } => {
                    let v = shrink_aligned(values, tight);
                    let n = shrink_nulls(nulls, tight);
                    (v.is_some() || n.is_some()).then(|| FlatVector::Decimal128 {
                        values: v.unwrap_or_else(|| values.clone()),
                        precision: *precision,
                        scale: *scale,
                        nulls: n.unwrap_or_else(|| nulls.clone()),
                    })
                }
                FlatVector::Utf8 {
                    views,
                    buffers,
                    nulls,
                    is_ascii,
                } => repack_utf8_mode_opt(views, buffers, nulls.as_ref(), *is_ascii, tight).or_else(|| {
                    let v = shrink_aligned(views, tight);
                    let n = shrink_nulls(nulls, tight);
                    (v.is_some() || n.is_some()).then(|| FlatVector::Utf8 {
                        views: v.unwrap_or_else(|| views.clone()),
                        buffers: Arc::clone(buffers),
                        nulls: n.unwrap_or_else(|| nulls.clone()),
                        is_ascii: *is_ascii,
                    })
                }),
                FlatVector::Binary {
                    views,
                    buffers,
                    nulls,
                } => repack_binary_mode_opt(views, buffers, nulls.as_ref(), tight).or_else(|| {
                    let v = shrink_aligned(views, tight);
                    let n = shrink_nulls(nulls, tight);
                    (v.is_some() || n.is_some()).then(|| FlatVector::Binary {
                        views: v.unwrap_or_else(|| views.clone()),
                        buffers: Arc::clone(buffers),
                        nulls: n.unwrap_or_else(|| nulls.clone()),
                    })
                }),
                FlatVector::Variant {
                    slices,
                    arena,
                    nulls,
                } => repack_variant_mode_opt(slices, arena, nulls.as_ref(), tight).or_else(|| {
                    let s = shrink_aligned(slices, tight);
                    let a = shrink_aligned(arena, tight);
                    let n = shrink_nulls(nulls, tight);
                    (s.is_some() || a.is_some() || n.is_some()).then(|| FlatVector::Variant {
                        slices: s.unwrap_or_else(|| slices.clone()),
                        arena: a.unwrap_or_else(|| arena.clone()),
                        nulls: n.unwrap_or_else(|| nulls.clone()),
                    })
                }),
            }
        })
    }

    /// Repacks sparse variable-width slabs/arenas and oversized sliced buffers/bitmaps above
    /// 64 KiB, returning `None` when the vector is already compact.
    pub fn repack_sparse_slabs_opt(&self) -> Option<Self> {
        self.repack_slabs_mode_opt(false)
    }

    /// Detaches any oversized backing slabs/arenas (including multi-column `GooseFrame` slabs and
    /// partial variable-width buffers) into buffers sized to the vector's live elements.
    pub fn detach_oversized_slabs_opt(&self) -> Option<Self> {
        self.repack_slabs_mode_opt(true)
    }

    /// Repacks sparse out-of-line UTF-8 string slabs in place if utilization is below 25% above
    /// 64 KiB; returns a cheap clone for all other vector types.
    pub fn repack_sparse_slabs(&self) -> Self {
        self.repack_sparse_slabs_opt()
            .unwrap_or_else(|| self.clone())
    }

    pub fn len(&self) -> usize {
        crate::match_primitive_types!(|Kind, Prim| {
            match self {
                #(FlatVector::Kind { values, .. } => values.len(),)*
                FlatVector::Boolean { values, .. } => values.len(),
                FlatVector::Decimal128 { values, .. } => values.len(),
                FlatVector::Utf8 { views, .. } => views.len(),
                FlatVector::Binary { views, .. } => views.len(),
                FlatVector::Variant { slices, .. } => slices.len(),
            }
        })
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn data_type(&self) -> DataType {
        crate::match_primitive_types!(|Kind, Prim| {
            match self {
                #(FlatVector::Kind { .. } => DataType::Kind,)*
                FlatVector::Boolean { .. } => DataType::Boolean,
                FlatVector::Decimal128 {
                    precision, scale, ..
                } => DataType::Decimal(*precision, *scale),
                FlatVector::Utf8 { .. } => DataType::Utf8,
                FlatVector::Binary { .. } => DataType::Binary,
                FlatVector::Variant { .. } => DataType::Variant,
            }
        })
    }

    pub fn nulls(&self) -> Option<&Bitmap> {
        crate::match_all_types!(|Kind, Type| {
            match self {
                #(Self::Kind { nulls, .. } => nulls.as_ref(),)*
            }
        })
    }

    #[inline]
    pub fn may_have_nulls(&self) -> bool {
        self.nulls().is_some()
    }

    pub(crate) fn may_have_payload_over(&self, limit: usize) -> bool {
        match self {
            Self::Utf8 { buffers, .. } | Self::Binary { buffers, .. } => {
                buffers.iter().any(|buf| buf.as_slice().len() > limit)
            }
            Self::Variant { arena, .. } => arena.len() > limit,
            _ => false,
        }
    }

    pub(crate) fn out_of_line_bytes(&self, i: usize) -> usize {
        if self.is_null(i) {
            return 0;
        }
        match self {
            Self::Utf8 { views, .. } => {
                let view = &views[i];
                if view.is_inline() {
                    0
                } else {
                    view.len as usize
                }
            }
            Self::Binary { views, .. } => {
                let view = &views[i].0;
                if view.is_inline() {
                    0
                } else {
                    view.len as usize
                }
            }
            Self::Variant { slices, .. } => slices[i].len as usize,
            _ => 0,
        }
    }

    /// Cheap O(1) refcount-shared conversion to `Vector::Flat`.
    #[inline]
    pub fn to_vector(&self) -> crate::vector::Vector {
        crate::vector::Vector::Flat(self.clone())
    }

    /// Borrows a Variant value, returning `None` for SQL NULL or a non-Variant flat vector.
    #[inline]
    pub fn variant_at(&self, row: usize) -> Option<goose_ir::VariantRef<'_>> {
        if self.is_null(row) {
            return None;
        }
        match self {
            FlatVector::Variant { slices, arena, .. } => {
                Some(slices[row].as_variant(arena.as_slice()))
            }
            _ => None,
        }
    }

    /// Replace the validity mask while retaining the typed value and string buffers.
    pub fn with_validity(mut self, validity: Option<Bitmap>) -> Self {
        assert!(validity.as_ref().is_none_or(|v| v.len() == self.len()));
        crate::match_all_types!(|Kind, Type|
            match &mut self {
                #(Self::Kind { nulls, .. } => *nulls = validity,)*
            }
        );
        self
    }

    #[inline]
    pub fn is_null(&self, row: usize) -> bool {
        match self.nulls() {
            None => false,
            Some(n) => !n.is_set(row),
        }
    }

    pub fn get_scalar(&self, row: usize) -> ScalarValue {
        if self.is_null(row) {
            return ScalarValue::Null(self.data_type());
        }
        crate::match_primitive_types!(|Kind, Prim| {
            match self {
                #(FlatVector::Kind { values, .. } => ScalarValue::Kind(values[row]),)*
                FlatVector::Boolean { values, .. } => ScalarValue::Boolean(values.is_set(row)),
                FlatVector::Decimal128 {
                    values,
                    precision,
                    scale,
                    ..
                } => ScalarValue::Decimal128(values[row], *precision, *scale),
                FlatVector::Utf8 { views, buffers, .. } => {
                    ScalarValue::Utf8(views[row].as_str(buffers).to_string())
                }
                FlatVector::Binary { views, buffers, .. } => {
                    ScalarValue::Binary(views[row].0.as_bytes(buffers).to_vec())
                }
                FlatVector::Variant { slices, arena, .. } => {
                    ScalarValue::Variant(slices[row].as_variant(arena.as_slice()).to_owned())
                }
            }
        })
    }

    pub fn slice(&self, offset: usize, len: usize) -> Self {
        macroweave::splice!(
            Kind in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float32, Float64, Date32, TimestampMicros] {
                match self {
                    FlatVector::Boolean { values, nulls } => FlatVector::Boolean {
                        values: values.slice(offset, len),
                        nulls: nulls.as_ref().map(|n| n.slice(offset, len)),
                    },
                    #(
                        FlatVector::Kind { values, nulls } => FlatVector::Kind {
                            values: values.slice(offset, len),
                            nulls: nulls.as_ref().map(|n| n.slice(offset, len)),
                        },
                    )*
                    FlatVector::Decimal128 {
                        values,
                        precision,
                        scale,
                        nulls,
                    } => FlatVector::Decimal128 {
                        values: values.slice(offset, len),
                        precision: *precision,
                        scale: *scale,
                        nulls: nulls.as_ref().map(|n| n.slice(offset, len)),
                    },
                    FlatVector::Utf8 {
                        views,
                        buffers,
                        nulls,
                        is_ascii,
                    } => FlatVector::Utf8 {
                        views: views.slice(offset, len),
                        buffers: Arc::clone(buffers),
                        nulls: nulls.as_ref().map(|n| n.slice(offset, len)),
                        is_ascii: *is_ascii,
                    },
                    FlatVector::Binary {
                        views,
                        buffers,
                        nulls,
                    } => FlatVector::Binary {
                        views: views.slice(offset, len),
                        buffers: Arc::clone(buffers),
                        nulls: nulls.as_ref().map(|n| n.slice(offset, len)),
                    },
                    FlatVector::Variant {
                        slices,
                        arena,
                        nulls,
                    } => FlatVector::Variant {
                        slices: slices.slice(offset, len),
                        arena: arena.clone(),
                        nulls: nulls.as_ref().map(|n| n.slice(offset, len)),
                    },
                }
            }
        )
    }

    pub fn take(&self, indices: &[u32]) -> Self {
        self.take_impl(indices, true)
    }

    /// Gather rows like [`Self::take`] while sharing existing UTF-8 string slabs and Variant
    /// arenas without repacking. Use for short-lived streaming pipeline batches (e.g. join probe
    /// output); retaining operators call `RowVector::compact()` to repack sparse slabs.
    pub fn take_shared(&self, indices: &[u32]) -> Self {
        self.take_impl(indices, false)
    }

    pub(crate) fn take_impl(&self, indices: &[u32], repack: bool) -> Self {
        let nulls = self.nulls().map(|n| n.take(indices));
        macroweave::splice!(
            Kind in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float32, Float64, Date32, TimestampMicros] {
                match self {
                    FlatVector::Boolean { values, .. } => {
                        let len = values.len();
                        let mut mb = MutableBitmap::with_capacity(indices.len());
                        for &i in indices {
                            assert!(
                                (i as usize) < len,
                                "Boolean gather index {i} out of bounds"
                            );
                            mb.push(values.is_set(i as usize));
                        }
                        FlatVector::Boolean {
                            values: mb.freeze(),
                            nulls,
                        }
                    }
                    #(
                        FlatVector::Kind { values, .. } => FlatVector::Kind {
                            values: take_aligned(values, indices),
                            nulls,
                        },
                    )*
                    FlatVector::Decimal128 {
                        values,
                        precision,
                        scale,
                        ..
                    } => FlatVector::Decimal128 {
                        values: take_aligned(values, indices),
                        precision: *precision,
                        scale: *scale,
                        nulls,
                    },
                    FlatVector::Utf8 {
                        views,
                        buffers,
                        is_ascii,
                        ..
                    } => {
                        let gathered = take_aligned(views, indices);
                        if repack {
                            repack_sparse_utf8(gathered, Arc::clone(buffers), nulls, *is_ascii)
                        } else {
                            FlatVector::Utf8 {
                                views: gathered,
                                buffers: Arc::clone(buffers),
                                nulls,
                                is_ascii: *is_ascii,
                            }
                        }
                    }
                    FlatVector::Binary { views, buffers, .. } => {
                        let gathered = take_aligned(views, indices);
                        if repack {
                            repack_binary_mode_opt(&gathered, buffers, nulls.as_ref(), false)
                                .unwrap_or(FlatVector::Binary {
                                    views: gathered, buffers: Arc::clone(buffers), nulls,
                                })
                        } else {
                            FlatVector::Binary {
                                views: gathered, buffers: Arc::clone(buffers), nulls,
                            }
                        }
                    }
                    FlatVector::Variant { slices, arena, .. } => {
                        let gathered = take_aligned(slices, indices);
                        if repack {
                            repack_sparse_variant(gathered, arena.clone(), nulls)
                        } else {
                            FlatVector::Variant {
                                slices: gathered,
                                arena: arena.clone(),
                                nulls,
                            }
                        }
                    }
                }
            }
        )
    }
}

impl PartialEq for FlatVector {
    fn eq(&self, other: &Self) -> bool {
        if self.data_type() != other.data_type() || self.len() != other.len() {
            return false;
        }
        (0..self.len()).all(|i| self.get_scalar(i) == other.get_scalar(i))
    }
}

impl Eq for FlatVector {}
