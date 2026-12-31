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

//! Column-to-row page packing and variable-length descriptor rebasing over
//! `RowSlotLayout` and `TupleArena`.

use goose_ir::ScalarValue;
use goose_vector::BinaryView;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::primitives::tuple_arena::arena::TupleArena;
use crate::primitives::tuple_arena::arena::rebase_string_view;
use crate::primitives::tuple_arena::arena::rebase_variant_ref;
use crate::primitives::tuple_arena::arena::write_variant_ref;
use crate::primitives::tuple_arena::layout::RowColKind;
use crate::primitives::tuple_arena::layout::RowSlotLayout;
use crate::primitives::tuple_arena::layout::bit_location;
use crate::primitives::tuple_arena::layout::fixed_scalar_raw_word;
use crate::primitives::tuple_arena::layout::read_bit;
use crate::primitives::tuple_arena::layout::read_string_view_at;
use crate::primitives::tuple_arena::layout::set_bit;
use crate::primitives::tuple_arena::layout::write_fixed_word;
use crate::primitives::tuple_arena::layout::write_string_view_at;
use crate::primitives::tuple_arena::slab_index::SharedVarMap;

/// Target companion heap page size for freshly materialized variable-length payloads (~256 KiB).
const VAR_HEAP_PAGE_BYTES: usize = 256 * 1024;

/// Sentinel flag in the top bit of `buf_idx` while worker-local freshly materialized
/// buffers are pending rebase after `shared_var_count`.
pub(crate) const LOCAL_VAR_BUF_FLAG: u32 = 1u32 << 31;

const _: () = assert!(std::mem::size_of::<BinaryView>() == 16);

/// Row-index range inside a source `RowVector` batch.
pub(crate) enum SrcRows<'a> {
    Contiguous(std::ops::Range<usize>),
    Indexed(&'a [usize]),
}

impl SrcRows<'_> {
    #[inline(always)]
    fn len(&self) -> usize {
        match self {
            Self::Contiguous(r) => r.len(),
            Self::Indexed(s) => s.len(),
        }
    }
}

/// Column-slot geometry for packing one column into a paged row block.
#[derive(Clone, Copy)]
pub(crate) struct PackColSpec {
    pub(crate) kind: RowColKind,
    pub(crate) col_idx: usize,
    pub(crate) col_offset: usize,
    pub(crate) row_width: usize,
    pub(crate) tag_local_var: bool,
}

/// Destination page and heap builders for packing one column slice.
pub(crate) struct PagePackDest<'a> {
    pub(crate) dst_page: &'a mut [u8],
    pub(crate) dst_row_start: usize,
    pub(crate) shared_var: Option<&'a SharedVarMap>,
    pub(crate) var_heap: &'a mut TupleArena<StringBuffer>,
    pub(crate) variant_heap: &'a mut TupleArena<Vec<u8>>,
    pub(crate) has_null: &'a mut bool,
}

/// Packs one column of `src_rows` into `dest.dst_page` starting at `dest.dst_row_start`
/// (setting the validity bit to 1 for non-null rows).
pub(crate) fn pack_column_into_page(
    vec: &Vector,
    col: PackColSpec,
    src_rows: &SrcRows<'_>,
    dest: &mut PagePackDest<'_>,
) -> exn::Result<(), ExecError> {
    let count = src_rows.len();
    if count == 0 {
        return Ok(());
    }
    match vec {
        Vector::Flat(flat) => pack_flat_into_page(flat, (None, None), col, src_rows, dest),
        Vector::Dictionary(dict) => pack_flat_into_page(
            dict.values.as_ref(),
            (Some(dict.indices.as_slice()), dict.nulls.as_ref()),
            col,
            src_rows,
            dest,
        ),
        Vector::Constant(cv) => {
            let PackColSpec {
                kind,
                col_idx,
                col_offset,
                row_width,
                tag_local_var,
            } = col;
            let PagePackDest {
                dst_page,
                dst_row_start,
                var_heap,
                variant_heap,
                has_null,
                ..
            } = dest;
            let dst_page: &mut [u8] = dst_page;
            let dst_row_start = *dst_row_start;
            let var_heap: &mut TupleArena<StringBuffer> = var_heap;
            let variant_heap: &mut TupleArena<Vec<u8>> = variant_heap;
            let has_null: &mut bool = has_null;
            let val = cv.value();
            if val.is_null() {
                *has_null = true;
                return Ok(());
            }
            let base = dst_row_start * row_width;
            let tag_mask = if tag_local_var { LOCAL_VAR_BUF_FLAG } else { 0 };
            match (kind, val) {
                (RowColKind::Null, _) => {
                    *has_null = true;
                }
                (RowColKind::Utf8, ScalarValue::Utf8(s)) => {
                    let view =
                        var_heap.push_tagged_view(s.as_bytes(), VAR_HEAP_PAGE_BYTES, tag_mask)?;
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_bit(slot, col_idx);
                        write_string_view_at(slot, col_offset, view);
                    }
                }
                (RowColKind::Binary, ScalarValue::Binary(b)) => {
                    let view =
                        var_heap.push_tagged_view(b.as_slice(), VAR_HEAP_PAGE_BYTES, tag_mask)?;
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_bit(slot, col_idx);
                        write_string_view_at(slot, col_offset, view);
                    }
                }
                (RowColKind::Variant, ScalarValue::Variant(v)) => {
                    let loc = variant_heap.push_bytes(v.as_bytes(), VAR_HEAP_PAGE_BYTES)?;
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_bit(slot, col_idx);
                        write_variant_ref(slot, col_offset, loc);
                    }
                }
                _ => {
                    let Some(word) = fixed_scalar_raw_word(kind, val) else {
                        return Err(exn::Exn::new(ExecError::type_mismatch(
                            "Constant scalar type mismatch during tuple page pack",
                        )));
                    };
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_bit(slot, col_idx);
                        write_fixed_word(slot, col_offset, kind, word);
                    }
                }
            }
            Ok(())
        }
    }
}

fn pack_flat_into_page(
    flat: &FlatVector,
    (dict_indices, dict_nulls): (Option<&[u32]>, Option<&Bitmap>),
    col: PackColSpec,
    src_rows: &SrcRows<'_>,
    dest: &mut PagePackDest<'_>,
) -> exn::Result<(), ExecError> {
    let PackColSpec {
        kind,
        col_idx,
        col_offset,
        row_width,
        tag_local_var,
    } = col;
    let PagePackDest {
        dst_page,
        dst_row_start,
        shared_var,
        var_heap,
        variant_heap,
        has_null,
    } = dest;
    let dst_page: &mut [u8] = dst_page;
    let dst_row_start = *dst_row_start;
    let shared_var = *shared_var;
    let var_heap: &mut TupleArena<StringBuffer> = var_heap;
    let variant_heap: &mut TupleArena<Vec<u8>> = variant_heap;
    let has_null: &mut bool = has_null;
    let base = dst_row_start * row_width;
    let val_nulls = flat.nulls();
    let any_null_mask = dict_nulls.is_some() || val_nulls.is_some();
    let (bit_byte, bit_mask) = bit_location(col_idx);
    let tag_mask = if tag_local_var { LOCAL_VAR_BUF_FLAG } else { 0 };

    macro_rules! for_each_src_row {
        (|$k:ident, $r:ident| $body:block) => {
            match src_rows {
                SrcRows::Contiguous(range) => {
                    let start = range.start;
                    let len = range.len();
                    for $k in 0..len {
                        let $r = start + $k;
                        $body
                    }
                }
                SrcRows::Indexed(rows) => {
                    for ($k, &$r) in rows.iter().enumerate() {
                        $body
                    }
                }
            }
        };
    }

    macro_rules! pack_primitive {
        ($slice:expr, $width:expr) => {{
            let s = $slice;
            if !any_null_mask {
                match (dict_indices, src_rows) {
                    (None, SrcRows::Contiguous(range)) => {
                        let sub = &s[range.start..range.end];
                        let mut pos = base;
                        for &v in sub {
                            dst_page[pos + bit_byte] |= bit_mask;
                            dst_page[pos + col_offset..pos + col_offset + $width]
                                .copy_from_slice(&v.to_le_bytes());
                            pos += row_width;
                        }
                    }
                    (None, SrcRows::Indexed(rows)) => {
                        let mut pos = base;
                        for &r in *rows {
                            dst_page[pos + bit_byte] |= bit_mask;
                            dst_page[pos + col_offset..pos + col_offset + $width]
                                .copy_from_slice(&s[r].to_le_bytes());
                            pos += row_width;
                        }
                    }
                    (Some(idxs), _) => {
                        let mut pos = base;
                        for_each_src_row!(|_k, r| {
                            dst_page[pos + bit_byte] |= bit_mask;
                            dst_page[pos + col_offset..pos + col_offset + $width]
                                .copy_from_slice(&s[idxs[r] as usize].to_le_bytes());
                            pos += row_width;
                        });
                    }
                }
            } else {
                let mut pos = base;
                for_each_src_row!(|_k, r| {
                    if dict_nulls.is_some_and(|bm| !bm.is_set(r)) {
                        *has_null = true;
                        pos += row_width;
                        continue;
                    }
                    let vi = dict_indices.map_or(r, |idxs| idxs[r] as usize);
                    if val_nulls.is_some_and(|bm| !bm.is_set(vi)) {
                        *has_null = true;
                        pos += row_width;
                        continue;
                    }
                    dst_page[pos + bit_byte] |= bit_mask;
                    dst_page[pos + col_offset..pos + col_offset + $width]
                        .copy_from_slice(&s[vi].to_le_bytes());
                    pos += row_width;
                });
            }
        }};
    }

    macro_rules! pack_views {
        ($vslice:expr, $bufs:expr, $extract:expr) => {{
            let vslice = $vslice;
            let bufs = $bufs;
            let mut pos = base;
            if let Some(sv_map) = shared_var {
                if !any_null_mask && dict_indices.is_none() {
                    if sv_map.identity {
                        for_each_src_row!(|_k, r| {
                            dst_page[pos + bit_byte] |= bit_mask;
                            write_string_view_at(dst_page, pos + col_offset, $extract(vslice[r]));
                            pos += row_width;
                        });
                    } else {
                        for_each_src_row!(|_k, r| {
                            let view = sv_map.remap_view($extract(vslice[r]));
                            dst_page[pos + bit_byte] |= bit_mask;
                            write_string_view_at(dst_page, pos + col_offset, view);
                            pos += row_width;
                        });
                    }
                } else {
                    for_each_src_row!(|_k, r| {
                        if dict_nulls.is_some_and(|bm| !bm.is_set(r)) {
                            *has_null = true;
                            pos += row_width;
                            continue;
                        }
                        let vi = dict_indices.map_or(r, |idxs| idxs[r] as usize);
                        if val_nulls.is_some_and(|bm| !bm.is_set(vi)) {
                            *has_null = true;
                            pos += row_width;
                            continue;
                        }
                        let view = sv_map.remap_view($extract(vslice[vi]));
                        dst_page[pos + bit_byte] |= bit_mask;
                        write_string_view_at(dst_page, pos + col_offset, view);
                        pos += row_width;
                    });
                }
            } else {
                for_each_src_row!(|_k, r| {
                    if dict_nulls.is_some_and(|bm| !bm.is_set(r)) {
                        *has_null = true;
                        pos += row_width;
                        continue;
                    }
                    let vi = dict_indices.map_or(r, |idxs| idxs[r] as usize);
                    if val_nulls.is_some_and(|bm| !bm.is_set(vi)) {
                        *has_null = true;
                        pos += row_width;
                        continue;
                    }
                    let src_view: StringView = $extract(vslice[vi]);
                    let dst_view = if src_view.is_inline() {
                        src_view
                    } else {
                        var_heap.push_tagged_view(
                            src_view.as_bytes(bufs),
                            VAR_HEAP_PAGE_BYTES,
                            tag_mask,
                        )?
                    };
                    dst_page[pos + bit_byte] |= bit_mask;
                    write_string_view_at(dst_page, pos + col_offset, dst_view);
                    pos += row_width;
                });
            }
        }};
    }

    match (kind, flat) {
        (RowColKind::Null, _) => {
            *has_null = true;
        }
        (RowColKind::Boolean, FlatVector::Boolean { values, .. }) => {
            let mut pos = base;
            for_each_src_row!(|_k, r| {
                if dict_nulls.is_some_and(|bm| !bm.is_set(r)) {
                    *has_null = true;
                    pos += row_width;
                    continue;
                }
                let vi = dict_indices.map_or(r, |idxs| idxs[r] as usize);
                if val_nulls.is_some_and(|bm| !bm.is_set(vi)) {
                    *has_null = true;
                    pos += row_width;
                    continue;
                }
                dst_page[pos + bit_byte] |= bit_mask;
                dst_page[pos + col_offset] = u8::from(values.is_set(vi));
                pos += row_width;
            });
        }
        (RowColKind::Int8, FlatVector::Int8 { values, .. }) => {
            pack_primitive!(values.as_slice(), 1);
        }
        (RowColKind::Int16, FlatVector::Int16 { values, .. }) => {
            pack_primitive!(values.as_slice(), 2);
        }
        (RowColKind::Int32, FlatVector::Int32 { values, .. })
        | (RowColKind::Date32, FlatVector::Date32 { values, .. }) => {
            pack_primitive!(values.as_slice(), 4);
        }
        (RowColKind::Int64, FlatVector::Int64 { values, .. })
        | (RowColKind::TimestampMicros, FlatVector::TimestampMicros { values, .. }) => {
            pack_primitive!(values.as_slice(), 8);
        }
        (RowColKind::UInt8, FlatVector::UInt8 { values, .. }) => {
            pack_primitive!(values.as_slice(), 1);
        }
        (RowColKind::UInt16, FlatVector::UInt16 { values, .. }) => {
            pack_primitive!(values.as_slice(), 2);
        }
        (RowColKind::UInt32, FlatVector::UInt32 { values, .. }) => {
            pack_primitive!(values.as_slice(), 4);
        }
        (RowColKind::UInt64, FlatVector::UInt64 { values, .. }) => {
            pack_primitive!(values.as_slice(), 8);
        }
        (RowColKind::Float32, FlatVector::Float32 { values, .. }) => {
            pack_primitive!(values.as_slice(), 4);
        }
        (RowColKind::Float64, FlatVector::Float64 { values, .. }) => {
            pack_primitive!(values.as_slice(), 8);
        }
        (RowColKind::Decimal128 { .. }, FlatVector::Decimal128 { values, .. }) => {
            pack_primitive!(values.as_slice(), 16);
        }
        (RowColKind::Utf8, FlatVector::Utf8 { views, buffers, .. }) => {
            pack_views!(views.as_slice(), buffers.as_slice(), |v: StringView| v);
        }
        (RowColKind::Binary, FlatVector::Binary { views, buffers, .. }) => {
            pack_views!(views.as_slice(), buffers.as_slice(), |v: BinaryView| v.0);
        }
        (RowColKind::Variant, FlatVector::Variant { slices, arena, .. }) => {
            let sslice = slices.as_slice();
            let arena_bytes = arena.as_slice();
            let mut pos = base;
            for_each_src_row!(|_k, r| {
                if dict_nulls.is_some_and(|bm| !bm.is_set(r)) {
                    *has_null = true;
                    pos += row_width;
                    continue;
                }
                let vi = dict_indices.map_or(r, |idxs| idxs[r] as usize);
                if val_nulls.is_some_and(|bm| !bm.is_set(vi)) {
                    *has_null = true;
                    pos += row_width;
                    continue;
                }
                let loc = variant_heap
                    .push_bytes(sslice[vi].as_bytes(arena_bytes), VAR_HEAP_PAGE_BYTES)?;
                dst_page[pos + bit_byte] |= bit_mask;
                write_variant_ref(dst_page, pos + col_offset, loc);
                pos += row_width;
            });
        }
        _ => {
            return Err(exn::Exn::new(ExecError::type_mismatch(
                "Flat vector type mismatch during tuple page pack",
            )));
        }
    }
    Ok(())
}

/// Rebases out-of-line 16-byte `StringView` descriptors in one fixed-first row slot
/// (where a set bitmap bit marks NULL) by `var_base`.
#[inline]
pub(crate) fn rebase_row_slot_views(slot: &mut [u8], layout: &RowSlotLayout, var_base: u32) {
    if var_base == 0 || !layout.has_var_cols() {
        return;
    }
    for &col in &layout.var_cols {
        if !read_bit(slot, col) {
            let off = layout.col_offsets[col];
            let view = read_string_view_at(slot, off);
            if !view.is_inline() {
                write_string_view_at(slot, off, rebase_string_view(view, var_base));
            }
        }
    }
}

/// Adjusts freshly materialized worker-local `StringView` buffer indices (tagged with
/// `LOCAL_VAR_BUF_FLAG`) and 12-byte `Variant` arena indices after merging worker outputs.
pub(crate) fn rebase_local_page_heaps(
    pages: &mut [Vec<u8>],
    layout: &RowSlotLayout,
    row_width: usize,
    has_local_var: bool,
    var_base: u32,
    variant_base: u32,
) {
    if !has_local_var && variant_base == 0 {
        return;
    }
    let var_cols: Vec<(usize, usize)> = if has_local_var {
        layout
            .kinds
            .iter()
            .enumerate()
            .filter_map(|(c, k)| {
                matches!(k, RowColKind::Utf8 | RowColKind::Binary)
                    .then_some((c, layout.col_offsets[c]))
            })
            .collect()
    } else {
        Vec::new()
    };
    let variant_cols: Vec<(usize, usize)> = if variant_base > 0 {
        layout
            .kinds
            .iter()
            .enumerate()
            .filter_map(|(c, k)| {
                matches!(k, RowColKind::Variant).then_some((c, layout.col_offsets[c]))
            })
            .collect()
    } else {
        Vec::new()
    };
    for page in pages {
        for slot in page.chunks_exact_mut(row_width) {
            for &(col, off) in &var_cols {
                if read_bit(slot, col) {
                    let mut view = read_string_view_at(slot, off);
                    if !view.is_inline() {
                        let (buf_idx, _) = view.out_of_line_loc();
                        if (buf_idx & LOCAL_VAR_BUF_FLAG) != 0 {
                            view.set_buf_idx((buf_idx & !LOCAL_VAR_BUF_FLAG) + var_base);
                            write_string_view_at(slot, off, view);
                        }
                    }
                }
            }
            for &(col, off) in &variant_cols {
                if read_bit(slot, col) {
                    rebase_variant_ref(slot, off, variant_base);
                }
            }
        }
    }
}
