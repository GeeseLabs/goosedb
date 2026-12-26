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

//! Column-to-row page packing and variable-length heap builders for `TupleContainer`.

use goose_ir::ScalarValue;
use goose_ir::hash::TableMap;
use goose_vector::BinaryView;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;

use super::SPARSE_DICT_SLAB_LIMIT;
use crate::error::ExecError;
use crate::operators::hash_join::tuple_store::TupleLayout;
pub(crate) use crate::operators::row_layout::RowColKind as ColKind;
use crate::operators::row_layout::read_bit as is_valid_bit;
use crate::operators::row_layout::read_string_view_at;
use crate::operators::row_layout::set_bit as set_valid_bit;
use crate::operators::row_layout::write_string_view_at;

/// Target companion heap page size for freshly materialized variable-length payloads (~256 KiB).
const VAR_HEAP_PAGE_BYTES: usize = 256 * 1024;

const _: () = assert!(std::mem::size_of::<BinaryView>() == 16);

/// Companion arena builder used only for freshly materialized variable-length bytes
/// (e.g. `Constant` out-of-line strings or sparse dictionary repacks).
pub(super) struct VarHeapBuilder {
    pub(super) buffers: Vec<StringBuffer>,
    pub(super) current: Vec<u8>,
}

impl VarHeapBuilder {
    pub(super) fn new() -> Self {
        Self {
            buffers: Vec::new(),
            current: Vec::new(),
        }
    }

    #[inline]
    fn append_view(&mut self, bytes: &[u8]) -> exn::Result<StringView, ExecError> {
        if bytes.len() <= StringView::INLINE_MAX {
            return Ok(StringView::new_inline(bytes));
        }
        if !self.current.is_empty()
            && self.current.len().saturating_add(bytes.len()) > VAR_HEAP_PAGE_BYTES
        {
            let full = std::mem::take(&mut self.current);
            self.buffers.push(StringBuffer::from(full));
        }
        if self.current.is_empty() {
            self.current.reserve(VAR_HEAP_PAGE_BYTES.max(bytes.len()));
        }
        let offset = u32::try_from(self.current.len())
            .map_err(|_| ExecError::overflow("Variable-length build heap page offset overflow"))?;
        let buf_idx = u32::try_from(self.buffers.len())
            .map_err(|_| ExecError::overflow("Variable-length build heap page count overflow"))?;
        self.current.extend_from_slice(bytes);
        StringView::try_new_out_of_line(bytes, buf_idx, offset).map_err(ExecError::from_vector)
    }

    pub(super) fn finish(mut self) -> Vec<StringBuffer> {
        if !self.current.is_empty() {
            self.buffers.push(StringBuffer::from(self.current));
        }
        self.buffers
    }
}

/// Companion arena builder for `Variant` binary payloads.
pub(super) struct VariantHeapBuilder {
    pub(super) buffers: Vec<Vec<u8>>,
    pub(super) current: Vec<u8>,
}

impl VariantHeapBuilder {
    pub(super) fn new() -> Self {
        Self {
            buffers: Vec::new(),
            current: Vec::new(),
        }
    }

    #[inline]
    fn append(&mut self, bytes: &[u8]) -> exn::Result<(u32, u32, u32), ExecError> {
        if !self.current.is_empty()
            && self.current.len().saturating_add(bytes.len()) > VAR_HEAP_PAGE_BYTES
        {
            let full = std::mem::take(&mut self.current);
            self.buffers.push(full);
        }
        if self.current.is_empty() {
            self.current.reserve(VAR_HEAP_PAGE_BYTES.max(bytes.len()));
        }
        let offset = u32::try_from(self.current.len())
            .map_err(|_| ExecError::overflow("Variant build heap offset overflow"))?;
        let len = u32::try_from(bytes.len())
            .map_err(|_| ExecError::overflow("Variant build value exceeds 32-bit length"))?;
        let buf_idx = u32::try_from(self.buffers.len())
            .map_err(|_| ExecError::overflow("Variant build heap page count overflow"))?;
        self.current.extend_from_slice(bytes);
        Ok((buf_idx, offset, len))
    }

    pub(super) fn finish(mut self) -> Vec<Vec<u8>> {
        if !self.current.is_empty() {
            self.buffers.push(self.current);
        }
        self.buffers
    }
}

/// Zero-copy `StringBuffer` mapping for one `(batch, slot)` variable-length column.
/// `Some((mapping, identity))` means out-of-line `StringView`s reuse pre-registered
/// shared `StringBuffer`s by remapping `buf_idx` without copying any string bytes.
pub(super) struct SharedVarMap {
    pub(super) mapping: Vec<u32>,
    pub(super) identity: bool,
}

/// Sentinel flag in the top bit of `buf_idx` while worker-local freshly materialized
/// buffers are pending rebase after `shared_var_count`.
const LOCAL_VAR_BUF_FLAG: u32 = 1u32 << 31;

#[inline(always)]
pub(super) fn write_string_view(dst: &mut [u8], view: StringView) {
    write_string_view_at(dst, 0, view);
}

#[inline(always)]
pub(super) fn read_string_view(src: &[u8]) -> StringView {
    read_string_view_at(src, 0)
}

/// Row-index range inside a source `RowVector` batch.
pub(super) enum SrcRows<'a> {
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

type SharedVarRegistration = (Vec<StringBuffer>, Vec<Vec<Option<SharedVarMap>>>);

/// Pre-registers non-sparse `StringBuffer`s across all input batches so out-of-line
/// `Utf8`/`Binary` views are packed zero-copy without duplicating string slabs.
pub(super) fn register_shared_var_buffers(
    batches: &[RowVector],
    kept_orig: &[usize],
    layout: &TupleLayout,
) -> exn::Result<SharedVarRegistration, ExecError> {
    let num_batches = batches.len();
    let num_slots = kept_orig.len();
    if !layout.has_var_cols || num_batches == 0 {
        return Ok((Vec::new(), Vec::new()));
    }
    let mut backing: Vec<StringBuffer> = Vec::new();
    let mut known: TableMap<(usize, usize), u32> = TableMap::default();
    let mut register = |buffers: &[StringBuffer]| -> exn::Result<SharedVarMap, ExecError> {
        let mut mapping = Vec::with_capacity(buffers.len());
        let mut identity = true;
        for (i, buf) in buffers.iter().enumerate() {
            let id = match known.entry(buf.identity_key()) {
                std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    let id = u32::try_from(backing.len()).map_err(|_| {
                        ExecError::overflow("Too many shared string buffers during tuple pack")
                    })?;
                    if (id & LOCAL_VAR_BUF_FLAG) != 0 {
                        return Err(exn::Exn::new(ExecError::overflow(
                            "Too many shared string buffers during tuple pack",
                        )));
                    }
                    backing.push(buf.clone());
                    *e.insert(id)
                }
            };
            if id as usize != i {
                identity = false;
            }
            mapping.push(id);
        }
        Ok(SharedVarMap { mapping, identity })
    };

    let mut maps: Vec<Vec<Option<SharedVarMap>>> = Vec::with_capacity(num_batches);
    for batch in batches {
        let active = batch.active_rows();
        let filtered_sparse =
            batch.selection.is_some() && active.saturating_mul(4) < batch.num_rows;
        let mut row_maps = Vec::with_capacity(num_slots);
        for (slot, &orig) in kept_orig.iter().enumerate() {
            if !matches!(layout.kinds[slot], ColKind::Utf8 | ColKind::Binary) {
                row_maps.push(None);
                continue;
            }
            let entry = match &batch.columns[orig] {
                Vector::Flat(
                    FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. },
                ) => {
                    let slab_bytes: usize = buffers.iter().map(|b| b.len()).sum();
                    if filtered_sparse && slab_bytes > SPARSE_DICT_SLAB_LIMIT {
                        None
                    } else {
                        Some(register(buffers)?)
                    }
                }
                Vector::Dictionary(dict) => match dict.values.as_ref() {
                    FlatVector::Utf8 { views, buffers, .. } => {
                        let slab_bytes: usize = buffers.iter().map(|b| b.len()).sum();
                        if slab_bytes > SPARSE_DICT_SLAB_LIMIT && active < views.len() {
                            None
                        } else {
                            Some(register(buffers)?)
                        }
                    }
                    FlatVector::Binary { views, buffers, .. } => {
                        let slab_bytes: usize = buffers.iter().map(|b| b.len()).sum();
                        if slab_bytes > SPARSE_DICT_SLAB_LIMIT && active < views.len() {
                            None
                        } else {
                            Some(register(buffers)?)
                        }
                    }
                    _ => None,
                },
                Vector::Constant(_) | Vector::Flat(_) => None,
            };
            row_maps.push(entry);
        }
        maps.push(row_maps);
    }
    Ok((backing, maps))
}

/// Column-slot geometry for packing one column into a build tuple page.
#[derive(Clone, Copy)]
pub(super) struct PackColSpec {
    pub(super) kind: ColKind,
    pub(super) col_idx: usize,
    pub(super) col_offset: usize,
    pub(super) row_width: usize,
    pub(super) tag_local_var: bool,
}

/// Destination page and heap builders for packing one column slice.
pub(super) struct PagePackDest<'a> {
    pub(super) dst_page: &'a mut [u8],
    pub(super) dst_row_start: usize,
    pub(super) shared_var: Option<&'a SharedVarMap>,
    pub(super) var_heap: &'a mut VarHeapBuilder,
    pub(super) variant_heap: &'a mut VariantHeapBuilder,
    pub(super) has_null: &'a mut bool,
}

/// Packs one column of `src_rows` into `dest.dst_page` starting at `dest.dst_row_start`.
pub(super) fn pack_column_into_page(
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
            let var_heap: &mut VarHeapBuilder = var_heap;
            let variant_heap: &mut VariantHeapBuilder = variant_heap;
            let has_null: &mut bool = has_null;
            let val = cv.value();
            if val.is_null() {
                *has_null = true;
                return Ok(());
            }
            let base = dst_row_start * row_width;
            match (kind, val) {
                (ColKind::Null, _) => {
                    *has_null = true;
                }
                (ColKind::Boolean, ScalarValue::Boolean(v)) => {
                    let b = u8::from(*v);
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_valid_bit(slot, col_idx);
                        slot[col_offset] = b;
                    }
                }
                (ColKind::Int8, ScalarValue::Int8(v)) => {
                    let bytes = v.to_ne_bytes();
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_valid_bit(slot, col_idx);
                        slot[col_offset..col_offset + 1].copy_from_slice(&bytes);
                    }
                }
                (ColKind::Int16, ScalarValue::Int16(v)) => {
                    let bytes = v.to_ne_bytes();
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_valid_bit(slot, col_idx);
                        slot[col_offset..col_offset + 2].copy_from_slice(&bytes);
                    }
                }
                (ColKind::Int32, ScalarValue::Int32(v))
                | (ColKind::Date32, ScalarValue::Date32(v)) => {
                    let bytes = v.to_ne_bytes();
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_valid_bit(slot, col_idx);
                        slot[col_offset..col_offset + 4].copy_from_slice(&bytes);
                    }
                }
                (ColKind::Int64, ScalarValue::Int64(v))
                | (ColKind::TimestampMicros, ScalarValue::TimestampMicros(v)) => {
                    let bytes = v.to_ne_bytes();
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_valid_bit(slot, col_idx);
                        slot[col_offset..col_offset + 8].copy_from_slice(&bytes);
                    }
                }
                (ColKind::UInt8, ScalarValue::UInt8(v)) => {
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_valid_bit(slot, col_idx);
                        slot[col_offset] = *v;
                    }
                }
                (ColKind::UInt16, ScalarValue::UInt16(v)) => {
                    let bytes = v.to_ne_bytes();
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_valid_bit(slot, col_idx);
                        slot[col_offset..col_offset + 2].copy_from_slice(&bytes);
                    }
                }
                (ColKind::UInt32, ScalarValue::UInt32(v)) => {
                    let bytes = v.to_ne_bytes();
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_valid_bit(slot, col_idx);
                        slot[col_offset..col_offset + 4].copy_from_slice(&bytes);
                    }
                }
                (ColKind::UInt64, ScalarValue::UInt64(v)) => {
                    let bytes = v.to_ne_bytes();
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_valid_bit(slot, col_idx);
                        slot[col_offset..col_offset + 8].copy_from_slice(&bytes);
                    }
                }
                (ColKind::Float32, ScalarValue::Float32(v)) => {
                    let bytes = v.to_ne_bytes();
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_valid_bit(slot, col_idx);
                        slot[col_offset..col_offset + 4].copy_from_slice(&bytes);
                    }
                }
                (ColKind::Float64, ScalarValue::Float64(v)) => {
                    let bytes = v.to_ne_bytes();
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_valid_bit(slot, col_idx);
                        slot[col_offset..col_offset + 8].copy_from_slice(&bytes);
                    }
                }
                (ColKind::Decimal128 { .. }, ScalarValue::Decimal128(v, ..)) => {
                    let bytes = v.to_ne_bytes();
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_valid_bit(slot, col_idx);
                        slot[col_offset..col_offset + 16].copy_from_slice(&bytes);
                    }
                }
                (ColKind::Utf8, ScalarValue::Utf8(s)) => {
                    let mut view = var_heap.append_view(s.as_bytes())?;
                    if tag_local_var && !view.is_inline() {
                        let (b, _) = view.out_of_line_loc();
                        view.set_buf_idx(b | LOCAL_VAR_BUF_FLAG);
                    }
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_valid_bit(slot, col_idx);
                        write_string_view(&mut slot[col_offset..col_offset + 16], view);
                    }
                }
                (ColKind::Binary, ScalarValue::Binary(b)) => {
                    let mut view = var_heap.append_view(b.as_slice())?;
                    if tag_local_var && !view.is_inline() {
                        let (id, _) = view.out_of_line_loc();
                        view.set_buf_idx(id | LOCAL_VAR_BUF_FLAG);
                    }
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_valid_bit(slot, col_idx);
                        write_string_view(&mut slot[col_offset..col_offset + 16], view);
                    }
                }
                (ColKind::Variant, ScalarValue::Variant(v)) => {
                    let (buf_idx, off, len) = variant_heap.append(v.as_bytes())?;
                    for k in 0..count {
                        let slot = &mut dst_page[base + k * row_width..base + (k + 1) * row_width];
                        set_valid_bit(slot, col_idx);
                        slot[col_offset..col_offset + 4].copy_from_slice(&buf_idx.to_ne_bytes());
                        slot[col_offset + 4..col_offset + 8].copy_from_slice(&off.to_ne_bytes());
                        slot[col_offset + 8..col_offset + 12].copy_from_slice(&len.to_ne_bytes());
                    }
                }
                _ => {
                    return Err(exn::Exn::new(ExecError::type_mismatch(
                        "Constant scalar type mismatch during hash join tuple pack",
                    )));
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
    let var_heap: &mut VarHeapBuilder = var_heap;
    let variant_heap: &mut VariantHeapBuilder = variant_heap;
    let has_null: &mut bool = has_null;
    let base = dst_row_start * row_width;
    let val_nulls = flat.nulls();
    let any_null_mask = dict_nulls.is_some() || val_nulls.is_some();
    let bit_byte = col_idx >> 3;
    let bit_mask = 1u8 << (col_idx & 7);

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
                                .copy_from_slice(&v.to_ne_bytes());
                            pos += row_width;
                        }
                    }
                    (None, SrcRows::Indexed(rows)) => {
                        let mut pos = base;
                        for &r in *rows {
                            dst_page[pos + bit_byte] |= bit_mask;
                            dst_page[pos + col_offset..pos + col_offset + $width]
                                .copy_from_slice(&s[r].to_ne_bytes());
                            pos += row_width;
                        }
                    }
                    (Some(idxs), _) => {
                        let mut pos = base;
                        for_each_src_row!(|_k, r| {
                            dst_page[pos + bit_byte] |= bit_mask;
                            dst_page[pos + col_offset..pos + col_offset + $width]
                                .copy_from_slice(&s[idxs[r] as usize].to_ne_bytes());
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
                        .copy_from_slice(&s[vi].to_ne_bytes());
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
                            write_string_view(
                                &mut dst_page[pos + col_offset..pos + col_offset + 16],
                                $extract(vslice[r]),
                            );
                            pos += row_width;
                        });
                    } else {
                        let mapping = &sv_map.mapping;
                        for_each_src_row!(|_k, r| {
                            let mut view: StringView = $extract(vslice[r]);
                            if !view.is_inline() {
                                let (id, _) = view.out_of_line_loc();
                                view.set_buf_idx(mapping[id as usize]);
                            }
                            dst_page[pos + bit_byte] |= bit_mask;
                            write_string_view(
                                &mut dst_page[pos + col_offset..pos + col_offset + 16],
                                view,
                            );
                            pos += row_width;
                        });
                    }
                } else {
                    let mapping = &sv_map.mapping;
                    let identity = sv_map.identity;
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
                        let mut view: StringView = $extract(vslice[vi]);
                        if !identity && !view.is_inline() {
                            let (id, _) = view.out_of_line_loc();
                            view.set_buf_idx(mapping[id as usize]);
                        }
                        dst_page[pos + bit_byte] |= bit_mask;
                        write_string_view(
                            &mut dst_page[pos + col_offset..pos + col_offset + 16],
                            view,
                        );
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
                    let mut dst_view = if src_view.is_inline() {
                        src_view
                    } else {
                        var_heap.append_view(src_view.as_bytes(bufs))?
                    };
                    if tag_local_var && !dst_view.is_inline() {
                        let (id, _) = dst_view.out_of_line_loc();
                        dst_view.set_buf_idx(id | LOCAL_VAR_BUF_FLAG);
                    }
                    dst_page[pos + bit_byte] |= bit_mask;
                    write_string_view(
                        &mut dst_page[pos + col_offset..pos + col_offset + 16],
                        dst_view,
                    );
                    pos += row_width;
                });
            }
        }};
    }

    match (kind, flat) {
        (ColKind::Null, _) => {
            *has_null = true;
        }
        (ColKind::Boolean, FlatVector::Boolean { values, .. }) => {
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
        (ColKind::Int8, FlatVector::Int8 { values, .. }) => {
            pack_primitive!(values.as_slice(), 1);
        }
        (ColKind::Int16, FlatVector::Int16 { values, .. }) => {
            pack_primitive!(values.as_slice(), 2);
        }
        (ColKind::Int32, FlatVector::Int32 { values, .. })
        | (ColKind::Date32, FlatVector::Date32 { values, .. }) => {
            pack_primitive!(values.as_slice(), 4);
        }
        (ColKind::Int64, FlatVector::Int64 { values, .. })
        | (ColKind::TimestampMicros, FlatVector::TimestampMicros { values, .. }) => {
            pack_primitive!(values.as_slice(), 8);
        }
        (ColKind::UInt8, FlatVector::UInt8 { values, .. }) => {
            pack_primitive!(values.as_slice(), 1);
        }
        (ColKind::UInt16, FlatVector::UInt16 { values, .. }) => {
            pack_primitive!(values.as_slice(), 2);
        }
        (ColKind::UInt32, FlatVector::UInt32 { values, .. }) => {
            pack_primitive!(values.as_slice(), 4);
        }
        (ColKind::UInt64, FlatVector::UInt64 { values, .. }) => {
            pack_primitive!(values.as_slice(), 8);
        }
        (ColKind::Float32, FlatVector::Float32 { values, .. }) => {
            pack_primitive!(values.as_slice(), 4);
        }
        (ColKind::Float64, FlatVector::Float64 { values, .. }) => {
            pack_primitive!(values.as_slice(), 8);
        }
        (ColKind::Decimal128 { .. }, FlatVector::Decimal128 { values, .. }) => {
            pack_primitive!(values.as_slice(), 16);
        }
        (ColKind::Utf8, FlatVector::Utf8 { views, buffers, .. }) => {
            pack_views!(views.as_slice(), buffers.as_slice(), |v: StringView| v);
        }
        (ColKind::Binary, FlatVector::Binary { views, buffers, .. }) => {
            pack_views!(views.as_slice(), buffers.as_slice(), |v: BinaryView| v.0);
        }
        (ColKind::Variant, FlatVector::Variant { slices, arena, .. }) => {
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
                let (buf_idx, off, len) = variant_heap.append(sslice[vi].as_bytes(arena_bytes))?;
                dst_page[pos + bit_byte] |= bit_mask;
                dst_page[pos + col_offset..pos + col_offset + 4]
                    .copy_from_slice(&buf_idx.to_ne_bytes());
                dst_page[pos + col_offset + 4..pos + col_offset + 8]
                    .copy_from_slice(&off.to_ne_bytes());
                dst_page[pos + col_offset + 8..pos + col_offset + 12]
                    .copy_from_slice(&len.to_ne_bytes());
                pos += row_width;
            });
        }
        _ => {
            return Err(exn::Exn::new(ExecError::type_mismatch(
                "Flat vector type mismatch during hash join tuple pack",
            )));
        }
    }
    Ok(())
}

/// Adjusts freshly materialized worker-local `StringView` buffer indices (tagged with
/// `LOCAL_VAR_BUF_FLAG`) and `Variant` arena indices after merging worker outputs.
pub(super) fn rebase_local_page_heaps(
    pages: &mut [Vec<u8>],
    layout: &TupleLayout,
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
                matches!(k, ColKind::Utf8 | ColKind::Binary).then_some((c, layout.col_offsets[c]))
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
                matches!(k, ColKind::Variant).then_some((c, layout.col_offsets[c]))
            })
            .collect()
    } else {
        Vec::new()
    };
    let rw = layout.row_width;
    for page in pages {
        let rows = page.len() / rw;
        for r in 0..rows {
            let slot = &mut page[r * rw..(r + 1) * rw];
            for &(col, off) in &var_cols {
                if is_valid_bit(slot, col) {
                    let mut view = read_string_view(&slot[off..off + 16]);
                    if !view.is_inline() {
                        let (buf_idx, _) = view.out_of_line_loc();
                        if (buf_idx & LOCAL_VAR_BUF_FLAG) != 0 {
                            view.set_buf_idx((buf_idx & !LOCAL_VAR_BUF_FLAG) + var_base);
                            write_string_view(&mut slot[off..off + 16], view);
                        }
                    }
                }
            }
            for &(col, off) in &variant_cols {
                if is_valid_bit(slot, col) {
                    let buf_idx = u32::from_ne_bytes(slot[off..off + 4].try_into().unwrap());
                    slot[off..off + 4].copy_from_slice(&(buf_idx + variant_base).to_ne_bytes());
                }
            }
        }
    }
}
