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

//! Paged row-store build tuple container for hash joins.
//!
//! Packs fixed-width payload columns, null bitmaps, and inline/shared-buffer variable
//! descriptors contiguously inside each row slot across power-of-two sized pages so build
//! batches stream into bounded pages without a full-table columnar concat and probe hits
//! scatter all requested build columns from L1-resident row slots.

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::TableMap;
use goose_vector::BinaryView;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;
use parking_lot::RwLock;

use super::NULL_ROW_SENTINEL;
use crate::error::ExecError;
use crate::pool::MorselThreadPool;

/// Target fixed-slot page size (~64 KiB) to balance page count and L1/L2 locality.
const TARGET_ROW_PAGE_BYTES: usize = 64 * 1024;
/// Target companion heap page size for freshly materialized variable-length payloads (~256 KiB).
const VAR_HEAP_PAGE_BYTES: usize = 256 * 1024;
/// Sparse dictionary slabs above this size are repacked instead of retained whole.
const SPARSE_DICT_SLAB_LIMIT: usize = 64 * 1024;
/// Minimum total rows before engaging parallel page-sharded packing.
const PARALLEL_PACK_MIN_ROWS: usize = 16_384;
/// Row-gather micro-block size: 64 row slots fit in L1d so all K column sweeps hit L1.
const GATHER_BLOCK_SIZE: usize = 64;

const _: () = assert!(std::mem::size_of::<StringView>() == 16);
const _: () = assert!(std::mem::size_of::<BinaryView>() == 16);

#[derive(Clone, Copy, Debug)]
pub(crate) enum ColKind {
    Null,
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Float32,
    Float64,
    Date32,
    TimestampMicros,
    Decimal128 { precision: u8, scale: i8 },
    Utf8,
    Binary,
    Variant,
}

impl ColKind {
    fn from_data_type(dt: &DataType) -> Self {
        match dt {
            DataType::Null => Self::Null,
            DataType::Boolean => Self::Boolean,
            DataType::Int8 => Self::Int8,
            DataType::Int16 => Self::Int16,
            DataType::Int32 => Self::Int32,
            DataType::Int64 => Self::Int64,
            DataType::UInt8 => Self::UInt8,
            DataType::UInt16 => Self::UInt16,
            DataType::UInt32 => Self::UInt32,
            DataType::UInt64 => Self::UInt64,
            DataType::Float32 => Self::Float32,
            DataType::Float64 => Self::Float64,
            DataType::Date32 => Self::Date32,
            DataType::TimestampMicros => Self::TimestampMicros,
            DataType::Decimal(p, s) => Self::Decimal128 {
                precision: *p,
                scale: *s,
            },
            DataType::Utf8 => Self::Utf8,
            DataType::Binary => Self::Binary,
            DataType::Variant => Self::Variant,
            _ => unreachable!("unsupported DataType: {dt:?}"),
        }
    }

    #[inline]
    fn slot_width(self) -> usize {
        match self {
            Self::Null => 0,
            Self::Boolean | Self::Int8 | Self::UInt8 => 1,
            Self::Int16 | Self::UInt16 => 2,
            Self::Int32 | Self::UInt32 | Self::Float32 | Self::Date32 => 4,
            Self::Int64 | Self::UInt64 | Self::Float64 | Self::TimestampMicros => 8,
            Self::Variant => 12,
            Self::Decimal128 { .. } | Self::Utf8 | Self::Binary => 16,
        }
    }
}

/// Physical row-slot layout for `TupleContainer`.
#[derive(Clone, Debug)]
pub(crate) struct TupleLayout {
    pub(crate) schema: Arc<Schema>,
    pub(crate) kinds: Vec<ColKind>,
    pub(crate) col_offsets: Vec<usize>,
    pub(crate) row_width: usize,
    pub(crate) rows_per_page: usize,
    pub(crate) page_shift: u32,
    pub(crate) page_mask: usize,
    pub(crate) has_var_cols: bool,
    pub(crate) has_variant_cols: bool,
}

impl TupleLayout {
    pub(crate) fn new(schema: Arc<Schema>) -> Self {
        let num_cols = schema.len();
        let null_bytes = num_cols.div_ceil(8);
        let mut kinds = Vec::with_capacity(num_cols);
        let mut col_offsets = Vec::with_capacity(num_cols);
        let mut offset = null_bytes;
        let mut has_var_cols = false;
        let mut has_variant_cols = false;
        for f in &schema.fields {
            let kind = ColKind::from_data_type(&f.data_type);
            if matches!(kind, ColKind::Utf8 | ColKind::Binary) {
                has_var_cols = true;
            } else if matches!(kind, ColKind::Variant) {
                has_variant_cols = true;
            }
            col_offsets.push(offset);
            offset += kind.slot_width();
            kinds.push(kind);
        }
        let row_width = offset.max(1);
        let target_rows = (TARGET_ROW_PAGE_BYTES / row_width).clamp(64, 4096);
        let rows_per_page = target_rows.next_power_of_two();
        Self {
            schema,
            kinds,
            col_offsets,
            row_width,
            rows_per_page,
            page_shift: rows_per_page.trailing_zeros(),
            page_mask: rows_per_page - 1,
            has_var_cols,
            has_variant_cols,
        }
    }

    /// Exact byte size of the fixed-width row pages for `num_rows`.
    pub(crate) fn fixed_bytes(&self, num_rows: usize) -> usize {
        num_rows.saturating_mul(self.row_width)
    }
}

/// Companion arena builder used only for freshly materialized variable-length bytes
/// (e.g. `Constant` out-of-line strings or sparse dictionary repacks).
struct VarHeapBuilder {
    buffers: Vec<StringBuffer>,
    current: Vec<u8>,
}

impl VarHeapBuilder {
    fn new() -> Self {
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

    fn finish(mut self) -> Vec<StringBuffer> {
        if !self.current.is_empty() {
            self.buffers.push(StringBuffer::from(self.current));
        }
        self.buffers
    }
}

/// Companion arena builder for `Variant` binary payloads.
struct VariantHeapBuilder {
    buffers: Vec<Vec<u8>>,
    current: Vec<u8>,
}

impl VariantHeapBuilder {
    fn new() -> Self {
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

    fn finish(mut self) -> Vec<Vec<u8>> {
        if !self.current.is_empty() {
            self.buffers.push(self.current);
        }
        self.buffers
    }
}

/// Zero-copy `StringBuffer` mapping for one `(batch, slot)` variable-length column.
/// `Some((mapping, identity))` means out-of-line `StringView`s reuse pre-registered
/// shared `StringBuffer`s by remapping `buf_idx` without copying any string bytes.
struct SharedVarMap {
    mapping: Vec<u32>,
    identity: bool,
}

/// Sentinel flag in the top bit of `buf_idx` while worker-local freshly materialized
/// buffers are pending rebase after `shared_var_count`.
const LOCAL_VAR_BUF_FLAG: u32 = 1u32 << 31;

#[inline(always)]
fn write_string_view(dst: &mut [u8], view: StringView) {
    debug_assert!(dst.len() >= 16);
    // SAFETY: `StringView` is `#[repr(C)]`, `Copy`, 16 bytes with no padding or pointers.
    unsafe {
        std::ptr::write_unaligned(dst.as_mut_ptr().cast::<StringView>(), view);
    }
}

#[inline(always)]
fn read_string_view(src: &[u8]) -> StringView {
    debug_assert!(src.len() >= 16);
    // SAFETY: `StringView` is `#[repr(C)]`, `Copy`, 16 bytes with no padding or pointers.
    unsafe { std::ptr::read_unaligned(src.as_ptr().cast::<StringView>()) }
}

#[inline(always)]
fn set_valid_bit(row_slot: &mut [u8], col: usize) {
    row_slot[col >> 3] |= 1u8 << (col & 7);
}

#[inline(always)]
fn is_valid_bit(row_slot: &[u8], col: usize) -> bool {
    (row_slot[col >> 3] & (1u8 << (col & 7))) != 0
}

/// Row-index range inside a source `RowVector` batch.
enum SrcRows<'a> {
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
fn register_shared_var_buffers(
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

/// Paged row-oriented build tuple store.
pub(crate) struct TupleContainer {
    pub(crate) layout: TupleLayout,
    pages: Vec<Vec<u8>>,
    var_buffers: Arc<Vec<StringBuffer>>,
    /// Prefix of `var_buffers` zero-copy shared from input batches (for accurate
    /// memory accounting when the caller retains input batches for Grace fallback).
    shared_var_count: usize,
    variant_buffers: Vec<Vec<u8>>,
    col_has_nulls: Vec<bool>,
}

/// Packs one column of `src_rows` into `dst_page` starting at `dst_row_start`.
#[expect(
    clippy::too_many_arguments,
    reason = "Tight inner column-to-row-slot packer avoiding intermediate allocations"
)]
fn pack_column_into_page(
    vec: &Vector,
    kind: ColKind,
    col_idx: usize,
    col_offset: usize,
    row_width: usize,
    src_rows: &SrcRows<'_>,
    dst_page: &mut [u8],
    dst_row_start: usize,
    shared_var: Option<&SharedVarMap>,
    var_heap: &mut VarHeapBuilder,
    variant_heap: &mut VariantHeapBuilder,
    has_null: &mut bool,
    tag_local_var: bool,
) -> exn::Result<(), ExecError> {
    let count = src_rows.len();
    if count == 0 {
        return Ok(());
    }
    match vec {
        Vector::Flat(flat) => pack_flat_into_page(
            flat,
            None,
            None,
            kind,
            col_idx,
            col_offset,
            row_width,
            src_rows,
            dst_page,
            dst_row_start,
            shared_var,
            var_heap,
            variant_heap,
            has_null,
            tag_local_var,
        ),
        Vector::Dictionary(dict) => pack_flat_into_page(
            dict.values.as_ref(),
            Some(dict.indices.as_slice()),
            dict.nulls.as_ref(),
            kind,
            col_idx,
            col_offset,
            row_width,
            src_rows,
            dst_page,
            dst_row_start,
            shared_var,
            var_heap,
            variant_heap,
            has_null,
            tag_local_var,
        ),
        Vector::Constant(cv) => {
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

#[expect(
    clippy::too_many_arguments,
    reason = "Handles direct flat, dictionary-indexed, and zero-copy StringView packing"
)]
fn pack_flat_into_page(
    flat: &FlatVector,
    dict_indices: Option<&[u32]>,
    dict_nulls: Option<&Bitmap>,
    kind: ColKind,
    col_idx: usize,
    col_offset: usize,
    row_width: usize,
    src_rows: &SrcRows<'_>,
    dst_page: &mut [u8],
    dst_row_start: usize,
    shared_var: Option<&SharedVarMap>,
    var_heap: &mut VarHeapBuilder,
    variant_heap: &mut VariantHeapBuilder,
    has_null: &mut bool,
    tag_local_var: bool,
) -> exn::Result<(), ExecError> {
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
fn rebase_local_page_heaps(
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

/// Estimates NEW heap bytes allocated by `TupleContainer` (excluding zero-copy shared
/// input `StringBuffer`s when `exclude_shared_strings` is true).
pub(crate) fn estimate_tuple_container_bytes(
    batches: &[RowVector],
    kept_orig: &[usize],
    layout: &TupleLayout,
    total_rows: usize,
    exclude_shared_strings: bool,
) -> usize {
    let mut bytes = layout.fixed_bytes(total_rows);
    if !layout.has_var_cols && !layout.has_variant_cols {
        return bytes;
    }
    let mut seen_var = goose_ir::hash::TableSet::default();
    for batch in batches {
        let active = batch.active_rows();
        if active == 0 {
            continue;
        }
        let filtered_sparse =
            batch.selection.is_some() && active.saturating_mul(4) < batch.num_rows;
        for (slot, &orig) in kept_orig.iter().enumerate() {
            match layout.kinds[slot] {
                ColKind::Utf8 | ColKind::Binary => match &batch.columns[orig] {
                    Vector::Flat(
                        FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. },
                    ) => {
                        let slab_bytes: usize = buffers.iter().map(|b| b.len()).sum();
                        let shared = !(filtered_sparse && slab_bytes > SPARSE_DICT_SLAB_LIMIT);
                        if !(exclude_shared_strings && shared) {
                            for buf in buffers.iter() {
                                buf.visit_allocation(&mut |id, b| {
                                    if seen_var.insert(id) {
                                        bytes = bytes.saturating_add(b);
                                    }
                                });
                            }
                        }
                    }
                    Vector::Dictionary(dict) => {
                        if let FlatVector::Utf8 { buffers, .. }
                        | FlatVector::Binary { buffers, .. } = dict.values.as_ref()
                        {
                            let slab_bytes: usize = buffers.iter().map(|b| b.len()).sum();
                            let shared = !(slab_bytes > SPARSE_DICT_SLAB_LIMIT
                                && active < dict.values.len());
                            if !(exclude_shared_strings && shared) && !dict.values.is_empty() {
                                let avg = slab_bytes.div_ceil(dict.values.len());
                                bytes = bytes.saturating_add(active.saturating_mul(avg));
                            }
                        }
                    }
                    Vector::Constant(cv) => match cv.value() {
                        ScalarValue::Utf8(s) if s.len() > StringView::INLINE_MAX => {
                            bytes = bytes.saturating_add(s.len());
                        }
                        ScalarValue::Binary(b) if b.len() > StringView::INLINE_MAX => {
                            bytes = bytes.saturating_add(b.len());
                        }
                        _ => {}
                    },
                    _ => {}
                },
                ColKind::Variant => {
                    if let Vector::Flat(FlatVector::Variant { arena, .. }) = &batch.columns[orig] {
                        bytes = bytes.saturating_add(arena.len());
                    }
                }
                _ => {}
            }
        }
    }
    bytes
}

struct SharedBatchSlot {
    batch: RwLock<Option<RowVector>>,
    remaining: AtomicUsize,
}

impl SharedBatchSlot {
    fn new(batch: RowVector, readers: usize) -> Self {
        Self {
            batch: RwLock::new(Some(batch)),
            remaining: AtomicUsize::new(readers),
        }
    }

    fn release_reader(&self) {
        if self.remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
            *self.batch.write() = None;
        }
    }
}

impl TupleContainer {
    /// Streams `batches` directly into bounded paged row-store blocks, sharing non-sparse
    /// `StringBuffer`s zero-copy and dropping each input batch as soon as its rows are packed.
    pub(crate) fn build_from_batches(
        batches: Vec<RowVector>,
        kept_orig: &[usize],
        kept_schema: Arc<Schema>,
        extract_keys: &[usize],
        drivers: usize,
    ) -> exn::Result<(Self, Vec<Vec<Vector>>), ExecError> {
        let layout = TupleLayout::new(kept_schema);
        let non_empty: Vec<RowVector> = batches
            .into_iter()
            .filter(|b| b.active_rows() > 0)
            .collect();
        let num_batches = non_empty.len();
        let mut batch_starts = Vec::with_capacity(num_batches + 1);
        batch_starts.push(0usize);
        for b in &non_empty {
            let next = batch_starts[batch_starts.len() - 1]
                .checked_add(b.active_rows())
                .ok_or_else(|| ExecError::overflow("Hash join tuple store row count overflow"))?;
            batch_starts.push(next);
        }
        let total_rows = batch_starts[num_batches];
        if total_rows == 0 {
            let empty_keys = vec![Vec::new(); extract_keys.len()];
            return Ok((
                Self {
                    col_has_nulls: vec![false; layout.kinds.len()],
                    layout,
                    pages: Vec::new(),
                    var_buffers: Arc::new(Vec::new()),
                    shared_var_count: 0,
                    variant_buffers: Vec::new(),
                },
                empty_keys,
            ));
        }

        let (mut shared_var_buffers, var_maps) =
            register_shared_var_buffers(&non_empty, kept_orig, &layout)?;
        let shared_var_count = shared_var_buffers.len();

        let num_pages = total_rows.div_ceil(layout.rows_per_page);
        let workers = MorselThreadPool::effective_workers(total_rows, layout.row_width, drivers)
            .min(num_pages);
        if workers <= 1 || total_rows < PARALLEL_PACK_MIN_ROWS {
            return Self::build_serial(
                non_empty,
                kept_orig,
                layout,
                extract_keys,
                total_rows,
                shared_var_buffers,
                var_maps,
            );
        }

        // Extract compact key columns first (typically 1-2 narrow columns) so workers
        // can immediately drop each full input batch once its payload rows are packed.
        let mut key_cols: Vec<Vec<Vector>> = extract_keys
            .iter()
            .map(|_| Vec::with_capacity(num_batches))
            .collect();
        if !extract_keys.is_empty() {
            for b in &non_empty {
                let sel_indices: Option<Vec<u32>> = b
                    .selection
                    .as_ref()
                    .map(|sel| sel.iter_selected().map(|r| r as u32).collect());
                for (ki, &orig) in extract_keys.iter().enumerate() {
                    let col = match &sel_indices {
                        Some(idxs) => b.columns[orig].take_shared(idxs),
                        None => b.columns[orig].clone(),
                    };
                    key_cols[ki].push(col);
                }
            }
        }

        // Assign contiguous page ranges to workers and count how many workers read each batch.
        let pages_per_worker = num_pages.div_ceil(workers);
        let mut worker_ranges: Vec<(usize, usize)> = Vec::with_capacity(workers);
        let mut p = 0usize;
        while p < num_pages {
            let p_end = (p + pages_per_worker).min(num_pages);
            worker_ranges.push((p, p_end));
            p = p_end;
        }
        let actual_workers = worker_ranges.len();
        let mut batch_readers = vec![0usize; num_batches];
        for &(p_start, p_end) in &worker_ranges {
            let row_start = p_start * layout.rows_per_page;
            let row_end = (p_end * layout.rows_per_page).min(total_rows);
            let first_b = batch_starts.partition_point(|&s| s <= row_start) - 1;
            let mut bi = first_b;
            while bi < num_batches && batch_starts[bi] < row_end {
                batch_readers[bi] += 1;
                bi += 1;
            }
        }
        let shared_batches: Vec<SharedBatchSlot> = non_empty
            .into_iter()
            .zip(batch_readers)
            .map(|(b, readers)| SharedBatchSlot::new(b, readers))
            .collect();

        let _phase = goose_ir::timeline::phase("pack build tuple pages");
        let results: Vec<exn::Result<WorkerPackResult, ExecError>> = MorselThreadPool::global()
            .map(actual_workers, actual_workers, |wid| {
                let (p_start, p_end) = worker_ranges[wid];
                let row_start = p_start * layout.rows_per_page;
                let row_end = (p_end * layout.rows_per_page).min(total_rows);
                let mut local_pages = Vec::with_capacity(p_end - p_start);
                for page_idx in p_start..p_end {
                    let p_rows =
                        (total_rows - page_idx * layout.rows_per_page).min(layout.rows_per_page);
                    local_pages.push(vec![0u8; p_rows * layout.row_width]);
                }
                let mut var_heap = VarHeapBuilder::new();
                let mut variant_heap = VariantHeapBuilder::new();
                let mut local_nulls = vec![false; layout.kinds.len()];

                let first_b = batch_starts.partition_point(|&s| s <= row_start) - 1;
                let mut cur_row = row_start;
                let mut bi = first_b;
                while cur_row < row_end && bi < num_batches {
                    let b_start = batch_starts[bi];
                    let b_end = batch_starts[bi + 1];
                    let take_start_in_batch = cur_row - b_start;
                    let take_end_in_batch = row_end.min(b_end) - b_start;
                    {
                        let guard = shared_batches[bi].batch.read();
                        let batch = guard.as_ref().expect("batch alive for assigned worker");
                        let all_active: Option<Vec<usize>> = batch
                            .selection
                            .as_ref()
                            .map(|sel| sel.iter_selected().collect());
                        let batch_var_maps = var_maps.get(bi);
                        let mut b_pos = take_start_in_batch;
                        while b_pos < take_end_in_batch {
                            let page_idx = cur_row >> layout.page_shift;
                            let local_page = page_idx - p_start;
                            let dst_row = cur_row & layout.page_mask;
                            let page_cap = layout.rows_per_page - dst_row;
                            let step = (take_end_in_batch - b_pos).min(page_cap);
                            let src_rows = match &all_active {
                                Some(active) => SrcRows::Indexed(&active[b_pos..b_pos + step]),
                                None => SrcRows::Contiguous(b_pos..b_pos + step),
                            };
                            let dst_page = &mut local_pages[local_page];
                            for (slot, &orig) in kept_orig.iter().enumerate() {
                                let sv_map = batch_var_maps.and_then(|m| m[slot].as_ref());
                                pack_column_into_page(
                                    &batch.columns[orig],
                                    layout.kinds[slot],
                                    slot,
                                    layout.col_offsets[slot],
                                    layout.row_width,
                                    &src_rows,
                                    dst_page,
                                    dst_row,
                                    sv_map,
                                    &mut var_heap,
                                    &mut variant_heap,
                                    &mut local_nulls[slot],
                                    true,
                                )?;
                            }
                            b_pos += step;
                            cur_row += step;
                        }
                    }
                    shared_batches[bi].release_reader();
                    bi += 1;
                }
                Ok(WorkerPackResult {
                    pages: local_pages,
                    var_buffers: var_heap.finish(),
                    variant_buffers: variant_heap.finish(),
                    col_has_nulls: local_nulls,
                })
            });

        let mut pages = Vec::with_capacity(num_pages);
        let mut variant_buffers = Vec::new();
        let mut col_has_nulls = vec![false; layout.kinds.len()];
        for res in results {
            let mut part = res?;
            let has_local_var = !part.var_buffers.is_empty();
            let var_base = u32::try_from(shared_var_buffers.len())
                .map_err(|_| ExecError::overflow("Too many variable-length build heap pages"))?;
            let variant_base = u32::try_from(variant_buffers.len())
                .map_err(|_| ExecError::overflow("Too many variant build heap pages"))?;
            rebase_local_page_heaps(
                &mut part.pages,
                &layout,
                has_local_var,
                var_base,
                variant_base,
            );
            pages.extend(part.pages);
            shared_var_buffers.extend(part.var_buffers);
            variant_buffers.extend(part.variant_buffers);
            for (dst, src) in col_has_nulls.iter_mut().zip(part.col_has_nulls) {
                *dst |= src;
            }
        }
        Ok((
            Self {
                layout,
                pages,
                var_buffers: Arc::new(shared_var_buffers),
                shared_var_count,
                variant_buffers,
                col_has_nulls,
            },
            key_cols,
        ))
    }

    fn build_serial(
        batches: Vec<RowVector>,
        kept_orig: &[usize],
        layout: TupleLayout,
        extract_keys: &[usize],
        total_rows: usize,
        mut shared_var_buffers: Vec<StringBuffer>,
        var_maps: Vec<Vec<Option<SharedVarMap>>>,
    ) -> exn::Result<(Self, Vec<Vec<Vector>>), ExecError> {
        let shared_var_count = shared_var_buffers.len();
        let num_pages = total_rows.div_ceil(layout.rows_per_page);
        let mut pages = Vec::with_capacity(num_pages);
        let mut var_heap = VarHeapBuilder::new();
        let mut variant_heap = VariantHeapBuilder::new();
        let mut col_has_nulls = vec![false; layout.kinds.len()];
        let mut key_cols: Vec<Vec<Vector>> = extract_keys
            .iter()
            .map(|_| Vec::with_capacity(batches.len()))
            .collect();
        let mut cur_row = 0usize;

        for (bi, batch) in batches.into_iter().enumerate() {
            let active_indices: Option<Vec<usize>> = batch
                .selection
                .as_ref()
                .map(|sel| sel.iter_selected().collect());
            if !extract_keys.is_empty() {
                let sel_u32: Option<Vec<u32>> = active_indices
                    .as_ref()
                    .map(|v| v.iter().map(|&r| r as u32).collect());
                for (ki, &orig) in extract_keys.iter().enumerate() {
                    let col = match &sel_u32 {
                        Some(idxs) => batch.columns[orig].take_shared(idxs),
                        None => batch.columns[orig].clone(),
                    };
                    key_cols[ki].push(col);
                }
            }
            let batch_var_maps = var_maps.get(bi);
            let active = active_indices.as_ref().map_or(batch.num_rows, Vec::len);
            let mut b_pos = 0usize;
            while b_pos < active {
                let page_idx = cur_row >> layout.page_shift;
                let dst_row = cur_row & layout.page_mask;
                if page_idx == pages.len() {
                    let p_rows =
                        (total_rows - page_idx * layout.rows_per_page).min(layout.rows_per_page);
                    pages.push(vec![0u8; p_rows * layout.row_width]);
                }
                let page_cap = layout.rows_per_page - dst_row;
                let step = (active - b_pos).min(page_cap);
                let src_rows = match &active_indices {
                    Some(v) => SrcRows::Indexed(&v[b_pos..b_pos + step]),
                    None => SrcRows::Contiguous(b_pos..b_pos + step),
                };
                let dst_page = &mut pages[page_idx];
                for (slot, &orig) in kept_orig.iter().enumerate() {
                    let sv_map = batch_var_maps.and_then(|m| m[slot].as_ref());
                    pack_column_into_page(
                        &batch.columns[orig],
                        layout.kinds[slot],
                        slot,
                        layout.col_offsets[slot],
                        layout.row_width,
                        &src_rows,
                        dst_page,
                        dst_row,
                        sv_map,
                        &mut var_heap,
                        &mut variant_heap,
                        &mut col_has_nulls[slot],
                        true,
                    )?;
                }
                b_pos += step;
                cur_row += step;
            }
        }
        debug_assert_eq!(cur_row, total_rows);
        let local_var = var_heap.finish();
        if !local_var.is_empty() {
            let var_base = u32::try_from(shared_var_buffers.len())
                .map_err(|_| ExecError::overflow("Too many variable-length build heap pages"))?;
            rebase_local_page_heaps(&mut pages, &layout, true, var_base, 0);
            shared_var_buffers.extend(local_var);
        }
        Ok((
            Self {
                layout,
                pages,
                var_buffers: Arc::new(shared_var_buffers),
                shared_var_count,
                variant_buffers: variant_heap.finish(),
                col_has_nulls,
            },
            key_cols,
        ))
    }

    pub(crate) fn approx_memory_bytes(&self) -> usize {
        let fixed: usize = self.pages.iter().map(Vec::capacity).sum();
        let var: usize = self.var_buffers.iter().map(|b| b.len()).sum();
        let variant: usize = self.variant_buffers.iter().map(Vec::capacity).sum();
        fixed.saturating_add(var).saturating_add(variant)
    }

    /// Visits all zero-copy shared `StringBuffer` allocations owned by this container
    /// (deduplicated against caller-pinned input batches on Grace fallback).
    pub(crate) fn visit_shared_string_buffers(&self, visit: &mut impl FnMut(usize, usize)) {
        for buf in &self.var_buffers[..self.shared_var_count] {
            buf.visit_allocation(visit);
        }
    }

    /// Computes `(min, max, valid_count)` over an integer/date/timestamp column stored
    /// in this container (used by residual inequality bound runtime filters).
    pub(crate) fn int_column_min_max(&self, slot: usize) -> Option<(i64, i64, usize)> {
        let kind = *self.layout.kinds.get(slot)?;
        if !matches!(
            kind,
            ColKind::Int32 | ColKind::Date32 | ColKind::Int64 | ColKind::TimestampMicros
        ) {
            return None;
        }
        let off = self.layout.col_offsets[slot];
        let rw = self.layout.row_width;
        let has_nulls = self.col_has_nulls[slot];
        let (mut lo, mut hi, mut cnt) = (i64::MAX, i64::MIN, 0usize);
        for page in &self.pages {
            let rows = page.len() / rw;
            for r in 0..rows {
                let row = &page[r * rw..(r + 1) * rw];
                if has_nulls && !is_valid_bit(row, slot) {
                    continue;
                }
                let v = match kind {
                    ColKind::Int32 | ColKind::Date32 => {
                        i64::from(i32::from_ne_bytes(row[off..off + 4].try_into().unwrap()))
                    }
                    ColKind::Int64 | ColKind::TimestampMicros => {
                        i64::from_ne_bytes(row[off..off + 8].try_into().unwrap())
                    }
                    _ => unreachable!(),
                };
                lo = lo.min(v);
                hi = hi.max(v);
                cnt += 1;
            }
        }
        Some((lo, hi, cnt))
    }

    /// Gathers a single requested build column for `row_ids` (supporting `NULL_ROW_SENTINEL`).
    pub(crate) fn gather_column(
        &self,
        slot: usize,
        row_ids: &[u32],
        has_null_sentinel: bool,
        share_slabs: bool,
    ) -> exn::Result<Vector, ExecError> {
        let mut out = self.gather_columns(&[slot], row_ids, has_null_sentinel, share_slabs)?;
        Ok(out.pop().expect("single gathered column"))
    }

    /// Gathers all requested build columns in `slots` using 64-row L1-resident micro-blocks:
    /// resolves 64 row pointers into L1d once, then sweeps each requested column with a
    /// monomorphized branch-minimized inner loop (64x fewer type dispatches).
    pub(crate) fn gather_columns(
        &self,
        slots: &[usize],
        row_ids: &[u32],
        has_null_sentinel: bool,
        share_slabs: bool,
    ) -> exn::Result<Vec<Vector>, ExecError> {
        let n = row_ids.len();
        if slots.is_empty() {
            return Ok(Vec::new());
        }
        if n == 0 {
            return Ok(slots
                .iter()
                .map(|&s| Vector::new_null(self.layout.schema.field(s).data_type.clone(), 0))
                .collect());
        }
        if has_null_sentinel && row_ids.iter().all(|&r| r == NULL_ROW_SENTINEL) {
            return Ok(slots
                .iter()
                .map(|&s| Vector::new_null(self.layout.schema.field(s).data_type.clone(), n))
                .collect());
        }

        let mut outputs: Vec<ColOutput> = slots
            .iter()
            .map(|&slot| {
                ColOutput::new(
                    self.layout.kinds[slot],
                    n,
                    has_null_sentinel || self.col_has_nulls[slot],
                    share_slabs,
                )
            })
            .collect();
        let col_offsets: Vec<usize> = slots.iter().map(|&s| self.layout.col_offsets[s]).collect();
        let col_has_nulls: Vec<bool> = slots.iter().map(|&s| self.col_has_nulls[s]).collect();

        let rw = self.layout.row_width;
        let shift = self.layout.page_shift;
        let mask = self.layout.page_mask;
        let pages = &self.pages;
        let var_bufs = self.var_buffers.as_slice();
        let variant_bufs = self.variant_buffers.as_slice();

        if !has_null_sentinel {
            // Fast path (Inner / Right / unmatched Right): no NULL_ROW_SENTINEL possible.
            let mut row_ptrs: [&[u8]; GATHER_BLOCK_SIZE] = [&[]; GATHER_BLOCK_SIZE];
            let mut base = 0usize;
            while base < n {
                let count = (n - base).min(GATHER_BLOCK_SIZE);
                for (dst, &r) in row_ptrs[..count]
                    .iter_mut()
                    .zip(&row_ids[base..base + count])
                {
                    let ru = r as usize;
                    let off = (ru & mask) * rw;
                    *dst = &pages[ru >> shift][off..off + rw];
                }
                let block = &row_ptrs[..count];
                for (((out, &slot), &off), &col_nullable) in outputs
                    .iter_mut()
                    .zip(slots)
                    .zip(&col_offsets)
                    .zip(&col_has_nulls)
                {
                    out.gather_dense_block(block, slot, off, col_nullable, var_bufs, variant_bufs)
                        .map_err(ExecError::from_vector)?;
                }
                base += count;
            }
        } else {
            // Outer-join path where some `row_ids` equal `NULL_ROW_SENTINEL`.
            let mut row_ptrs: [Option<&[u8]>; GATHER_BLOCK_SIZE] = [None; GATHER_BLOCK_SIZE];
            let mut base = 0usize;
            while base < n {
                let count = (n - base).min(GATHER_BLOCK_SIZE);
                for (dst, &r) in row_ptrs[..count]
                    .iter_mut()
                    .zip(&row_ids[base..base + count])
                {
                    *dst = if r == NULL_ROW_SENTINEL {
                        None
                    } else {
                        let ru = r as usize;
                        let off = (ru & mask) * rw;
                        Some(&pages[ru >> shift][off..off + rw])
                    };
                }
                let block = &row_ptrs[..count];
                for ((out, &slot), &off) in outputs.iter_mut().zip(slots).zip(&col_offsets) {
                    out.gather_nullable_block(block, slot, off, var_bufs, variant_bufs)
                        .map_err(ExecError::from_vector)?;
                }
                base += count;
            }
        }

        outputs
            .into_iter()
            .map(|o| o.finish(&self.var_buffers).map_err(ExecError::from_vector))
            .collect()
    }
}

struct WorkerPackResult {
    pages: Vec<Vec<u8>>,
    var_buffers: Vec<StringBuffer>,
    variant_buffers: Vec<Vec<u8>>,
    col_has_nulls: Vec<bool>,
}

enum ColOutput {
    Null {
        len: usize,
    },
    Boolean {
        values: MutableBitmap,
        nulls: Option<MutableBitmap>,
    },
    Int8 {
        values: MutableBuffer<i8>,
        nulls: Option<MutableBitmap>,
    },
    Int16 {
        values: MutableBuffer<i16>,
        nulls: Option<MutableBitmap>,
    },
    Int32 {
        values: MutableBuffer<i32>,
        nulls: Option<MutableBitmap>,
    },
    Int64 {
        values: MutableBuffer<i64>,
        nulls: Option<MutableBitmap>,
    },
    UInt8 {
        values: MutableBuffer<u8>,
        nulls: Option<MutableBitmap>,
    },
    UInt16 {
        values: MutableBuffer<u16>,
        nulls: Option<MutableBitmap>,
    },
    UInt32 {
        values: MutableBuffer<u32>,
        nulls: Option<MutableBitmap>,
    },
    UInt64 {
        values: MutableBuffer<u64>,
        nulls: Option<MutableBitmap>,
    },
    Float32 {
        values: MutableBuffer<f32>,
        nulls: Option<MutableBitmap>,
    },
    Float64 {
        values: MutableBuffer<f64>,
        nulls: Option<MutableBitmap>,
    },
    Date32 {
        values: MutableBuffer<i32>,
        nulls: Option<MutableBitmap>,
    },
    TimestampMicros {
        values: MutableBuffer<i64>,
        nulls: Option<MutableBitmap>,
    },
    Decimal128 {
        values: MutableBuffer<i128>,
        precision: u8,
        scale: i8,
        nulls: Option<MutableBitmap>,
    },
    Utf8Shared {
        views: MutableBuffer<StringView>,
        nulls: Option<MutableBitmap>,
    },
    Utf8Repack {
        builder: StringViewBuilder,
    },
    BinaryShared {
        views: MutableBuffer<BinaryView>,
        nulls: Option<MutableBitmap>,
    },
    BinaryRepack {
        builder: BinaryViewBuilder,
    },
    Variant {
        builder: VariantVectorBuilder,
    },
}

impl ColOutput {
    fn new(kind: ColKind, cap: usize, nullable: bool, share_slabs: bool) -> Self {
        let nulls = || nullable.then(|| MutableBitmap::with_capacity(cap));
        match kind {
            ColKind::Null => Self::Null { len: 0 },
            ColKind::Boolean => Self::Boolean {
                values: MutableBitmap::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Int8 => Self::Int8 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Int16 => Self::Int16 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Int32 => Self::Int32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Int64 => Self::Int64 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::UInt8 => Self::UInt8 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::UInt16 => Self::UInt16 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::UInt32 => Self::UInt32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::UInt64 => Self::UInt64 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Float32 => Self::Float32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Float64 => Self::Float64 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Date32 => Self::Date32 {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::TimestampMicros => Self::TimestampMicros {
                values: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Decimal128 { precision, scale } => Self::Decimal128 {
                values: MutableBuffer::with_capacity(cap),
                precision,
                scale,
                nulls: nulls(),
            },
            ColKind::Utf8 if share_slabs => Self::Utf8Shared {
                views: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Utf8 => Self::Utf8Repack {
                builder: StringViewBuilder::with_capacity(cap),
            },
            ColKind::Binary if share_slabs => Self::BinaryShared {
                views: MutableBuffer::with_capacity(cap),
                nulls: nulls(),
            },
            ColKind::Binary => Self::BinaryRepack {
                builder: BinaryViewBuilder::with_capacity(cap),
            },
            ColKind::Variant => Self::Variant {
                builder: VariantVectorBuilder::with_capacity(cap),
            },
        }
    }

    #[inline(always)]
    fn gather_dense_block(
        &mut self,
        rows: &[&[u8]],
        slot: usize,
        off: usize,
        col_nullable: bool,
        var_bufs: &[StringBuffer],
        variant_bufs: &[Vec<u8>],
    ) -> exn::Result<(), goose_vector::VectorError> {
        macro_rules! gather_prim {
            ($values:expr, $nulls:expr, $ty:ty, $w:expr) => {{
                if !col_nullable {
                    for &row in rows {
                        $values.push(<$ty>::from_ne_bytes(row[off..off + $w].try_into().unwrap()));
                    }
                } else {
                    let nb = $nulls.as_mut().expect("nullable output bitmap");
                    for &row in rows {
                        let valid = is_valid_bit(row, slot);
                        nb.push(valid);
                        $values.push(if valid {
                            <$ty>::from_ne_bytes(row[off..off + $w].try_into().unwrap())
                        } else {
                            0 as $ty
                        });
                    }
                }
            }};
        }

        match self {
            Self::Null { len } => *len += rows.len(),
            Self::Boolean { values, nulls } => {
                if !col_nullable {
                    for &row in rows {
                        values.push(row[off] != 0);
                    }
                } else {
                    let nb = nulls.as_mut().expect("nullable output bitmap");
                    for &row in rows {
                        let valid = is_valid_bit(row, slot);
                        nb.push(valid);
                        values.push(valid && row[off] != 0);
                    }
                }
            }
            Self::Int8 { values, nulls } => gather_prim!(values, nulls, i8, 1),
            Self::Int16 { values, nulls } => gather_prim!(values, nulls, i16, 2),
            Self::Int32 { values, nulls } | Self::Date32 { values, nulls } => {
                gather_prim!(values, nulls, i32, 4)
            }
            Self::Int64 { values, nulls } | Self::TimestampMicros { values, nulls } => {
                gather_prim!(values, nulls, i64, 8)
            }
            Self::UInt8 { values, nulls } => gather_prim!(values, nulls, u8, 1),
            Self::UInt16 { values, nulls } => gather_prim!(values, nulls, u16, 2),
            Self::UInt32 { values, nulls } => gather_prim!(values, nulls, u32, 4),
            Self::UInt64 { values, nulls } => gather_prim!(values, nulls, u64, 8),
            Self::Float32 { values, nulls } => gather_prim!(values, nulls, f32, 4),
            Self::Float64 { values, nulls } => gather_prim!(values, nulls, f64, 8),
            Self::Decimal128 { values, nulls, .. } => gather_prim!(values, nulls, i128, 16),
            Self::Utf8Shared { views, nulls } => {
                if !col_nullable {
                    for &row in rows {
                        views.push(read_string_view(&row[off..off + 16]));
                    }
                } else {
                    let nb = nulls.as_mut().expect("nullable output bitmap");
                    for &row in rows {
                        let valid = is_valid_bit(row, slot);
                        nb.push(valid);
                        views.push(if valid {
                            read_string_view(&row[off..off + 16])
                        } else {
                            StringView::default()
                        });
                    }
                }
            }
            Self::Utf8Repack { builder } => {
                for &row in rows {
                    if col_nullable && !is_valid_bit(row, slot) {
                        builder.append_null();
                    } else {
                        let view = read_string_view(&row[off..off + 16]);
                        builder.append_str(view.as_str(var_bufs));
                    }
                }
            }
            Self::BinaryShared { views, nulls } => {
                if !col_nullable {
                    for &row in rows {
                        views.push(BinaryView(read_string_view(&row[off..off + 16])));
                    }
                } else {
                    let nb = nulls.as_mut().expect("nullable output bitmap");
                    for &row in rows {
                        let valid = is_valid_bit(row, slot);
                        nb.push(valid);
                        views.push(if valid {
                            BinaryView(read_string_view(&row[off..off + 16]))
                        } else {
                            BinaryView::default()
                        });
                    }
                }
            }
            Self::BinaryRepack { builder } => {
                for &row in rows {
                    if col_nullable && !is_valid_bit(row, slot) {
                        builder.append_null();
                    } else {
                        let view = read_string_view(&row[off..off + 16]);
                        builder.try_append(view.as_bytes(var_bufs))?;
                    }
                }
            }
            Self::Variant { builder } => {
                for &row in rows {
                    if col_nullable && !is_valid_bit(row, slot) {
                        builder.append_null();
                    } else {
                        let buf_idx =
                            u32::from_ne_bytes(row[off..off + 4].try_into().unwrap()) as usize;
                        let v_off =
                            u32::from_ne_bytes(row[off + 4..off + 8].try_into().unwrap()) as usize;
                        let v_len =
                            u32::from_ne_bytes(row[off + 8..off + 12].try_into().unwrap()) as usize;
                        builder.try_append_variant_bytes(
                            &variant_bufs[buf_idx][v_off..v_off + v_len],
                        )?;
                    }
                }
            }
        }
        Ok(())
    }

    #[inline(always)]
    fn gather_nullable_block(
        &mut self,
        rows: &[Option<&[u8]>],
        slot: usize,
        off: usize,
        var_bufs: &[StringBuffer],
        variant_bufs: &[Vec<u8>],
    ) -> exn::Result<(), goose_vector::VectorError> {
        macro_rules! gather_prim_opt {
            ($values:expr, $nulls:expr, $ty:ty, $w:expr) => {{
                let nb = $nulls.as_mut().expect("nullable output bitmap");
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if is_valid_bit(row, slot) => {
                            nb.push(true);
                            $values
                                .push(<$ty>::from_ne_bytes(row[off..off + $w].try_into().unwrap()));
                        }
                        _ => {
                            nb.push(false);
                            $values.push(0 as $ty);
                        }
                    }
                }
            }};
        }

        match self {
            Self::Null { len } => *len += rows.len(),
            Self::Boolean { values, nulls } => {
                let nb = nulls.as_mut().expect("nullable output bitmap");
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if is_valid_bit(row, slot) => {
                            nb.push(true);
                            values.push(row[off] != 0);
                        }
                        _ => {
                            nb.push(false);
                            values.push(false);
                        }
                    }
                }
            }
            Self::Int8 { values, nulls } => gather_prim_opt!(values, nulls, i8, 1),
            Self::Int16 { values, nulls } => gather_prim_opt!(values, nulls, i16, 2),
            Self::Int32 { values, nulls } | Self::Date32 { values, nulls } => {
                gather_prim_opt!(values, nulls, i32, 4)
            }
            Self::Int64 { values, nulls } | Self::TimestampMicros { values, nulls } => {
                gather_prim_opt!(values, nulls, i64, 8)
            }
            Self::UInt8 { values, nulls } => gather_prim_opt!(values, nulls, u8, 1),
            Self::UInt16 { values, nulls } => gather_prim_opt!(values, nulls, u16, 2),
            Self::UInt32 { values, nulls } => gather_prim_opt!(values, nulls, u32, 4),
            Self::UInt64 { values, nulls } => gather_prim_opt!(values, nulls, u64, 8),
            Self::Float32 { values, nulls } => gather_prim_opt!(values, nulls, f32, 4),
            Self::Float64 { values, nulls } => gather_prim_opt!(values, nulls, f64, 8),
            Self::Decimal128 { values, nulls, .. } => gather_prim_opt!(values, nulls, i128, 16),
            Self::Utf8Shared { views, nulls } => {
                let nb = nulls.as_mut().expect("nullable output bitmap");
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if is_valid_bit(row, slot) => {
                            nb.push(true);
                            views.push(read_string_view(&row[off..off + 16]));
                        }
                        _ => {
                            nb.push(false);
                            views.push(StringView::default());
                        }
                    }
                }
            }
            Self::Utf8Repack { builder } => {
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if is_valid_bit(row, slot) => {
                            let view = read_string_view(&row[off..off + 16]);
                            builder.append_str(view.as_str(var_bufs));
                        }
                        _ => builder.append_null(),
                    }
                }
            }
            Self::BinaryShared { views, nulls } => {
                let nb = nulls.as_mut().expect("nullable output bitmap");
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if is_valid_bit(row, slot) => {
                            nb.push(true);
                            views.push(BinaryView(read_string_view(&row[off..off + 16])));
                        }
                        _ => {
                            nb.push(false);
                            views.push(BinaryView::default());
                        }
                    }
                }
            }
            Self::BinaryRepack { builder } => {
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if is_valid_bit(row, slot) => {
                            let view = read_string_view(&row[off..off + 16]);
                            builder.try_append(view.as_bytes(var_bufs))?;
                        }
                        _ => builder.append_null(),
                    }
                }
            }
            Self::Variant { builder } => {
                for &maybe_row in rows {
                    match maybe_row {
                        Some(row) if is_valid_bit(row, slot) => {
                            let buf_idx =
                                u32::from_ne_bytes(row[off..off + 4].try_into().unwrap()) as usize;
                            let v_off =
                                u32::from_ne_bytes(row[off + 4..off + 8].try_into().unwrap())
                                    as usize;
                            let v_len =
                                u32::from_ne_bytes(row[off + 8..off + 12].try_into().unwrap())
                                    as usize;
                            builder.try_append_variant_bytes(
                                &variant_bufs[buf_idx][v_off..v_off + v_len],
                            )?;
                        }
                        _ => builder.append_null(),
                    }
                }
            }
        }
        Ok(())
    }

    fn finish(
        self,
        shared_var_buffers: &Arc<Vec<StringBuffer>>,
    ) -> exn::Result<Vector, goose_vector::VectorError> {
        let freeze_nulls = |nulls: Option<MutableBitmap>| -> Option<Bitmap> {
            nulls.and_then(|mb| {
                let bm = mb.freeze();
                (bm.count_ones() < bm.len()).then_some(bm)
            })
        };
        Ok(match self {
            Self::Null { len } => Vector::new_null(DataType::Null, len),
            Self::Boolean { values, nulls } => {
                let bm = values.freeze();
                let len = bm.len();
                Vector::Flat(FlatVector::Boolean {
                    values: bm,
                    nulls: freeze_nulls(nulls),
                    len,
                })
            }
            Self::Int8 { values, nulls } => Vector::Flat(FlatVector::Int8 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Int16 { values, nulls } => Vector::Flat(FlatVector::Int16 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Int32 { values, nulls } => Vector::Flat(FlatVector::Int32 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Int64 { values, nulls } => Vector::Flat(FlatVector::Int64 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::UInt8 { values, nulls } => Vector::Flat(FlatVector::UInt8 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::UInt16 { values, nulls } => Vector::Flat(FlatVector::UInt16 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::UInt32 { values, nulls } => Vector::Flat(FlatVector::UInt32 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::UInt64 { values, nulls } => Vector::Flat(FlatVector::UInt64 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Float32 { values, nulls } => Vector::Flat(FlatVector::Float32 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Float64 { values, nulls } => Vector::Flat(FlatVector::Float64 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Date32 { values, nulls } => Vector::Flat(FlatVector::Date32 {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::TimestampMicros { values, nulls } => Vector::Flat(FlatVector::TimestampMicros {
                values: values.freeze(),
                nulls: freeze_nulls(nulls),
            }),
            Self::Decimal128 {
                values,
                precision,
                scale,
                nulls,
            } => Vector::Flat(FlatVector::Decimal128 {
                values: values.freeze(),
                precision,
                scale,
                nulls: freeze_nulls(nulls),
            }),
            Self::Utf8Shared { views, nulls } => Vector::Flat(FlatVector::Utf8 {
                views: views.freeze(),
                buffers: Arc::clone(shared_var_buffers),
                nulls: freeze_nulls(nulls),
            }),
            Self::Utf8Repack { builder } => Vector::Flat(builder.finish()),
            Self::BinaryShared { views, nulls } => Vector::Flat(FlatVector::Binary {
                views: views.freeze(),
                buffers: Arc::clone(shared_var_buffers),
                nulls: freeze_nulls(nulls),
            }),
            Self::BinaryRepack { builder } => Vector::Flat(builder.finish()),
            Self::Variant { builder } => Vector::Flat(builder.try_finish()?),
        })
    }
}
