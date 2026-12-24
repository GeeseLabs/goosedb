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

//! Row-major 64 KiB paged group key storage for multi-column and variable-length hash aggregation.
//!
//! Each group's null bitmap, fixed-width key values, and 16-byte inline/prefixed variable-length
//! descriptors live contiguously inside one fixed-size row slot across power-of-two sized pages,
//! paired with a unified 64 KiB paged variable-length arena that also supports zero-copy input
//! slab adoption.

use super::*;

/// Target row-slot page size (64 KiB) so active pages stay L1/L2 friendly without full-table
/// reallocation copies.
pub(super) const ROW_PAGE_BYTES: usize = 64 * 1024;
/// Target companion variable-length arena page size (64 KiB).
pub(super) const VAR_PAGE_BYTES: usize = 64 * 1024;

const _: () = assert!(size_of::<StringView>() == 16);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum RowKeyKind {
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

impl RowKeyKind {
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
            DataType::Decimal(precision, scale) => Self::Decimal128 {
                precision: *precision,
                scale: *scale,
            },
            DataType::Utf8 => Self::Utf8,
            DataType::Binary => Self::Binary,
            DataType::Variant => Self::Variant,
            _ => unreachable!("unsupported DataType: {dt:?}"),
        }
    }

    #[inline]
    fn is_var(self) -> bool {
        matches!(self, Self::Utf8 | Self::Binary | Self::Variant)
    }

    #[inline]
    fn slot_width(self) -> usize {
        match self {
            Self::Null => 0,
            Self::Boolean | Self::Int8 | Self::UInt8 => 1,
            Self::Int16 | Self::UInt16 => 2,
            Self::Int32 | Self::UInt32 | Self::Float32 | Self::Date32 => 4,
            Self::Int64 | Self::UInt64 | Self::Float64 | Self::TimestampMicros => 8,
            Self::Decimal128 { .. } | Self::Utf8 | Self::Binary | Self::Variant => 16,
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct RowTupleLayout {
    pub(super) kinds: Vec<RowKeyKind>,
    pub(super) col_offsets: Vec<usize>,
    /// Columns ordered fixed-first, matching the physical slot layout.
    pub(super) fixed_cols: Vec<usize>,
    pub(super) var_cols: Vec<usize>,
    /// Byte offset where variable-length `StringView` slots begin.
    /// `row[..var_start]` holds the null bitmap and all fixed fields contiguously.
    pub(super) var_start: usize,
    pub(super) row_width: usize,
    pub(super) rows_per_page: usize,
    pub(super) page_shift: u32,
    pub(super) page_mask: usize,
    pub(super) has_var_cols: bool,
}

impl RowTupleLayout {
    pub(super) fn new(key_types: &[DataType]) -> Self {
        let num_cols = key_types.len();
        let null_bytes = num_cols.div_ceil(8);
        let kinds: Vec<RowKeyKind> = key_types.iter().map(RowKeyKind::from_data_type).collect();
        let mut fixed_cols = Vec::with_capacity(num_cols);
        let mut var_cols = Vec::new();
        for (i, &k) in kinds.iter().enumerate() {
            if k.is_var() {
                var_cols.push(i);
            } else {
                fixed_cols.push(i);
            }
        }
        let mut col_offsets = vec![0usize; num_cols];
        let mut offset = null_bytes;
        for &i in &fixed_cols {
            col_offsets[i] = offset;
            offset += kinds[i].slot_width();
        }
        let var_start = offset;
        for &i in &var_cols {
            col_offsets[i] = offset;
            offset += kinds[i].slot_width();
        }
        let row_width = offset.max(1);
        let raw_rows = (ROW_PAGE_BYTES / row_width).clamp(64, 4096);
        let rows_per_page = if raw_rows.is_power_of_two() {
            raw_rows
        } else {
            (raw_rows.next_power_of_two() >> 1).max(64)
        };
        let page_shift = rows_per_page.trailing_zeros();
        let page_mask = rows_per_page - 1;
        let has_var_cols = !var_cols.is_empty();
        Self {
            kinds,
            col_offsets,
            fixed_cols,
            var_cols,
            var_start,
            row_width,
            rows_per_page,
            page_shift,
            page_mask,
            has_var_cols,
        }
    }
}

#[inline(always)]
fn read_view(slot: &[u8], off: usize) -> StringView {
    debug_assert!(off + 16 <= slot.len());
    // SAFETY: `StringView` is `#[repr(C)]`, 16 bytes, `Copy`, and bounds are asserted above.
    unsafe { std::ptr::read_unaligned(slot.as_ptr().add(off).cast::<StringView>()) }
}

#[inline(always)]
fn write_view(slot: &mut [u8], off: usize, view: StringView) {
    debug_assert!(off + 16 <= slot.len());
    // SAFETY: `StringView` is `#[repr(C)]`, 16 bytes, `Copy`, and bounds are asserted above.
    unsafe { std::ptr::write_unaligned(slot.as_mut_ptr().add(off).cast::<StringView>(), view) };
}

#[inline(always)]
fn is_null_bit(slot: &[u8], col: usize) -> bool {
    (slot[col >> 3] & (1u8 << (col & 7))) != 0
}

#[inline(always)]
fn set_null_bit(slot: &mut [u8], col: usize) {
    slot[col >> 3] |= 1u8 << (col & 7);
}

#[inline(always)]
fn read_fixed_word(slot: &[u8], off: usize, kind: RowKeyKind) -> u128 {
    match kind {
        RowKeyKind::Null => 0,
        RowKeyKind::Boolean | RowKeyKind::Int8 | RowKeyKind::UInt8 => u128::from(slot[off]),
        RowKeyKind::Int16 | RowKeyKind::UInt16 => {
            u128::from(u16::from_le_bytes(slot[off..off + 2].try_into().unwrap()))
        }
        RowKeyKind::Int32 | RowKeyKind::UInt32 | RowKeyKind::Float32 | RowKeyKind::Date32 => {
            u128::from(u32::from_le_bytes(slot[off..off + 4].try_into().unwrap()))
        }
        RowKeyKind::Int64
        | RowKeyKind::UInt64
        | RowKeyKind::Float64
        | RowKeyKind::TimestampMicros => {
            u128::from(u64::from_le_bytes(slot[off..off + 8].try_into().unwrap()))
        }
        RowKeyKind::Decimal128 { .. } => {
            u128::from_le_bytes(slot[off..off + 16].try_into().unwrap())
        }
        RowKeyKind::Utf8 | RowKeyKind::Binary | RowKeyKind::Variant => {
            unreachable!("variable-length key has no fixed word")
        }
    }
}

#[inline(always)]
fn write_fixed_word(slot: &mut [u8], off: usize, kind: RowKeyKind, value: u128) {
    match kind {
        RowKeyKind::Null => {}
        RowKeyKind::Boolean | RowKeyKind::Int8 | RowKeyKind::UInt8 => {
            slot[off] = value as u8;
        }
        RowKeyKind::Int16 | RowKeyKind::UInt16 => {
            slot[off..off + 2].copy_from_slice(&(value as u16).to_le_bytes());
        }
        RowKeyKind::Int32 | RowKeyKind::UInt32 | RowKeyKind::Float32 | RowKeyKind::Date32 => {
            slot[off..off + 4].copy_from_slice(&(value as u32).to_le_bytes());
        }
        RowKeyKind::Int64
        | RowKeyKind::UInt64
        | RowKeyKind::Float64
        | RowKeyKind::TimestampMicros => {
            slot[off..off + 8].copy_from_slice(&(value as u64).to_le_bytes());
        }
        RowKeyKind::Decimal128 { .. } => {
            slot[off..off + 16].copy_from_slice(&value.to_le_bytes());
        }
        RowKeyKind::Utf8 | RowKeyKind::Binary | RowKeyKind::Variant => {
            unreachable!("variable-length key has no fixed word")
        }
    }
}

/// Pre-resolved per-column accessors hoisted once per input batch so per-row comparisons
/// avoid repeated layout indirection, heap allocations, and null-bitmap checks on non-null columns.
#[derive(Clone, Copy)]
enum FastCol<'a> {
    Empty,
    I32NoNull {
        off: usize,
        values: &'a [i32],
    },
    I64NoNull {
        off: usize,
        values: &'a [i64],
    },
    Utf8NoNull {
        off: usize,
        views: &'a [StringView],
        buffers: &'a [StringBuffer],
    },
    FixedGeneral {
        col: usize,
        off: usize,
        kind: RowKeyKind,
        reader: &'a KeyColReader<'a>,
    },
    VarGeneral {
        col: usize,
        off: usize,
        kind: RowKeyKind,
        reader: &'a KeyColReader<'a>,
    },
}

const MAX_INLINE_COLS: usize = 8;

pub(in super::super) struct PreparedRowProbe<'a> {
    inline: [FastCol<'a>; MAX_INLINE_COLS],
    len: usize,
    overflow: Vec<FastCol<'a>>,
    pub(in super::super) readers: &'a [KeyColReader<'a>],
}

impl<'a> PreparedRowProbe<'a> {
    pub(in super::super) fn new(store: &RowTupleStore, readers: &'a [KeyColReader<'a>]) -> Self {
        let mut inline = [FastCol::Empty; MAX_INLINE_COLS];
        let mut overflow = Vec::new();
        let mut len = 0usize;
        let mut push_col = |entry: FastCol<'a>| {
            if len < MAX_INLINE_COLS {
                inline[len] = entry;
                len += 1;
            } else {
                overflow.push(entry);
            }
        };
        for &col in &store.layout.fixed_cols {
            let off = store.layout.col_offsets[col];
            let kind = store.layout.kinds[col];
            let no_stored_null = !store.col_has_null[col];
            let entry = match &readers[col] {
                KeyColReader::I32 {
                    values,
                    nulls: None,
                } if no_stored_null => FastCol::I32NoNull { off, values },
                KeyColReader::I64 {
                    values,
                    nulls: None,
                } if no_stored_null => FastCol::I64NoNull { off, values },
                reader => FastCol::FixedGeneral {
                    col,
                    off,
                    kind,
                    reader,
                },
            };
            push_col(entry);
        }
        for &col in &store.layout.var_cols {
            let off = store.layout.col_offsets[col];
            let kind = store.layout.kinds[col];
            let no_stored_null = !store.col_has_null[col];
            let entry = match &readers[col] {
                KeyColReader::Utf8 {
                    views,
                    buffers,
                    nulls: None,
                } if no_stored_null => FastCol::Utf8NoNull {
                    off,
                    views,
                    buffers: buffers.as_slice(),
                },
                reader => FastCol::VarGeneral {
                    col,
                    off,
                    kind,
                    reader,
                },
            };
            push_col(entry);
        }
        Self {
            inline,
            len,
            overflow,
            readers,
        }
    }
}

#[inline(always)]
fn fixed_col_eq_reader(
    slot: &[u8],
    off: usize,
    kind: RowKeyKind,
    stored_null: bool,
    reader: &KeyColReader<'_>,
    row: usize,
) -> bool {
    if kind == RowKeyKind::Null {
        return true;
    }
    match reader {
        KeyColReader::I32 { values, nulls } => {
            let input_null = nulls.is_some_and(|b| !b.is_set(row));
            if stored_null || input_null {
                return stored_null == input_null;
            }
            u32::from_le_bytes(slot[off..off + 4].try_into().unwrap()) == values[row] as u32
        }
        KeyColReader::I64 { values, nulls } => {
            let input_null = nulls.is_some_and(|b| !b.is_set(row));
            if stored_null || input_null {
                return stored_null == input_null;
            }
            u64::from_le_bytes(slot[off..off + 8].try_into().unwrap()) == values[row] as u64
        }
        KeyColReader::F32 { values, nulls } => {
            let input_null = nulls.is_some_and(|b| !b.is_set(row));
            if stored_null || input_null {
                return stored_null == input_null;
            }
            u32::from_le_bytes(slot[off..off + 4].try_into().unwrap())
                == canonical_f32_bits(values[row])
        }
        KeyColReader::F64 { values, nulls } => {
            let input_null = nulls.is_some_and(|b| !b.is_set(row));
            if stored_null || input_null {
                return stored_null == input_null;
            }
            u64::from_le_bytes(slot[off..off + 8].try_into().unwrap())
                == canonical_f64_bits(values[row])
        }
        KeyColReader::Decimal { values, nulls } => {
            let input_null = nulls.is_some_and(|b| !b.is_set(row));
            if stored_null || input_null {
                return stored_null == input_null;
            }
            u128::from_le_bytes(slot[off..off + 16].try_into().unwrap()) == values[row] as u128
        }
        KeyColReader::Boolean { values, nulls } => {
            let input_null = nulls.is_some_and(|b| !b.is_set(row));
            if stored_null || input_null {
                return stored_null == input_null;
            }
            slot[off] == u8::from(values.is_set(row))
        }
        _ => match reader.word(row) {
            None => stored_null,
            Some(word) => !stored_null && read_fixed_word(slot, off, kind) == word,
        },
    }
}

#[inline(always)]
fn var_col_eq_reader(
    slot: &[u8],
    off: usize,
    kind: RowKeyKind,
    stored_null: bool,
    arena: &StringArena,
    reader: &KeyColReader<'_>,
    row: usize,
) -> bool {
    match reader {
        KeyColReader::Utf8 {
            views,
            buffers,
            nulls,
        } => {
            let input_null = nulls.is_some_and(|b| !b.is_set(row));
            if stored_null || input_null {
                return stored_null == input_null;
            }
            let stored = read_view(slot, off);
            eq_stored_str_view(stored, arena, views[row], buffers.as_slice())
        }
        KeyColReader::Variant {
            slices,
            arena: input_arena,
            nulls,
        } => {
            let input_null = nulls.is_some_and(|b| !b.is_set(row));
            if stored_null || input_null {
                return stored_null == input_null;
            }
            let stored = read_view(slot, off);
            stored_variant(&stored, arena) == slices[row].as_variant(input_arena)
        }
        KeyColReader::Const(sv) => {
            if stored_null {
                return sv.is_null();
            }
            let stored = read_view(slot, off);
            match (kind, sv) {
                (RowKeyKind::Utf8, ScalarValue::Utf8(s)) => {
                    stored_view_bytes(&stored, arena) == s.as_bytes()
                }
                (RowKeyKind::Binary, ScalarValue::Binary(b)) => {
                    stored_view_bytes(&stored, arena) == b.as_slice()
                }
                (RowKeyKind::Variant, ScalarValue::Variant(v)) => {
                    stored_variant(&stored, arena) == v.as_ref()
                }
                _ => false,
            }
        }
        _ => false,
    }
}

#[derive(Clone, Copy, Debug)]
struct AdoptedBase {
    arc_ptr: usize,
    slice_ptr: usize,
    len: usize,
    base: u32,
}

/// Paged row-major store for multi-column and variable-length grouping keys.
pub struct RowTupleStore {
    pub(super) layout: RowTupleLayout,
    pub(super) pages: Vec<Vec<u8>>,
    pub(super) len: usize,
    pub(super) col_has_null: Vec<bool>,
    pub var_arena: StringArena,
    adopted_bases: Vec<Option<AdoptedBase>>,
}

impl RowTupleStore {
    pub(super) fn new(key_types: &[DataType]) -> Self {
        let layout = RowTupleLayout::new(key_types);
        let n = key_types.len();
        Self {
            layout,
            pages: Vec::new(),
            len: 0,
            col_has_null: vec![false; n],
            var_arena: StringArena::default(),
            adopted_bases: vec![None; n],
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline(always)]
    pub(super) fn row_bytes(&self, gid: usize) -> &[u8] {
        let page = gid >> self.layout.page_shift;
        let off = (gid & self.layout.page_mask) * self.layout.row_width;
        &self.pages[page][off..off + self.layout.row_width]
    }

    pub(super) fn allocated_bytes(&self, slabs: &mut SharedSlabs) -> usize {
        let layout_bytes = self
            .layout
            .kinds
            .capacity()
            .saturating_mul(size_of::<RowKeyKind>())
            + self
                .layout
                .col_offsets
                .capacity()
                .saturating_mul(size_of::<usize>())
            + self
                .layout
                .fixed_cols
                .capacity()
                .saturating_mul(size_of::<usize>())
            + self
                .layout
                .var_cols
                .capacity()
                .saturating_mul(size_of::<usize>());
        let page_bytes = self.pages.capacity().saturating_mul(size_of::<Vec<u8>>())
            + self.pages.iter().map(Vec::capacity).sum::<usize>();
        size_of::<Self>()
            .saturating_add(layout_bytes)
            .saturating_add(page_bytes)
            .saturating_add(self.var_arena.allocated_bytes(slabs))
            .saturating_add(self.col_has_null.capacity())
            .saturating_add(self.adopted_bases.capacity() * size_of::<Option<AdoptedBase>>())
    }

    #[inline]
    pub(super) fn clear_adopted_bases(&mut self) {
        self.adopted_bases.fill(None);
    }

    pub(super) fn reserve(&mut self, extra: usize) {
        if extra == 0 {
            return;
        }
        let target_rows = self.len.saturating_add(extra);
        let rpp = self.layout.rows_per_page;
        let rw = self.layout.row_width;
        let needed_pages = target_rows.div_ceil(rpp);
        if self.pages.len() < needed_pages {
            self.pages.reserve(needed_pages - self.pages.len());
        }
        if !self.pages.is_empty() {
            let page_idx = self.pages.len() - 1;
            let last = &mut self.pages[page_idx];
            let page_rows = target_rows.saturating_sub(page_idx * rpp).min(rpp);
            let want_bytes = page_rows * rw;
            if last.capacity() < want_bytes {
                last.reserve_exact(want_bytes - last.len());
            }
        }
        while self.pages.len() < needed_pages {
            let page_idx = self.pages.len();
            let page_rows = target_rows.saturating_sub(page_idx * rpp).min(rpp);
            self.pages.push(Vec::with_capacity(page_rows * rw));
        }
    }

    #[inline]
    fn alloc_row_slot<'a>(
        pages: &'a mut Vec<Vec<u8>>,
        len: &mut usize,
        layout: &RowTupleLayout,
    ) -> &'a mut [u8] {
        let rpp = layout.rows_per_page;
        let rw = layout.row_width;
        let page_idx = *len >> layout.page_shift;
        if page_idx == pages.len() {
            let cap_rows = if page_idx <= 1 { rpp.min(16) } else { rpp };
            pages.push(Vec::with_capacity(cap_rows * rw));
        }
        let page = &mut pages[page_idx];
        let off = page.len();
        if off + rw > page.capacity() {
            let max_bytes = rpp * rw;
            let next_cap = (page.capacity() * 2).max(16 * rw).min(max_bytes);
            page.reserve_exact(next_cap - off);
        }
        page.resize(off + rw, 0);
        *len += 1;
        &mut page[off..off + rw]
    }

    pub(super) fn prepare_batch_readers(
        &mut self,
        readers: &[KeyColReader<'_>],
        headroom: usize,
        key_cols: &mut [StoredKeyCol],
    ) {
        if self.len == 0 {
            for col in key_cols.iter_mut() {
                if let StoredKeyCol::Bytes { arena, .. } = col
                    && (!arena.buffers.is_empty() || !arena.tail.is_empty())
                {
                    self.var_arena.adopt_from_other_column(arena);
                }
            }
        }
        for (i, reader) in readers.iter().enumerate() {
            self.adopted_bases[i] = match reader {
                KeyColReader::Utf8 { buffers, .. } => self
                    .var_arena
                    .prepare_shared_input(buffers, headroom)
                    .map(|base| AdoptedBase {
                        arc_ptr: Arc::as_ptr(buffers) as usize,
                        slice_ptr: buffers.as_slice().as_ptr() as usize,
                        len: buffers.len(),
                        base,
                    }),
                _ => None,
            };
        }
    }

    #[inline(always)]
    fn eq_fast_col(&self, slot: &[u8], col: FastCol<'_>, row: usize) -> bool {
        match col {
            FastCol::Empty => true,
            FastCol::I32NoNull { off, values } => {
                u32::from_le_bytes(slot[off..off + 4].try_into().unwrap()) == values[row] as u32
            }
            FastCol::I64NoNull { off, values } => {
                u64::from_le_bytes(slot[off..off + 8].try_into().unwrap()) == values[row] as u64
            }
            FastCol::Utf8NoNull {
                off,
                views,
                buffers,
            } => eq_stored_str_view(read_view(slot, off), &self.var_arena, views[row], buffers),
            FastCol::FixedGeneral {
                col,
                off,
                kind,
                reader,
            } => fixed_col_eq_reader(slot, off, kind, is_null_bit(slot, col), reader, row),
            FastCol::VarGeneral {
                col,
                off,
                kind,
                reader,
            } => var_col_eq_reader(
                slot,
                off,
                kind,
                is_null_bit(slot, col),
                &self.var_arena,
                reader,
                row,
            ),
        }
    }

    /// Column-wise monomorphized verification over a block of L1-resident row-slot pointers:
    /// eliminates per-row enum dispatch while reading every column of each candidate from its
    /// single contiguous row slot.
    pub(in super::super) fn verify_block(
        &self,
        groups: &mut [u32],
        rows: &[usize],
        prepared: &PreparedRowProbe<'_>,
    ) {
        debug_assert!(groups.len() <= 64);
        let mut slot_ptrs: [&[u8]; 64] = [&[]; 64];
        for (j, &g) in groups.iter().enumerate() {
            if g != u32::MAX {
                slot_ptrs[j] = self.row_bytes(g as usize);
            }
        }
        let n = groups.len();
        let slot_ptrs = &slot_ptrs[..n];
        for &col in prepared.inline[..prepared.len]
            .iter()
            .chain(prepared.overflow.iter())
        {
            match col {
                FastCol::Empty => {}
                FastCol::I32NoNull { off, values } => {
                    for j in 0..n {
                        if groups[j] != u32::MAX
                            && u32::from_le_bytes(slot_ptrs[j][off..off + 4].try_into().unwrap())
                                != values[rows[j]] as u32
                        {
                            groups[j] = u32::MAX;
                        }
                    }
                }
                FastCol::I64NoNull { off, values } => {
                    for j in 0..n {
                        if groups[j] != u32::MAX
                            && u64::from_le_bytes(slot_ptrs[j][off..off + 8].try_into().unwrap())
                                != values[rows[j]] as u64
                        {
                            groups[j] = u32::MAX;
                        }
                    }
                }
                FastCol::Utf8NoNull {
                    off,
                    views,
                    buffers,
                } => {
                    for j in 0..n {
                        if groups[j] != u32::MAX
                            && !eq_stored_str_view(
                                read_view(slot_ptrs[j], off),
                                &self.var_arena,
                                views[rows[j]],
                                buffers,
                            )
                        {
                            groups[j] = u32::MAX;
                        }
                    }
                }
                FastCol::FixedGeneral {
                    col,
                    off,
                    kind,
                    reader,
                } => {
                    for j in 0..n {
                        if groups[j] != u32::MAX
                            && !fixed_col_eq_reader(
                                slot_ptrs[j],
                                off,
                                kind,
                                is_null_bit(slot_ptrs[j], col),
                                reader,
                                rows[j],
                            )
                        {
                            groups[j] = u32::MAX;
                        }
                    }
                }
                FastCol::VarGeneral {
                    col,
                    off,
                    kind,
                    reader,
                } => {
                    for j in 0..n {
                        if groups[j] != u32::MAX
                            && !var_col_eq_reader(
                                slot_ptrs[j],
                                off,
                                kind,
                                is_null_bit(slot_ptrs[j], col),
                                &self.var_arena,
                                reader,
                                rows[j],
                            )
                        {
                            groups[j] = u32::MAX;
                        }
                    }
                }
            }
        }
    }

    /// Single-cache-line check verifying every key column against `prepared`.
    #[inline(always)]
    pub(in super::super) fn eq_prepared(
        &self,
        gid: usize,
        prepared: &PreparedRowProbe<'_>,
        row: usize,
    ) -> bool {
        let slot = self.row_bytes(gid);
        for &col in &prepared.inline[..prepared.len] {
            if !self.eq_fast_col(slot, col, row) {
                return false;
            }
        }
        for &col in &prepared.overflow {
            if !self.eq_fast_col(slot, col, row) {
                return false;
            }
        }
        true
    }

    #[inline(always)]
    pub(in super::super) fn eq_readers(
        &self,
        gid: usize,
        readers: &[KeyColReader<'_>],
        row: usize,
    ) -> bool {
        let slot = self.row_bytes(gid);
        for &col in &self.layout.fixed_cols {
            let stored_null = is_null_bit(slot, col);
            if !fixed_col_eq_reader(
                slot,
                self.layout.col_offsets[col],
                self.layout.kinds[col],
                stored_null,
                &readers[col],
                row,
            ) {
                return false;
            }
        }
        for &col in &self.layout.var_cols {
            let stored_null = is_null_bit(slot, col);
            if !var_col_eq_reader(
                slot,
                self.layout.col_offsets[col],
                self.layout.kinds[col],
                stored_null,
                &self.var_arena,
                &readers[col],
                row,
            ) {
                return false;
            }
        }
        true
    }

    pub(super) fn equals_input(&self, gid: usize, columns: &[Vector], row: usize) -> bool {
        let slot = self.row_bytes(gid);
        for &col in &self.layout.fixed_cols {
            let (reader, pos) = KeyColReader::cell(&columns[col], row);
            let stored_null = is_null_bit(slot, col);
            if !fixed_col_eq_reader(
                slot,
                self.layout.col_offsets[col],
                self.layout.kinds[col],
                stored_null,
                &reader,
                pos,
            ) {
                return false;
            }
        }
        for &col in &self.layout.var_cols {
            let (reader, pos) = KeyColReader::cell(&columns[col], row);
            let stored_null = is_null_bit(slot, col);
            if !var_col_eq_reader(
                slot,
                self.layout.col_offsets[col],
                self.layout.kinds[col],
                stored_null,
                &self.var_arena,
                &reader,
                pos,
            ) {
                return false;
            }
        }
        true
    }

    #[inline]
    pub(super) fn push_from_readers(
        &mut self,
        readers: &[KeyColReader<'_>],
        row: usize,
        key_cols: &mut [StoredKeyCol],
    ) {
        let num_vars = self.layout.var_cols.len();
        let mut var_views_inline = [None; 8];
        let mut var_views_spill = Vec::new();
        if num_vars > 8 {
            var_views_spill.reserve(num_vars);
        }
        for (vi, &col) in self.layout.var_cols.iter().enumerate() {
            let view = match &readers[col] {
                KeyColReader::Utf8 {
                    views,
                    buffers,
                    nulls,
                } => {
                    let adopted = self.adopted_bases[col].and_then(|ab| {
                        (ab.arc_ptr == Arc::as_ptr(buffers) as usize
                            && ab.slice_ptr == buffers.as_slice().as_ptr() as usize
                            && ab.len == buffers.len())
                        .then_some(ab.base)
                    });
                    nulls.is_none_or(|b| b.is_set(row)).then(|| {
                        store_str_view_with_base_paged(
                            views[row],
                            buffers.as_slice(),
                            adopted,
                            &mut self.var_arena,
                            VAR_PAGE_BYTES,
                        )
                    })
                }
                KeyColReader::Variant {
                    slices,
                    arena,
                    nulls,
                } => nulls.is_none_or(|b| b.is_set(row)).then(|| {
                    store_str_bytes_paged(
                        slices[row].as_bytes(arena),
                        &mut self.var_arena,
                        VAR_PAGE_BYTES,
                    )
                }),
                KeyColReader::Const(v) => match v {
                    ScalarValue::Utf8(s) => Some(store_str_bytes_paged(
                        s.as_bytes(),
                        &mut self.var_arena,
                        VAR_PAGE_BYTES,
                    )),
                    ScalarValue::Binary(b) => Some(store_str_bytes_paged(
                        b.as_slice(),
                        &mut self.var_arena,
                        VAR_PAGE_BYTES,
                    )),
                    ScalarValue::Variant(v) => Some(store_str_bytes_paged(
                        v.as_bytes(),
                        &mut self.var_arena,
                        VAR_PAGE_BYTES,
                    )),
                    _ => None,
                },
                _ => unreachable!("expected variable-length reader"),
            };
            if view.is_none() && !self.col_has_null[col] {
                self.col_has_null[col] = true;
                key_cols[col].mark_has_null();
            }
            if num_vars <= 8 {
                var_views_inline[vi] = view;
            } else {
                var_views_spill.push(view);
            }
        }

        let slot = Self::alloc_row_slot(&mut self.pages, &mut self.len, &self.layout);

        for &col in &self.layout.fixed_cols {
            let kind = self.layout.kinds[col];
            if kind == RowKeyKind::Null {
                set_null_bit(slot, col);
                if !self.col_has_null[col] {
                    self.col_has_null[col] = true;
                    key_cols[col].mark_has_null();
                }
                continue;
            }
            match readers[col].word(row) {
                Some(word) => write_fixed_word(slot, self.layout.col_offsets[col], kind, word),
                None => {
                    set_null_bit(slot, col);
                    if !self.col_has_null[col] {
                        self.col_has_null[col] = true;
                        key_cols[col].mark_has_null();
                    }
                }
            }
        }
        for (vi, &col) in self.layout.var_cols.iter().enumerate() {
            let view = if num_vars <= 8 {
                var_views_inline[vi]
            } else {
                var_views_spill[vi]
            };
            match view {
                Some(v) => write_view(slot, self.layout.col_offsets[col], v),
                None => set_null_bit(slot, col),
            }
        }
    }

    #[inline(always)]
    pub(super) fn eq_stored(&self, gid: usize, other: &Self, o_gid: usize) -> bool {
        let a = self.row_bytes(gid);
        let b = other.row_bytes(o_gid);
        if !self.layout.has_var_cols {
            return a == b;
        }
        if a[..self.layout.var_start] != b[..self.layout.var_start] {
            return false;
        }
        for &col in &self.layout.var_cols {
            if is_null_bit(a, col) {
                continue;
            }
            let off = self.layout.col_offsets[col];
            let sa = read_view(a, off);
            let sb = read_view(b, off);
            if self.layout.kinds[col] == RowKeyKind::Variant {
                if stored_variant(&sa, &self.var_arena) != stored_variant(&sb, &other.var_arena) {
                    return false;
                }
                continue;
            }
            if sa.len != sb.len || sa.prefix_bytes() != sb.prefix_bytes() {
                return false;
            }
            if sa.is_inline() {
                if !sa.eq_inline(&sb) {
                    return false;
                }
            } else {
                let bytes_a = stored_view_bytes(&sa, &self.var_arena);
                let bytes_b = stored_view_bytes(&sb, &other.var_arena);
                if !eq_bytes_fast(bytes_a, bytes_b) {
                    return false;
                }
            }
        }
        true
    }

    #[inline]
    pub(super) fn push_from_stored(
        &mut self,
        other: &Self,
        o_gid: usize,
        var_base: u32,
        key_cols: &mut [StoredKeyCol],
    ) {
        let src = other.row_bytes(o_gid);
        let dst = Self::alloc_row_slot(&mut self.pages, &mut self.len, &self.layout);
        dst.copy_from_slice(src);
        if var_base != 0 && self.layout.has_var_cols {
            for &col in &self.layout.var_cols {
                if !is_null_bit(dst, col) {
                    let off = self.layout.col_offsets[col];
                    let v = read_view(dst, off);
                    if !v.is_inline() {
                        write_view(dst, off, rebase(v, var_base));
                    }
                }
            }
        }
        for (col, (&other_null, self_null)) in other
            .col_has_null
            .iter()
            .zip(self.col_has_null.iter_mut())
            .enumerate()
        {
            if other_null && !*self_null && is_null_bit(src, col) {
                *self_null = true;
                key_cols[col].mark_has_null();
            }
        }
    }

    /// Backfills `RowTupleStore` from columnar `key_cols` when a table transitions from
    /// packed fixed-width mode into general row-major mode.
    pub(super) fn backfill_from_key_cols(&mut self, key_cols: &mut [StoredKeyCol], count: usize) {
        self.adopted_bases.fill(None);
        if self.len >= count {
            return;
        }
        let mut col_bases = vec![0u32; key_cols.len()];
        for (i, col) in key_cols.iter_mut().enumerate() {
            if let StoredKeyCol::Bytes { arena, .. } = col {
                arena.seal();
                let (base, _) = self.var_arena.adopt(arena);
                col_bases[i] = base;
            }
        }
        self.reserve(count - self.len);
        for gid in self.len..count {
            let slot = Self::alloc_row_slot(&mut self.pages, &mut self.len, &self.layout);
            for (col_idx, col) in key_cols.iter().enumerate() {
                let kind = self.layout.kinds[col_idx];
                let off = self.layout.col_offsets[col_idx];
                match col {
                    StoredKeyCol::Fixed { values, .. } => match values.word(gid) {
                        Some(w) => write_fixed_word(slot, off, kind, w),
                        None => {
                            set_null_bit(slot, col_idx);
                            self.col_has_null[col_idx] = true;
                        }
                    },
                    StoredKeyCol::Bytes {
                        views,
                        nulls,
                        has_null,
                        ..
                    } => {
                        if *has_null && nulls[gid] != 0 {
                            set_null_bit(slot, col_idx);
                            self.col_has_null[col_idx] = true;
                        } else {
                            write_view(slot, off, rebase(views[gid], col_bases[col_idx]));
                        }
                    }
                }
            }
        }
    }

    /// Materializes `RowTupleStore` back into columnar `key_cols` for external consumers
    /// (`copartition_join`) that read `RowKeyStore::key_cols` directly after `prepare_emit()`.
    pub(super) fn materialize_into_key_cols(
        &mut self,
        key_cols: &mut [StoredKeyCol],
        key_types: &[DataType],
    ) -> Vec<Arc<Vec<StringBuffer>>> {
        let backing = self.var_arena.finish();
        let total = self.len;
        for (col, dt) in key_cols.iter_mut().zip(key_types) {
            *col = StoredKeyCol::new(dt);
            col.reserve(total);
        }
        for gid in 0..total {
            let slot = self.row_bytes(gid);
            for (col_idx, col) in key_cols.iter_mut().enumerate() {
                let kind = self.layout.kinds[col_idx];
                let off = self.layout.col_offsets[col_idx];
                let is_null = is_null_bit(slot, col_idx);
                match col {
                    StoredKeyCol::Fixed { .. } => {
                        if is_null || kind == RowKeyKind::Null {
                            col.push_word(None);
                        } else {
                            col.push_word(Some(read_fixed_word(slot, off, kind)));
                        }
                    }
                    StoredKeyCol::Bytes {
                        views,
                        nulls,
                        has_null,
                        ..
                    } => {
                        push_null_flag(nulls, has_null, views.len(), is_null);
                        views.push(if is_null {
                            StringView::default()
                        } else {
                            read_view(slot, off)
                        });
                    }
                }
            }
        }
        self.pages.clear();
        self.pages.shrink_to_fit();
        self.len = 0;
        let empty = Arc::new(Vec::new());
        key_cols
            .iter_mut()
            .map(|col| match col {
                StoredKeyCol::Bytes { arena, .. } => {
                    let _ = arena.finish();
                    Arc::clone(&backing)
                }
                _ => Arc::clone(&empty),
            })
            .collect()
    }

    #[inline(always)]
    fn for_each_row_in_range(&self, start: usize, end: usize, mut f: impl FnMut(&[u8])) {
        let rpp = self.layout.rows_per_page;
        let rw = self.layout.row_width;
        let mut gid = start;
        while gid < end {
            let page_idx = gid >> self.layout.page_shift;
            let in_page = gid & self.layout.page_mask;
            let take = (end - gid).min(rpp - in_page);
            let bytes = &self.pages[page_idx][in_page * rw..(in_page + take) * rw];
            for slot in bytes.chunks_exact(rw) {
                f(slot);
            }
            gid += take;
        }
    }

    #[inline(always)]
    fn try_for_each_row_in_range<E>(
        &self,
        start: usize,
        end: usize,
        mut f: impl FnMut(&[u8]) -> Result<(), E>,
    ) -> Result<(), E> {
        let rpp = self.layout.rows_per_page;
        let rw = self.layout.row_width;
        let mut gid = start;
        while gid < end {
            let page_idx = gid >> self.layout.page_shift;
            let in_page = gid & self.layout.page_mask;
            let take = (end - gid).min(rpp - in_page);
            let bytes = &self.pages[page_idx][in_page * rw..(in_page + take) * rw];
            for slot in bytes.chunks_exact(rw) {
                f(slot)?;
            }
            gid += take;
        }
        Ok(())
    }

    pub(super) fn emit_slice(
        &self,
        start: usize,
        len: usize,
        backing: &Arc<Vec<StringBuffer>>,
    ) -> exn::Result<Vec<Vector>, crate::error::ExecError> {
        let end = start + len;
        let num_cols = self.layout.kinds.len();
        let mut out = Vec::with_capacity(num_cols);
        for col_idx in 0..num_cols {
            let kind = self.layout.kinds[col_idx];
            let off = self.layout.col_offsets[col_idx];
            let may_null = self.col_has_null[col_idx];
            let build_nulls = || -> Option<Bitmap> {
                if !may_null {
                    return None;
                }
                let mut bm = MutableBitmap::with_capacity(len);
                let mut any_null = false;
                self.for_each_row_in_range(start, end, |s| {
                    let valid = !is_null_bit(s, col_idx);
                    any_null |= !valid;
                    bm.push(valid);
                });
                any_null.then(|| bm.freeze())
            };

            let vec = match kind {
                RowKeyKind::Null => Vector::new_null(DataType::Null, len),
                RowKeyKind::Boolean => {
                    let mut vals = MutableBitmap::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        vals.push(s[off] != 0);
                    });
                    Vector::Flat(FlatVector::Boolean {
                        values: vals.freeze(),
                        len,
                        nulls,
                    })
                }
                RowKeyKind::Int8 => {
                    let mut vals = MutableBuffer::<i8>::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        vals.push(s[off] as i8);
                    });
                    Vector::Flat(FlatVector::Int8 {
                        values: vals.freeze(),
                        nulls,
                    })
                }
                RowKeyKind::UInt8 => {
                    let mut vals = MutableBuffer::<u8>::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        vals.push(s[off]);
                    });
                    Vector::Flat(FlatVector::UInt8 {
                        values: vals.freeze(),
                        nulls,
                    })
                }
                RowKeyKind::Int16 => {
                    let mut vals = MutableBuffer::<i16>::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        vals.push(i16::from_le_bytes(s[off..off + 2].try_into().unwrap()));
                    });
                    Vector::Flat(FlatVector::Int16 {
                        values: vals.freeze(),
                        nulls,
                    })
                }
                RowKeyKind::UInt16 => {
                    let mut vals = MutableBuffer::<u16>::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        vals.push(u16::from_le_bytes(s[off..off + 2].try_into().unwrap()));
                    });
                    Vector::Flat(FlatVector::UInt16 {
                        values: vals.freeze(),
                        nulls,
                    })
                }
                RowKeyKind::Int32 => {
                    let mut vals = MutableBuffer::<i32>::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        vals.push(i32::from_le_bytes(s[off..off + 4].try_into().unwrap()));
                    });
                    Vector::Flat(FlatVector::Int32 {
                        values: vals.freeze(),
                        nulls,
                    })
                }
                RowKeyKind::Date32 => {
                    let mut vals = MutableBuffer::<i32>::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        vals.push(i32::from_le_bytes(s[off..off + 4].try_into().unwrap()));
                    });
                    Vector::Flat(FlatVector::Date32 {
                        values: vals.freeze(),
                        nulls,
                    })
                }
                RowKeyKind::UInt32 => {
                    let mut vals = MutableBuffer::<u32>::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        vals.push(u32::from_le_bytes(s[off..off + 4].try_into().unwrap()));
                    });
                    Vector::Flat(FlatVector::UInt32 {
                        values: vals.freeze(),
                        nulls,
                    })
                }
                RowKeyKind::Float32 => {
                    let mut vals = MutableBuffer::<f32>::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        vals.push(f32::from_bits(u32::from_le_bytes(
                            s[off..off + 4].try_into().unwrap(),
                        )));
                    });
                    Vector::Flat(FlatVector::Float32 {
                        values: vals.freeze(),
                        nulls,
                    })
                }
                RowKeyKind::Int64 => {
                    let mut vals = MutableBuffer::<i64>::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        vals.push(i64::from_le_bytes(s[off..off + 8].try_into().unwrap()));
                    });
                    Vector::Flat(FlatVector::Int64 {
                        values: vals.freeze(),
                        nulls,
                    })
                }
                RowKeyKind::TimestampMicros => {
                    let mut vals = MutableBuffer::<i64>::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        vals.push(i64::from_le_bytes(s[off..off + 8].try_into().unwrap()));
                    });
                    Vector::Flat(FlatVector::TimestampMicros {
                        values: vals.freeze(),
                        nulls,
                    })
                }
                RowKeyKind::UInt64 => {
                    let mut vals = MutableBuffer::<u64>::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        vals.push(u64::from_le_bytes(s[off..off + 8].try_into().unwrap()));
                    });
                    Vector::Flat(FlatVector::UInt64 {
                        values: vals.freeze(),
                        nulls,
                    })
                }
                RowKeyKind::Float64 => {
                    let mut vals = MutableBuffer::<f64>::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        vals.push(f64::from_bits(u64::from_le_bytes(
                            s[off..off + 8].try_into().unwrap(),
                        )));
                    });
                    Vector::Flat(FlatVector::Float64 {
                        values: vals.freeze(),
                        nulls,
                    })
                }
                RowKeyKind::Decimal128 { precision, scale } => {
                    let mut vals = MutableBuffer::<i128>::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        vals.push(i128::from_le_bytes(s[off..off + 16].try_into().unwrap()));
                    });
                    Vector::Flat(FlatVector::Decimal128 {
                        values: vals.freeze(),
                        precision,
                        scale,
                        nulls,
                    })
                }
                RowKeyKind::Utf8 => {
                    let mut views = MutableBuffer::<StringView>::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        views.push(read_view(s, off));
                    });
                    Vector::Flat(FlatVector::Utf8 {
                        views: views.freeze(),
                        buffers: Arc::clone(backing),
                        nulls,
                    })
                }
                RowKeyKind::Binary => {
                    let mut views = MutableBuffer::<BinaryView>::with_capacity(len);
                    let nulls = build_nulls();
                    self.for_each_row_in_range(start, end, |s| {
                        views.push(BinaryView(read_view(s, off)));
                    });
                    Vector::Flat(FlatVector::Binary {
                        views: views.freeze(),
                        buffers: Arc::clone(backing),
                        nulls,
                    })
                }
                RowKeyKind::Variant => {
                    let mut builder = VariantVectorBuilder::with_capacity(len);
                    self.try_for_each_row_in_range(start, end, |s| {
                        if may_null && is_null_bit(s, col_idx) {
                            builder.append_null();
                            Ok(())
                        } else {
                            let v = read_view(s, off);
                            builder.try_append_variant_bytes(v.as_bytes(backing))
                        }
                    })
                    .map_err(crate::error::ExecError::from_vector)?;
                    Vector::Flat(
                        builder
                            .try_finish()
                            .map_err(crate::error::ExecError::from_vector)?,
                    )
                }
            };
            out.push(vec);
        }
        Ok(out)
    }
}
