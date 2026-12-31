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

use crate::operators::hash_agg::Arc;
use crate::operators::hash_agg::DataType;
use crate::operators::hash_agg::ScalarValue;
use crate::operators::hash_agg::Vector;
use crate::operators::hash_agg::canonical_f32_bits;
use crate::operators::hash_agg::canonical_f64_bits;
use crate::operators::hash_agg::table::KeyColReader;
use crate::operators::hash_agg::table::SharedSlabs;
use crate::operators::hash_agg::table::StoredKeyCol;
use crate::operators::hash_agg::table::StringArena;
use crate::operators::hash_agg::table::StringBuffer;
use crate::operators::hash_agg::table::StringView;
use crate::operators::hash_agg::table::eq_stored_str_view;
use crate::operators::hash_agg::table::store_str_bytes_paged;
use crate::operators::hash_agg::table::store_str_view_with_base_paged;
use crate::operators::hash_agg::table::stored_variant;
use crate::operators::hash_agg::table::stored_view_bytes;
use crate::operators::row_layout::PagedRowGeometry;
pub(crate) use crate::operators::row_layout::RowColKind as RowKeyKind;
use crate::operators::row_layout::read_fixed_word;
use crate::operators::row_layout::read_string_view_at as read_view;
use crate::operators::row_layout::write_fixed_word;
use crate::operators::row_layout::write_string_view_at as write_view;
use crate::primitives::tuple_arena::ColumnGatherer;
use crate::primitives::tuple_arena::GatherColSpec;
use crate::primitives::tuple_arena::MIN_UTF8_PAGE_BYTES as VAR_PAGE_BYTES;
use crate::primitives::tuple_arena::PagedRowBlocks;
use crate::primitives::tuple_arena::VariantBacking;
use crate::primitives::tuple_arena::bitmap_bytes;
use crate::primitives::tuple_arena::eq_arena_views;
use crate::primitives::tuple_arena::read_bit as is_null_bit;
use crate::primitives::tuple_arena::set_bit as set_null_bit;
use crate::primitives::tuple_arena::write_bit;

#[derive(Clone, Debug)]
pub(crate) struct RowTupleLayout {
    pub(crate) kinds: Vec<RowKeyKind>,
    pub(crate) col_offsets: Vec<usize>,
    /// Columns ordered fixed-first, matching the physical slot layout.
    pub(crate) fixed_cols: Vec<usize>,
    pub(crate) var_cols: Vec<usize>,
    /// Byte offset where variable-length `StringView` slots begin.
    /// `row[..var_start]` holds the null bitmap and all fixed fields contiguously.
    pub(crate) var_start: usize,
}

impl RowTupleLayout {
    pub(crate) fn new(key_types: &[DataType]) -> (Self, PagedRowGeometry) {
        let num_cols = key_types.len();
        let null_bytes = bitmap_bytes(num_cols);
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
            offset += kinds[i].slot_width(16);
        }
        let var_start = offset;
        for &i in &var_cols {
            col_offsets[i] = offset;
            offset += kinds[i].slot_width(16);
        }
        let geom = PagedRowGeometry::compute(offset, true);
        (
            Self {
                kinds,
                col_offsets,
                fixed_cols,
                var_cols,
                var_start,
            },
            geom,
        )
    }

    #[inline(always)]
    pub(crate) fn has_var_cols(&self) -> bool {
        !self.var_cols.is_empty()
    }

    #[inline]
    pub(super) fn fixed_word(&self, row: &[u8], col: usize) -> Option<u128> {
        (!is_null_bit(row, col))
            .then(|| read_fixed_word(row, self.col_offsets[col], self.kinds[col]))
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

pub(crate) struct PreparedRowProbe<'a> {
    inline: [FastCol<'a>; MAX_INLINE_COLS],
    len: usize,
    overflow: Vec<FastCol<'a>>,
    pub(crate) readers: &'a [KeyColReader<'a>],
}

impl<'a> PreparedRowProbe<'a> {
    pub(crate) fn new(store: &RowTupleStore, readers: &'a [KeyColReader<'a>]) -> Self {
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
    pub(crate) layout: RowTupleLayout,
    pub(crate) rows: PagedRowBlocks,
    pub(crate) col_has_null: Vec<bool>,
    pub var_arena: StringArena,
    adopted_bases: Vec<Option<AdoptedBase>>,
}

impl RowTupleStore {
    pub(crate) fn new(key_types: &[DataType]) -> Self {
        let (layout, geom) = RowTupleLayout::new(key_types);
        let rows = PagedRowBlocks::new(geom);
        let n = key_types.len();
        Self {
            layout,
            rows,
            col_has_null: vec![false; n],
            var_arena: StringArena::default(),
            adopted_bases: vec![None; n],
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    #[inline(always)]
    pub(crate) fn row_bytes(&self, gid: usize) -> &[u8] {
        self.rows.row_bytes(gid)
    }

    #[inline]
    pub(super) fn view(&self, gid: usize, col: usize) -> Option<StringView> {
        let row = self.row_bytes(gid);
        (!is_null_bit(row, col)).then(|| read_view(row, self.layout.col_offsets[col]))
    }

    pub(crate) fn allocated_bytes(&self, slabs: &mut SharedSlabs) -> usize {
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
        size_of::<Self>()
            .saturating_add(layout_bytes)
            .saturating_add(self.rows.allocated_bytes())
            .saturating_add(self.var_arena.allocated_bytes(slabs))
            .saturating_add(self.col_has_null.capacity())
            .saturating_add(self.adopted_bases.capacity() * size_of::<Option<AdoptedBase>>())
    }

    #[inline]
    pub(crate) fn clear_adopted_bases(&mut self) {
        self.adopted_bases.fill(None);
    }

    pub(crate) fn reserve(&mut self, extra: usize) {
        self.rows.reserve(extra);
    }

    pub(crate) fn prepare_batch_readers(
        &mut self,
        readers: &[KeyColReader<'_>],
        headroom: usize,
        key_cols: &mut [StoredKeyCol],
    ) {
        if self.rows.is_empty() {
            for col in key_cols.iter_mut() {
                // A split can leave stored columns without a packed cache.
                // Keep their buffer indices valid until the rows are backfilled.
                if let StoredKeyCol::Bytes { arena, views, .. } = col
                    && views.is_empty()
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
    pub(crate) fn verify_block(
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
    pub(crate) fn eq_prepared(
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
    pub(crate) fn eq_readers(&self, gid: usize, readers: &[KeyColReader<'_>], row: usize) -> bool {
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

    pub(crate) fn equals_input(&self, gid: usize, columns: &[Vector], row: usize) -> bool {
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
    pub(crate) fn push_from_readers(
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

        let slot = self.rows.alloc_row();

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

    /// A mixed-layout donor may be denied. Compare the stored words and views
    /// in place so neither table has to backfill rows just to probe.
    pub(super) fn eq_columns(&self, gid: usize, cols: &[StoredKeyCol], other: usize) -> bool {
        let row = self.row_bytes(gid);
        cols.iter().enumerate().all(|(i, col)| match col {
            StoredKeyCol::Fixed { values, .. } => {
                values.word(other) == self.layout.fixed_word(row, i)
            }
            StoredKeyCol::Bytes { .. } => col.eq_view(other, self.view(gid, i), &self.var_arena),
        })
    }

    #[inline(always)]
    pub(crate) fn eq_stored(&self, gid: usize, other: &Self, o_gid: usize) -> bool {
        let a = self.row_bytes(gid);
        let b = other.row_bytes(o_gid);
        if !self.layout.has_var_cols() {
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
            if !eq_arena_views(sa, &self.var_arena, sb, &other.var_arena) {
                return false;
            }
        }
        true
    }

    #[inline]
    pub(crate) fn push_from_stored(
        &mut self,
        other: &mut Self,
        o_gid: usize,
        var_base: &mut Option<u32>,
        key_cols: &mut [StoredKeyCol],
    ) {
        let src = other.rows.row_bytes(o_gid);
        let dst = self.rows.alloc_row();
        dst.copy_from_slice(src);
        if *var_base != Some(0) && self.layout.has_var_cols() {
            for &col in &self.layout.var_cols {
                if !is_null_bit(dst, col) {
                    let off = self.layout.col_offsets[col];
                    let v = read_view(dst, off);
                    if !v.is_inline() {
                        let view = self.var_arena.adopt_view(&mut other.var_arena, v, var_base);
                        write_view(dst, off, view);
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

    /// Materialize existing columns when a subsequent probe needs row-major storage.
    pub(crate) fn backfill_from_key_cols(&mut self, key_cols: &mut [StoredKeyCol], count: usize) {
        self.adopted_bases.fill(None);
        if self.rows.len() >= count {
            return;
        }
        let mut col_bases = vec![None; key_cols.len()];
        let start = self.rows.len();
        self.reserve(count - start);
        for gid in start..count {
            self.push_column_row(key_cols, gid, &mut col_bases);
        }
    }

    pub(super) fn push_column_row(
        &mut self,
        key_cols: &mut [StoredKeyCol],
        gid: usize,
        col_bases: &mut [Option<u32>],
    ) {
        let slot = self.rows.alloc_row();
        for (col_idx, col) in key_cols.iter_mut().enumerate() {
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
                    arena,
                    nulls,
                    has_null,
                    ..
                } => {
                    let is_null = *has_null && nulls[gid] != 0;
                    write_bit(slot, col_idx, is_null);
                    if is_null {
                        self.col_has_null[col_idx] = true;
                    } else {
                        let view = self.var_arena.adopt_view(
                            arena,
                            views[gid],
                            col_bases.get_mut(col_idx).unwrap_or(&mut None),
                        );
                        write_view(slot, off, view);
                    }
                }
            }
        }
    }

    pub(crate) fn emit_slice(
        &self,
        start: usize,
        len: usize,
        backing: &Arc<Vec<StringBuffer>>,
    ) -> exn::Result<Vec<Vector>, crate::error::ExecError> {
        let end = start + len;
        let num_cols = self.layout.kinds.len();
        let rw = self.rows.row_width();
        let backing_slice = backing.as_slice();
        let variant_backing = VariantBacking::StringViews(backing_slice);
        let mut out = Vec::with_capacity(num_cols);
        for col_idx in 0..num_cols {
            let kind = self.layout.kinds[col_idx];
            let off = self.layout.col_offsets[col_idx];
            let may_null = self.col_has_null[col_idx];
            let mut gatherer = ColumnGatherer::new(kind, len, may_null, true);
            let col = GatherColSpec {
                slot: col_idx,
                off,
                nullable: may_null,
            };
            self.rows
                .for_each_page_slice(start, end, |slice| {
                    gatherer.gather_contiguous_slice::<false>(
                        slice,
                        rw,
                        col,
                        backing_slice,
                        variant_backing,
                    )
                })
                .map_err(crate::error::ExecError::from_vector)?;
            out.push(
                gatherer
                    .finish(backing)
                    .map_err(crate::error::ExecError::from_vector)?,
            );
        }
        Ok(out)
    }
}
