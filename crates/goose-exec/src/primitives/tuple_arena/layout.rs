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

//! Shared 64 KiB paged row-slot layout primitives, slot geometry, and typed field
//! read/write helpers used by hash aggregation and hash join tuple stores.

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::StringView;

/// Target fixed-slot row page size (64 KiB) to stay L1/L2 cache resident.
pub(crate) const ROW_PAGE_BYTES: usize = 64 * 1024;

const _: () = assert!(size_of::<StringView>() == 16);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RowColKind {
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

impl RowColKind {
    pub(crate) fn from_data_type(dt: &DataType) -> Self {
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
    pub(crate) fn is_var(self) -> bool {
        matches!(self, Self::Utf8 | Self::Binary | Self::Variant)
    }

    #[inline]
    pub(crate) fn data_type(self) -> DataType {
        match self {
            Self::Null => DataType::Null,
            Self::Boolean => DataType::Boolean,
            Self::Int8 => DataType::Int8,
            Self::Int16 => DataType::Int16,
            Self::Int32 => DataType::Int32,
            Self::Int64 => DataType::Int64,
            Self::UInt8 => DataType::UInt8,
            Self::UInt16 => DataType::UInt16,
            Self::UInt32 => DataType::UInt32,
            Self::UInt64 => DataType::UInt64,
            Self::Float32 => DataType::Float32,
            Self::Float64 => DataType::Float64,
            Self::Date32 => DataType::Date32,
            Self::TimestampMicros => DataType::TimestampMicros,
            Self::Decimal128 { precision, scale } => DataType::Decimal(precision, scale),
            Self::Utf8 => DataType::Utf8,
            Self::Binary => DataType::Binary,
            Self::Variant => DataType::Variant,
        }
    }

    #[inline]
    pub(crate) fn slot_width(self, variant_width: usize) -> usize {
        match self {
            Self::Null => 0,
            Self::Boolean | Self::Int8 | Self::UInt8 => 1,
            Self::Int16 | Self::UInt16 => 2,
            Self::Int32 | Self::UInt32 | Self::Float32 | Self::Date32 => 4,
            Self::Int64 | Self::UInt64 | Self::Float64 | Self::TimestampMicros => 8,
            Self::Variant => variant_width,
            Self::Decimal128 { .. } | Self::Utf8 | Self::Binary => 16,
        }
    }
}

/// Power-of-two page geometry derived from a fixed row slot byte width.
#[derive(Clone, Copy, Debug)]
pub(crate) struct PagedRowGeometry {
    pub(crate) row_width: usize,
    pub(crate) rows_per_page: usize,
    pub(crate) page_shift: u32,
    pub(crate) page_mask: usize,
}

impl PagedRowGeometry {
    pub(crate) fn compute(raw_width: usize, round_down: bool) -> Self {
        let row_width = raw_width.max(1);
        let target = (ROW_PAGE_BYTES / row_width).clamp(64, 4096);
        let rows_per_page = if round_down {
            if target.is_power_of_two() {
                target
            } else {
                (target.next_power_of_two() >> 1).max(64)
            }
        } else {
            target.next_power_of_two()
        };
        Self {
            row_width,
            rows_per_page,
            page_shift: rows_per_page.trailing_zeros(),
            page_mask: rows_per_page - 1,
        }
    }
}

/// Unified physical row-slot layout shared by hash-aggregation `RowTupleStore`
/// (fixed-first ordering, 16-byte Variant `StringView` slots) and hash-join
/// `TupleContainer` (schema-order slots, 12-byte Variant page refs).
#[derive(Clone, Debug)]
pub(crate) struct RowSlotLayout {
    pub(crate) kinds: Vec<RowColKind>,
    pub(crate) col_offsets: Vec<usize>,
    /// Column indices ordered fixed-first (populated by [`Self::fixed_first`]).
    pub(crate) fixed_cols: Vec<usize>,
    /// Variable-length column indices (populated by [`Self::fixed_first`]).
    pub(crate) var_cols: Vec<usize>,
    /// Byte offset where variable-length slots begin in [`Self::fixed_first`] layouts.
    pub(crate) var_start: usize,
}

impl RowSlotLayout {
    /// Plans a fixed-columns-first layout (`row[..var_start]` holds the null bitmap and all
    /// fixed-width fields contiguously, followed by 16-byte `StringView` descriptors).
    pub(crate) fn fixed_first(types: &[DataType]) -> (Self, PagedRowGeometry) {
        let num_cols = types.len();
        let kinds: Vec<RowColKind> = types.iter().map(RowColKind::from_data_type).collect();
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
        let mut offset = bitmap_bytes(num_cols);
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

    /// Plans a schema-order layout with 12-byte Variant page references (`TupleContainer`),
    /// returning `(layout, geom, has_string_cols, has_variant_cols)`.
    pub(crate) fn in_order<'a>(
        types: impl ExactSizeIterator<Item = &'a DataType>,
    ) -> (Self, PagedRowGeometry, bool, bool) {
        let num_cols = types.len();
        let mut kinds = Vec::with_capacity(num_cols);
        let mut col_offsets = Vec::with_capacity(num_cols);
        let mut offset = bitmap_bytes(num_cols);
        let mut has_string_cols = false;
        let mut has_variant_cols = false;
        for dt in types {
            let kind = RowColKind::from_data_type(dt);
            if matches!(kind, RowColKind::Utf8 | RowColKind::Binary) {
                has_string_cols = true;
            } else if matches!(kind, RowColKind::Variant) {
                has_variant_cols = true;
            }
            col_offsets.push(offset);
            offset += kind.slot_width(12);
            kinds.push(kind);
        }
        let geom = PagedRowGeometry::compute(offset, false);
        (
            Self {
                kinds,
                col_offsets,
                fixed_cols: Vec::new(),
                var_cols: Vec::new(),
                var_start: offset,
            },
            geom,
            has_string_cols,
            has_variant_cols,
        )
    }

    #[inline(always)]
    pub(crate) fn has_var_cols(&self) -> bool {
        !self.var_cols.is_empty()
    }

    /// Heap capacity of the layout's metadata vectors.
    pub(crate) fn metadata_allocated_bytes(&self) -> usize {
        self.kinds
            .capacity()
            .saturating_mul(size_of::<RowColKind>())
            .saturating_add(
                self.col_offsets
                    .capacity()
                    .saturating_mul(size_of::<usize>()),
            )
            .saturating_add(
                self.fixed_cols
                    .capacity()
                    .saturating_mul(size_of::<usize>()),
            )
            .saturating_add(self.var_cols.capacity().saturating_mul(size_of::<usize>()))
    }
}

#[inline]
pub(crate) const fn bitmap_bytes(columns: usize) -> usize {
    columns.div_ceil(8)
}

#[inline]
pub(crate) fn bit_location(col: usize) -> (usize, u8) {
    (col >> 3, 1 << (col & 7))
}

#[inline(always)]
pub(crate) fn read_bit(slot: &[u8], col: usize) -> bool {
    (slot[col >> 3] & (1u8 << (col & 7))) != 0
}

#[inline(always)]
pub(crate) fn set_bit(slot: &mut [u8], col: usize) {
    slot[col >> 3] |= 1u8 << (col & 7);
}

#[inline]
fn clear_bit(row: &mut [u8], col: usize) {
    let (byte, mask) = bit_location(col);
    row[byte] &= !mask;
}

#[inline]
pub(crate) fn write_bit(row: &mut [u8], col: usize, value: bool) {
    if value {
        set_bit(row, col);
    } else {
        clear_bit(row, col);
    }
}

#[inline(always)]
pub(crate) fn slot_is_valid<const VALID_BIT_IS_ONE: bool>(row: &[u8], slot: usize) -> bool {
    read_bit(row, slot) == VALID_BIT_IS_ONE
}

#[inline(always)]
pub(crate) fn read_string_view_at(slot: &[u8], off: usize) -> StringView {
    debug_assert!(off + 16 <= slot.len());
    // SAFETY: `StringView` is `#[repr(C)]`, 16 bytes, `Copy`, and bounds are asserted above.
    unsafe { std::ptr::read_unaligned(slot.as_ptr().add(off).cast::<StringView>()) }
}

#[inline(always)]
pub(crate) fn write_string_view_at(slot: &mut [u8], off: usize, view: StringView) {
    debug_assert!(off + 16 <= slot.len());
    // SAFETY: `StringView` is `#[repr(C)]`, 16 bytes, `Copy`, and bounds are asserted above.
    unsafe { std::ptr::write_unaligned(slot.as_mut_ptr().add(off).cast::<StringView>(), view) };
}

#[inline(always)]
pub(crate) fn read_fixed_word(slot: &[u8], off: usize, kind: RowColKind) -> u128 {
    match kind {
        RowColKind::Null => 0,
        RowColKind::Boolean | RowColKind::Int8 | RowColKind::UInt8 => u128::from(slot[off]),
        RowColKind::Int16 | RowColKind::UInt16 => {
            u128::from(u16::from_le_bytes(slot[off..off + 2].try_into().unwrap()))
        }
        RowColKind::Int32 | RowColKind::UInt32 | RowColKind::Float32 | RowColKind::Date32 => {
            u128::from(u32::from_le_bytes(slot[off..off + 4].try_into().unwrap()))
        }
        RowColKind::Int64
        | RowColKind::UInt64
        | RowColKind::Float64
        | RowColKind::TimestampMicros => {
            u128::from(u64::from_le_bytes(slot[off..off + 8].try_into().unwrap()))
        }
        RowColKind::Decimal128 { .. } => {
            u128::from_le_bytes(slot[off..off + 16].try_into().unwrap())
        }
        RowColKind::Utf8 | RowColKind::Binary | RowColKind::Variant => {
            unreachable!("variable-length key has no fixed word")
        }
    }
}

#[inline(always)]
pub(crate) fn write_fixed_word(slot: &mut [u8], off: usize, kind: RowColKind, value: u128) {
    match kind {
        RowColKind::Null => {}
        RowColKind::Boolean | RowColKind::Int8 | RowColKind::UInt8 => {
            slot[off] = value as u8;
        }
        RowColKind::Int16 | RowColKind::UInt16 => {
            slot[off..off + 2].copy_from_slice(&(value as u16).to_le_bytes());
        }
        RowColKind::Int32 | RowColKind::UInt32 | RowColKind::Float32 | RowColKind::Date32 => {
            slot[off..off + 4].copy_from_slice(&(value as u32).to_le_bytes());
        }
        RowColKind::Int64
        | RowColKind::UInt64
        | RowColKind::Float64
        | RowColKind::TimestampMicros => {
            slot[off..off + 8].copy_from_slice(&(value as u64).to_le_bytes());
        }
        RowColKind::Decimal128 { .. } => {
            slot[off..off + 16].copy_from_slice(&value.to_le_bytes());
        }
        RowColKind::Utf8 | RowColKind::Binary | RowColKind::Variant => {
            unreachable!("variable-length key has no fixed word")
        }
    }
}

/// Encodes a fixed-width non-null [`ScalarValue`] into its raw little-endian word for
/// [`write_fixed_word`] (preserving exact bit patterns for floats, matching payload storage).
/// Returns `None` when `kind` and `value` do not match or `kind` is variable-width.
pub(crate) fn fixed_scalar_raw_word(kind: RowColKind, value: &ScalarValue) -> Option<u128> {
    match (kind, value) {
        (RowColKind::Boolean, ScalarValue::Boolean(v)) => Some(u128::from(*v)),
        (RowColKind::Int8, ScalarValue::Int8(v)) => Some(u128::from(*v as u8)),
        (RowColKind::Int16, ScalarValue::Int16(v)) => Some(u128::from(*v as u16)),
        (RowColKind::Int32, ScalarValue::Int32(v))
        | (RowColKind::Date32, ScalarValue::Date32(v)) => Some(u128::from(*v as u32)),
        (RowColKind::Int64, ScalarValue::Int64(v))
        | (RowColKind::TimestampMicros, ScalarValue::TimestampMicros(v)) => {
            Some(u128::from(*v as u64))
        }
        (RowColKind::UInt8, ScalarValue::UInt8(v)) => Some(u128::from(*v)),
        (RowColKind::UInt16, ScalarValue::UInt16(v)) => Some(u128::from(*v)),
        (RowColKind::UInt32, ScalarValue::UInt32(v)) => Some(u128::from(*v)),
        (RowColKind::UInt64, ScalarValue::UInt64(v)) => Some(u128::from(*v)),
        (RowColKind::Float32, ScalarValue::Float32(v)) => Some(u128::from(v.to_bits())),
        (RowColKind::Float64, ScalarValue::Float64(v)) => Some(u128::from(v.to_bits())),
        (RowColKind::Decimal128 { .. }, ScalarValue::Decimal128(v, ..)) => Some(*v as u128),
        _ => None,
    }
}
