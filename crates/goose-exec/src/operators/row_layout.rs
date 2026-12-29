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

//! Shared 64 KiB paged row-slot layout primitives used by both hash-aggregation
//! group key storage (`hash_agg/table/row_store.rs`) and hash-join build tuple
//! storage (`hash_join/tuple_store.rs`).

use goose_ir::DataType;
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
pub(crate) fn read_bit(slot: &[u8], col: usize) -> bool {
    (slot[col >> 3] & (1u8 << (col & 7))) != 0
}

#[inline(always)]
pub(crate) fn set_bit(slot: &mut [u8], col: usize) {
    slot[col >> 3] |= 1u8 << (col & 7);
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
