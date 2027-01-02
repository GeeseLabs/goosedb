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

//! Portable zero-copy column input descriptors (`BitSlice`, `ColumnInput`) for `.goose` encoding.

use exn::Result;

use crate::FormatError;
use crate::schema::FormatScalar;
use crate::schema::GooseField;
use crate::schema::GooseLogicalType;
use crate::schema::PhysicalType;
use crate::schema::nanos_i128_to_micros;
use crate::schema::nanos_to_micros;

/// Zero-copy borrowed LSB-first 64-bit word bitmap (`1` = valid/true, `0` = null/false).
#[derive(Clone, Copy, Debug)]
pub struct BitSlice<'a> {
    words: &'a [u64],
    bit_offset: usize,
    len: usize,
}

impl<'a> BitSlice<'a> {
    /// Borrows a raw LSB-first word slice with `bit_offset` and `len` logical bits.
    #[inline]
    pub const fn from_raw_parts(words: &'a [u64], bit_offset: usize, len: usize) -> Self {
        Self {
            words,
            bit_offset,
            len,
        }
    }

    #[inline]
    pub(crate) const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline(always)]
    pub fn is_set(&self, idx: usize) -> bool {
        debug_assert!(idx < self.len);
        let abs = self.bit_offset + idx;
        ((self.words[abs >> 6] >> (abs & 63)) & 1) != 0
    }

    #[inline]
    pub(crate) fn get_word(&self, word_idx: usize) -> u64 {
        let num_words = self.len.div_ceil(64);
        let start_bit = self.bit_offset + word_idx * 64;
        let base_word_idx = start_bit >> 6;
        let shift = start_bit & 63;
        let mut word = if shift == 0 {
            self.words[base_word_idx]
        } else {
            let low = self.words[base_word_idx] >> shift;
            let high = if base_word_idx + 1 < self.words.len() {
                self.words[base_word_idx + 1] << (64 - shift)
            } else {
                0
            };
            low | high
        };
        if word_idx + 1 == num_words {
            let rem = self.len & 63;
            if rem != 0 {
                word &= (1u64 << rem) - 1;
            }
        }
        word
    }

    pub(crate) fn count_ones(&self) -> usize {
        let nw = self.len.div_ceil(64);
        let mut total = 0usize;
        for w in 0..nw {
            total += self.get_word(w).count_ones() as usize;
        }
        total
    }
}

/// Logical type family for columns stored in the signed 64-bit integer page path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IntKind {
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    Date32,
    TimestampMicros,
    NarrowDecimal { precision: u8, scale: i8 },
}

impl IntKind {
    #[inline]
    pub(crate) const fn physical_type(self) -> PhysicalType {
        PhysicalType::Int64
    }

    #[inline]
    pub(crate) fn to_format_scalar(self, v: i64) -> FormatScalar {
        match self {
            Self::Int8 => FormatScalar::Int8(v as i8),
            Self::Int16 => FormatScalar::Int16(v as i16),
            Self::Int32 => FormatScalar::Int32(v as i32),
            Self::Int64 => FormatScalar::Int64(v),
            Self::UInt8 => FormatScalar::UInt8(v as u8),
            Self::UInt16 => FormatScalar::UInt16(v as u16),
            Self::UInt32 => FormatScalar::UInt32(v as u32),
            Self::Date32 => FormatScalar::Date32(v as i32),
            Self::TimestampMicros => FormatScalar::TimestampMicros(nanos_to_micros(v)),
            Self::NarrowDecimal { precision, scale } => {
                FormatScalar::Decimal128(i128::from(v), precision, scale)
            }
        }
    }
}

/// Logical type family for columns stored in the 128-bit integer page path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WideI128Kind {
    Decimal { precision: u8, scale: i8 },
    TimestampNanos,
}

impl WideI128Kind {
    pub fn to_format_scalar(self, v: i128) -> Result<FormatScalar, FormatError> {
        Ok(match self {
            Self::Decimal { precision, scale } => FormatScalar::Decimal128(v, precision, scale),
            Self::TimestampNanos => FormatScalar::TimestampMicros(nanos_i128_to_micros(v)?),
        })
    }
}

/// Borrowed zero-copy row accessor for variable-length byte/UTF-8/variant columns.
pub trait ByteSliceAccessor: Sync {
    /// Returns the raw payload bytes for `row` (only called for non-null rows).
    fn get(&self, row: usize) -> &[u8];
}

/// Optional page-level variant shredder callback (`(page_start, page_len) ->
/// Option<shredded_bytes>`).
pub type VariantPageShredder<'a> =
    &'a (dyn Fn(usize, usize) -> Result<Option<Vec<u8>>, FormatError> + Sync);

/// Borrowed zero-copy column input handed to `.goose` column and stripe encoders.
pub enum ColumnInput<'a> {
    Null {
        len: usize,
    },
    Bool {
        values: BitSlice<'a>,
        nulls: Option<BitSlice<'a>>,
    },
    Int8 {
        values: &'a [i8],
        nulls: Option<BitSlice<'a>>,
    },
    Int16 {
        values: &'a [i16],
        nulls: Option<BitSlice<'a>>,
    },
    Int32 {
        values: &'a [i32],
        nulls: Option<BitSlice<'a>>,
    },
    Int64 {
        values: &'a [i64],
        nulls: Option<BitSlice<'a>>,
    },
    UInt8 {
        values: &'a [u8],
        nulls: Option<BitSlice<'a>>,
    },
    UInt16 {
        values: &'a [u16],
        nulls: Option<BitSlice<'a>>,
    },
    UInt32 {
        values: &'a [u32],
        nulls: Option<BitSlice<'a>>,
    },
    UInt64 {
        values: &'a [u64],
        nulls: Option<BitSlice<'a>>,
    },
    Date32 {
        values: &'a [i32],
        nulls: Option<BitSlice<'a>>,
    },
    TimestampMicros {
        values: &'a [i64],
        nulls: Option<BitSlice<'a>>,
    },
    Float32 {
        values: &'a [f32],
        nulls: Option<BitSlice<'a>>,
    },
    Float64 {
        values: &'a [f64],
        nulls: Option<BitSlice<'a>>,
    },
    Decimal128 {
        values: &'a [i128],
        precision: u8,
        scale: i8,
        nulls: Option<BitSlice<'a>>,
    },
    Utf8 {
        len: usize,
        nulls: Option<BitSlice<'a>>,
        get: &'a dyn ByteSliceAccessor,
    },
    Binary {
        len: usize,
        nulls: Option<BitSlice<'a>>,
        get: &'a dyn ByteSliceAccessor,
    },
    Variant {
        len: usize,
        nulls: Option<BitSlice<'a>>,
        get: &'a dyn ByteSliceAccessor,
        shred_page: Option<VariantPageShredder<'a>>,
    },
}

impl<'a> ColumnInput<'a> {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Null { len }
            | Self::Utf8 { len, .. }
            | Self::Binary { len, .. }
            | Self::Variant { len, .. } => *len,
            Self::Bool { values, .. } => values.len(),
            Self::Int8 { values, .. } => values.len(),
            Self::Int16 { values, .. } => values.len(),
            Self::Int32 { values, .. } | Self::Date32 { values, .. } => values.len(),
            Self::Int64 { values, .. } | Self::TimestampMicros { values, .. } => values.len(),
            Self::UInt8 { values, .. } => values.len(),
            Self::UInt16 { values, .. } => values.len(),
            Self::UInt32 { values, .. } => values.len(),
            Self::UInt64 { values, .. } => values.len(),
            Self::Float32 { values, .. } => values.len(),
            Self::Float64 { values, .. } => values.len(),
            Self::Decimal128 { values, .. } => values.len(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub(crate) fn nulls(&self) -> Option<BitSlice<'a>> {
        match self {
            Self::Null { .. } => None,
            Self::Bool { nulls, .. }
            | Self::Int8 { nulls, .. }
            | Self::Int16 { nulls, .. }
            | Self::Int32 { nulls, .. }
            | Self::Int64 { nulls, .. }
            | Self::UInt8 { nulls, .. }
            | Self::UInt16 { nulls, .. }
            | Self::UInt32 { nulls, .. }
            | Self::UInt64 { nulls, .. }
            | Self::Date32 { nulls, .. }
            | Self::TimestampMicros { nulls, .. }
            | Self::Float32 { nulls, .. }
            | Self::Float64 { nulls, .. }
            | Self::Decimal128 { nulls, .. }
            | Self::Utf8 { nulls, .. }
            | Self::Binary { nulls, .. }
            | Self::Variant { nulls, .. } => *nulls,
        }
    }

    /// Returns true if this input matches the logical and physical type of `field`.
    pub(crate) fn matches_field(&self, field: &GooseField) -> bool {
        match (self, field.physical_type, &field.logical_type) {
            (Self::Null { .. }, PhysicalType::Null, GooseLogicalType::None) => true,
            (
                Self::Bool { .. },
                PhysicalType::Boolean,
                GooseLogicalType::None | GooseLogicalType::Struct,
            ) => true,
            (
                Self::Int8 { .. },
                PhysicalType::Int64,
                GooseLogicalType::Int {
                    bit_width: 8,
                    is_signed: true,
                },
            ) => true,
            (
                Self::Int16 { .. },
                PhysicalType::Int64,
                GooseLogicalType::Int {
                    bit_width: 16,
                    is_signed: true,
                },
            ) => true,
            (
                Self::Int32 { .. },
                PhysicalType::Int64,
                GooseLogicalType::Int {
                    bit_width: 32,
                    is_signed: true,
                },
            ) => true,
            (
                Self::Int64 { .. },
                PhysicalType::Int64,
                GooseLogicalType::None
                | GooseLogicalType::Int {
                    bit_width: 64,
                    is_signed: true,
                },
            ) => true,
            (
                Self::UInt8 { .. },
                PhysicalType::Int64,
                GooseLogicalType::Int {
                    bit_width: 8,
                    is_signed: false,
                },
            ) => true,
            (
                Self::UInt16 { .. },
                PhysicalType::Int64,
                GooseLogicalType::Int {
                    bit_width: 16,
                    is_signed: false,
                },
            ) => true,
            (
                Self::UInt32 { .. },
                PhysicalType::Int64,
                GooseLogicalType::Int {
                    bit_width: 32,
                    is_signed: false,
                },
            ) => true,
            (
                Self::UInt64 { .. },
                PhysicalType::UInt64,
                GooseLogicalType::None
                | GooseLogicalType::Int {
                    bit_width: 64,
                    is_signed: false,
                }
                | GooseLogicalType::List
                | GooseLogicalType::Map,
            ) => true,
            (Self::Date32 { .. }, PhysicalType::Int64, GooseLogicalType::Date) => true,
            (
                Self::TimestampMicros { .. },
                PhysicalType::Int64 | PhysicalType::Int128,
                GooseLogicalType::Timestamp { .. },
            ) => true,
            (
                Self::Float32 { .. },
                PhysicalType::Float64,
                GooseLogicalType::Float { bit_width: 32 },
            ) => true,
            (
                Self::Float64 { .. },
                PhysicalType::Float64,
                GooseLogicalType::None | GooseLogicalType::Float { bit_width: 64 },
            ) => true,
            (
                Self::Decimal128 {
                    precision, scale, ..
                },
                PhysicalType::Int64 | PhysicalType::Int128,
                GooseLogicalType::Decimal {
                    precision: fp,
                    scale: fs,
                },
            ) => precision == fp && scale == fs,
            (Self::Utf8 { .. }, PhysicalType::Binary, GooseLogicalType::Utf8) => true,
            (Self::Binary { .. }, PhysicalType::Binary, GooseLogicalType::None) => true,
            (Self::Variant { .. }, PhysicalType::Binary, GooseLogicalType::Variant) => true,
            _ => false,
        }
    }
}

/// Inline view threshold matching `goose_vector::StringView::INLINE_MAX`.
const INLINE_VIEW_MAX: usize = 12;

/// Estimates uncompressed logical in-memory bytes for `input` under `field`.
pub fn compute_logical_bytes(field: &GooseField, input: &ColumnInput<'_>) -> u64 {
    let n = input.len();
    let nulls = input.nulls();
    let mut bytes = field.fixed_bytes(n);
    let has_nulls = (matches!(input, ColumnInput::Null { .. }) && n > 0)
        || nulls.is_some_and(|bm| bm.count_ones() < n);
    if has_nulls {
        bytes = bytes.saturating_add(n.div_ceil(8));
    }
    match input {
        ColumnInput::Utf8 { get, .. } | ColumnInput::Binary { get, .. } => {
            for i in 0..n {
                if nulls.is_none_or(|bm| bm.is_set(i)) {
                    let len = get.get(i).len();
                    if len > INLINE_VIEW_MAX {
                        bytes = bytes.saturating_add(len);
                    }
                }
            }
        }
        ColumnInput::Variant { get, .. } => {
            for i in 0..n {
                if nulls.is_none_or(|bm| bm.is_set(i)) {
                    bytes = bytes.saturating_add(get.get(i).len());
                }
            }
        }
        _ => {}
    }
    bytes as u64
}
