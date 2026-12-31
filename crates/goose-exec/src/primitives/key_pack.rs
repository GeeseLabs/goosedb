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

//! Equality words, domain packing, and order-preserving keys for grouping, joins, windows
//! and radix sorting.
//!
//! SQL `NULL` values are encoded deterministically (each nullable key field carries an
//! explicit non-null/null tag bit or dedicated sentinel representation), so packed-word
//! equality matches SQL `GROUP BY` equivalence (`NULL == NULL`, canonicalized floats).

pub(crate) mod domain;
pub(crate) mod layout;
pub(crate) mod ordered;
pub(crate) mod words;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_vector::FlatVector;
use goose_vector::StringView;
use goose_vector::Vector;

pub use crate::primitives::key_pack::domain::DomainField;
pub use crate::primitives::key_pack::domain::NarrowDomain;
pub(crate) use crate::primitives::key_pack::domain::build_domain_fields;
pub(crate) use crate::primitives::key_pack::domain::compute_domain_bounds;
pub use crate::primitives::key_pack::domain::domain_key_width;
pub(crate) use crate::primitives::key_pack::domain::hash_wide;
pub(crate) use crate::primitives::key_pack::domain::i64_domain_compatible;
pub(crate) use crate::primitives::key_pack::domain::lossless_common_join_key_type;
pub(crate) use crate::primitives::key_pack::domain::pack_cross_type_int_probe;
pub(crate) use crate::primitives::key_pack::domain::pack_domain_build;
pub(crate) use crate::primitives::key_pack::domain::pack_domain_probe;
pub(crate) use crate::primitives::key_pack::domain::pack_single_u64;
pub(crate) use crate::primitives::key_pack::domain::with_i64_int_slice;
pub use crate::primitives::key_pack::layout::KeyPackLayout;
pub(crate) use crate::primitives::key_pack::layout::PackedKey;
pub use crate::primitives::key_pack::layout::PackedKeyKind;
pub use crate::primitives::key_pack::layout::PackedKeyWidth;
pub(crate) use crate::primitives::key_pack::layout::integral_group_key;
pub(crate) use crate::primitives::key_pack::layout::null_group_bitmap;
pub(crate) use crate::primitives::key_pack::layout::unpack_word_keys;
pub use crate::primitives::key_pack::ordered::ColEncoding;
#[cfg(feature = "test-utils")]
pub use crate::primitives::key_pack::ordered::ColKeyLayout;
pub use crate::primitives::key_pack::ordered::KeyLayout;
pub use crate::primitives::key_pack::ordered::MAX_KEY_BYTES;
pub use crate::primitives::key_pack::ordered::OrderedKeyCol;
pub(crate) use crate::primitives::key_pack::ordered::order_tag;
pub(crate) use crate::primitives::key_pack::ordered::pack_ordered_u64_parallel;
pub use crate::primitives::key_pack::words::FieldBits;
pub use crate::primitives::key_pack::words::IntEnc;
pub use crate::primitives::key_pack::words::Packed;
pub use crate::primitives::key_pack::words::PackedLayout;
pub use crate::primitives::key_pack::words::Words;
pub(crate) use crate::primitives::key_pack::words::field_width;
pub(crate) use crate::primitives::key_pack::words::for_each_words;
pub(crate) use crate::primitives::key_pack::words::for_each_words_pair;
pub(crate) use crate::primitives::key_pack::words::i64_scalar_enc;
pub(crate) use crate::primitives::key_pack::words::i64_slice_enc;
pub(crate) use crate::primitives::key_pack::words::int_enc_from_bits;
pub(crate) use crate::primitives::key_pack::words::slice_u32_enc;
pub(crate) use crate::primitives::key_pack::words::widen_enc;

/// Payload width in bits for 3-byte inline strings/binaries (`24` byte bits + `2` length bits).
pub(crate) const INLINE_STR3_BITS: u32 = 26;

/// Payload width in bits for 7-byte inline strings/binaries (`56` byte bits + `3` length bits).
pub(crate) const INLINE_STR7_BITS: u32 = 59;

/// Fixed 192-bit packed equality key word (`3 x u64` little-endian limbs).
#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct U192(pub(crate) [u64; 3]);

impl U192 {
    #[inline]
    fn to_le_bytes(self) -> [u8; 24] {
        let mut out = [0u8; 24];
        out[0..8].copy_from_slice(&self.0[0].to_le_bytes());
        out[8..16].copy_from_slice(&self.0[1].to_le_bytes());
        out[16..24].copy_from_slice(&self.0[2].to_le_bytes());
        out
    }
}

impl std::ops::BitOrAssign for U192 {
    #[inline]
    fn bitor_assign(&mut self, rhs: Self) {
        self.0[0] |= rhs.0[0];
        self.0[1] |= rhs.0[1];
        self.0[2] |= rhs.0[2];
    }
}

/// Bit-addressable fixed-width packed key word (`u64`, `u128`, [`U192`]) shared by hash
/// aggregation and hash join packed-key kernels.
pub trait PackedWord: Copy + Eq + Default + std::ops::BitOrAssign {
    fn shifted(v: u128, shift: u32) -> Self;
    fn bit_set(self, bit: u32) -> bool;
    fn extract(self, offset: u32, width: u32) -> u128;
    fn hash(self) -> u64;
}

impl PackedWord for u64 {
    #[inline]
    fn shifted(v: u128, shift: u32) -> Self {
        (v as u64) << shift
    }
    #[inline]
    fn bit_set(self, bit: u32) -> bool {
        self & (1u64 << bit) != 0
    }
    #[inline]
    fn extract(self, offset: u32, width: u32) -> u128 {
        let mask = u64::MAX >> (64 - width);
        u128::from((self >> offset) & mask)
    }
    #[inline]
    fn hash(self) -> u64 {
        goose_ir::hash::hash_u64(self)
    }
}

impl PackedWord for u128 {
    #[inline]
    fn shifted(v: u128, shift: u32) -> Self {
        v << shift
    }
    #[inline]
    fn bit_set(self, bit: u32) -> bool {
        self & (1u128 << bit) != 0
    }
    #[inline]
    fn extract(self, offset: u32, width: u32) -> u128 {
        let mask = u128::MAX >> (128 - width);
        (self >> offset) & mask
    }
    #[inline]
    fn hash(self) -> u64 {
        goose_ir::hash::hash_bytes(&self.to_le_bytes())
    }
}

impl PackedWord for U192 {
    #[inline]
    fn shifted(v: u128, shift: u32) -> Self {
        let lo = v as u64;
        let hi = (v >> 64) as u64;
        let word_idx = (shift / 64) as usize;
        let bit_off = shift % 64;
        let mut out = [0u64; 3];
        if word_idx < 3 {
            out[word_idx] |= lo << bit_off;
            if bit_off > 0 && word_idx + 1 < 3 {
                out[word_idx + 1] |= lo >> (64 - bit_off);
            }
            if hi != 0 && word_idx + 1 < 3 {
                out[word_idx + 1] |= hi << bit_off;
                if bit_off > 0 && word_idx + 2 < 3 {
                    out[word_idx + 2] |= hi >> (64 - bit_off);
                }
            }
        }
        Self(out)
    }
    #[inline]
    fn bit_set(self, bit: u32) -> bool {
        (self.0[(bit / 64) as usize] >> (bit % 64)) & 1 != 0
    }
    #[inline]
    fn extract(self, offset: u32, width: u32) -> u128 {
        let w = (offset / 64) as usize;
        let b = offset % 64;
        let lo = if b == 0 {
            self.0[w]
        } else {
            let hi_part = if w + 1 < 3 {
                self.0[w + 1] << (64 - b)
            } else {
                0
            };
            (self.0[w] >> b) | hi_part
        };
        let hi = if width <= 64 {
            0u64
        } else if b == 0 {
            if w + 1 < 3 { self.0[w + 1] } else { 0 }
        } else {
            let mid = if w + 1 < 3 { self.0[w + 1] >> b } else { 0 };
            let top = if w + 2 < 3 {
                self.0[w + 2] << (64 - b)
            } else {
                0
            };
            mid | top
        };
        let raw = u128::from(lo) | (u128::from(hi) << 64);
        if width >= 128 {
            raw
        } else {
            raw & ((1u128 << width) - 1)
        }
    }
    #[inline]
    fn hash(self) -> u64 {
        goose_ir::hash::hash_bytes(&self.to_le_bytes())
    }
}

/// Packs a 0..=3 byte [`StringView`] into a canonical 26-bit word (`bits[0..24]` = little-endian
/// payload bytes with unused padding zeroed, `bits[24..26]` = length).
#[inline]
pub(crate) fn pack_inline_view3(view: StringView) -> u32 {
    debug_assert!(view.len <= 3);
    let mask = (1u32 << (view.len * 8)) - 1;
    (view.len << 24) | (view.prefix_u32_le() & mask)
}

/// Unpacks a canonical 26-bit word produced by [`pack_inline_view3`] back into an inline
/// [`StringView`].
#[inline]
pub(crate) fn unpack_inline_view3(word: u32) -> StringView {
    let len = ((word >> 24) & 0x3) as usize;
    StringView::new_inline(&word.to_le_bytes()[..len])
}

/// Packs a `0..=max_bytes` (`max_bytes` = `3` or `7`) byte slice into its canonical length-tagged
/// payload bits (without a validity bit). Returns `None` when `bytes.len() > max_bytes`.
#[inline(always)]
pub(crate) fn pack_inline_bytes(bytes: &[u8], max_bytes: u8) -> Option<u64> {
    let len = bytes.len();
    if len > max_bytes as usize {
        return None;
    }
    let mut payload = 0u64;
    for (i, &b) in bytes.iter().enumerate() {
        payload |= u64::from(b) << (i * 8);
    }
    let len_shift = if max_bytes == 3 { 24u32 } else { 56u32 };
    Some(payload | ((len as u64) << len_shift))
}

/// Unpacks payload bits produced by [`pack_inline_bytes`] into `(raw_le_bytes, len)`.
#[inline(always)]
pub(crate) fn unpack_inline_bytes(word: u64, max_bytes: u8) -> ([u8; 8], usize) {
    let (len_shift, len_mask) = if max_bytes == 3 {
        (24u32, 0x3u64)
    } else {
        (56u32, 0x7u64)
    };
    let len = ((word >> len_shift) & len_mask) as usize;
    (word.to_le_bytes(), len)
}

/// Bit budget for concatenated fields. Tags follow their payload. Aggregation marks
/// nulls, lane registers mark valid values, and join domains filter nulls separately.
pub(crate) struct KeyPacker {
    limit: u32,
    pub bits: u32,
}

impl KeyPacker {
    pub fn new(limit: u32) -> Self {
        Self { limit, bits: 0 }
    }

    /// Reserve a payload and optional tag, returning their offsets without advancing on failure.
    pub fn push(&mut self, payload: u32, tagged: bool) -> Option<(u32, Option<u32>)> {
        let start = self.bits;
        let end = start.checked_add(payload)?;
        let next = end.checked_add(u32::from(tagged))?;
        if next > self.limit {
            return None;
        }
        self.bits = next;
        Some((start, tagged.then_some(end)))
    }
}

/// Exact payload width before domain compression. Booleans use one bit in equality
/// words and a whole byte in radix keys. Decimal coefficients occupy their full width.
pub(crate) fn fixed_bits(dt: &DataType) -> Option<u32> {
    goose_vector::match_primitive_types!(|Kind, Prim|
        match dt {
            #(DataType::Kind => Some(size_of::<Prim>() as u32 * 8),)*
            DataType::Boolean => Some(1),
            DataType::Decimal(..) => Some(i128::BITS),
            _ => None,
        }
    )
}

/// Native-width unsigned words keep signed payloads from extending into adjacent fields.
/// Both encodings use SQL equality, including a single zero and a single NaN per float type.
pub(crate) trait KeyScalar: Copy {
    type Bits;
    fn key_bits(self) -> Self::Bits;
    fn order_key(self) -> Self::Bits;
}

macro_rules! integer_keys {
    ($($signed:ty => $unsigned:ty),*) => {$(
        impl KeyScalar for $signed {
            type Bits = $unsigned;
            #[inline]
            fn key_bits(self) -> Self::Bits { self.cast_unsigned() }
            #[inline]
            fn order_key(self) -> Self::Bits { (self ^ Self::MIN).cast_unsigned() }
        }
        impl KeyScalar for $unsigned {
            type Bits = Self;
            #[inline]
            fn key_bits(self) -> Self { self }
            #[inline]
            fn order_key(self) -> Self { self }
        }
    )*};
}
integer_keys!(i8 => u8, i16 => u16, i32 => u32, i64 => u64, i128 => u128);

macro_rules! float_key {
    ($float:ty, $word:ty, $canonical:ident) => {
        impl KeyScalar for $float {
            type Bits = $word;
            #[inline]
            fn key_bits(self) -> Self::Bits {
                $canonical(self)
            }
            #[inline]
            fn order_key(self) -> Self::Bits {
                let bits = self.key_bits();
                let signed = bits.cast_signed();
                if signed < 0 {
                    !bits
                } else {
                    signed.order_key()
                }
            }
        }
    };
}
float_key!(f32, u32, canonical_f32_bits);
float_key!(f64, u64, canonical_f64_bits);

pub(crate) fn scalar_key_word(value: &ScalarValue) -> Option<u128> {
    goose_vector::match_primitive_types!(|Kind, Prim|
        match value {
            #(ScalarValue::Kind(v) => Some(u128::from(v.key_bits())),)*
            ScalarValue::Boolean(v) => Some(u128::from(*v)),
            ScalarValue::Decimal128(v, ..) => Some(v.key_bits()),
            ScalarValue::Null(_) => None,
            _ => unreachable!("variable-width key has no fixed word"),
        }
    )
}

/// Hashes a slice of arbitrary key columns row-wise into `hashes`.
#[inline]
pub(crate) fn hash_key_columns(columns: &[Vector], hashes: &mut [u64]) {
    for (index, column) in columns.iter().enumerate() {
        goose_function::hash_key_column(column, hashes, index, columns.len());
    }
}

/// Hashes a `[start..start + out.len()]` slice of flat key columns row-wise into `out`.
pub fn hash_flat_key_columns(keys: &[FlatVector], start: usize, out: &mut [u64]) {
    for (index, v) in keys.iter().enumerate() {
        goose_function::hash_key_column(
            &Vector::Flat(v.slice(start, out.len())),
            out,
            index,
            keys.len(),
        );
    }
}
