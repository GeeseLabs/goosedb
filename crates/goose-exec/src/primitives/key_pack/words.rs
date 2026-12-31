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

//! Adaptive 64/128/192-bit packed equality word layouts and containers.

use goose_ir::DataType;
use goose_vector::Bitmap;

use crate::primitives::key_pack::KeyPacker;
use crate::primitives::key_pack::PackedWord;
use crate::primitives::key_pack::U192;
use crate::primitives::key_pack::fixed_bits;

/// Dynamic narrowing tier for `Int64`/`TimestampMicros`/`Int32`/`UInt32` equality fields.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum IntEnc {
    /// Known in `[0, 2^8 - 1]` — occupies 8 value bits.
    U8,
    /// Known in `[0, 2^16 - 1]` — occupies 16 value bits.
    U16,
    /// Known in `[0, 2^31 - 1]` — occupies 31 value bits.
    U31,
    /// Known in `[i32::MIN, i32::MAX]` — occupies 32 value bits.
    I32,
    Full,
}

impl IntEnc {
    #[inline]
    pub(crate) fn width(self, full: u32) -> u32 {
        match self {
            Self::U8 => 8,
            Self::U16 => 16,
            Self::U31 => 31,
            Self::I32 => 32,
            Self::Full => full,
        }
    }
}

/// Bit offset, optional null-tag bit, and integer narrowing tier for one packed equality field.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct FieldBits {
    pub(crate) offset: u32,
    pub(crate) null_bit: Option<u32>,
    pub enc: IntEnc,
}

impl FieldBits {
    #[inline]
    pub(crate) fn payload(self, bits: u128) -> u128 {
        if self.enc == IntEnc::I32 {
            bits as u32 as u128
        } else {
            bits
        }
    }
}

/// Collision-free bit layout over `u64` (`<= 64` bits), `u128` (`<= 128` bits), or [`U192`]
/// (`<= 192` bits) equality words.
#[derive(Clone, PartialEq, Eq)]
pub struct PackedLayout {
    pub fields: Vec<FieldBits>,
    pub bits: u32,
}

/// Backing storage for a column of packed equality words.
pub enum Words {
    Small(Vec<u64>),
    Large(Vec<u128>),
    Wide(Vec<U192>),
}

/// Packed batch or table-side cache of fixed-width equality words paired with its [`PackedLayout`].
pub struct Packed {
    pub layout: PackedLayout,
    pub words: Words,
}

#[inline]
pub(crate) fn field_width(fields: &[FieldBits], total_bits: u32, i: usize) -> u32 {
    let field = fields[i];
    let end = field
        .null_bit
        .unwrap_or_else(|| fields.get(i + 1).map_or(total_bits, |f| f.offset));
    end - field.offset
}

macro_rules! for_each_words {
    ($words:expr, |$v:ident| $body:expr) => {
        match $words {
            crate::primitives::key_pack::Words::Small($v) => $body,
            crate::primitives::key_pack::Words::Large($v) => $body,
            crate::primitives::key_pack::Words::Wide($v) => $body,
        }
    };
}
pub(crate) use for_each_words;

macro_rules! for_each_words_pair {
    ($a:expr, $b:expr, |$va:ident, $vb:ident| $body:expr) => {
        match ($a, $b) {
            (
                crate::primitives::key_pack::Words::Small($va),
                crate::primitives::key_pack::Words::Small($vb),
            ) => $body,
            (
                crate::primitives::key_pack::Words::Large($va),
                crate::primitives::key_pack::Words::Large($vb),
            ) => $body,
            (
                crate::primitives::key_pack::Words::Wide($va),
                crate::primitives::key_pack::Words::Wide($vb),
            ) => $body,
            _ => unreachable!(),
        }
    };
}
pub(crate) use for_each_words_pair;

#[inline]
pub(crate) fn slice_u32_enc<T: Copy>(
    values: &[T],
    nulls: Option<&Bitmap>,
    to_u32: impl Fn(T) -> u32,
) -> IntEnc {
    let mut bits = 0u32;
    match nulls {
        Some(bm) if !bm.all_set() => {
            for (r, &v) in values.iter().enumerate() {
                if bm.is_set(r) {
                    bits |= to_u32(v);
                }
            }
        }
        _ => {
            for &v in values {
                bits |= to_u32(v);
            }
        }
    }
    int_enc_from_bits(u64::from(bits), false)
}

#[inline]
pub(crate) fn i64_slice_enc(values: &[i64], nulls: Option<&Bitmap>) -> IntEnc {
    match nulls {
        Some(bm) if !bm.all_set() => {
            let mut bits = 0u64;
            let mut i32_ok = true;
            for (r, &v) in values.iter().enumerate() {
                if bm.is_set(r) {
                    bits |= v as u64;
                    if (v as i32 as i64) != v {
                        i32_ok = false;
                        break;
                    }
                }
            }
            if !i32_ok {
                IntEnc::Full
            } else {
                int_enc_from_bits(bits, true)
            }
        }
        _ => {
            let mut bits = 0u64;
            for &v in values {
                bits |= v as u64;
            }
            if bits < (1u64 << 31) {
                return int_enc_from_bits(bits, false);
            }
            let mut diff_i32 = 0i64;
            for &v in values {
                diff_i32 |= v ^ (v as i32 as i64);
            }
            int_enc_from_bits(bits, diff_i32 == 0)
        }
    }
}

#[inline]
pub(crate) fn int_enc_from_bits(or_bits: u64, i32_ok: bool) -> IntEnc {
    if or_bits < (1u64 << 8) {
        IntEnc::U8
    } else if or_bits < (1u64 << 16) {
        IntEnc::U16
    } else if or_bits < (1u64 << 31) {
        IntEnc::U31
    } else if i32_ok {
        IntEnc::I32
    } else {
        IntEnc::Full
    }
}

#[inline]
pub(crate) fn i64_scalar_enc(v: i64) -> IntEnc {
    int_enc_from_bits(v as u64, (v as i32 as i64) == v)
}

#[inline]
pub(crate) fn widen_enc(a: IntEnc, b: IntEnc) -> IntEnc {
    a.max(b)
}

impl PackedLayout {
    /// Fixed-width packed layout for `1..=8` primitive columns up to 192 bits.
    ///
    /// Single-column layouts omit an inline null tag because
    /// [`crate::primitives::open_addr::OpenAddrTable`] tracks SQL `NULL` out-of-band via
    /// `null_group`, keeping every `<= 64`-bit scalar key in a single `u64` word. Multi-column
    /// layouts reserve one inline null bit for each nullable column.
    pub(crate) fn fixed(types: &[DataType], non_null: &[bool]) -> Option<Self> {
        if types.is_empty() || types.len() > 8 {
            return None;
        }
        let mut packer = KeyPacker::new(192);
        let mut fields = Vec::with_capacity(types.len());
        let inline_nulls = types.len() > 1;
        for (i, ty) in types.iter().enumerate() {
            let width = fixed_bits(ty)?;
            let tagged = inline_nulls && !non_null.get(i).copied().unwrap_or(false);
            let (offset, null_bit) = packer.push(width, tagged)?;
            fields.push(FieldBits {
                offset,
                null_bit,
                enc: IntEnc::Full,
            });
        }
        Some(Self {
            fields,
            bits: packer.bits,
        })
    }

    /// Schema-determined packed layout reserving one null bit per key column so
    /// packed words and hashes remain invariant across batches, drivers and spills.
    /// Restricts 2-column schemas to <= 64 bits so 2-column Int32 pairs keep the
    /// narrower u64 layout and pair hash path when non-null.
    pub fn static_fixed(types: &[DataType]) -> Option<Self> {
        if types.len() < 2 {
            return None;
        }
        let mut packer = KeyPacker::new(if types.len() == 2 { 64 } else { 192 });
        let mut fields = Vec::with_capacity(types.len());
        let mut min_dynamic_bits = 0u32;
        for ty in types {
            let width = fixed_bits(ty)?;
            min_dynamic_bits += match ty {
                DataType::Int64 | DataType::TimestampMicros => 8,
                _ => width,
            };
            let (offset, null_bit) = packer.push(width, true)?;
            fields.push(FieldBits {
                offset,
                null_bit,
                enc: IntEnc::Full,
            });
        }
        let bits = packer.bits;
        // Only emit a >128-bit static layout when even dynamically narrowed non-null
        // keys cannot fit in 128 bits (`Words::Large`). Otherwise defer to dynamic
        // layout planning so narrow `Int64` keys stay on the 128-bit `Words::Large` path.
        if bits > 128 && min_dynamic_bits <= 128 {
            return None;
        }
        Some(Self { fields, bits })
    }

    #[inline]
    pub(crate) fn hash_row_word<T: PackedWord>(
        &self,
        mut read_word: impl FnMut(usize) -> Option<u128>,
    ) -> u64 {
        let mut word = T::default();
        for (i, &field) in self.fields.iter().enumerate() {
            debug_assert!(matches!(field.enc, IntEnc::Full));
            word |= match read_word(i) {
                Some(bits) => T::shifted(bits, field.offset),
                None => T::shifted(1, field.null_bit.expect("static layout has null bits")),
            };
        }
        word.hash()
    }

    #[inline]
    pub(crate) fn hash_row(&self, read_word: impl FnMut(usize) -> Option<u128>) -> u64 {
        if self.bits <= 64 {
            self.hash_row_word::<u64>(read_word)
        } else if self.bits <= 128 {
            self.hash_row_word::<u128>(read_word)
        } else {
            self.hash_row_word::<U192>(read_word)
        }
    }

    /// Promotes `U8`/`U16` narrowed fields to `U31` when doing so stays within the same word
    /// tier (`<= 64` or `<= 128`), avoiding mid-partition layout widening and key refills for
    /// zero tier gain.
    pub(crate) fn promote_narrow_to_u31(fields: &mut [FieldBits], bits: &mut u32) -> Option<()> {
        let mut u31_bits = 0u32;
        let mut has_narrow = false;
        for (i, field) in fields.iter().enumerate() {
            let w = if matches!(field.enc, IntEnc::U8 | IntEnc::U16) {
                has_narrow = true;
                31
            } else {
                field_width(fields, *bits, i)
            };
            u31_bits += w + u32::from(field.null_bit.is_some());
        }
        if has_narrow && ((*bits <= 64 && u31_bits <= 64) || (*bits > 64 && u31_bits <= 128)) {
            let mut next = KeyPacker::new(u31_bits);
            for i in 0..fields.len() {
                let has_null = fields[i].null_bit.is_some();
                let (w, enc) = if matches!(fields[i].enc, IntEnc::U8 | IntEnc::U16) {
                    (31, IntEnc::U31)
                } else {
                    (field_width(fields, *bits, i), fields[i].enc)
                };
                let (offset, null_bit) = next.push(w, has_null)?;
                fields[i] = FieldBits {
                    offset,
                    null_bit,
                    enc,
                };
            }
            *bits = next.bits;
        }
        Some(())
    }
}

impl Packed {
    pub fn allocated_bytes(&self) -> usize {
        fn words_bytes<T>(w: &Vec<T>) -> usize {
            w.capacity() * size_of::<T>()
        }
        self.layout.fields.capacity() * size_of::<FieldBits>()
            + for_each_words!(&self.words, |w| words_bytes(w))
    }

    pub(crate) fn empty_static(layout: PackedLayout) -> Self {
        Self::empty(layout)
    }

    pub fn empty(layout: PackedLayout) -> Self {
        let words = if layout.bits <= 64 {
            Words::Small(vec![])
        } else if layout.bits <= 128 {
            Words::Large(vec![])
        } else {
            Words::Wide(vec![])
        };
        Self { layout, words }
    }

    pub(crate) fn compatible(&self, other: &Self) -> bool {
        self.layout == other.layout
    }

    pub(crate) fn empty_like(&self) -> Self {
        Self::empty(self.layout.clone())
    }

    pub fn len(&self) -> usize {
        for_each_words!(&self.words, |w| w.len())
    }

    #[cfg(feature = "test-utils")]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn reserve(&mut self, extra: usize) {
        for_each_words!(&mut self.words, |w| w.reserve(extra));
    }

    pub(crate) fn equal(&self, i: usize, other: &Self, j: usize) -> bool {
        for_each_words_pair!(&self.words, &other.words, |a, b| a[i] == b[j])
    }

    pub(crate) fn push_from(&mut self, other: &Self, i: usize) {
        for_each_words_pair!(&mut self.words, &other.words, |a, b| a.push(b[i]));
    }

    pub(crate) fn reuse_or_empty(layout: PackedLayout, words: Option<Words>) -> Self {
        let mut words = match (words, layout.bits) {
            (Some(w @ Words::Small(_)), ..=64)
            | (Some(w @ Words::Large(_)), 65..=128)
            | (Some(w @ Words::Wide(_)), 129..) => w,
            _ => return Self::empty(layout),
        };
        for_each_words!(&mut words, |v| v.clear());
        Self { layout, words }
    }

    pub fn fill_hashes(&self, hashes: &mut Vec<u64>) {
        fn fill<T: PackedWord>(words: &[T], hashes: &mut Vec<u64>) {
            hashes.resize(words.len(), 0);
            for (dst, &word) in hashes.iter_mut().zip(words.iter()) {
                *dst = word.hash();
            }
        }
        for_each_words!(&self.words, |words| fill(words, hashes));
    }
}
