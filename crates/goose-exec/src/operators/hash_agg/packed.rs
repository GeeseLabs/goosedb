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

//! A layout describes one collision-free concatenation of typed values and NULL tags.
//! Both drivers and exchanged partitions retain ordinary columns for output and merge.

use crate::operators::hash_agg::Bitmap;
use crate::operators::hash_agg::DataType;
use crate::operators::hash_agg::FlatVector;
use crate::operators::hash_agg::GenericAggTable;
use crate::operators::hash_agg::ScalarValue;
use crate::operators::hash_agg::Vector;
use crate::operators::hash_agg::canonical_f32_bits;
use crate::operators::hash_agg::canonical_f64_bits;
use crate::operators::hash_agg::probe;
use crate::operators::hash_agg::table::KeyColReader;
use crate::operators::hash_agg::table::ResolvedKeyVec;
use crate::operators::hash_agg::table::StoredKeyCol;
use crate::operators::hash_agg::table::scalar_integer_bits;
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum IntEnc {
    /// `Int64`/`TimestampMicros` known in `[0, 2^8 - 1]` — occupies 8 value bits.
    U8,
    /// `Int64`/`TimestampMicros` known in `[0, 2^16 - 1]` — occupies 16 value bits.
    U16,
    /// `Int64`/`TimestampMicros` known in `[0, 2^31 - 1]` — occupies 31 value bits.
    U31,
    /// `Int64`/`TimestampMicros` known in `[i32::MIN, i32::MAX]` — occupies 32 value bits.
    I32,
    Full,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct FieldBits {
    offset: u32,
    null_bit: Option<u32>,
    pub enc: IntEnc,
}

#[derive(Clone, PartialEq, Eq)]
pub struct Layout {
    pub fields: Vec<FieldBits>,
    pub bits: u32,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct U192([u64; 3]);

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

pub enum Words {
    Small(Vec<u64>),
    Large(Vec<u128>),
    Wide(Vec<U192>),
}

pub struct Packed {
    pub layout: Layout,
    pub words: Words,
}

impl IntEnc {
    #[inline]
    fn width(self, full: u32) -> u32 {
        match self {
            Self::U8 => 8,
            Self::U16 => 16,
            Self::U31 => 31,
            Self::I32 => 32,
            Self::Full => full,
        }
    }
}

#[inline]
fn field_width(fields: &[FieldBits], total_bits: u32, i: usize) -> u32 {
    let field = fields[i];
    let end = field
        .null_bit
        .unwrap_or_else(|| fields.get(i + 1).map_or(total_bits, |f| f.offset));
    end - field.offset
}

macro_rules! for_each_words {
    ($words:expr, |$v:ident| $body:expr) => {
        match $words {
            Words::Small($v) => $body,
            Words::Large($v) => $body,
            Words::Wide($v) => $body,
        }
    };
}

macro_rules! for_each_words_pair {
    ($a:expr, $b:expr, |$va:ident, $vb:ident| $body:expr) => {
        match ($a, $b) {
            (Words::Small($va), Words::Small($vb)) => $body,
            (Words::Large($va), Words::Large($vb)) => $body,
            (Words::Wide($va), Words::Wide($vb)) => $body,
            _ => unreachable!(),
        }
    };
}

#[inline]
fn slice_u32_enc<T: Copy>(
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
fn i64_slice_enc(values: &[i64], nulls: Option<&Bitmap>) -> IntEnc {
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
pub(super) fn int_enc_from_bits(or_bits: u64, i32_ok: bool) -> IntEnc {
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
pub(super) fn i64_scalar_enc(v: i64) -> IntEnc {
    int_enc_from_bits(v as u64, (v as i32 as i64) == v)
}

#[inline]
pub(super) fn widen_enc(a: IntEnc, b: IntEnc) -> IntEnc {
    a.max(b)
}

// Three bytes and their length fit in 26 bits. Normalize unused inline
// padding so equal strings or binary values have one packed representation.
pub(super) fn inline_word(view: goose_vector::StringView) -> u32 {
    let mask = (1 << (view.len * 8)) - 1;
    (view.len << 24) | (view.prefix_u32_le() & mask)
}

impl Layout {
    /// Schema-determined packed layout reserving one null bit per key column so
    /// packed words and hashes remain invariant across batches, drivers and spills.
    /// Restricts 2-column schemas to <= 64 bits so 2-column Int32 pairs keep the
    /// narrower u64 layout and pair hash path when non-null.
    pub fn static_fixed(types: &[DataType]) -> Option<Self> {
        if types.len() < 2 {
            return None;
        }
        let max_bits = if types.len() >= 3 { 192 } else { 128 };
        let mut fields = Vec::with_capacity(types.len());
        let mut bits = 0u32;
        let mut min_dynamic_bits = 0u32;
        for ty in types {
            let (width, min_width) = match ty {
                DataType::Boolean => (1, 1),
                DataType::Int8 | DataType::UInt8 => (8, 8),
                DataType::Int16 | DataType::UInt16 => (16, 16),
                DataType::Int32 | DataType::UInt32 | DataType::Date32 | DataType::Float32 => {
                    (32, 32)
                }
                DataType::Int64 | DataType::TimestampMicros => (64, 8),
                DataType::UInt64 | DataType::Float64 => (64, 64),
                DataType::Decimal(..) => (128, 128),
                _ => return None,
            };
            let offset = bits;
            bits += width;
            min_dynamic_bits += min_width;
            let null_bit = Some(bits);
            bits += 1;
            if bits > max_bits {
                return None;
            }
            fields.push(FieldBits {
                offset,
                null_bit,
                enc: IntEnc::Full,
            });
        }
        if types.len() == 2 && bits > 64 {
            return None;
        }
        // Only emit a >128-bit static layout when even dynamically narrowed non-null
        // keys cannot fit in 128 bits (`Words::Large`). Otherwise defer to dynamic
        // `Layout::new` so narrow `Int64` keys stay on the 128-bit `Words::Large` path.
        if bits > 128 && min_dynamic_bits <= 128 {
            return None;
        }
        Some(Self { fields, bits })
    }

    #[inline]
    fn hash_row_word<T: Word>(&self, mut read_word: impl FnMut(usize) -> Option<u128>) -> u64 {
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
    fn hash_row(&self, read_word: impl FnMut(usize) -> Option<u128>) -> u64 {
        if self.bits <= 64 {
            self.hash_row_word::<u64>(read_word)
        } else if self.bits <= 128 {
            self.hash_row_word::<u128>(read_word)
        } else {
            self.hash_row_word::<U192>(read_word)
        }
    }

    pub fn hash_readers_row(&self, readers: &[KeyColReader<'_>], row: usize) -> u64 {
        self.hash_row(|i| readers[i].word(row))
    }

    pub fn hash_input_row(&self, columns: &[Vector], row: usize) -> u64 {
        self.hash_row(|i| {
            let (reader, pos) = KeyColReader::cell(&columns[i], row);
            reader.word(pos)
        })
    }

    pub fn new(
        types: &[DataType],
        readers: &[KeyColReader<'_>],
        tables: &[GenericAggTable],
        mut fields: Vec<FieldBits>,
    ) -> Option<Self> {
        if tables.iter().any(|t| !t.keys.row_store.is_empty()) {
            return None;
        }
        fields.clear();
        let mut bits = 0;
        for (i, (ty, reader)) in types.iter().zip(readers).enumerate() {
            let (width, enc) = match ty {
                DataType::Boolean => (1, IntEnc::Full),
                DataType::Int8 | DataType::UInt8 => (8, IntEnc::Full),
                DataType::Int16 | DataType::UInt16 => (16, IntEnc::Full),
                DataType::UInt32 | DataType::Int32 | DataType::Date32 => {
                    let mut enc = match reader {
                        KeyColReader::Integer(FlatVector::UInt32 { values, nulls }) => {
                            slice_u32_enc(values.as_slice(), nulls.as_ref(), |v| v)
                        }
                        KeyColReader::I32 { values, nulls } => {
                            slice_u32_enc(values, *nulls, |v| v as u32)
                        }
                        KeyColReader::Const(ScalarValue::UInt32(v)) => {
                            int_enc_from_bits(u64::from(*v), false)
                        }
                        KeyColReader::Const(ScalarValue::Int32(v) | ScalarValue::Date32(v)) => {
                            int_enc_from_bits(u64::from(*v as u32), false)
                        }
                        KeyColReader::Const(ScalarValue::Null(_)) => IntEnc::U8,
                        _ => IntEnc::Full,
                    };
                    for t in tables {
                        if let StoredKeyCol::Fixed { or_bits, .. } = &t.keys.key_cols[i] {
                            enc = widen_enc(enc, int_enc_from_bits(*or_bits, false));
                        }
                    }
                    (enc.width(32), enc)
                }
                DataType::UInt64 | DataType::Float64 => (64, IntEnc::Full),
                DataType::Float32 => (32, IntEnc::Full),
                DataType::Int64 | DataType::TimestampMicros => {
                    let mut enc = match reader {
                        KeyColReader::I64 { values, nulls } => i64_slice_enc(values, *nulls),
                        KeyColReader::Const(
                            ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v),
                        ) => i64_scalar_enc(*v),
                        KeyColReader::Const(ScalarValue::Null(_)) => IntEnc::U8,
                        _ => IntEnc::Full,
                    };
                    for t in tables {
                        if let StoredKeyCol::Fixed {
                            or_bits, i32_ok, ..
                        } = &t.keys.key_cols[i]
                        {
                            enc = widen_enc(enc, int_enc_from_bits(*or_bits, *i32_ok));
                        }
                    }
                    (enc.width(64), enc)
                }
                DataType::Decimal(..) => (128, IntEnc::Full),
                DataType::Utf8 | DataType::Binary => {
                    let fits = match reader {
                        KeyColReader::Utf8 { views, .. } => views.iter().all(|v| v.len <= 3),
                        KeyColReader::Const(ScalarValue::Utf8(s)) => s.len() <= 3,
                        KeyColReader::Const(ScalarValue::Binary(s)) => s.len() <= 3,
                        KeyColReader::Const(ScalarValue::Null(_)) => true,
                        _ => false,
                    };
                    // An unpacked insertion may have introduced an arbitrary byte
                    // string. Keep the generic probe until all groups have a proof.
                    if !fits
                        || tables
                            .iter()
                            .any(|t| t.keys.packed.as_ref().map_or(0, Packed::len) != t.num_groups)
                    {
                        return None;
                    }
                    (26, IntEnc::Full)
                }
                _ => return None,
            };
            let mut nullable = match reader {
                KeyColReader::Const(v) => v.is_null(),
                KeyColReader::Integer(flat) => flat.nulls().is_some_and(|b| !b.all_set()),
                KeyColReader::Boolean { nulls, .. }
                | KeyColReader::I32 { nulls, .. }
                | KeyColReader::I64 { nulls, .. }
                | KeyColReader::Decimal { nulls, .. }
                | KeyColReader::F32 { nulls, .. }
                | KeyColReader::F64 { nulls, .. } => nulls.is_some_and(|b| !b.all_set()),
                KeyColReader::Utf8 { nulls, .. } => nulls.is_some_and(|b| !b.all_set()),
                KeyColReader::Variant { .. } => return None,
            };
            nullable |= tables.iter().any(|t| match &t.keys.key_cols[i] {
                StoredKeyCol::Fixed { values, .. } => values.has_null(),
                StoredKeyCol::Bytes { has_null, .. } => *has_null,
            });
            let max_bits = if types.len() >= 3 { 192 } else { 128 };
            let offset = bits;
            bits += width;
            let null_bit = nullable.then_some(bits);
            bits += u32::from(nullable);
            if bits > max_bits {
                return None;
            }
            fields.push(FieldBits {
                offset,
                null_bit,
                enc,
            });
        }
        // Only narrow signed 64-bit keys to U8/U16 when doing so actually fits the
        // layout into a smaller word tier (`<= 64` vs `> 64`, or `<= 128` vs unpacked).
        // Otherwise promote U8/U16 to U31 up front so high-cardinality streams never
        // trigger mid-partition layout widening and key refills for zero tier gain.
        let mut u31_bits = 0u32;
        let mut has_narrow = false;
        for (i, field) in fields.iter().enumerate() {
            let w = if matches!(field.enc, IntEnc::U8 | IntEnc::U16) {
                has_narrow = true;
                31
            } else {
                field_width(&fields, bits, i)
            };
            u31_bits += w + u32::from(field.null_bit.is_some());
        }
        if has_narrow && ((bits <= 64 && u31_bits <= 64) || (bits > 64 && u31_bits <= 128)) {
            let mut next_bits = 0u32;
            for i in 0..fields.len() {
                let has_null = fields[i].null_bit.is_some();
                let (w, enc) = if matches!(fields[i].enc, IntEnc::U8 | IntEnc::U16) {
                    (31, IntEnc::U31)
                } else {
                    (field_width(&fields, bits, i), fields[i].enc)
                };
                let offset = next_bits;
                next_bits += w;
                let null_bit = has_null.then_some(next_bits);
                next_bits += u32::from(has_null);
                fields[i] = FieldBits {
                    offset,
                    null_bit,
                    enc,
                };
            }
            bits = next_bits;
        }
        Some(Self { fields, bits })
    }
}

pub trait Word: Copy + Eq + Default + std::ops::BitOrAssign {
    fn shifted(v: u128, shift: u32) -> Self;
    fn bit_set(self, bit: u32) -> bool;
    fn extract(self, offset: u32, width: u32) -> u128;
    fn hash(self) -> u64;
}

impl Word for u64 {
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
impl Word for u128 {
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
impl Word for U192 {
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

pub fn encode<T: Word>(out: &mut [T], field: FieldBits, reader: &KeyColReader<'_>) {
    #[inline]
    fn column<T: Word>(
        out: &mut [T],
        field: FieldBits,
        valid: Option<&Bitmap>,
        at: impl Fn(usize) -> u128,
    ) {
        if let (Some(bit), Some(valid)) = (field.null_bit, valid) {
            let null = T::shifted(1, bit);
            for (r, key) in out.iter_mut().enumerate() {
                *key |= if valid.is_set(r) {
                    T::shifted(at(r), field.offset)
                } else {
                    null
                };
            }
        } else {
            for (r, key) in out.iter_mut().enumerate() {
                *key |= T::shifted(at(r), field.offset);
            }
        }
    }
    match reader {
        KeyColReader::I32 { values, nulls } => {
            column(out, field, *nulls, |r| values[r] as u32 as u128)
        }
        KeyColReader::I64 { values, nulls } => match field.enc {
            IntEnc::U8 | IntEnc::U16 | IntEnc::U31 | IntEnc::Full => {
                column(out, field, *nulls, |r| values[r] as u64 as u128)
            }
            IntEnc::I32 => column(out, field, *nulls, |r| values[r] as i32 as u32 as u128),
        },
        KeyColReader::Boolean { values, nulls } => {
            column(out, field, *nulls, |r| u128::from(values.is_set(r)))
        }
        KeyColReader::F32 { values, nulls } => {
            column(out, field, *nulls, |r| canonical_f32_bits(values[r]).into())
        }
        KeyColReader::F64 { values, nulls } => {
            column(out, field, *nulls, |r| canonical_f64_bits(values[r]).into())
        }
        KeyColReader::Decimal { values, nulls } => {
            column(out, field, *nulls, |r| values[r] as u128)
        }
        KeyColReader::Integer(flat) => {
            super::table::narrow_keys!(flat, |bits, valid| column(out, field, valid, |r| {
                u128::from(bits(r))
            }));
        }
        KeyColReader::Utf8 { views, nulls, .. } => {
            column(out, field, *nulls, |r| u128::from(inline_word(views[r])))
        }
        KeyColReader::Const(v) => {
            let bits = match v {
                ScalarValue::Boolean(v) => u128::from(*v),
                ScalarValue::Int32(v) | ScalarValue::Date32(v) => *v as u32 as u128,
                ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => match field.enc {
                    IntEnc::U8 | IntEnc::U16 | IntEnc::U31 | IntEnc::Full => *v as u64 as u128,
                    IntEnc::I32 => *v as i32 as u32 as u128,
                },
                ScalarValue::Float32(v) => canonical_f32_bits(*v).into(),
                ScalarValue::Float64(v) => canonical_f64_bits(*v).into(),
                ScalarValue::Decimal128(v, ..) => *v as u128,
                ScalarValue::Null(_) => 0,
                ScalarValue::Int8(_)
                | ScalarValue::Int16(_)
                | ScalarValue::UInt8(_)
                | ScalarValue::UInt16(_)
                | ScalarValue::UInt32(_)
                | ScalarValue::UInt64(_) => u128::from(scalar_integer_bits(v)),
                ScalarValue::Utf8(s) => u128::from(inline_word(
                    goose_vector::StringView::new_inline(s.as_bytes()),
                )),
                ScalarValue::Binary(b) => {
                    u128::from(inline_word(goose_vector::StringView::new_inline(b)))
                }
                ScalarValue::Variant(_) => unreachable!(),
                _ => unreachable!("unsupported ScalarValue in packed key: {v:?}"),
            };
            let lane = if v.is_null() {
                T::shifted(1, field.null_bit.unwrap())
            } else {
                T::shifted(bits, field.offset)
            };
            for key in out {
                *key |= lane;
            }
        }
        KeyColReader::Variant { .. } => unreachable!(),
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

    pub(in crate::operators) fn empty_static(layout: Layout) -> Self {
        Self::empty(layout)
    }

    pub fn empty(layout: Layout) -> Self {
        let words = if layout.bits <= 64 {
            Words::Small(vec![])
        } else if layout.bits <= 128 {
            Words::Large(vec![])
        } else {
            Words::Wide(vec![])
        };
        Self { layout, words }
    }
    fn append(&mut self, n: usize, readers: &[KeyColReader<'_>]) {
        fn append<T: Word>(
            words: &mut Vec<T>,
            layout: &Layout,
            n: usize,
            readers: &[KeyColReader<'_>],
        ) {
            let start = words.len();
            words.resize(start + n, T::default());
            for (&field, reader) in layout.fields.iter().zip(readers) {
                encode(&mut words[start..], field, reader);
            }
        }
        for_each_words!(&mut self.words, |v| append(v, &self.layout, n, readers));
    }
    pub(in crate::operators) fn compatible(&self, other: &Self) -> bool {
        self.layout == other.layout
    }
    pub(super) fn empty_like(&self) -> Self {
        Self::empty(self.layout.clone())
    }
    pub fn len(&self) -> usize {
        for_each_words!(&self.words, |w| w.len())
    }
    #[cfg(feature = "test-utils")]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub(super) fn reserve(&mut self, extra: usize) {
        for_each_words!(&mut self.words, |w| w.reserve(extra));
    }
    pub(in crate::operators) fn equal(&self, i: usize, other: &Self, j: usize) -> bool {
        for_each_words_pair!(&self.words, &other.words, |a, b| a[i] == b[j])
    }

    #[inline]
    pub(in crate::operators) fn small_words(&self) -> Option<&[u64]> {
        match &self.words {
            Words::Small(words) => Some(words.as_slice()),
            _ => None,
        }
    }
    pub(super) fn push_from(&mut self, other: &Self, i: usize) {
        for_each_words_pair!(&mut self.words, &other.words, |a, b| a.push(b[i]));
    }
    fn reuse_or_empty(layout: Layout, words: Option<Words>) -> Self {
        let mut words = match (words, layout.bits) {
            (Some(w @ Words::Small(_)), ..=64)
            | (Some(w @ Words::Large(_)), 65..=128)
            | (Some(w @ Words::Wide(_)), 129..) => w,
            _ => return Self::empty(layout),
        };
        for_each_words!(&mut words, |v| v.clear());
        Self { layout, words }
    }
    pub fn batch_static(
        layout: Layout,
        readers: &[KeyColReader<'_>],
        n: usize,
        scratch: Option<Self>,
    ) -> Self {
        let mut batch = Self::reuse_or_empty(layout, scratch.map(|s| s.words));
        batch.append(n, readers);
        batch
    }
    pub fn fill_hashes(&self, hashes: &mut Vec<u64>) {
        fn fill<T: Word>(words: &[T], hashes: &mut Vec<u64>) {
            hashes.resize(words.len(), 0);
            for (dst, &word) in hashes.iter_mut().zip(words.iter()) {
                *dst = word.hash();
            }
        }
        for_each_words!(&self.words, |words| fill(words, hashes));
    }
    pub fn batch(
        tables: &[GenericAggTable],
        readers: &[KeyColReader<'_>],
        n: usize,
        scratch: Option<Self>,
    ) -> Option<Self> {
        let types = &tables.first()?.keys.key_types;
        if let Some(layout) = Layout::static_fixed(types) {
            return Some(Self::batch_static(layout, readers, n, scratch));
        }
        let (fields, words) = scratch
            .map(|s| (s.layout.fields, Some(s.words)))
            .unwrap_or_default();
        let layout = Layout::new(types, readers, tables, fields)?;
        let mut batch = Self::reuse_or_empty(layout, words);
        batch.append(n, readers);
        Some(batch)
    }
}

pub fn fill_static_hashes(types: &[DataType], key_vecs: &[Vector], hashes: &mut Vec<u64>) -> bool {
    let mut scratch = None;
    fill_static_hashes_with_scratch(types, key_vecs, hashes, &mut scratch)
}

pub(super) fn fill_static_hashes_with_scratch(
    types: &[DataType],
    key_vecs: &[Vector],
    hashes: &mut Vec<u64>,
    scratch: &mut Option<Packed>,
) -> bool {
    let Some(layout) = Layout::static_fixed(types) else {
        return false;
    };
    let n = key_vecs.first().map_or(0, |v| v.len());
    let resolved: Vec<ResolvedKeyVec<'_>> =
        key_vecs.iter().map(ResolvedKeyVec::from_vector).collect();
    let readers: Vec<KeyColReader<'_>> = resolved.iter().map(ResolvedKeyVec::as_reader).collect();
    let batch = Packed::batch_static(layout, &readers, n, scratch.take());
    batch.fill_hashes(hashes);
    *scratch = Some(batch);
    true
}

impl GenericAggTable {
    pub fn probe_batch(
        &mut self,
        batch: Option<&Packed>,
        readers: &[KeyColReader<'_>],
        hashes: &[u64],
        rows: &[usize],
        gids: &mut Vec<u32>,
    ) {
        if !self.keys.row_store.is_empty() {
            probe::batch(self, readers, hashes, rows, gids);
            return;
        }
        let Some(batch) = batch else {
            probe::batch(self, readers, hashes, rows, gids);
            return;
        };
        let mut cache = self
            .keys
            .packed
            .take()
            .filter(|p| p.layout == batch.layout)
            .unwrap_or_else(|| {
                let mut packed = Packed::empty(batch.layout.clone());
                packed.reserve(self.hashes.capacity().max(self.num_groups));
                packed
            });
        // Re-encode existing keys directly when widening the layout. Inline words
        // need no backing slab even if the input batch also carried external views.
        fn refill<T: Word>(
            stored: &mut Vec<T>,
            groups: usize,
            cols: &[StoredKeyCol],
            layout: &Layout,
        ) {
            let start = stored.len();
            stored.resize(groups, T::default());
            for (col, field) in cols.iter().zip(&layout.fields) {
                for (row, key) in (start..groups).zip(&mut stored[start..]) {
                    let value = match col {
                        StoredKeyCol::Fixed { values, .. } => values.word(row),
                        StoredKeyCol::Bytes {
                            views,
                            has_null,
                            nulls,
                            ..
                        } => (!*has_null || nulls[row] == 0)
                            .then(|| u128::from(inline_word(views[row]))),
                    };
                    *key |= match value {
                        Some(bits) => T::shifted(
                            if matches!(field.enc, IntEnc::I32) {
                                bits as u32 as u128
                            } else {
                                bits
                            },
                            field.offset,
                        ),
                        None => T::shifted(1, field.null_bit.expect("nullable stored key")),
                    };
                }
            }
        }
        if cache.len() < self.num_groups {
            for_each_words!(&mut cache.words, |v| {
                refill(v, self.num_groups, &self.keys.key_cols, &cache.layout)
            });
        }
        for_each_words_pair!(&mut cache.words, &batch.words, |stored, keys| {
            self.probe_words(stored, keys, &batch.layout, hashes, rows, gids)
        });
        self.keys.packed = Some(cache);
    }
    fn probe_words<T: Word>(
        &mut self,
        stored: &mut Vec<T>,
        keys: &[T],
        layout: &Layout,
        hashes: &[u64],
        rows: &[usize],
        gids: &mut Vec<u32>,
    ) {
        let previous = stored.len();
        let mut probe = |r: usize| {
            let h = hashes[r];
            let slot_key = Self::slot_key(h);
            let key = keys[r];
            let mask = self.slots.len() - 1;
            let (ids, tag) = Self::slot_bits(mask, slot_key);
            let mut idx = slot_key as usize & mask;
            loop {
                let entry = self.slots[idx];
                if entry == u32::MAX {
                    if (self.num_groups + 1) * 10 >= self.slots.len() * 7 {
                        self.rehash();
                        let mask = self.slots.len() - 1;
                        idx = slot_key as usize & mask;
                        while self.slots[idx] != u32::MAX {
                            idx = (idx + 1) & mask;
                        }
                    }
                    gids.push(self.insert_group_at(idx, h));
                    stored.push(key);
                    break;
                }
                let gid = entry & ids;
                if entry & !ids == tag && stored[gid as usize] == key {
                    gids.push(gid);
                    break;
                }
                idx = (idx + 1) & mask;
            }
        };
        if rows.is_empty() {
            for r in 0..hashes.len() {
                probe(r);
            }
        } else {
            for &r in rows {
                probe(r);
            }
        }
        // Packed equality is complete, so all new groups can be materialized
        // one column at a time after probing without reading the source again.
        let new = &stored[previous..];
        if new.is_empty() {
            return;
        }
        for (i, (&field, column)) in layout
            .fields
            .iter()
            .zip(&mut self.keys.key_cols)
            .enumerate()
        {
            let width = field_width(&layout.fields, layout.bits, i);
            let words = new.iter().map(|&word| {
                if field.null_bit.is_some_and(|bit| word.bit_set(bit)) {
                    return None;
                }
                let mut key = word.extract(field.offset, width);
                if field.enc == IntEnc::I32 {
                    key = u128::from(key as i32 as i64 as u64);
                }
                Some(key)
            });
            match column {
                StoredKeyCol::Fixed {
                    values,
                    signed64,
                    or_bits,
                    i32_ok,
                    ..
                } => {
                    match field.enc {
                        IntEnc::U8 => *or_bits |= 0xFF,
                        IntEnc::U16 => *or_bits |= 0xFFFF,
                        IntEnc::U31 => *or_bits |= (1u64 << 31) - 1,
                        IntEnc::I32 => *or_bits |= 1u64 << 31,
                        IntEnc::Full => {
                            *or_bits = u64::MAX;
                            if *signed64 {
                                *i32_ok = false;
                            }
                        }
                    }
                    values.extend_words(words);
                }
                StoredKeyCol::Bytes {
                    views,
                    nulls,
                    has_null,
                    ..
                } => {
                    views.reserve(words.len());
                    for key in words {
                        super::table::push_null_flag(nulls, has_null, views.len(), key.is_none());
                        let v = key.unwrap_or_default() as u32;
                        views.push(goose_vector::StringView::new_inline(
                            &v.to_le_bytes()[..(v >> 24) as usize],
                        ));
                    }
                }
            }
        }
    }
}
