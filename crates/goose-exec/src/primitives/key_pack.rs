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

//! Equality words and order-preserving keys for grouping, joins, windows and radix sorting.
//!
//! SQL `NULL` values are encoded deterministically (each nullable key field carries an
//! explicit non-null tag bit or dedicated sentinel representation), so packed-word
//! equality matches SQL `GROUP BY` equivalence (`NULL == NULL`, canonicalized floats).

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;

use crate::primitives::span::Wide128;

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

/// Sort tags precede the payload and are independent of ascending or descending order.
#[inline]
pub(crate) fn order_tag(is_null: bool, nulls_first: bool) -> u8 {
    match (is_null, nulls_first) {
        (false, _) => 0x80,
        (true, true) => 0,
        (true, false) => 0xff,
    }
}

/// Write the ascending payload of a non-null field. Descending order complements
/// only these bytes, leaving the independent null placement unchanged.
#[inline]
pub(crate) fn write_ordered(vec: &FlatVector, row: usize, dst: &mut [u8]) {
    goose_vector::match_primitive_types!(|Kind, Prim|
        match vec {
            #(FlatVector::Kind { values, .. } => {
                dst.copy_from_slice(&values[row].order_key().to_be_bytes());
            },)*
            FlatVector::Boolean { values, .. } => dst[0] = u8::from(values.is_set(row)),
            FlatVector::Decimal128 { values, .. } => {
                dst.copy_from_slice(&values[row].order_key().to_be_bytes());
            }
            _ => unreachable!("expected fixed-width sort key"),
        }
    )
}

/// Target packed word width for a group-key tuple.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PackedKeyWidth {
    /// Fits in a single `u64` word.
    U64,
    /// Fits in a `Wide128` (`(lo: u64, hi: i64)`) word.
    W128,
}

/// Representation chosen for a packed group-key tuple.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PackedKeyKind {
    /// Single full 64-bit value (`Int64`, `UInt64`, `Float64`, `TimestampMicros`, narrow
    /// `Decimal(1..=18)`) stored directly in `u64`, with SQL NULL tracked via
    /// `OpenAddrTable64::null_group` when nullable.
    Direct64,
    /// Single full 128-bit value (`Decimal128`) stored directly in `Wide128`, with SQL NULL
    /// tracked via `OpenAddrTable128::null_group` when nullable.
    Direct128,
    /// One or more key columns bit-packed into a `U64` or `W128` word.
    BitPacked(PackedKeyWidth),
}

impl PackedKeyKind {
    #[inline(always)]
    pub const fn width(self) -> PackedKeyWidth {
        match self {
            Self::Direct64 => PackedKeyWidth::U64,
            Self::Direct128 => PackedKeyWidth::W128,
            Self::BitPacked(w) => w,
        }
    }

    #[inline(always)]
    pub const fn is_direct(self) -> bool {
        matches!(self, Self::Direct64 | Self::Direct128)
    }
}

/// Trait implemented by packed open-addressing key words (`u64`, [`Wide128`]) to unify
/// grouped emission and table merging across widths.
pub(crate) trait PackedKey: Copy + Eq + Default + Send + Sync + 'static {
    fn unpack_keys(layout: &KeyPackLayout, keys: &[Self], null_group: Option<u32>) -> Vec<Vector>;
}

impl PackedKey for u64 {
    #[inline]
    fn unpack_keys(layout: &KeyPackLayout, keys: &[Self], null_group: Option<u32>) -> Vec<Vector> {
        layout.unpack_u64_keys(keys, null_group)
    }
}

impl PackedKey for Wide128 {
    #[inline]
    fn unpack_keys(layout: &KeyPackLayout, keys: &[Self], null_group: Option<u32>) -> Vec<Vector> {
        layout.unpack_w128_keys(keys, null_group)
    }
}

/// Bit-level packing specification for one group-key column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PackedKeyField {
    pub data_type: DataType,
    /// Bit offset inside the packed key (`0..64` for `U64`, `0..128` for `W128`).
    pub bit_offset: u8,
    /// Total bit width occupied by payload + optional validity bit.
    pub bit_width: u8,
    /// True if a 1-bit non-null tag is placed at `bit_offset + payload_bits`.
    pub has_null_bit: bool,
    /// For `Utf8` inline packing: maximum UTF-8 byte length packed inline (`3` or `7`).
    pub inline_str_max_bytes: u8,
}

impl PackedKeyField {
    #[inline(always)]
    pub const fn payload_bits(&self) -> u8 {
        if self.has_null_bit {
            self.bit_width - 1
        } else {
            self.bit_width
        }
    }
}

/// Layout describing how 1..N group columns pack into `u64` or `Wide128` and unpack
/// back into GooseDB `Vector`s.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyPackLayout {
    pub kind: PackedKeyKind,
    pub fields: Vec<PackedKeyField>,
}

impl KeyPackLayout {
    #[inline(always)]
    pub const fn width(&self) -> PackedKeyWidth {
        self.kind.width()
    }

    /// Attempts to build a packed key layout for `key_types` with optional per-key
    /// `non_null` proofs. Returns `None` if the tuple cannot be packed into 128 bits.
    pub fn plan(key_types: &[DataType], non_null: &[bool]) -> Option<Self> {
        if key_types.is_empty() || key_types.len() > 8 {
            return None;
        }
        // Fast path: single full-width 64-bit or 128-bit key packs directly without shifting;
        // nullable single keys route SQL NULL to the table's dedicated `null_group` slot.
        let lane_bits = |dt: &DataType| match dt {
            dt if dt.is_narrow_decimal() => Some(64),
            DataType::Decimal(19..=38, _) => Some(128),
            DataType::Decimal(..) => None,
            _ => fixed_bits(dt),
        };
        if let [dt] = key_types
            && let Some(width @ (64 | 128)) = lane_bits(dt)
        {
            return Some(Self {
                kind: if width == 64 {
                    PackedKeyKind::Direct64
                } else {
                    PackedKeyKind::Direct128
                },
                fields: vec![PackedKeyField {
                    data_type: dt.clone(),
                    bit_offset: 0,
                    bit_width: width as u8,
                    has_null_bit: !non_null.first().copied().unwrap_or(false),
                    inline_str_max_bytes: 0,
                }],
            });
        }

        // Short strings reserve a validity bit even for proven non-null columns.
        let try_pack = |utf8_max: u8, max_bits| -> Option<Vec<PackedKeyField>> {
            let mut packer = KeyPacker::new(max_bits);
            let mut fields = Vec::with_capacity(key_types.len());
            for (i, dt) in key_types.iter().enumerate() {
                let (payload, inline_max) = match dt {
                    DataType::Utf8 if utf8_max == 3 => (26, 3),
                    DataType::Utf8 => (59, 7),
                    _ => (lane_bits(dt)?, 0),
                };
                let has_null_bit = inline_max != 0 || !non_null.get(i).copied().unwrap_or(false);
                // Lane instructions read a field from exactly one half of Wide128.
                if packer.bits < 64 && packer.bits + payload + u32::from(has_null_bit) > 64 {
                    packer.bits = 64;
                }
                let (offset, _) = packer.push(payload, has_null_bit)?;
                fields.push(PackedKeyField {
                    data_type: dt.clone(),
                    bit_offset: offset as u8,
                    bit_width: (packer.bits - offset) as u8,
                    has_null_bit,
                    inline_str_max_bytes: inline_max,
                });
            }
            Some(fields)
        };

        // Prefer U64 layout (smallest key, single register).
        if let Some(fields) = try_pack(3, 64) {
            return Some(Self {
                kind: PackedKeyKind::BitPacked(PackedKeyWidth::U64),
                fields,
            });
        }
        // Fallback to W128 layout (supports nullable Int64, two 32/64-bit keys, or 7-byte inline
        // strings).
        if let Some(fields) = try_pack(7, 128) {
            return Some(Self {
                kind: PackedKeyKind::BitPacked(PackedKeyWidth::W128),
                fields,
            });
        }
        None
    }

    /// Packs a single inline UTF-8 byte slice into the field's bit representation (without
    /// `bit_offset` shift). Returns `None` if `bytes.len() > max_bytes` (caller falls back to
    /// general hash agg).
    #[inline(always)]
    pub fn encode_inline_str(bytes: &[u8], max_bytes: u8) -> Option<u64> {
        let len = bytes.len();
        if len > max_bytes as usize {
            return None;
        }
        let mut payload = 0u64;
        for (i, &b) in bytes.iter().enumerate() {
            payload |= u64::from(b) << (i * 8);
        }
        if max_bytes == 3 {
            // bits [0..24] = bytes, bits [24..26] = len (0..=3), bit 26 = non-null (1)
            Some(payload | ((len as u64) << 24) | (1u64 << 26))
        } else {
            // bits [0..56] = bytes, bits [56..59] = len (0..=7), bit 59 = non-null (1)
            Some(payload | ((len as u64) << 56) | (1u64 << 59))
        }
    }

    /// Unpacks a slice of `u64` packed keys (plus optional dedicated `null_group` index for
    /// `Direct64`) into GooseDB `Vector`s matching `self.fields`.
    pub fn unpack_u64_keys(&self, keys: &[u64], null_group: Option<u32>) -> Vec<Vector> {
        debug_assert_eq!(self.width(), PackedKeyWidth::U64);
        let len = keys.len();
        if self.kind == PackedKeyKind::Direct64 {
            return vec![unpack_direct_single_64(
                &self.fields[0].data_type,
                keys,
                null_group,
            )];
        }
        self.fields
            .iter()
            .map(|field| {
                unpack_field(field, len, |i| {
                    let word = keys[i];
                    let shifted = word >> field.bit_offset;
                    if field.bit_width >= 64 {
                        shifted
                    } else {
                        shifted & ((1u64 << field.bit_width) - 1)
                    }
                })
            })
            .collect()
    }

    /// Unpacks a slice of `Wide128` packed keys (plus optional dedicated `null_group` index for
    /// `Direct128`) into GooseDB `Vector`s matching `self.fields`.
    pub fn unpack_w128_keys(&self, keys: &[Wide128], null_group: Option<u32>) -> Vec<Vector> {
        debug_assert_eq!(self.width(), PackedKeyWidth::W128);
        let len = keys.len();
        if self.kind == PackedKeyKind::Direct128 {
            let DataType::Decimal(p, s) = self.fields[0].data_type else {
                unreachable!("Direct128 is only constructed for Decimal128");
            };
            let mut vals = MutableBuffer::<i128>::with_capacity(len);
            for k in keys {
                vals.push(k.to_i128());
            }
            let nulls = null_group.map(|g| {
                let mut bm = MutableBitmap::new_all_set(len);
                if (g as usize) < len {
                    bm.unset(g as usize);
                }
                bm.freeze()
            });
            return vec![Vector::Flat(FlatVector::Decimal128 {
                values: vals.freeze(),
                precision: p,
                scale: s,
                nulls,
            })];
        }
        self.fields
            .iter()
            .map(|field| {
                unpack_field(field, len, |i| {
                    let k = keys[i];
                    let (word, local_off) = if field.bit_offset < 64 {
                        (k.lo, field.bit_offset)
                    } else {
                        (k.hi as u64, field.bit_offset - 64)
                    };
                    let shifted = word >> local_off;
                    if field.bit_width >= 64 {
                        shifted
                    } else {
                        shifted & ((1u64 << field.bit_width) - 1)
                    }
                })
            })
            .collect()
    }
}

fn collect_flat<T: Copy + Default + Send + Sync + 'static>(
    len: usize,
    mut f: impl FnMut(usize) -> T,
) -> goose_vector::AlignedBuffer<T> {
    let mut buf = MutableBuffer::<T>::with_capacity(len);
    for i in 0..len {
        buf.push(f(i));
    }
    buf.freeze()
}

fn unpack_direct_single_64(dt: &DataType, keys: &[u64], null_group: Option<u32>) -> Vector {
    let len = keys.len();
    let nulls = null_group.and_then(|g| {
        ((g as usize) < len).then(|| {
            let mut bm = MutableBitmap::new_all_set(len);
            bm.unset(g as usize);
            bm.freeze()
        })
    });
    match dt {
        DataType::Int64 => Vector::Flat(FlatVector::Int64 {
            values: collect_flat(len, |i| keys[i] as i64),
            nulls,
        }),
        DataType::UInt64 => {
            let mut buf = MutableBuffer::<u64>::with_capacity(len);
            buf.extend_from_slice(keys);
            Vector::Flat(FlatVector::UInt64 {
                values: buf.freeze(),
                nulls,
            })
        }
        DataType::Float64 => Vector::Flat(FlatVector::Float64 {
            values: collect_flat(len, |i| f64::from_bits(keys[i])),
            nulls,
        }),
        DataType::TimestampMicros => Vector::Flat(FlatVector::TimestampMicros {
            values: collect_flat(len, |i| keys[i] as i64),
            nulls,
        }),
        DataType::Decimal(p, s) if *p <= 18 => Vector::Flat(FlatVector::Decimal128 {
            values: collect_flat(len, |i| i128::from(keys[i] as i64)),
            precision: *p,
            scale: *s,
            nulls,
        }),
        _ => unreachable!("Direct64 only supports 64-bit key types"),
    }
}

fn unpack_field(field: &PackedKeyField, len: usize, extract: impl Fn(usize) -> u64) -> Vector {
    let pbits = field.payload_bits();
    let null_mask = if field.has_null_bit {
        1u64 << pbits
    } else {
        0u64
    };
    let payload_mask = if pbits >= 64 {
        u64::MAX
    } else {
        (1u64 << pbits) - 1
    };

    if field.inline_str_max_bytes > 0 {
        let mut builder = StringViewBuilder::with_capacity(len);
        let (len_shift, len_mask) = if field.inline_str_max_bytes == 3 {
            (24u32, 0x3u64)
        } else {
            (56u32, 0x7u64)
        };
        for i in 0..len {
            let bits = extract(i);
            if field.has_null_bit && (bits & null_mask) == 0 {
                builder.append_null();
                continue;
            }
            let slen = ((bits >> len_shift) & len_mask) as usize;
            let raw = bits.to_le_bytes();
            let s = std::str::from_utf8(&raw[..slen]).unwrap_or("");
            builder.append_str(s);
        }
        return Vector::Flat(builder.finish());
    }

    let nulls = if !field.has_null_bit {
        None
    } else {
        let mut any_null = false;
        let mut bm = MutableBitmap::with_capacity(len);
        for i in 0..len {
            let valid = (extract(i) & null_mask) != 0;
            if !valid {
                any_null = true;
            }
            bm.push(valid);
        }
        any_null.then(|| bm.freeze())
    };

    macro_rules! unpack_prim {
        ($variant:ident, $conv:expr) => {
            Vector::Flat(FlatVector::$variant {
                values: collect_flat(len, |i| $conv(extract(i) & payload_mask)),
                nulls,
            })
        };
    }

    match field.data_type {
        DataType::Boolean => {
            let mut bm = MutableBitmap::with_capacity(len);
            for i in 0..len {
                bm.push((extract(i) & 1) != 0);
            }
            Vector::Flat(FlatVector::Boolean {
                values: bm.freeze(),
                nulls,
            })
        }
        DataType::Int8 => unpack_prim!(Int8, |v| v as i8),
        DataType::Int16 => unpack_prim!(Int16, |v| v as i16),
        DataType::Int32 => unpack_prim!(Int32, |v| v as i32),
        DataType::Int64 => unpack_prim!(Int64, |v| v as i64),
        DataType::UInt8 => unpack_prim!(UInt8, |v| v as u8),
        DataType::UInt16 => unpack_prim!(UInt16, |v| v as u16),
        DataType::UInt32 => unpack_prim!(UInt32, |v| v as u32),
        DataType::UInt64 => unpack_prim!(UInt64, |v| v),
        DataType::Float32 => unpack_prim!(Float32, |v| f32::from_bits(v as u32)),
        DataType::Float64 => unpack_prim!(Float64, f64::from_bits),
        DataType::Date32 => unpack_prim!(Date32, |v| v as i32),
        DataType::TimestampMicros => unpack_prim!(TimestampMicros, |v| v as i64),
        DataType::Decimal(p, s) if p <= 18 => Vector::Flat(FlatVector::Decimal128 {
            values: collect_flat(len, |i| i128::from((extract(i) & payload_mask) as i64)),
            precision: p,
            scale: s,
            nulls,
        }),
        _ => unreachable!("KeyPackLayout only accepts packable fixed-width/inline types"),
    }
}
