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

//! Lane-IR and direct open-addressing group-key layouts (`u64` / `Wide128`).

use goose_ir::DataType;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;

use crate::primitives::key_pack::INLINE_STR3_BITS;
use crate::primitives::key_pack::INLINE_STR7_BITS;
use crate::primitives::key_pack::KeyPacker;
use crate::primitives::key_pack::fixed_bits;
use crate::primitives::key_pack::pack_inline_bytes;
use crate::primitives::key_pack::unpack_inline_bytes;
use crate::primitives::span::Wide128;

/// Integer and temporal group keys use the same extended word in a lane and in `I64KeyStore`.
pub(crate) fn integral_group_key(dt: &DataType) -> bool {
    dt.is_integer() || matches!(dt, DataType::Date32 | DataType::TimestampMicros)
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
    /// A single integer, date, timestamp, `Float64` or narrow decimal in one word.
    /// The table tracks SQL NULL separately, even for a non-null input schema.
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

/// A direct key stores at most one NULL group, indexed in the full table.
/// Allocate a bitmap only for the output chunk containing that group.
pub(crate) fn null_group_bitmap(
    null_group: Option<u32>,
    start: usize,
    len: usize,
) -> Option<Bitmap> {
    null_group
        .map(|g| g as usize)
        .filter(|g| (start..start + len).contains(g))
        .map(|g| {
            let mut bits = MutableBitmap::new_all_set(len);
            bits.unset(g - start);
            bits.freeze()
        })
}

/// Trait implemented by packed open-addressing key words (`u64`, [`Wide128`]) to unify
/// grouped emission and table merging across widths.
pub(crate) trait PackedKey: Copy + Eq + Default + Send + Sync + 'static {
    fn unpack_keys(layout: &KeyPackLayout, keys: &[Self], nulls: Option<Bitmap>) -> Vec<Vector>;
}

impl PackedKey for u64 {
    #[inline]
    fn unpack_keys(layout: &KeyPackLayout, keys: &[Self], nulls: Option<Bitmap>) -> Vec<Vector> {
        layout.unpack_u64_keys(keys, nulls)
    }
}

impl PackedKey for Wide128 {
    #[inline]
    fn unpack_keys(layout: &KeyPackLayout, keys: &[Self], nulls: Option<Bitmap>) -> Vec<Vector> {
        layout.unpack_w128_keys(keys, nulls)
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
        // Keep a lone integer's sign- or zero-extended register intact. Only
        // composite keys need to mask it to its native width for adjacent fields.
        let single_integral = matches!(key_types, [dt] if integral_group_key(dt));
        let lane_bits = |dt: &DataType| match dt {
            dt if single_integral || dt.is_narrow_decimal() => Some(64),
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
                    // Direct keys use the table's dedicated NULL group. A proof
                    // from the input schema never consumes a payload bit.
                    has_null_bit: false,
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
                    DataType::Utf8 if utf8_max == 3 => (INLINE_STR3_BITS, 3),
                    DataType::Utf8 => (INLINE_STR7_BITS, 7),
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
        let payload = pack_inline_bytes(bytes, max_bytes)?;
        let valid_bit = if max_bytes == 3 {
            1u64 << INLINE_STR3_BITS
        } else {
            1u64 << INLINE_STR7_BITS
        };
        Some(payload | valid_bit)
    }

    /// Direct keys receive their validity from the table. Packed fields carry it inline.
    pub fn unpack_u64_keys(&self, keys: &[u64], nulls: Option<Bitmap>) -> Vec<Vector> {
        debug_assert_eq!(self.width(), PackedKeyWidth::U64);
        if self.kind == PackedKeyKind::Direct64 {
            return vec![unpack_word_keys(&self.fields[0].data_type, keys, nulls)];
        }
        debug_assert!(nulls.is_none());
        self.unpack_fields(keys, |key, _| key)
    }

    /// Emit two-word keys using the same validity contract as single-word keys.
    pub fn unpack_w128_keys(&self, keys: &[Wide128], nulls: Option<Bitmap>) -> Vec<Vector> {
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
            return vec![Vector::Flat(FlatVector::Decimal128 {
                values: vals.freeze(),
                precision: p,
                scale: s,
                nulls,
            })];
        }
        debug_assert!(nulls.is_none());
        self.unpack_fields(keys, |key, high| if high { key.hi as u64 } else { key.lo })
    }

    /// The planner keeps each field in one word. Shift it to bit zero and
    /// let the field decoder read only its payload and optional validity bit.
    fn unpack_fields<K: Copy>(&self, keys: &[K], word: impl Fn(K, bool) -> u64) -> Vec<Vector> {
        self.fields
            .iter()
            .map(|field| {
                let high = field.bit_offset >= 64;
                let shift = field.bit_offset % 64;
                debug_assert!(shift + field.bit_width <= 64);
                unpack_field(field, keys.len(), |i| word(keys[i], high) >> shift)
            })
            .collect()
    }
}

/// Direct64 and ordinary integer tables store one word per group and a separate NULL ID.
pub(crate) fn unpack_word_keys(dt: &DataType, keys: &[u64], nulls: Option<Bitmap>) -> Vector {
    unpack_payloads(dt, keys.len(), nulls, |i| keys[i])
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
        for i in 0..len {
            let bits = extract(i);
            if field.has_null_bit && (bits & null_mask) == 0 {
                builder.append_null();
                continue;
            }
            let (raw, slen) = unpack_inline_bytes(bits, field.inline_str_max_bytes);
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

    unpack_payloads(&field.data_type, len, nulls, |i| extract(i) & payload_mask)
}

fn unpack_payloads(
    dt: &DataType,
    len: usize,
    nulls: Option<Bitmap>,
    payload: impl Fn(usize) -> u64,
) -> Vector {
    macro_rules! unpack_prim {
        ($variant:ident, $conv:expr) => {
            Vector::Flat(FlatVector::$variant {
                values: AlignedBuffer::from_fn(len, |i| $conv(payload(i))),
                nulls,
            })
        };
    }

    match *dt {
        DataType::Boolean => {
            let mut bm = MutableBitmap::with_capacity(len);
            for i in 0..len {
                bm.push((payload(i) & 1) != 0);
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
            values: AlignedBuffer::from_fn(len, |i| i128::from(payload(i) as i64)),
            precision: p,
            scale: s,
            nulls,
        }),
        _ => unreachable!("KeyPackLayout only accepts packable fixed-width/inline types"),
    }
}
