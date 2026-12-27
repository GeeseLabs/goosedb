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

//! Fixed-width and short inline-string key packing into `u64` or [`Wide128`] words.
//!
//! SQL `NULL` values are encoded deterministically (each nullable key field carries an
//! explicit non-null tag bit or dedicated sentinel representation), so packed-word
//! equality matches SQL `GROUP BY` equivalence (`NULL == NULL`, canonicalized floats).

use goose_ir::DataType;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;

use crate::primitives::span::Wide128;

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
        if key_types.len() == 1 {
            let is_non_null = non_null.first().copied().unwrap_or(false);
            match &key_types[0] {
                DataType::Int64
                | DataType::UInt64
                | DataType::Float64
                | DataType::TimestampMicros
                | DataType::Decimal(1..=DataType::MAX_NARROW_DECIMAL_PRECISION, _) => {
                    return Some(Self {
                        kind: PackedKeyKind::Direct64,
                        fields: vec![PackedKeyField {
                            data_type: key_types[0].clone(),
                            bit_offset: 0,
                            bit_width: 64,
                            has_null_bit: !is_non_null,
                            inline_str_max_bytes: 0,
                        }],
                    });
                }
                DataType::Decimal(19..=38, _) => {
                    return Some(Self {
                        kind: PackedKeyKind::Direct128,
                        fields: vec![PackedKeyField {
                            data_type: key_types[0].clone(),
                            bit_offset: 0,
                            bit_width: 128,
                            has_null_bit: !is_non_null,
                            inline_str_max_bytes: 0,
                        }],
                    });
                }
                _ => {}
            }
        }

        // Compute per-field payload widths.
        // For `Utf8` columns (e.g. TPC-H Q01 `l_returnflag`, `l_linestatus`):
        // - If 2+ fields and a 3-byte inline slot (24 payload bits + 2 len bits + 1 null bit = 27
        //   bits, rounded to 32 bits: [null:1, len:2, pad:5, b0:8, b1:8, b2:8]) lets the whole
        //   tuple fit in `u64`, use 3-byte inline packing (covers all 1-3 byte CHAR codes like
        //   flags/status/currency!).
        // - Otherwise, use 7-byte inline packing in 64 bits ([null:1, len:3, pad:4, b0..b6:56]) in
        //   `W128`.
        let try_pack = |utf8_max: u8, max_bits: u8| -> Option<Vec<PackedKeyField>> {
            let mut offset = 0u8;
            let mut fields = Vec::with_capacity(key_types.len());
            for (i, dt) in key_types.iter().enumerate() {
                let is_non_null = non_null.get(i).copied().unwrap_or(false);
                let (payload_bits, inline_max, force_null_bit) = match dt {
                    DataType::Boolean => (1u8, 0u8, false),
                    DataType::Int8 | DataType::UInt8 => (8, 0, false),
                    DataType::Int16 | DataType::UInt16 => (16, 0, false),
                    DataType::Int32 | DataType::UInt32 | DataType::Date32 | DataType::Float32 => {
                        (32, 0, false)
                    }
                    DataType::Int64
                    | DataType::UInt64
                    | DataType::TimestampMicros
                    | DataType::Float64
                    | DataType::Decimal(1..=DataType::MAX_NARROW_DECIMAL_PRECISION, _) => {
                        (64, 0, false)
                    }
                    DataType::Utf8 if utf8_max == 3 => (26, 3, true),
                    DataType::Utf8 if utf8_max == 7 => (59, 7, true),
                    _ => return None,
                };
                let has_null_bit = force_null_bit || !is_non_null;
                let width = payload_bits.checked_add(u8::from(has_null_bit))?;
                // Align single 64-bit field after a header bit to bit 64 when in 128-bit mode so
                // lo/hi extraction never crosses the 64-bit word boundary.
                if offset < 64 && offset.checked_add(width)? > 64 {
                    offset = 64;
                }
                if offset.checked_add(width)? > max_bits {
                    return None;
                }
                fields.push(PackedKeyField {
                    data_type: dt.clone(),
                    bit_offset: offset,
                    bit_width: width,
                    has_null_bit,
                    inline_str_max_bytes: inline_max,
                });
                offset += width;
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
