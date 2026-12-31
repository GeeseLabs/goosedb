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

//! Order-preserving normalized key encoding shared by radix sort and window partition sorting.

use std::mem::MaybeUninit;

use goose_vector::FlatVector;

use crate::primitives::key_pack::KeyScalar;

/// Order-preserving fixed-width column encoder into `u64` words matching canonical SQL ordering
/// (`KeyScalar::order_key` for signed/unsigned integers, temporal types, and canonicalized floats).
#[derive(Clone, Copy)]
pub enum OrderedKeyCol<'a> {
    Int8(&'a [i8], bool),
    Int16(&'a [i16], bool),
    Int32(&'a [i32], bool),
    Int64(&'a [i64], bool),

    UInt8(&'a [u8], bool),
    UInt16(&'a [u16], bool),
    UInt32(&'a [u32], bool),
    UInt64(&'a [u64], bool),

    Float32(&'a [f32], bool),
    Float64(&'a [f64], bool),
}

impl<'a> OrderedKeyCol<'a> {
    /// Builds an encoder for a non-null fixed-width column.
    pub fn from_flat(v: &'a FlatVector, asc: bool) -> Option<Self> {
        if v.nulls().is_some() {
            return None;
        }
        Self::from_flat_values(v, asc)
    }

    /// Builds an encoder over `v`'s value buffer without checking `v.nulls()` (caller handles
    /// nulls separately).
    pub(crate) fn from_flat_values(v: &'a FlatVector, asc: bool) -> Option<Self> {
        Some(match v {
            FlatVector::Int8 { values, .. } => Self::Int8(values.as_slice(), asc),
            FlatVector::Int16 { values, .. } => Self::Int16(values.as_slice(), asc),
            FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                Self::Int32(values.as_slice(), asc)
            }
            FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                Self::Int64(values.as_slice(), asc)
            }
            FlatVector::UInt8 { values, .. } => Self::UInt8(values.as_slice(), asc),
            FlatVector::UInt16 { values, .. } => Self::UInt16(values.as_slice(), asc),
            FlatVector::UInt32 { values, .. } => Self::UInt32(values.as_slice(), asc),
            FlatVector::UInt64 { values, .. } => Self::UInt64(values.as_slice(), asc),
            FlatVector::Float32 { values, .. } => Self::Float32(values.as_slice(), asc),
            FlatVector::Float64 { values, .. } => Self::Float64(values.as_slice(), asc),
            _ => return None,
        })
    }

    #[inline]
    pub fn key(&self, row: usize) -> u64 {
        let (k, asc) = match *self {
            Self::Int8(s, asc) => (i64::from(s[row]).order_key(), asc),
            Self::Int16(s, asc) => (i64::from(s[row]).order_key(), asc),
            Self::Int32(s, asc) => (i64::from(s[row]).order_key(), asc),
            Self::Int64(s, asc) => (s[row].order_key(), asc),
            Self::UInt8(s, asc) => (u64::from(s[row]), asc),
            Self::UInt16(s, asc) => (u64::from(s[row]), asc),
            Self::UInt32(s, asc) => (u64::from(s[row]), asc),
            Self::UInt64(s, asc) => (s[row], asc),
            Self::Float32(s, asc) => (u64::from(s[row].order_key()), asc),
            Self::Float64(s, asc) => (s[row].order_key(), asc),
        };
        if asc { k } else { !k }
    }
}

/// Bounds and monotonic-order summary collected while packing a chunk of `(u64, u32)` pairs.
#[derive(Clone, Copy)]
pub(crate) struct OrderedChunkStats {
    pub(crate) min_key: u64,
    pub(crate) max_key: u64,
    pub(crate) first_key: u64,
    pub(crate) last_key: u64,
    pub(crate) first_row: u32,
    pub(crate) last_row: u32,
    pub(crate) sorted: bool,
    pub(crate) rows_asc: bool,
}

/// Packs a non-empty `rows` slice into `dst` as `(ordered_key, row)` pairs, initializing every
/// slot in `dst[..rows.len()]` and returning key bounds and monotonicity flags.
pub(crate) fn pack_ordered_u64_chunk(
    rows: &[u32],
    col: &OrderedKeyCol<'_>,
    dst: &mut [MaybeUninit<(u64, u32)>],
) -> OrderedChunkStats {
    debug_assert!(!rows.is_empty());
    debug_assert_eq!(rows.len(), dst.len());
    let first_row = rows[0];
    let first_key = col.key(first_row as usize);
    dst[0].write((first_key, first_row));
    let mut min_key = first_key;
    let mut max_key = first_key;
    let mut prev_key = first_key;
    let mut prev_row = first_row;
    let mut sorted = true;
    let mut rows_asc = true;
    for i in 1..rows.len() {
        let r = rows[i];
        let k = col.key(r as usize);
        dst[i].write((k, r));
        min_key = min_key.min(k);
        max_key = max_key.max(k);
        sorted &= prev_key < k || (prev_key == k && prev_row <= r);
        rows_asc &= prev_row < r;
        prev_key = k;
        prev_row = r;
    }
    OrderedChunkStats {
        min_key,
        max_key,
        first_key,
        last_key: prev_key,
        first_row,
        last_row: prev_row,
        sorted,
        rows_asc,
    }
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
