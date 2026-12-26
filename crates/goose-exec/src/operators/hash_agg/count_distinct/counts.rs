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

//! Typed COUNT(DISTINCT) accumulator storage.

use crate::operators::hash_agg::DataType;
use crate::operators::hash_agg::FlatVector;
use crate::operators::hash_agg::MutableBuffer;
use crate::operators::hash_agg::ScalarValue;
use crate::operators::hash_agg::Vector;
use crate::operators::hash_agg::canonical_f32_bits;
use crate::operators::hash_agg::canonical_f64_bits;
use crate::operators::hash_agg::count_distinct::FlatSetBytes;
use crate::operators::hash_agg::count_distinct::FlatSetU32;
use crate::operators::hash_agg::count_distinct::FlatSetU64;
use crate::operators::hash_agg::count_distinct::FlatSetU128;

pub enum DistinctCounts {
    Null,
    Bool(Vec<u8>),
    U32 { counts: Vec<u64>, set: FlatSetU32 },
    U64 { counts: Vec<u64>, set: FlatSetU64 },
    U128 { counts: Vec<u64>, set: FlatSetU128 },
    Bytes { counts: Vec<u64>, set: FlatSetBytes },
}

impl DistinctCounts {
    pub fn new(dt: &DataType) -> Self {
        match dt {
            DataType::Null => Self::Null,
            DataType::Boolean => Self::Bool(Vec::new()),
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::Date32
            | DataType::Float32 => Self::U32 {
                counts: Vec::new(),
                set: FlatSetU32::default(),
            },
            DataType::Int64 | DataType::UInt64 | DataType::TimestampMicros | DataType::Float64 => {
                Self::U64 {
                    counts: Vec::new(),
                    set: FlatSetU64::default(),
                }
            }
            DataType::Decimal(..) => Self::U128 {
                counts: Vec::new(),
                set: FlatSetU128::default(),
            },
            DataType::Utf8 | DataType::Binary => Self::Bytes {
                counts: Vec::new(),
                set: FlatSetBytes::new(false),
            },
            DataType::Variant => Self::Bytes {
                counts: Vec::new(),
                set: FlatSetBytes::new(true),
            },
            _ => unreachable!("unsupported DataType: {dt:?}"),
        }
    }

    pub fn push(&mut self) {
        match self {
            Self::Null => {}
            Self::Bool(v) => v.push(0),
            Self::U32 { counts, .. }
            | Self::U64 { counts, .. }
            | Self::U128 { counts, .. }
            | Self::Bytes { counts, .. } => counts.push(0),
        }
    }

    pub(crate) fn reserve(&mut self, extra: usize) {
        match self {
            Self::Null => {}
            Self::Bool(v) => v.reserve(extra),
            Self::U32 { counts, .. }
            | Self::U64 { counts, .. }
            | Self::U128 { counts, .. }
            | Self::Bytes { counts, .. } => counts.reserve(extra),
        }
    }

    pub fn merge(&mut self, dst: usize, other: &Self, src: usize) {
        let d = dst as u32;
        let s = src as u32;
        match (self, other) {
            (Self::Null, Self::Null) => {}
            (Self::Bool(a), Self::Bool(b)) => a[dst] |= b[src],
            (
                Self::U32 { counts, set },
                Self::U32 {
                    counts: oc,
                    set: os,
                },
            ) => {
                os.visit_group(oc.len(), s, |k| {
                    if set.insert(d, k) {
                        counts[dst] += 1;
                    }
                });
            }
            (
                Self::U64 { counts, set },
                Self::U64 {
                    counts: oc,
                    set: os,
                },
            ) => {
                os.visit_group(oc.len(), s, |k| {
                    if set.insert(d, k) {
                        counts[dst] += 1;
                    }
                });
            }
            (
                Self::U128 { counts, set },
                Self::U128 {
                    counts: oc,
                    set: os,
                },
            ) => {
                os.visit_group(oc.len(), s, |k| {
                    if set.insert(d, k) {
                        counts[dst] += 1;
                    }
                });
            }
            (
                Self::Bytes { counts, set },
                Self::Bytes {
                    counts: oc,
                    set: os,
                },
            ) => {
                os.visit_group(oc.len(), s, |bytes, vh| {
                    if set.insert_with_hash(d, bytes, vh) {
                        counts[dst] += 1;
                    }
                });
            }
            _ => unreachable!(),
        }
    }

    /// Merges all groups from `other` into `self` in a single `O(other.len())` sequential scan.
    pub(crate) fn merge_bulk(&mut self, other: &Self, gid_map: &[u32]) {
        match (self, other) {
            (Self::Null, Self::Null) => {}
            (Self::Bool(a), Self::Bool(b)) => {
                for (o_gid, &t_gid) in gid_map.iter().enumerate() {
                    a[t_gid as usize] |= b[o_gid];
                }
            }
            (Self::U32 { counts, set }, Self::U32 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
            (Self::U64 { counts, set }, Self::U64 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
            (Self::U128 { counts, set }, Self::U128 { set: os, .. }) => {
                os.visit_all(|o_gid, k| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert(t_gid, k) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
            (Self::Bytes { counts, set }, Self::Bytes { set: os, .. }) => {
                os.visit_all(|o_gid, bytes, vh| {
                    let t_gid = gid_map[o_gid as usize];
                    if set.insert_with_hash(t_gid, bytes, vh) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
            _ => unreachable!(),
        }
    }

    /// Distributes all distinct entries across target partition columns in one linear scan.
    pub(crate) fn split_bulk(&self, targets: &mut [&mut Self], part_map: &[(u32, u32)]) {
        match self {
            Self::Null => {}
            Self::Bool(src) => {
                for (o_gid, &(part, t_gid)) in part_map.iter().enumerate() {
                    let Self::Bool(dst) = &mut *targets[part as usize] else {
                        unreachable!()
                    };
                    dst[t_gid as usize] |= src[o_gid];
                }
            }
            Self::U32 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::U32 { counts, set: dst } = &mut *targets[part as usize] else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
            Self::U64 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::U64 { counts, set: dst } = &mut *targets[part as usize] else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
            Self::U128 { set, .. } => {
                set.visit_all(|o_gid, k| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::U128 { counts, set: dst } = &mut *targets[part as usize] else {
                        unreachable!()
                    };
                    if dst.insert(t_gid, k) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
            Self::Bytes { set, .. } => {
                set.visit_all(|o_gid, bytes, vh| {
                    let (part, t_gid) = part_map[o_gid as usize];
                    let Self::Bytes { counts, set: dst } = &mut *targets[part as usize] else {
                        unreachable!()
                    };
                    if dst.insert_with_hash(t_gid, bytes, vh) {
                        counts[t_gid as usize] += 1;
                    }
                });
            }
        }
    }

    pub fn add(&mut self, g: usize, v: &ScalarValue) {
        let gid = g as u32;
        match (self, v) {
            (_, ScalarValue::Null(_)) | (Self::Null, _) => {}
            (Self::Bool(a), ScalarValue::Boolean(b)) => a[g] |= 1 << u8::from(*b),
            (Self::U32 { counts, set }, v) => {
                let key = match v {
                    ScalarValue::Int8(x) => i32::from(*x) as u32,
                    ScalarValue::Int16(x) => i32::from(*x) as u32,
                    ScalarValue::Int32(x) | ScalarValue::Date32(x) => *x as u32,
                    ScalarValue::UInt8(x) => u32::from(*x),
                    ScalarValue::UInt16(x) => u32::from(*x),
                    ScalarValue::UInt32(x) => *x,
                    ScalarValue::Float32(x) => canonical_f32_bits(*x),
                    _ => unreachable!("unexpected scalar for 32-bit COUNT(DISTINCT)"),
                };
                if set.insert(gid, key) {
                    counts[g] += 1;
                }
            }
            (Self::U64 { counts, set }, v) => {
                let key = match v {
                    ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => *x as u64,
                    ScalarValue::UInt64(x) => *x,
                    ScalarValue::Float64(x) => canonical_f64_bits(*x),
                    _ => unreachable!("unexpected scalar for 64-bit COUNT(DISTINCT)"),
                };
                if set.insert(gid, key) {
                    counts[g] += 1;
                }
            }
            (Self::U128 { counts, set }, ScalarValue::Decimal128(x, ..)) => {
                if set.insert(gid, *x) {
                    counts[g] += 1;
                }
            }
            (Self::Bytes { counts, set }, v) => {
                let bytes = match v {
                    ScalarValue::Utf8(s) => s.as_bytes(),
                    ScalarValue::Binary(b) => b.as_slice(),
                    ScalarValue::Variant(vv) => vv.as_bytes(),
                    _ => unreachable!("unexpected scalar for bytes COUNT(DISTINCT)"),
                };
                if set.insert_bytes(gid, bytes) {
                    counts[g] += 1;
                }
            }
            _ => unreachable!(),
        }
    }

    pub fn update(&mut self, v: &FlatVector, rows: impl Iterator<Item = (usize, usize)>) {
        let valid = v.nulls();
        let rows = rows.filter(|(_, r)| valid.is_none_or(|b| b.is_set(*r)));
        match (self, v) {
            (Self::Null, _) => {}
            (Self::Bool(s), FlatVector::Boolean { values, .. }) => {
                for (g, r) in rows {
                    s[g] |= 1 << u8::from(values.is_set(r));
                }
            }
            (Self::U32 { counts, set }, v) => match v {
                FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, s[r] as u32) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::UInt32 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, s[r]) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::Int16 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, i32::from(s[r]) as u32) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::UInt16 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, u32::from(s[r])) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::Int8 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, i32::from(s[r]) as u32) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::UInt8 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, u32::from(s[r])) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::Float32 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, canonical_f32_bits(s[r])) {
                            counts[g] += 1;
                        }
                    }
                }
                _ => unreachable!(),
            },
            (Self::U64 { counts, set }, v) => match v {
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, s[r] as u64) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::UInt64 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, s[r]) {
                            counts[g] += 1;
                        }
                    }
                }
                FlatVector::Float64 { values, .. } => {
                    let s = values.as_slice();
                    for (g, r) in rows {
                        if set.insert(g as u32, canonical_f64_bits(s[r])) {
                            counts[g] += 1;
                        }
                    }
                }
                _ => unreachable!(),
            },
            (Self::U128 { counts, set }, FlatVector::Decimal128 { values, .. }) => {
                let s = values.as_slice();
                for (g, r) in rows {
                    if set.insert(g as u32, s[r]) {
                        counts[g] += 1;
                    }
                }
            }
            (Self::Bytes { counts, set }, FlatVector::Utf8 { views, buffers, .. }) => {
                let vs = views.as_slice();
                if set.group_index.get().is_some() {
                    let _ = set.group_index.take();
                }
                for (g, r) in rows {
                    if set.insert_non_variant_unchecked_index(g as u32, vs[r].as_bytes(buffers)) {
                        counts[g] += 1;
                    }
                }
            }
            (Self::Bytes { counts, set }, FlatVector::Binary { views, buffers, .. }) => {
                let vs = views.as_slice();
                if set.group_index.get().is_some() {
                    let _ = set.group_index.take();
                }
                for (g, r) in rows {
                    if set.insert_non_variant_unchecked_index(g as u32, vs[r].0.as_bytes(buffers)) {
                        counts[g] += 1;
                    }
                }
            }
            (Self::Bytes { counts, set }, FlatVector::Variant { slices, arena, .. }) => {
                let arena_s = arena.as_slice();
                let sl = slices.as_slice();
                for (g, r) in rows {
                    if set.insert_bytes(g as u32, sl[r].as_bytes(arena_s)) {
                        counts[g] += 1;
                    }
                }
            }
            _ => unreachable!(),
        }
    }

    pub fn emit(&self, start: usize, end: usize) -> Vector {
        let mut v = MutableBuffer::with_capacity(end - start);
        match self {
            Self::Null => {
                for _ in start..end {
                    v.push(0i64);
                }
            }
            Self::Bool(s) => {
                for &bits in &s[start..end] {
                    v.push(i64::from(bits.count_ones()));
                }
            }
            Self::U32 { counts, .. }
            | Self::U64 { counts, .. }
            | Self::U128 { counts, .. }
            | Self::Bytes { counts, .. } => {
                for &c in &counts[start..end] {
                    v.push(c as i64);
                }
            }
        }
        Vector::Flat(FlatVector::Int64 {
            values: v.freeze(),
            nulls: None,
        })
    }

    pub fn approx_memory_bytes(&self) -> usize {
        match self {
            Self::Null => 0,
            Self::Bool(v) => v.capacity(),
            Self::U32 { counts, set } => counts
                .capacity()
                .saturating_mul(size_of::<u64>())
                .saturating_add(set.bytes()),
            Self::U64 { counts, set } => counts
                .capacity()
                .saturating_mul(size_of::<u64>())
                .saturating_add(set.bytes()),
            Self::U128 { counts, set } => counts
                .capacity()
                .saturating_mul(size_of::<u64>())
                .saturating_add(set.bytes()),
            Self::Bytes { counts, set } => counts
                .capacity()
                .saturating_mul(size_of::<u64>())
                .saturating_add(set.bytes()),
        }
    }
}

// ============================================================================
// SUM(DISTINCT) Accumulator Column
// ============================================================================
