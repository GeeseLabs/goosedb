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

use std::cmp::Ordering;
use std::sync::Arc;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::SortExpr;
use goose_ir::VariantBuilder;
use goose_ir::VariantBuilderExt;
use goose_ir::hash::TableMap;
use goose_ir::types::canonical_f64_bits;

use super::extended::value_bytes;
use crate::distributed::protocol::BufReader;
use crate::distributed::protocol::BufWriter;
use crate::distributed::protocol::decode_scalar;
use crate::distributed::protocol::encode_scalar;
use crate::error::ExecError;
use crate::operators::sort::compare_scalars_with_sort;

// Find the first cumulative fraction at least as large as the requested quantile.
// Multiplication followed by ceil can round an exact CDF boundary into the next row.
pub fn discrete_index(count: usize, quantile: f64) -> usize {
    debug_assert!(count > 0 && (0.0..=1.0).contains(&quantile));
    let mut low = 0;
    let mut high = count - 1;
    while low < high {
        let mid = low + (high - low) / 2;
        if ((mid + 1) as f64 / count as f64) < quantile {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    low
}

#[inline]
fn cmp_f64_ordered(a: f64, b: f64, asc: bool) -> Ordering {
    let base = match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => a.partial_cmp(&b).unwrap_or(Ordering::Equal),
    };
    let ordered = if asc { base } else { base.reverse() };
    ordered.then_with(|| a.total_cmp(&b))
}

#[inline]
fn compare_canonical_tie(a: &ScalarValue, b: &ScalarValue) -> Ordering {
    a.cmp(b).then_with(|| match (a, b) {
        (ScalarValue::Variant(a), ScalarValue::Variant(b)) => a.as_bytes().cmp(b.as_bytes()),
        (ScalarValue::Decimal128(a, p, s), ScalarValue::Decimal128(b, q, t)) => {
            (p, s, a).cmp(&(q, t, b))
        }
        (ScalarValue::Float64(a), ScalarValue::Float64(b)) => a.total_cmp(b),
        (ScalarValue::Float32(a), ScalarValue::Float32(b)) => a.total_cmp(b),
        _ => Ordering::Equal,
    })
}

#[inline]
fn add_f64_count(map: &mut TableMap<u64, (f64, u64)>, value: f64, count: u64) {
    let bits = canonical_f64_bits(value);
    map.entry(bits)
        .and_modify(|(rep, c)| {
            if value.total_cmp(rep).is_lt() {
                *rep = value;
            }
            *c += count;
        })
        .or_insert((value, count));
}

#[inline]
fn add_str_count(map: &mut TableMap<String, u64>, str_bytes: &mut usize, value: &str, count: u64) {
    if let Some(c) = map.get_mut(value) {
        *c += count;
    } else {
        let owned = value.to_owned();
        *str_bytes = str_bytes.saturating_add(owned.capacity());
        map.insert(owned, count);
    }
}

fn pick_mode<T: Copy>(
    iter: impl Iterator<Item = (T, u64)>,
    better_tie: impl Fn(T, T) -> bool,
) -> Option<T> {
    let mut best: Option<(T, u64)> = None;
    for (v, c) in iter {
        if best.is_none_or(|(bv, bc)| c > bc || (c == bc && better_tie(v, bv))) {
            best = Some((v, c));
        }
    }
    best.map(|(v, _)| v)
}

fn pick_quantile<T: Copy>(
    values: &[T],
    quantile: f64,
    cmp: impl Fn(&T, &T) -> Ordering,
) -> Option<T> {
    if values.is_empty() {
        return None;
    }
    let mut copy = values.to_vec();
    let idx = discrete_index(copy.len(), quantile);
    let (_, picked, _) = copy.select_nth_unstable_by(idx, cmp);
    Some(*picked)
}

#[inline]
fn map_alloc<K, V>(map: &TableMap<K, V>) -> usize {
    map.capacity().saturating_mul(size_of::<(K, V)>() + 1)
}

#[inline]
fn compare_ordered_scalar(a: &ScalarValue, b: &ScalarValue, sort: &SortExpr) -> Ordering {
    compare_scalars_with_sort(a, b, sort).then_with(|| compare_canonical_tie(a, b))
}

/// Frequency-map accumulator for `MODE() WITHIN GROUP (ORDER BY expr)` storing O(distinct)
/// entries instead of materializing and sorting all input rows.
#[derive(Clone, Debug)]
enum ModeCounts {
    Int64(TableMap<i64, u64>),
    Int32(TableMap<i32, u64>),
    /// Keyed by `canonical_f64_bits(v)` so `-0.0` and `+0.0` (and canonical NaNs) share a bucket,
    /// retaining the canonical tie-break representative (`min` by `total_cmp`).
    Float64(TableMap<u64, (f64, u64)>),
    Utf8 {
        map: TableMap<String, u64>,
        str_bytes: usize,
    },
    Generic {
        map: TableMap<ScalarValue, (ScalarValue, u64)>,
        heap_bytes: usize,
    },
}

#[derive(Clone, Debug)]
pub struct ModeState {
    sort: SortExpr,
    counts: ModeCounts,
}

impl ModeState {
    pub fn new(input_type: &DataType, sort: SortExpr) -> Self {
        let counts = match input_type {
            DataType::Int64 => ModeCounts::Int64(TableMap::default()),
            DataType::Int32 => ModeCounts::Int32(TableMap::default()),
            DataType::Float64 => ModeCounts::Float64(TableMap::default()),
            DataType::Utf8 => ModeCounts::Utf8 {
                map: TableMap::default(),
                str_bytes: 0,
            },
            _ => ModeCounts::Generic {
                map: TableMap::default(),
                heap_bytes: 0,
            },
        };
        Self { sort, counts }
    }

    pub fn allocated(&self) -> usize {
        match &self.counts {
            ModeCounts::Int64(m) => map_alloc(m),
            ModeCounts::Int32(m) => map_alloc(m),
            ModeCounts::Float64(m) => map_alloc(m),
            ModeCounts::Utf8 { map, str_bytes } => map_alloc(map).saturating_add(*str_bytes),
            ModeCounts::Generic { map, heap_bytes } => map_alloc(map).saturating_add(*heap_bytes),
        }
    }

    #[inline]
    pub fn add_i64(&mut self, value: i64, count: u64) {
        if let ModeCounts::Int64(map) = &mut self.counts {
            *map.entry(value).or_insert(0) += count;
        } else {
            self.add_scalar_count(ScalarValue::Int64(value), count);
        }
    }

    #[inline]
    pub(super) fn add_i32(&mut self, value: i32, count: u64) {
        if let ModeCounts::Int32(map) = &mut self.counts {
            *map.entry(value).or_insert(0) += count;
        } else {
            self.add_scalar_count(ScalarValue::Int32(value), count);
        }
    }

    #[inline]
    pub fn add_f64(&mut self, value: f64, count: u64) {
        if let ModeCounts::Float64(map) = &mut self.counts {
            add_f64_count(map, value, count);
        } else {
            self.add_scalar_count(ScalarValue::Float64(value), count);
        }
    }

    #[inline]
    pub fn add_str(&mut self, value: &str, count: u64) {
        if let ModeCounts::Utf8 { map, str_bytes } = &mut self.counts {
            add_str_count(map, str_bytes, value, count);
        } else {
            self.add_scalar_count(ScalarValue::Utf8(value.to_owned()), count);
        }
    }

    pub fn add_scalar(&mut self, value: ScalarValue) {
        if value.is_null() {
            return;
        }
        self.add_scalar_count(value, 1);
    }

    fn add_scalar_count(&mut self, value: ScalarValue, count: u64) {
        if value.is_null() || count == 0 {
            return;
        }
        match (&mut self.counts, value) {
            (ModeCounts::Int64(map), ScalarValue::Int64(v)) => {
                *map.entry(v).or_insert(0) += count;
            }
            (ModeCounts::Int32(map), ScalarValue::Int32(v)) => {
                *map.entry(v).or_insert(0) += count;
            }
            (ModeCounts::Float64(map), ScalarValue::Float64(v)) => {
                add_f64_count(map, v, count);
            }
            (ModeCounts::Utf8 { map, str_bytes }, ScalarValue::Utf8(s)) => {
                if let Some(c) = map.get_mut(s.as_str()) {
                    *c += count;
                } else {
                    *str_bytes = str_bytes.saturating_add(s.capacity());
                    map.insert(s, count);
                }
            }
            (ModeCounts::Generic { map, heap_bytes }, v) => {
                if let Some((rep, c)) = map.get_mut(&v) {
                    if compare_canonical_tie(&v, rep).is_lt() {
                        *heap_bytes = heap_bytes
                            .saturating_sub(value_bytes(rep))
                            .saturating_add(value_bytes(&v));
                        *rep = v;
                    }
                    *c += count;
                } else {
                    let bytes = value_bytes(&v).saturating_mul(2);
                    *heap_bytes = heap_bytes.saturating_add(bytes);
                    map.insert(v.clone(), (v, count));
                }
            }
            (_, v) => {
                // Unexpected runtime type mismatch against spec input_type: promote to Generic.
                let mut generic = Self {
                    sort: self.sort.clone(),
                    counts: ModeCounts::Generic {
                        map: TableMap::default(),
                        heap_bytes: 0,
                    },
                };
                generic.merge(self);
                generic.add_scalar_count(v, count);
                *self = generic;
            }
        }
    }

    fn for_each_scalar_count(&self, mut f: impl FnMut(ScalarValue, u64)) {
        match &self.counts {
            ModeCounts::Int64(src) => src.iter().for_each(|(&k, &c)| f(ScalarValue::Int64(k), c)),
            ModeCounts::Int32(src) => src.iter().for_each(|(&k, &c)| f(ScalarValue::Int32(k), c)),
            ModeCounts::Float64(src) => src
                .values()
                .for_each(|&(rep, c)| f(ScalarValue::Float64(rep), c)),
            ModeCounts::Utf8 { map, .. } => map
                .iter()
                .for_each(|(k, &c)| f(ScalarValue::Utf8(k.clone()), c)),
            ModeCounts::Generic { map, .. } => {
                map.values().for_each(|(rep, c)| f(rep.clone(), *c));
            }
        }
    }

    pub fn merge(&mut self, other: &Self) {
        match (&mut self.counts, &other.counts) {
            (ModeCounts::Int64(dst), ModeCounts::Int64(src)) => {
                for (&k, &c) in src {
                    *dst.entry(k).or_insert(0) += c;
                }
            }
            (ModeCounts::Int32(dst), ModeCounts::Int32(src)) => {
                for (&k, &c) in src {
                    *dst.entry(k).or_insert(0) += c;
                }
            }
            (ModeCounts::Float64(dst), ModeCounts::Float64(src)) => {
                for &(rep, c) in src.values() {
                    add_f64_count(dst, rep, c);
                }
            }
            (
                ModeCounts::Utf8 {
                    map: dst,
                    str_bytes,
                },
                ModeCounts::Utf8 { map: src, .. },
            ) => {
                for (k, &c) in src {
                    add_str_count(dst, str_bytes, k, c);
                }
            }
            _ => other.for_each_scalar_count(|v, c| self.add_scalar_count(v, c)),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut w = BufWriter::new();
        self.for_each_scalar_count(|v, c| {
            encode_scalar(&mut w, &v);
            w.u64(c);
        });
        w.buf
    }

    pub fn merge_encoded(&mut self, bytes: &[u8]) -> exn::Result<(), ExecError> {
        let mut r = BufReader::new(bytes);
        while r.remaining() != 0 {
            let val = decode_scalar(&mut r).map_err(ExecError::from_distributed)?;
            let count = r.u64().map_err(ExecError::from_distributed)?;
            self.add_scalar_count(val, count);
        }
        Ok(())
    }

    pub fn finish(&self, ty: &DataType) -> ScalarValue {
        let asc = self.sort.asc;
        let better_ord = |a: i64, b: i64| if asc { a < b } else { a > b };
        match &self.counts {
            ModeCounts::Int64(m) => pick_mode(m.iter().map(|(&v, &c)| (v, c)), better_ord)
                .map_or_else(|| ScalarValue::Null(ty.clone()), ScalarValue::Int64),
            ModeCounts::Int32(m) => pick_mode(m.iter().map(|(&v, &c)| (v, c)), |a, b| {
                if asc { a < b } else { a > b }
            })
            .map_or_else(|| ScalarValue::Null(ty.clone()), ScalarValue::Int32),
            ModeCounts::Float64(m) => pick_mode(m.values().copied(), |a, b| {
                cmp_f64_ordered(a, b, asc).is_lt()
            })
            .map_or_else(|| ScalarValue::Null(ty.clone()), ScalarValue::Float64),
            ModeCounts::Utf8 { map, .. } => {
                pick_mode(map.iter().map(|(v, &c)| (v.as_str(), c)), |a, b| {
                    if asc { a < b } else { a > b }
                })
                .map_or_else(
                    || ScalarValue::Null(ty.clone()),
                    |v| ScalarValue::Utf8(v.to_owned()),
                )
            }
            ModeCounts::Generic { map, .. } => {
                pick_mode(map.values().map(|(v, c)| (v, *c)), |a, b| {
                    compare_ordered_scalar(a, b, &self.sort).is_lt()
                })
                .map_or_else(|| ScalarValue::Null(ty.clone()), Clone::clone)
            }
        }
    }
}

/// Unboxed single-key accumulator for `PERCENTILE_DISC(q) WITHIN GROUP (ORDER BY expr)` using
/// O(N) `select_nth_unstable` instead of O(N log N) boxed `ScalarValue` sorting.
#[derive(Clone, Debug)]
enum DiscValues {
    Int64(Vec<i64>),
    Int32(Vec<i32>),
    Float64(Vec<f64>),
    Generic {
        values: Vec<ScalarValue>,
        heap_bytes: usize,
    },
}

#[derive(Clone, Debug)]
pub struct PercentileDiscState {
    sort: SortExpr,
    quantile: Option<f64>,
    values: DiscValues,
}

impl PercentileDiscState {
    pub fn new(input_type: &DataType, sort: SortExpr, quantile: Option<f64>) -> Self {
        let values = match input_type {
            DataType::Int64 => DiscValues::Int64(Vec::new()),
            DataType::Int32 => DiscValues::Int32(Vec::new()),
            DataType::Float64 => DiscValues::Float64(Vec::new()),
            _ => DiscValues::Generic {
                values: Vec::new(),
                heap_bytes: 0,
            },
        };
        Self {
            sort,
            quantile,
            values,
        }
    }

    pub(super) fn has_quantile(&self) -> bool {
        self.quantile.is_some()
    }

    pub fn allocated(&self) -> usize {
        match &self.values {
            DiscValues::Int64(v) => v.capacity().saturating_mul(size_of::<i64>()),
            DiscValues::Int32(v) => v.capacity().saturating_mul(size_of::<i32>()),
            DiscValues::Float64(v) => v.capacity().saturating_mul(size_of::<f64>()),
            DiscValues::Generic { values, heap_bytes } => values
                .capacity()
                .saturating_mul(size_of::<ScalarValue>())
                .saturating_add(*heap_bytes),
        }
    }

    #[inline]
    pub fn add_i64(&mut self, value: i64) {
        if let DiscValues::Int64(v) = &mut self.values {
            v.push(value);
        } else {
            self.add_scalar(ScalarValue::Int64(value));
        }
    }

    #[inline]
    pub(super) fn add_i32(&mut self, value: i32) {
        if let DiscValues::Int32(v) = &mut self.values {
            v.push(value);
        } else {
            self.add_scalar(ScalarValue::Int32(value));
        }
    }

    #[inline]
    pub fn add_f64(&mut self, value: f64) {
        if let DiscValues::Float64(v) = &mut self.values {
            v.push(value);
        } else {
            self.add_scalar(ScalarValue::Float64(value));
        }
    }

    pub fn add_scalar(&mut self, value: ScalarValue) {
        if value.is_null() {
            return;
        }
        match (&mut self.values, value) {
            (DiscValues::Int64(v), ScalarValue::Int64(x)) => v.push(x),
            (DiscValues::Int32(v), ScalarValue::Int32(x)) => v.push(x),
            (DiscValues::Float64(v), ScalarValue::Float64(x)) => v.push(x),
            (DiscValues::Generic { values, heap_bytes }, x) => {
                *heap_bytes = heap_bytes.saturating_add(value_bytes(&x));
                values.push(x);
            }
            (_, x) => {
                let mut generic = Self {
                    sort: self.sort.clone(),
                    quantile: self.quantile,
                    values: DiscValues::Generic {
                        values: Vec::new(),
                        heap_bytes: 0,
                    },
                };
                generic.merge(self);
                generic.add_scalar(x);
                *self = generic;
            }
        }
    }

    fn for_each_scalar(&self, mut f: impl FnMut(ScalarValue)) {
        match &self.values {
            DiscValues::Int64(src) => src.iter().for_each(|&x| f(ScalarValue::Int64(x))),
            DiscValues::Int32(src) => src.iter().for_each(|&x| f(ScalarValue::Int32(x))),
            DiscValues::Float64(src) => src.iter().for_each(|&x| f(ScalarValue::Float64(x))),
            DiscValues::Generic { values, .. } => values.iter().for_each(|v| f(v.clone())),
        }
    }

    pub fn merge(&mut self, other: &Self) {
        match (&mut self.values, &other.values) {
            (DiscValues::Int64(dst), DiscValues::Int64(src)) => dst.extend_from_slice(src),
            (DiscValues::Int32(dst), DiscValues::Int32(src)) => dst.extend_from_slice(src),
            (DiscValues::Float64(dst), DiscValues::Float64(src)) => dst.extend_from_slice(src),
            (
                DiscValues::Generic {
                    values: dst,
                    heap_bytes,
                },
                DiscValues::Generic { values: src, .. },
            ) => {
                dst.reserve(src.len());
                for v in src {
                    *heap_bytes = heap_bytes.saturating_add(value_bytes(v));
                    dst.push(v.clone());
                }
            }
            _ => other.for_each_scalar(|v| self.add_scalar(v)),
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut w = BufWriter::new();
        self.for_each_scalar(|v| encode_scalar(&mut w, &v));
        w.buf
    }

    pub fn merge_encoded(&mut self, bytes: &[u8]) -> exn::Result<(), ExecError> {
        let mut r = BufReader::new(bytes);
        while r.remaining() != 0 {
            let val = decode_scalar(&mut r).map_err(ExecError::from_distributed)?;
            self.add_scalar(val);
        }
        Ok(())
    }

    pub fn finish(&self, ty: &DataType) -> ScalarValue {
        let Some(quantile) = self.quantile else {
            return ScalarValue::Null(ty.clone());
        };
        let asc = self.sort.asc;
        match &self.values {
            DiscValues::Int64(v) => {
                pick_quantile(v, quantile, |a, b| if asc { a.cmp(b) } else { b.cmp(a) })
                    .map_or_else(|| ScalarValue::Null(ty.clone()), ScalarValue::Int64)
            }
            DiscValues::Int32(v) => {
                pick_quantile(v, quantile, |a, b| if asc { a.cmp(b) } else { b.cmp(a) })
                    .map_or_else(|| ScalarValue::Null(ty.clone()), ScalarValue::Int32)
            }
            DiscValues::Float64(v) => {
                pick_quantile(v, quantile, |a, b| cmp_f64_ordered(*a, *b, asc))
                    .map_or_else(|| ScalarValue::Null(ty.clone()), ScalarValue::Float64)
            }
            DiscValues::Generic { values, .. } => {
                let refs: Vec<&ScalarValue> = values.iter().collect();
                pick_quantile(&refs, quantile, |a, b| {
                    compare_ordered_scalar(a, b, &self.sort)
                })
                .map_or_else(|| ScalarValue::Null(ty.clone()), Clone::clone)
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct Entry {
    value: ScalarValue,
    separator: Option<ScalarValue>,
    sequence: u64,
}

#[derive(Clone, Debug)]
pub struct OrderedCollection {
    order: Arc<[SortExpr]>,
    /// Contiguous flattened sort keys (`entries.len() * order.len()`) avoiding one heap `Vec` per
    /// row.
    keys: Vec<ScalarValue>,
    entries: Vec<Entry>,
    heap_bytes: usize,
    quantile: Option<f64>,
    ignore_nulls: bool,
    limit: Option<usize>,
}

impl OrderedCollection {
    pub fn new(
        order: Arc<[SortExpr]>,
        quantile: Option<f64>,
        ignore_nulls: bool,
        limit: Option<usize>,
    ) -> Self {
        Self {
            order,
            quantile,
            ignore_nulls,
            limit,
            keys: Vec::new(),
            entries: Vec::new(),
            heap_bytes: 0,
        }
    }

    pub fn ignore_nulls(&self) -> bool {
        self.ignore_nulls
    }

    pub fn allocated(&self) -> usize {
        self.entries
            .capacity()
            .saturating_mul(size_of::<Entry>())
            .saturating_add(
                self.keys
                    .capacity()
                    .saturating_mul(size_of::<ScalarValue>()),
            )
            .saturating_add(self.heap_bytes)
    }

    pub fn insert(&mut self, entry: Entry, keys: &[ScalarValue]) {
        debug_assert_eq!(keys.len(), self.order.len());
        let size = keys.iter().map(value_bytes).sum::<usize>()
            + value_bytes(&entry.value)
            + entry.separator.as_ref().map_or(0, value_bytes);
        self.heap_bytes = self.heap_bytes.saturating_add(size);
        self.keys.extend_from_slice(keys);
        self.entries.push(entry);
    }

    pub fn push(
        &mut self,
        value: ScalarValue,
        separator: Option<ScalarValue>,
        keys: Vec<ScalarValue>,
    ) {
        let entry = Entry {
            value,
            separator,
            sequence: self.entries.len() as u64,
        };
        let size = keys.iter().map(value_bytes).sum::<usize>()
            + value_bytes(&entry.value)
            + entry.separator.as_ref().map_or(0, value_bytes);
        self.heap_bytes = self.heap_bytes.saturating_add(size);
        self.keys.extend(keys);
        self.entries.push(entry);
    }

    pub fn merge(&mut self, other: &Self) {
        let stride = self.order.len();
        self.entries.reserve(other.entries.len());
        self.keys.reserve(other.keys.len());
        for (i, entry) in other.entries.iter().enumerate() {
            let kslice = &other.keys[i * stride..(i + 1) * stride];
            self.insert(entry.clone(), kslice);
        }
    }

    fn sorted_indices(&self) -> Vec<usize> {
        let stride = self.order.len();
        let mut sorted: Vec<usize> = (0..self.entries.len()).collect();
        sorted.sort_unstable_by(|&ai, &bi| {
            let ak = &self.keys[ai * stride..(ai + 1) * stride];
            let bk = &self.keys[bi * stride..(bi + 1) * stride];
            for ((left, right), sort) in ak.iter().zip(bk).zip(self.order.iter()) {
                let cmp = compare_scalars_with_sort(left, right, sort);
                if !cmp.is_eq() {
                    return cmp;
                }
            }
            let a = &self.entries[ai];
            let b = &self.entries[bi];
            // Equal SQL keys have unspecified relative order. Canonicalize observable ties
            // before using the local sequence so parallel merge order cannot change a result.
            compare_canonical_tie(&a.value, &b.value)
                .then_with(|| a.separator.cmp(&b.separator))
                .then(a.sequence.cmp(&b.sequence))
        });
        sorted
    }

    pub fn encode(&self) -> Vec<u8> {
        let stride = self.order.len();
        let mut w = BufWriter::new();
        let indices: Vec<usize> = if let Some(limit) = self.limit
            && self.entries.len() > limit
        {
            self.sorted_indices().into_iter().take(limit).collect()
        } else {
            (0..self.entries.len()).collect()
        };
        for i in indices {
            let e = &self.entries[i];
            w.u64(e.sequence);
            for k in &self.keys[i * stride..(i + 1) * stride] {
                encode_scalar(&mut w, k);
            }
            encode_scalar(&mut w, &e.value);
            w.bool(e.separator.is_some());
            if let Some(s) = &e.separator {
                encode_scalar(&mut w, s);
            }
        }
        w.buf
    }

    pub fn merge_encoded(&mut self, bytes: &[u8]) -> exn::Result<(), ExecError> {
        let mut r = BufReader::new(bytes);
        let mut key_buf = Vec::with_capacity(self.order.len());
        while r.remaining() != 0 {
            let sequence = r.u64().map_err(ExecError::from_distributed)?;
            key_buf.clear();
            for _ in 0..self.order.len() {
                key_buf.push(decode_scalar(&mut r).map_err(ExecError::from_distributed)?);
            }
            let value = decode_scalar(&mut r).map_err(ExecError::from_distributed)?;
            let separator = if r.bool().map_err(ExecError::from_distributed)? {
                Some(decode_scalar(&mut r).map_err(ExecError::from_distributed)?)
            } else {
                None
            };
            self.insert(
                Entry {
                    value,
                    separator,
                    sequence,
                },
                &key_buf,
            );
        }
        Ok(())
    }

    pub fn finish(&self, func: AggFunc, ty: &DataType) -> exn::Result<ScalarValue, ExecError> {
        if self.entries.is_empty() || (func == AggFunc::PercentileDisc && self.quantile.is_none()) {
            return Ok(ScalarValue::Null(ty.clone()));
        }
        let sorted = self.sorted_indices();
        if func == AggFunc::PercentileDisc {
            let quantile = self.quantile.expect("non-null discrete quantile");
            let idx = sorted[discrete_index(sorted.len(), quantile)];
            return Ok(self.entries[idx].value.clone());
        }
        if func == AggFunc::Mode {
            let mut best = &self.entries[sorted[0]];
            let mut best_count = 0;
            for group in sorted.chunk_by(|&a, &b| self.entries[a].value == self.entries[b].value) {
                if group.len() > best_count {
                    best = &self.entries[group[0]];
                    best_count = group.len();
                }
            }
            return Ok(best.value.clone());
        }
        if func == AggFunc::StringAgg {
            let mut joined = String::new();
            for (i, idx) in sorted.into_iter().enumerate() {
                let entry = &self.entries[idx];
                if i > 0 {
                    match &entry.separator {
                        Some(ScalarValue::Utf8(s)) => joined.push_str(s),
                        None => joined.push(','),
                        _ => {}
                    }
                }
                let ScalarValue::Utf8(s) = &entry.value else {
                    exn::bail!(ExecError::invalid_sql("Expected a string aggregate value"));
                };
                joined.push_str(s);
            }
            Ok(ScalarValue::Utf8(joined))
        } else {
            let mut arr = VariantBuilder::new();
            arr.begin_array();
            let take = self.limit.unwrap_or(usize::MAX);
            for idx in sorted.into_iter().take(take) {
                arr.add_scalar(&self.entries[idx].value)
                    .map_err(ExecError::from)?;
            }
            arr.end_array().map_err(ExecError::from)?;
            Ok(ScalarValue::Variant(arr.finish().map_err(ExecError::from)?))
        }
    }
}
