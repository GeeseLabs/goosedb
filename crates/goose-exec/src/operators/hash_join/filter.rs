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

use std::ops::Range;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::ScalarValue;
use goose_vector::BloomFilter;
use goose_vector::RuntimeFilter;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::runtime_filter::CompressedBitsetPlan;
use goose_vector::runtime_filter::ExactBitset;
use goose_vector::runtime_filter::RangeBlock;
use goose_vector::runtime_filter::probe_mask_for_hash;

use crate::MemoryPool;
use crate::MemoryReservation;
use crate::operators::hash_join::Arc;
use crate::operators::hash_join::Bitmap;
use crate::operators::hash_join::DataType;
use crate::operators::hash_join::FlatVector;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::JoinType;
use crate::operators::hash_join::lookup;
use crate::operators::hash_join::lookup::Lookup;
use crate::pool::MorselThreadPool;

pub enum IntKeySource<'a> {
    Flat(&'a FlatVector),
    Vector(&'a Vector),
}

pub struct IntKeyChunk<'a> {
    pub(crate) source: IntKeySource<'a>,
    pub(crate) sel: Option<&'a SelectivityVector>,
    pub(crate) range: Range<usize>,
}

impl<'a> IntKeyChunk<'a> {
    pub fn new(
        source: IntKeySource<'a>,
        sel: Option<&'a SelectivityVector>,
        range: Range<usize>,
    ) -> Self {
        Self { source, sel, range }
    }
}

#[inline]
fn visit_rows(
    sel: Option<&SelectivityVector>,
    range: Range<usize>,
    mut step: impl FnMut(usize) -> Option<bool>,
) -> Option<bool> {
    if let Some(s) = sel {
        for r in s.iter_selected() {
            if !step(r)? {
                return Some(false);
            }
        }
    } else {
        for r in range {
            if !step(r)? {
                return Some(false);
            }
        }
    }
    Some(true)
}

#[inline]
fn visit_int_flat(
    flat: &FlatVector,
    indices: Option<&[u32]>,
    outer_nulls: Option<&Bitmap>,
    sel: Option<&SelectivityVector>,
    range: Range<usize>,
    narrow: bool,
    mut f: impl FnMut(i64) -> bool,
) -> Option<bool> {
    macro_rules! scan {
        ($slice:expr, $nulls:expr, $conv:expr) => {{
            let nulls = $nulls.as_ref();
            visit_rows(sel, range, |row| {
                if outer_nulls.is_some_and(|bm| !bm.is_set(row)) {
                    return Some(true);
                }
                let i = indices.map_or(row, |ix| ix[row] as usize);
                if nulls.is_some_and(|bm| !bm.is_set(i)) {
                    return Some(true);
                }
                let v: i64 = $conv($slice[i])?;
                Some((narrow && i32::try_from(v).is_err()) || f(v))
            })
        }};
    }
    match flat {
        FlatVector::Int8 { values, nulls } => {
            scan!(values.as_slice(), nulls, |v| Some(i64::from(v)))
        }
        FlatVector::Int16 { values, nulls } => {
            scan!(values.as_slice(), nulls, |v| Some(i64::from(v)))
        }
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
            scan!(values.as_slice(), nulls, |v| Some(i64::from(v)))
        }
        FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
            scan!(values.as_slice(), nulls, Some)
        }
        FlatVector::UInt8 { values, nulls } => {
            scan!(values.as_slice(), nulls, |v| Some(i64::from(v)))
        }
        FlatVector::UInt16 { values, nulls } => {
            scan!(values.as_slice(), nulls, |v| Some(i64::from(v)))
        }
        FlatVector::UInt32 { values, nulls } => {
            scan!(values.as_slice(), nulls, |v| Some(i64::from(v)))
        }
        FlatVector::Decimal128 { values, nulls, .. } => {
            scan!(values.as_slice(), nulls, |v| i64::try_from(v).ok())
        }
        _ => None,
    }
}

fn scalar_as_int(value: &ScalarValue) -> Option<Option<i64>> {
    if value.is_null() {
        return Some(None);
    }
    let v = match value {
        ScalarValue::Int8(x) => i64::from(*x),
        ScalarValue::Int16(x) => i64::from(*x),
        ScalarValue::Int32(x) | ScalarValue::Date32(x) => i64::from(*x),
        ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => *x,
        ScalarValue::UInt8(x) => i64::from(*x),
        ScalarValue::UInt16(x) => i64::from(*x),
        ScalarValue::UInt32(x) => i64::from(*x),
        ScalarValue::Decimal128(x, ..) => i64::try_from(*x).ok()?,
        _ => return None,
    };
    Some(Some(v))
}

#[inline]
pub(crate) fn visit_int_chunk(
    chunk: &IntKeyChunk<'_>,
    narrow: bool,
    mut f: impl FnMut(i64) -> bool,
) -> Option<bool> {
    match chunk.source {
        IntKeySource::Flat(flat) | IntKeySource::Vector(Vector::Flat(flat)) => {
            visit_int_flat(flat, None, None, chunk.sel, chunk.range.clone(), narrow, f)
        }
        IntKeySource::Vector(Vector::Constant(c)) => {
            let Some(v) = scalar_as_int(c.value())? else {
                return Some(true);
            };
            if narrow && i32::try_from(v).is_err() {
                return Some(true);
            }
            let count = chunk
                .sel
                .map_or(chunk.range.len(), SelectivityVector::active_count);
            Some((0..count).all(|_| f(v)))
        }
        IntKeySource::Vector(Vector::Dictionary(dict)) => visit_int_flat(
            dict.values.as_ref(),
            Some(dict.indices.as_slice()),
            dict.nulls.as_ref(),
            chunk.sel,
            chunk.range.clone(),
            narrow,
            f,
        ),
    }
}

#[inline]
fn fill_exact_bitset_chunk(
    bits: &mut [u64],
    chunk: &IntKeyChunk<'_>,
    (lo, hi): (i64, i64),
    narrow: bool,
    unique: bool,
) -> bool {
    let span = hi.abs_diff(lo);
    visit_int_chunk(chunk, narrow, |v| {
        let off = (v as u64).wrapping_sub(lo as u64);
        if off > span {
            return false;
        }
        let word = &mut bits[(off >> 6) as usize];
        let bit = 1u64 << (off & 63);
        if unique && (*word & bit) != 0 {
            return false;
        }
        *word |= bit;
        true
    }) == Some(true)
}

pub fn fill_exact_bitset_chunks(
    chunks: &[IntKeyChunk<'_>],
    bounds: (i64, i64),
    narrow: bool,
    unique: bool,
    parallel: bool,
    local_merge: Option<(usize, Option<&Arc<MemoryPool>>)>,
) -> Option<Vec<u64>> {
    let (lo, hi) = bounds;
    let span = hi.abs_diff(lo);
    let words = (usize::try_from(span).ok()? + 1).div_ceil(64);
    if !parallel || chunks.len() <= 1 {
        let mut bits = vec![0u64; words];
        return chunks
            .iter()
            .all(|c| fill_exact_bitset_chunk(&mut bits, c, bounds, narrow, unique))
            .then_some(bits);
    }
    if !unique && let Some((budget, pool)) = local_merge {
        let scratch_bytes = words.saturating_mul(chunks.len()).saturating_mul(8);
        let mut scratch = MemoryReservation::new(pool.cloned(), "RuntimeFilterScratch");
        if scratch_bytes <= budget && scratch.try_grow(scratch_bytes).is_ok() {
            let locals = MorselThreadPool::global().map(chunks.len(), chunks.len(), |w| {
                let mut bits = vec![0u64; words];
                fill_exact_bitset_chunk(&mut bits, &chunks[w], bounds, narrow, false)
                    .then_some(bits)
            });
            let mut bits = vec![0u64; words];
            for local in locals {
                for (out, v) in bits.iter_mut().zip(local?) {
                    *out |= v;
                }
            }
            return Some(bits);
        }
    }
    // Initialize disjoint ranges before random atomic updates. Otherwise a
    // first read can map a shared zero page and the following write faults again.
    let workers = MorselThreadPool::global().num_workers().min(chunks.len());
    let mut bits = lookup::fill_chunks::<u64>(words, workers, |_, _| {});
    let atomics = AtomicU64::from_mut_slice(&mut bits);
    let failed = AtomicBool::new(false);
    MorselThreadPool::global().scope(chunks.len(), &|ci| {
        if failed.load(Ordering::Relaxed) {
            return;
        }
        let ok = visit_int_chunk(&chunks[ci], narrow, |v| {
            let off = (v as u64).wrapping_sub(lo as u64);
            if off > span {
                return false;
            }
            let bit = 1u64 << (off & 63);
            let slot = &atomics[(off >> 6) as usize];
            if !unique && (slot.load(Ordering::Relaxed) & bit) != 0 {
                return true;
            }
            let prev = slot.fetch_or(bit, Ordering::Relaxed);
            !unique || (prev & bit) == 0
        });
        if ok != Some(true) {
            failed.store(true, Ordering::Relaxed);
        }
    });
    (!failed.load(Ordering::Relaxed)).then_some(bits)
}

#[inline]
fn fill_word_masks(
    chunks: &[IntKeyChunk<'_>],
    narrow: bool,
    parallel: bool,
    len: usize,
    preinit_parallel: bool,
    map_key: impl Fn(i64) -> Option<(usize, u64)> + Sync,
) -> Option<Vec<u64>> {
    if !parallel || chunks.len() <= 1 {
        let mut words = vec![0u64; len];
        for chunk in chunks {
            let ok = visit_int_chunk(chunk, narrow, |v| {
                let Some((idx, mask)) = map_key(v) else {
                    return false;
                };
                words[idx] |= mask;
                true
            });
            if ok != Some(true) {
                return None;
            }
        }
        return Some(words);
    }
    let mut words = if preinit_parallel {
        let workers = MorselThreadPool::global().num_workers().min(chunks.len());
        lookup::fill_chunks::<u64>(len, workers, |_, _| {})
    } else {
        vec![0u64; len]
    };
    let atomics = AtomicU64::from_mut_slice(&mut words);
    let failed = AtomicBool::new(false);
    MorselThreadPool::global().scope(chunks.len(), &|ci| {
        if failed.load(Ordering::Relaxed) {
            return;
        }
        let ok = visit_int_chunk(&chunks[ci], narrow, |v| {
            let Some((idx, mask)) = map_key(v) else {
                return false;
            };
            let slot = &atomics[idx];
            if (slot.load(Ordering::Relaxed) & mask) != mask {
                slot.fetch_or(mask, Ordering::Relaxed);
            }
            true
        });
        if ok != Some(true) {
            failed.store(true, Ordering::Relaxed);
        }
    });
    (!failed.load(Ordering::Relaxed)).then_some(words)
}

pub fn fill_compressed_bitset_chunks(
    plan: CompressedBitsetPlan,
    chunks: &[IntKeyChunk<'_>],
    bounds: (i64, i64),
    narrow: bool,
    parallel: bool,
) -> Option<ExactBitset> {
    let (lo, hi) = bounds;
    let span = hi.abs_diff(lo);
    let logical_words = plan.logical_words();
    let present = fill_word_masks(chunks, narrow, parallel, plan.blocks(), true, |v| {
        let off = (v as u64).wrapping_sub(lo as u64);
        if off > span {
            return None;
        }
        let word = usize::try_from(off >> 6)
            .ok()
            .filter(|&w| w < logical_words)?;
        Some((word / 64, 1u64 << (word % 64)))
    })?;
    let dir = plan.seal_present(present)?;
    let words = fill_word_masks(chunks, narrow, parallel, dir.nonempty_words(), true, |v| {
        let off = (v as u64).wrapping_sub(lo as u64);
        if off > span {
            return None;
        }
        let rank = dir.word_rank(off)?;
        Some((rank, 1u64 << (off & 63)))
    })?;
    dir.finish(words)
}

pub fn fill_int_bloom_chunks(
    chunks: &[IntKeyChunk<'_>],
    bounds: (i64, i64),
    narrow: bool,
    expected_keys: usize,
    parallel: bool,
) -> Option<BloomFilter> {
    let (lo, hi) = bounds;
    let num_blocks = BloomFilter::block_count_for(expected_keys);
    if let Some(rb) = RangeBlock::try_new(lo, hi, num_blocks) {
        let words = fill_word_masks(chunks, narrow, parallel, num_blocks, false, |v| {
            let idx = rb.block_index(v)?;
            let mask = probe_mask_for_hash(goose_ir::hash::hash_u64(v as u64));
            Some((idx, mask))
        })?;
        if BloomFilter::range_blocks_healthy(&words) {
            return Some(BloomFilter::from_built_blocks(words, Some(rb)));
        }
    }
    let mask_idx = num_blocks - 1;
    let words = fill_word_masks(chunks, narrow, parallel, num_blocks, false, |v| {
        let h = goose_ir::hash::hash_u64(v as u64);
        Some(((h as usize) & mask_idx, probe_mask_for_hash(h)))
    })?;
    Some(BloomFilter::from_built_blocks(words, None))
}

/// A small exact set for low-cardinality columns promotes to 1024 HyperLogLog registers.
pub struct DistinctSketch {
    exact: [u64; 32],
    len: usize,
    registers: [u8; 1024],
}

impl Default for DistinctSketch {
    fn default() -> Self {
        Self::new()
    }
}

impl DistinctSketch {
    pub fn new() -> Self {
        Self {
            exact: [0; 32],
            len: 0,
            registers: [0; 1024],
        }
    }
    pub fn add(&mut self, hash: u64) {
        if self.len <= 32 {
            if self.exact[..self.len].contains(&hash) {
                return;
            }
            if self.len < 32 {
                self.exact[self.len] = hash;
                self.len += 1;
                return;
            }
            self.len += 1;
            for old in self.exact {
                self.update(old);
            }
        }
        self.update(hash);
    }
    pub fn update(&mut self, h: u64) {
        let register = &mut self.registers[h as usize & 1023];
        *register = (*register).max(((h >> 10).leading_zeros() - 10 + 1) as u8);
    }
    pub fn merge(&mut self, other: &Self) {
        if other.len <= 32 {
            for &h in &other.exact[..other.len] {
                self.add(h);
            }
            return;
        }
        if self.len <= 32 {
            for i in 0..self.len {
                self.update(self.exact[i]);
            }
            self.len = 33;
        }
        for (dst, &src) in self.registers.iter_mut().zip(&other.registers) {
            *dst = (*dst).max(src);
        }
    }
    pub fn count(&self) -> usize {
        if self.len <= 32 {
            return self.len;
        }
        let zeros = self.registers.iter().filter(|&&r| r == 0).count();
        let raw = 0.7205 * 1024.0 * 1024.0
            / self
                .registers
                .iter()
                .map(|&r| 2f64.powi(-i32::from(r)))
                .sum::<f64>();
        if raw < 2560. && zeros != 0 {
            (1024. * (1024. / zeros as f64).ln()).ceil() as usize
        } else {
            raw.ceil() as usize
        }
    }
}

pub fn sketch_int_domain(
    key: &FlatVector,
    narrow: bool,
    drivers: usize,
) -> Option<(i64, i64, usize)> {
    let len = key.len();
    let scan = |range: Range<usize>| {
        let mut sketch = DistinctSketch::new();
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        let slice = IntKeyChunk::new(IntKeySource::Flat(key), None, range);
        visit_int_chunk(&slice, narrow, |v| {
            lo = lo.min(v);
            hi = hi.max(v);
            sketch.add(goose_ir::hash::hash_u64(v as u64));
            true
        })?;
        Some((lo, hi, sketch))
    };
    let workers = MorselThreadPool::effective_workers(len, 8, drivers);
    if workers <= 1 {
        let (lo, hi, sketch) = scan(0..len)?;
        return Some((lo, hi, sketch.count()));
    }
    let chunk = len.div_ceil(workers);
    let parts = MorselThreadPool::global().map(workers, workers, |w| {
        let start = (w * chunk).min(len);
        scan(start..(start + chunk).min(len))
    });
    let mut sketch = DistinctSketch::new();
    let (mut lo, mut hi) = (i64::MAX, i64::MIN);
    for part in parts {
        let (p_lo, p_hi, p_sketch) = part?;
        lo = lo.min(p_lo);
        hi = hi.max(p_hi);
        sketch.merge(&p_sketch);
    }
    Some((lo, hi, sketch.count()))
}

pub fn sketch_utf8_domain<'a>(
    views: &'a [goose_vector::StringView],
    buffers: &'a [goose_vector::StringBuffer],
    nulls: Option<&goose_vector::Bitmap>,
    drivers: usize,
) -> (Option<&'a str>, Option<&'a str>, usize) {
    let len = views.len();
    let scan = |range: Range<usize>| {
        let mut sketch = DistinctSketch::new();
        let mut min = None::<&str>;
        let mut max = None::<&str>;
        let start = range.start;
        for (offset, view) in views[range].iter().enumerate() {
            if nulls.is_none_or(|b| b.is_set(start + offset)) {
                let v = view.as_str(buffers);
                sketch.add(goose_ir::hash::hash_bytes(v.as_bytes()));
                min = Some(min.map_or(v, |m| m.min(v)));
                max = Some(max.map_or(v, |m| m.max(v)));
            }
        }
        (min, max, sketch)
    };
    let workers = MorselThreadPool::effective_workers(len, 16, drivers);
    if workers <= 1 {
        let (min, max, sketch) = scan(0..len);
        return (min, max, sketch.count());
    }
    let chunk = len.div_ceil(workers);
    let parts = MorselThreadPool::global().map(workers, workers, |w| {
        let start = (w * chunk).min(len);
        scan(start..(start + chunk).min(len))
    });
    let mut sketch = DistinctSketch::new();
    let mut min = None::<&str>;
    let mut max = None::<&str>;
    for (p_min, p_max, p_sketch) in parts {
        if let Some(v) = p_min {
            min = Some(min.map_or(v, |m| m.min(v)));
        }
        if let Some(v) = p_max {
            max = Some(max.map_or(v, |m| m.max(v)));
        }
        sketch.merge(&p_sketch);
    }
    (min, max, sketch.count())
}

fn split_flat_chunks(key: &FlatVector, drivers: usize) -> (Vec<IntKeyChunk<'_>>, bool) {
    let len = key.len();
    let workers = MorselThreadPool::effective_workers(len, 8, drivers);
    let chunk = len.div_ceil(workers);
    let chunks = (0..workers)
        .map(|w| {
            let start = (w * chunk).min(len);
            IntKeyChunk::new(
                IntKeySource::Flat(key),
                None,
                start..(start + chunk).min(len),
            )
        })
        .collect();
    (chunks, workers > 1)
}

impl HashJoinTable {
    pub fn build_runtime_filter_at(
        &self,
        index: usize,
        name: &str,
        target: &DataType,
        sel: f64,
    ) -> Option<RuntimeFilter> {
        if !matches!(
            self.join_type,
            JoinType::Inner | JoinType::LeftSemi | JoinType::Right | JoinType::RightSemi
        ) {
            return None;
        }
        let Some(table) = &self.index else {
            return Some(RuntimeFilter::empty_for_type(name, target));
        };
        if table.is_null_safe_key(index) {
            return None;
        }
        if table.is_empty_storage() {
            return Some(RuntimeFilter::empty_for_type(name, target));
        }
        if index == 0
            && let Some((min, max, dt, words)) = table.int_bitset_rf()
        {
            let compatible = matches!(
                (dt, target),
                (
                    DataType::Int32 | DataType::Int64,
                    DataType::Int32 | DataType::Int64
                ) | (DataType::Date32, DataType::Date32)
                    | (DataType::TimestampMicros, DataType::TimestampMicros)
            );
            if !compatible {
                return None;
            }
            let narrow = matches!(target, DataType::Int32 | DataType::Date32);
            if narrow && (i32::try_from(min).is_err() || i32::try_from(max).is_err()) {
                return None;
            }
            return RuntimeFilter::from_int_domain(
                name,
                target,
                min,
                max,
                Some(Arc::clone(words).into()),
                sel,
            );
        }
        let key = table.keys.get(index)?;
        let mut reservation = self.rf_reservation.lock();
        let remaining = self.rf_memory_budget.saturating_sub(reservation.bytes());
        let remaining = self
            .rf_pool
            .as_ref()
            .map_or(remaining, |pool| remaining.min(pool.available_bytes()));
        let mut claim = |bytes: usize| bytes <= remaining && reservation.try_grow(bytes).is_ok();
        if let (
            DataType::Utf8,
            FlatVector::Utf8 {
                views,
                buffers,
                nulls,
                ..
            },
        ) = (target, key)
        {
            let strings = || {
                (0..views.len())
                    .filter(|&i| nulls.as_ref().is_none_or(|b| b.is_set(i)))
                    .map(|i| views[i].as_str(buffers))
            };
            let (min, max, distinct) =
                sketch_utf8_domain(views, buffers, nulls.as_ref(), self.drivers);
            if distinct == 0 {
                return Some(RuntimeFilter::empty(name));
            }
            let bytes = BloomFilter::estimated_bytes(distinct)
                .saturating_add(min?.len())
                .saturating_add(max?.len());
            return claim(bytes).then(|| {
                RuntimeFilter::from_str_keys_with_distinct(name, strings(), distinct)
                    .with_selectivity(sel)
            });
        }
        if matches!(target, DataType::Binary)
            || (target.is_integer() && !matches!(target, DataType::Int32 | DataType::Int64))
        {
            let filter = RuntimeFilter::from_key_vectors(name, target, std::slice::from_ref(key))?;
            return claim(filter.allocated_bytes()).then(|| filter.with_selectivity(sel));
        }
        let narrow = matches!(target, DataType::Int32 | DataType::Date32);
        match (&key.data_type(), target) {
            (DataType::Int32 | DataType::Int64, DataType::Int32 | DataType::Int64)
            | (DataType::Date32, DataType::Date32)
            | (DataType::TimestampMicros, DataType::TimestampMicros) => {}
            (DataType::Decimal(_, s), DataType::Decimal(_, t)) if s == t => {}
            _ => return None,
        }
        let direct = (!matches!(key, FlatVector::Decimal128 { .. }))
            .then(|| table.direct_domain())
            .flatten()
            .filter(|&(lo, hi, _)| {
                !narrow || (i32::try_from(lo).is_ok() && i32::try_from(hi).is_ok())
            });
        let (lo, hi, distinct) = if let Some(d) = direct {
            d
        } else {
            sketch_int_domain(key, narrow, self.drivers)?
        };
        if lo > hi {
            return Some(RuntimeFilter::empty_for_type(name, target));
        }
        let span = i128::from(hi) - i128::from(lo);
        let range = RuntimeFilter::from_int_domain(name, target, lo, hi, None, sel)?;
        let bloom_bytes = BloomFilter::estimated_bytes(distinct);
        // A large, nearly full bitmap on an unfiltered build makes the probe decode its
        // key for little pruning. Keep compact exact filters when the Bloom does not fit.
        let max_exact_bytes = if sel >= crate::operators::hash_join::RF_MAX_SELECTIVITY
            && bloom_bytes > remaining
            && distinct as i128 * 4 >= (span + 1) * 3
        {
            remaining.min(64 * 1024)
        } else {
            remaining
        };
        if goose_vector::exact_bitset_allowed_with_budget(span, distinct, max_exact_bytes) {
            let words = (usize::try_from(span).ok()? + 1).div_ceil(64);
            if claim(words * 8) {
                let (chunks, parallel) = split_flat_chunks(key, self.drivers);
                let bits = fill_exact_bitset_chunks(
                    &chunks,
                    (lo, hi),
                    narrow,
                    false,
                    parallel,
                    Some((remaining.saturating_sub(words * 8), self.rf_pool.as_ref())),
                )?;
                return RuntimeFilter::from_int_domain(
                    name,
                    target,
                    lo,
                    hi,
                    Some(bits.into()),
                    sel,
                );
            }
        }
        let value = |i: usize| {
            scalar_as_int(&key.get_scalar(i))
                .flatten()
                .filter(|&v| !narrow || i32::try_from(v).is_ok())
        };
        if let Some(plan) = CompressedBitsetPlan::new(span, key.len(), distinct, max_exact_bytes)
            .filter(|plan| {
                sel < crate::operators::hash_join::RF_MAX_SELECTIVITY && claim(plan.max_bytes())
            })
        {
            let reserved = plan.max_bytes();
            let (chunks, parallel) = split_flat_chunks(key, self.drivers);
            let Some(bits) =
                fill_compressed_bitset_chunks(plan, &chunks, (lo, hi), narrow, parallel)
            else {
                reservation.shrink(reserved);
                return Some(range);
            };
            reservation.shrink(reserved - bits.allocated_bytes());
            return RuntimeFilter::from_int_domain(name, target, lo, hi, Some(bits), sel);
        }
        // A selective build can still reject ~90%+ of probe rows down to ~6 bits per
        // distinct key. When the default Bloom exceeds `remaining`, step down to the largest
        // power-of-two block count within budget as long as >= 6 bits/key remain.
        let bloom_capacity = if bloom_bytes > remaining
            && sel < crate::operators::hash_join::RF_MAX_SELECTIVITY
        {
            let max_pow2_bytes = if remaining >= 8 {
                1usize << remaining.ilog2()
            } else {
                0
            };
            let max_blocks = max_pow2_bytes / 8;
            // BloomFilter::estimated_bytes(cap) allocates `(cap / 4).max(64).next_power_of_two() *
            // 8`. Keep at least 6 bits per distinct key so the false-positive rate stays <= ~10%.
            if max_blocks >= 64 && max_blocks.saturating_mul(64) >= distinct.saturating_mul(6) {
                max_blocks.saturating_mul(4).min(distinct)
            } else {
                distinct.div_ceil(2)
            }
        } else {
            distinct
        };
        let bloom_bytes = BloomFilter::estimated_bytes(bloom_capacity);
        if claim(bloom_bytes) {
            let bytes = if matches!(target, DataType::Int32 | DataType::Int64) {
                BloomFilter::metadata_key_bytes(key.len(), bloom_capacity)
            } else {
                BloomFilter::sparse_key_bytes(key.len())
            };
            let sparse_bytes = if bytes != 0 && bytes <= remaining - bloom_bytes && claim(bytes) {
                bytes
            } else {
                0
            };
            if sparse_bytes > 0 {
                range.with_integer_bloom_budget(
                    (0..key.len()).filter_map(value),
                    bloom_capacity,
                    sparse_bytes,
                )
            } else {
                let (chunks, parallel) = split_flat_chunks(key, self.drivers);
                match fill_int_bloom_chunks(&chunks, (lo, hi), narrow, bloom_capacity, parallel) {
                    Some(bloom) => range.with_bloom(bloom),
                    None => {
                        (sel < crate::operators::hash_join::RF_MAX_SELECTIVITY).then_some(range)
                    }
                }
            }
        } else {
            (sel < crate::operators::hash_join::RF_MAX_SELECTIVITY).then_some(range)
        }
    }
}

/// Minimum multi-column build rows before constructing a local composite-key Bloom filter.
/// Smaller builds already fit in L2 cache so probing the salted directory directly is faster.
pub(crate) const COMPOSITE_BLOOM_MIN_ROWS: usize = 1_024;
/// Upper bound on local composite-key Bloom filter memory (`8 MiB`) to keep it L3-resident.
const COMPOSITE_BLOOM_MAX_BYTES: usize = 8 * 1024 * 1024;
/// Orthogonal SplitMix64 seed separating Bloom block/mask bits from directory & radix bits.
const COMPOSITE_BLOOM_SEED: u64 = 0xd6e8_feb8_6659_fd93;
/// Number of probe rows evaluated before the adaptive low-selectivity bypass can trip.
pub const COMPOSITE_BLOOM_WARMUP_ROWS: u64 = 16_384;

/// Ceiling on packed 32-bit `probes_seen` counter (`2^30`, well above
/// `COMPOSITE_BLOOM_WARMUP_ROWS`) so the upper/lower 32-bit counters in `probes_packed` can never
/// carry across bit 32.
const COMPOSITE_BLOOM_COUNTER_CAP: u64 = 1u64 << 30;

/// Local multi-column composite-key split-block Bloom pre-filter attached to a
/// [`HashJoinTable`] for equijoins with `>= 2` keys.
///
/// Rejects non-matching composite probe keys in a single 64-bit word check before touching
/// the DRAM-resident hash directory, and automatically bypasses itself after warmup when
/// observed rejection rate falls below `25%` (`pass_rate > 75%`) so high-match joins pay
/// zero steady-state overhead.
pub struct CompositeBloomFilter {
    words: Vec<u64>,
    mask: usize,
    /// Packed `(probes_seen: u32 << 32) | (probes_passed: u32)` updated in a single atomic
    /// `fetch_add` so concurrent drivers can never observe `passed > seen`.
    probes_packed: AtomicU64,
    bypassed: AtomicBool,
}

impl CompositeBloomFilter {
    fn block_count_for(entries: usize, budget_bytes: usize) -> Option<usize> {
        let max_bytes = budget_bytes.min(COMPOSITE_BLOOM_MAX_BYTES);
        if max_bytes < 64 * size_of::<u64>() {
            return None;
        }
        // Target ~16 bits per entry (entries / 4 blocks of 64 bits -> < 0.5% FP rate),
        // stepping down to >= 6 bits/entry when bounded by budget.
        let ideal_blocks = (entries / 4).max(64).next_power_of_two();
        let max_blocks = (1usize << (max_bytes / size_of::<u64>()).ilog2()).max(64);
        let blocks = ideal_blocks.min(max_blocks);
        if blocks.saturating_mul(64) < entries.saturating_mul(6) {
            return None;
        }
        Some(blocks)
    }

    /// Builds a local composite-key Bloom filter directly from a multi-column salted
    /// [`Lookup`] table within `budget_bytes`, reserving its exact footprint in `reservation`.
    pub(crate) fn try_build_from_lookup(
        index: &Lookup,
        budget_bytes: usize,
        drivers: usize,
        reservation: &mut MemoryReservation,
    ) -> Option<Self> {
        let entries = index.composite_salted_entry_count();
        if entries < COMPOSITE_BLOOM_MIN_ROWS {
            return None;
        }
        let num_blocks = Self::block_count_for(entries, budget_bytes)?;
        let bytes = num_blocks.saturating_mul(size_of::<u64>());
        if bytes > budget_bytes || reservation.try_grow(bytes).is_err() {
            return None;
        }
        let mut words = vec![0u64; num_blocks];
        let mask = num_blocks - 1;
        if !index.fill_composite_bloom(&mut words, mask, COMPOSITE_BLOOM_SEED, drivers) {
            reservation.shrink(bytes);
            return None;
        }
        Some(Self {
            words,
            mask,
            probes_packed: AtomicU64::new(0),
            bypassed: AtomicBool::new(false),
        })
    }

    /// Returns `true` if `raw_hash` may exist in the build composite key set.
    #[inline(always)]
    pub fn might_contain_hash(&self, raw_hash: u64) -> bool {
        let mh = crate::primitives::hash::hash_mix64(raw_hash, COMPOSITE_BLOOM_SEED);
        let idx = (mh as usize) & self.mask;
        let bits = probe_mask_for_hash(mh.rotate_right(32));
        (self.words[idx] & bits) == bits
    }

    /// Returns `true` once the adaptive circuit-breaker has bypassed this Bloom filter due
    /// to low filtering benefit (`< 25%` rejection after warmup).
    #[inline(always)]
    pub fn is_bypassed(&self) -> bool {
        self.bypassed.load(Ordering::Relaxed)
    }

    /// Records batch-level probe statistics and trips the bypass circuit-breaker when
    /// observed pass rate exceeds `75%` after `COMPOSITE_BLOOM_WARMUP_ROWS`.
    #[inline]
    pub fn record_batch(&self, seen: u64, passed: u64) {
        if seen == 0 || self.is_bypassed() {
            return;
        }
        debug_assert!(passed <= seen);
        let cur = self.probes_packed.load(Ordering::Relaxed);
        if (cur >> 32) >= COMPOSITE_BLOOM_COUNTER_CAP {
            return;
        }
        let s = seen.min(u32::MAX as u64);
        let p = passed.min(s);
        let delta = (s << 32) | p;
        let prev = self.probes_packed.fetch_add(delta, Ordering::Relaxed);
        let total_seen = (prev >> 32) + s;
        let total_passed = (prev & 0xFFFF_FFFF) + p;
        if total_seen >= COMPOSITE_BLOOM_WARMUP_ROWS
            && total_passed.saturating_mul(4) > total_seen.saturating_mul(3)
        {
            self.bypassed.store(true, Ordering::Relaxed);
        }
    }

    /// Total probe rows evaluated against this Bloom filter before any bypass.
    #[cfg(feature = "test-utils")]
    pub fn probes_seen(&self) -> u64 {
        self.probes_packed.load(Ordering::Relaxed) >> 32
    }

    /// Total probe rows that passed this Bloom filter before any bypass.
    #[cfg(feature = "test-utils")]
    pub fn probes_passed(&self) -> u64 {
        self.probes_packed.load(Ordering::Relaxed) & 0xFFFF_FFFF
    }

    /// Heap bytes allocated by this Bloom filter's word array.
    #[cfg(feature = "test-utils")]
    pub fn allocated_bytes(&self) -> usize {
        self.words.len().saturating_mul(size_of::<u64>())
    }
}
