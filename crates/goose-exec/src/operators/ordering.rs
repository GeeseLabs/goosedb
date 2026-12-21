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

use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::error::ExecError;
use crate::pool::MorselThreadPool;

pub fn concat_batches(
    schema: Arc<Schema>,
    batches: &[RowVector],
    drivers: usize,
) -> exn::Result<RowVector, ExecError> {
    let rows = batches.iter().map(RowVector::active_rows).sum::<usize>();
    if rows < 16_384 || batches.len() <= 1 || drivers <= 1 {
        return RowVector::concat(schema, batches).map_err(ExecError::from_vector);
    }
    let pool = MorselThreadPool::global();
    let compact = pool.map(batches.len(), drivers, |i| batches[i].compact());
    let cols = pool
        .map(schema.len(), drivers, |i| {
            let parts = compact
                .iter()
                .filter(|b| b.num_rows > 0)
                .map(|b| &b.columns[i])
                .collect::<Vec<_>>();
            Vector::concat(&schema.field(i).data_type, &parts).map_err(ExecError::from_vector)
        })
        .into_iter()
        .collect::<Result<_, _>>()?;
    RowVector::new_with_rows(schema, cols, rows).map_err(ExecError::from_vector)
}

/// Sort row indices using the supplied total order. Parallel runs and merge
/// stripes use one scratch index per row; a single run sorts in place.
pub fn sort_row_indices<T: Copy + Send + Sync>(
    rows: &mut [T],
    drivers: usize,
    cmp: impl Fn(&T, &T) -> Ordering + Sync,
) {
    let n = rows.len();
    let drivers = MorselThreadPool::effective_workers(n, 32, drivers);
    if drivers <= 1 {
        rows.sort_unstable_by(cmp);
        return;
    }
    let pool = MorselThreadPool::global();
    let chunk = n.div_ceil(drivers).max(4096);
    let runs = rows
        .chunks_mut(chunk)
        .map(parking_lot::Mutex::new)
        .collect::<Vec<_>>();
    pool.scope(runs.len(), &|i| runs[i].lock().sort_unstable_by(&cmp));
    drop(runs);
    let mut spare = vec![rows[0]; n];
    let (mut src, mut dst) = (rows, spare.as_mut_slice());
    let mut width = chunk;
    let mut in_scratch = false;
    while width < n {
        // Each stripe locates its starting rank in a pair of sorted runs.
        // Even the final two runs merge using all available drivers.
        let stripes = dst
            .chunks_mut(chunk)
            .map(parking_lot::Mutex::new)
            .collect::<Vec<_>>();
        pool.scope(stripes.len(), &|i| {
            let start = i * chunk;
            let lo = start / (2 * width) * (2 * width);
            let mid = (lo + width).min(n);
            let hi = (mid + width).min(n);
            let (left, right) = (&src[lo..mid], &src[mid..hi]);
            let rank = start - lo;
            let (mut low, mut high) = (rank.saturating_sub(right.len()), rank.min(left.len()));
            while low < high {
                let a = (low + high) / 2;
                let b = rank - a;
                if b > 0 && cmp(&left[a], &right[b - 1]).is_lt() {
                    low = a + 1;
                } else {
                    high = a;
                }
            }
            let (mut a, mut b) = (low, rank - low);
            for dest in stripes[i].lock().iter_mut() {
                if b == right.len() || (a < left.len() && cmp(&left[a], &right[b]).is_le()) {
                    *dest = left[a];
                    a += 1;
                } else {
                    *dest = right[b];
                    b += 1;
                }
            }
        });
        std::mem::swap(&mut src, &mut dst);
        in_scratch = !in_scratch;
        width *= 2;
    }
    if in_scratch {
        dst.copy_from_slice(src);
    }
}

/// Canonical SQL float total ordering: `-0.0 == +0.0`, all `NaN`s compare equal and sort
/// greater than `+inf`.
#[inline]
pub fn sql_cmp_f64(a: f64, b: f64) -> Ordering {
    goose_ir::types::OrderedF64(a).cmp(&goose_ir::types::OrderedF64(b))
}

/// Canonical SQL `f32` total ordering: `-0.0 == +0.0`, all `NaN`s compare equal and sort
/// greater than `+inf`.
#[inline]
pub fn sql_cmp_f32(a: f32, b: f32) -> Ordering {
    goose_ir::types::OrderedF32(a).cmp(&goose_ir::types::OrderedF32(b))
}

/// Order-preserving big-endian `u32` encoding of `f32` matching [`sql_cmp_f32`]:
/// `-inf < negative < -0.0 == +0.0 < positive < +inf < NaN`.
#[inline]
pub fn encode_f32_ord(v: f32) -> u32 {
    let bits = goose_ir::types::canonical_f32_bits(v);
    if (bits >> 31) != 0 {
        !bits
    } else {
        bits ^ (1u32 << 31)
    }
}

/// Order-preserving big-endian `u64` encoding of `f64` matching [`sql_cmp_f64`]:
/// `-inf < negative < -0.0 == +0.0 < positive < +inf < NaN`.
#[inline]
pub fn encode_f64_ord(v: f64) -> u64 {
    let bits = goose_ir::types::canonical_f64_bits(v);
    if (bits >> 63) != 0 {
        !bits
    } else {
        bits ^ (1u64 << 63)
    }
}

// Resolve the physical type once per key. Use the canonical SQL float contract:
// signed zeros are peers, and all NaNs compare equal and greater than +inf.
pub type Compare<'a> = Box<dyn Fn(usize, usize) -> Ordering + Sync + Send + 'a>;

pub(super) fn column_comparator(v: &FlatVector, asc: bool, nulls_first: bool) -> Compare<'_> {
    use FlatVector::*;
    macro_rules! wrap {
        ($cmp:expr) => {{
            let compare = $cmp;
            let validity = v.nulls();
            Box::new(move |a, b| {
                if let Some(valid) = validity {
                    match (valid.is_set(a), valid.is_set(b)) {
                        (false, false) => return Ordering::Equal,
                        (false, true) => {
                            return if nulls_first {
                                Ordering::Less
                            } else {
                                Ordering::Greater
                            };
                        }
                        (true, false) => {
                            return if nulls_first {
                                Ordering::Greater
                            } else {
                                Ordering::Less
                            };
                        }
                        _ => {}
                    }
                }
                let order: Ordering = compare(a, b);
                if asc { order } else { order.reverse() }
            })
        }};
    }
    match v {
        Int8 { values, .. } => wrap!(|a: usize, b: usize| values[a].cmp(&values[b])),
        Int16 { values, .. } => wrap!(|a: usize, b: usize| values[a].cmp(&values[b])),
        UInt8 { values, .. } => wrap!(|a: usize, b: usize| values[a].cmp(&values[b])),
        UInt16 { values, .. } => wrap!(|a: usize, b: usize| values[a].cmp(&values[b])),
        UInt32 { values, .. } => wrap!(|a: usize, b: usize| values[a].cmp(&values[b])),
        UInt64 { values, .. } => wrap!(|a: usize, b: usize| values[a].cmp(&values[b])),
        Int32 { values, .. } | Date32 { values, .. } => {
            wrap!(|a: usize, b: usize| values[a].cmp(&values[b]))
        }
        Int64 { values, .. } | TimestampMicros { values, .. } => {
            wrap!(|a: usize, b: usize| values[a].cmp(&values[b]))
        }
        Decimal128 { values, .. } => wrap!(|a: usize, b: usize| values[a].cmp(&values[b])),
        Float64 { values, .. } => wrap!(|a: usize, b: usize| sql_cmp_f64(values[a], values[b])),
        Float32 { values, .. } => wrap!(|a: usize, b: usize| sql_cmp_f32(values[a], values[b])),
        Boolean { values, .. } => wrap!(|a, b| values.is_set(a).cmp(&values.is_set(b))),
        Utf8 { views, buffers, .. } => {
            wrap!(|a: usize, b: usize| views[a].as_bytes(buffers).cmp(views[b].as_bytes(buffers)))
        }
        Binary { views, buffers, .. } => {
            wrap!(|a: usize, b: usize| views[a].0.cmp_view(&views[b].0, buffers, buffers))
        }
        Variant { slices, arena, .. } => {
            let arena_s = arena.as_slice();
            wrap!(|a: usize, b: usize| slices[a]
                .as_variant(arena_s)
                .cmp(&slices[b].as_variant(arena_s)))
        }
    }
}

pub fn comparator<'a>(keys: &'a [FlatVector], specs: &[SortExpr]) -> Compare<'a> {
    let mut columns = keys
        .iter()
        .zip(specs)
        .map(|(v, s)| column_comparator(v, s.asc, s.nulls_first));
    match keys.len() {
        0 => Box::new(|_, _| Ordering::Equal),
        1 => columns.next().unwrap(),
        2 => {
            let a = columns.next().unwrap();
            let b = columns.next().unwrap();
            Box::new(move |i, j| a(i, j).then_with(|| b(i, j)))
        }
        _ => {
            let columns: Vec<_> = columns.collect();
            Box::new(move |i, j| {
                columns
                    .iter()
                    .map(|c| c(i, j))
                    .find(|o| !o.is_eq())
                    .unwrap_or(Ordering::Equal)
            })
        }
    }
}
