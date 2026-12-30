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

//! Batch update kernels for the typed accumulators, specialized for global
//! (ungrouped) and grouped input.

use goose_ir::AggFunc;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::Vector;

use crate::operators::hash_agg::slot::AggSpec;
use crate::operators::hash_agg::slot::TypedAccCol;
use crate::operators::hash_agg::slot::f64_gt_sql;
use crate::operators::hash_agg::slot::f64_lt_sql;

#[inline(always)]
fn for_each_global<S: Copy>(
    slice: &[S],
    nulls: Option<&Bitmap>,
    active_rows: &[usize],
    mut f: impl FnMut(S),
) {
    if active_rows.is_empty() {
        match nulls {
            None => {
                for &v in slice {
                    f(v);
                }
            }
            Some(n) => {
                for (r, &v) in slice.iter().enumerate() {
                    if n.is_set(r) {
                        f(v);
                    }
                }
            }
        }
    } else {
        match nulls {
            None => {
                for &r in active_rows {
                    f(slice[r]);
                }
            }
            Some(n) => {
                for &r in active_rows {
                    if n.is_set(r) {
                        f(slice[r]);
                    }
                }
            }
        }
    }
}

/// Sums a dense `i64` slice into `i128` using four independent accumulator
/// lanes so the widening adds pipeline instead of serializing through a single
/// 128-bit carry chain. Every partial sum of a batch of `i64` values fits in
/// `i128`, so plain wrapping addition is exact and matches the per-row order
/// only in the sense that all inputs are summed before the finalize overflow
/// check.
#[inline]
fn sum_i64_slice(s: &[i64]) -> i128 {
    let mut lanes = [0i128; 4];
    let (chunks, remainder) = s.as_chunks::<4>();
    for c in chunks {
        lanes[0] += i128::from(c[0]);
        lanes[1] += i128::from(c[1]);
        lanes[2] += i128::from(c[2]);
        lanes[3] += i128::from(c[3]);
    }
    let mut total = lanes[0] + lanes[1] + lanes[2] + lanes[3];
    for &v in remainder {
        total += i128::from(v);
    }
    total
}

/// At most u32::MAX signed 32-bit values fit in an i64 subtotal. Dense
/// slices can therefore use a vector widening reduction before merging into i128.
pub fn update_narrow_sum<T: Copy + Into<i32>>(
    sum: &mut i128,
    present: &mut u8,
    values: &[T],
    nulls: Option<&Bitmap>,
    rows: &[usize],
) {
    if rows.is_empty() && nulls.is_none() {
        for chunk in values.chunks(u32::MAX as usize) {
            let subtotal: i64 = chunk.iter().map(|&v| i64::from(v.into())).sum();
            *sum = sum.saturating_add(i128::from(subtotal));
            *present = 1;
        }
    } else {
        for_each_global(values, nulls, rows, |v| {
            *sum = sum.saturating_add(i128::from(v.into()));
            *present = 1;
        });
    }
}

#[inline(always)]
fn for_each_grouped<S: Copy>(
    slice: &[S],
    nulls: Option<&Bitmap>,
    gids: &[u32],
    active_rows: &[usize],
    mut f: impl FnMut(usize, S),
) {
    if active_rows.is_empty() {
        match nulls {
            None => {
                for (r, &g) in gids.iter().enumerate() {
                    f(g as usize, slice[r]);
                }
            }
            Some(n) => {
                for (r, &g) in gids.iter().enumerate() {
                    if n.is_set(r) {
                        f(g as usize, slice[r]);
                    }
                }
            }
        }
    } else {
        match nulls {
            None => {
                for (pos, &g) in gids.iter().enumerate() {
                    f(g as usize, slice[active_rows[pos]]);
                }
            }
            Some(n) => {
                for (pos, &g) in gids.iter().enumerate() {
                    let r = active_rows[pos];
                    if n.is_set(r) {
                        f(g as usize, slice[r]);
                    }
                }
            }
        }
    }
}

impl TypedAccCol {
    pub(crate) fn update_global(
        &mut self,
        spec: &AggSpec,
        active_count: usize,
        active_rows: &[usize],
        arg_vec: Option<&Vector>,
    ) {
        if spec.func == AggFunc::Count && spec.arg_expr.is_none() {
            if let Self::Count(c) = self {
                c[0] += active_count as u64;
            }
            return;
        }
        let vec = arg_vec.expect("Non-COUNT(*) aggregate requires argument vector");
        let flat_holder;
        let flat = match vec {
            Vector::Flat(f) => f,
            Vector::Constant(c) => {
                if !c.value().is_null() {
                    for _ in 0..active_count {
                        self.add_scalar_at(0, c.value());
                    }
                }
                return;
            }
            Vector::Dictionary(_) => {
                flat_holder = vec.to_flat();
                &flat_holder
            }
        };

        if let Self::ViewExtrema(col) = self {
            if active_rows.is_empty() {
                col.update(flat, (0..active_count).map(|r| (0, r)));
            } else {
                col.update(flat, active_rows.iter().map(|&r| (0, r)));
            }
            return;
        }
        if let Self::Distinct(col) = self {
            if active_rows.is_empty() {
                col.update(flat, (0..active_count).map(|r| (0, r)));
            } else {
                col.update(flat, active_rows.iter().map(|&r| (0, r)));
            }
            return;
        }
        if let Self::DistinctSum(col) = self {
            if active_rows.is_empty() {
                col.update(flat, (0..active_count).map(|r| (0, r)));
            } else {
                col.update(flat, active_rows.iter().map(|&r| (0, r)));
            }
            return;
        }
        if let Self::Numeric(col) = self {
            if active_rows.is_empty() {
                if col.update_dense_decimal(flat, active_count) {
                    return;
                }
                col.update(flat, (0..active_count).map(|r| (0, r)));
            } else {
                col.update(flat, active_rows.iter().map(|&r| (0, r)));
            }
            return;
        }

        macro_rules! global_sum {
            ($sums:expr, $has_val:expr, $values:expr, $nulls:expr, |$acc:ident, $v:ident| $step:expr) => {{
                let mut $acc = $sums[0];
                let mut any = $has_val[0] != 0;
                for_each_global($values.as_slice(), $nulls.as_ref(), active_rows, |$v| {
                    $step;
                    any = true;
                });
                $sums[0] = $acc;
                $has_val[0] = u8::from(any);
            }};
        }

        macro_rules! global_avg {
            ($sums:expr, $counts:expr, $values:expr, $nulls:expr, |$v:ident| $cast:expr) => {{
                let mut acc = $sums[0];
                let mut cnt = $counts[0];
                for_each_global($values.as_slice(), $nulls.as_ref(), active_rows, |$v| {
                    acc += $cast;
                    cnt += 1;
                });
                $sums[0] = acc;
                $counts[0] = cnt;
            }};
        }

        match (self, flat) {
            (Self::Count(c), _) => match flat.nulls() {
                None => c[0] += active_count as u64,
                Some(n) if active_rows.is_empty() => c[0] += n.count_ones() as u64,
                Some(n) => {
                    let mut cnt = 0u64;
                    for &r in active_rows {
                        cnt += u64::from(n.is_set(r));
                    }
                    c[0] += cnt;
                }
            },
            (Self::SumI64 { sums, has_val }, FlatVector::Int64 { values, nulls })
                if active_rows.is_empty() && nulls.is_none() =>
            {
                let s = values.as_slice();
                if !s.is_empty() {
                    sums[0] = sums[0].saturating_add(sum_i64_slice(s));
                    has_val[0] = 1;
                }
            }
            (Self::SumI64 { sums, has_val }, FlatVector::Int64 { values, nulls }) => {
                global_sum!(sums, has_val, values, nulls, |acc, v| acc =
                    acc.saturating_add(i128::from(v)));
            }
            (Self::SumI64 { sums, has_val }, FlatVector::Int8 { values, nulls }) => {
                update_narrow_sum(
                    &mut sums[0],
                    &mut has_val[0],
                    values.as_slice(),
                    nulls.as_ref(),
                    active_rows,
                )
            }
            (Self::SumI64 { sums, has_val }, FlatVector::Int16 { values, nulls }) => {
                update_narrow_sum(
                    &mut sums[0],
                    &mut has_val[0],
                    values.as_slice(),
                    nulls.as_ref(),
                    active_rows,
                )
            }
            (Self::SumI64 { sums, has_val }, FlatVector::Int32 { values, nulls }) => {
                update_narrow_sum(
                    &mut sums[0],
                    &mut has_val[0],
                    values.as_slice(),
                    nulls.as_ref(),
                    active_rows,
                )
            }
            (Self::SumF64 { sums, has_val }, FlatVector::Float64 { values, nulls })
                if active_rows.is_empty() && nulls.is_none() =>
            {
                let s = values.as_slice();
                if !s.is_empty() {
                    sums[0] += s.iter().copied().sum::<f64>();
                    has_val[0] = 1;
                }
            }
            (Self::SumF64 { sums, has_val }, FlatVector::Float64 { values, nulls }) => {
                global_sum!(sums, has_val, values, nulls, |acc, v| acc += v);
            }
            (Self::SumF64 { sums, has_val }, FlatVector::Float32 { values, nulls }) => {
                global_sum!(sums, has_val, values, nulls, |acc, v| acc += v as f64);
            }
            (Self::Avg { sums, counts }, FlatVector::Float64 { values, nulls }) => {
                global_avg!(sums, counts, values, nulls, |v| v);
            }
            (Self::Avg { sums, counts }, FlatVector::Int64 { values, nulls }) => {
                global_avg!(sums, counts, values, nulls, |v| v as f64);
            }
            (col, _) => {
                if active_rows.is_empty() {
                    for r in 0..flat.len() {
                        let sv = flat.get_scalar(r);
                        if !sv.is_null() {
                            col.add_scalar_at(0, &sv);
                        }
                    }
                } else {
                    for &r in active_rows {
                        let sv = flat.get_scalar(r);
                        if !sv.is_null() {
                            col.add_scalar_at(0, &sv);
                        }
                    }
                }
            }
        }
    }

    pub fn update_grouped(
        &mut self,
        spec: &AggSpec,
        gids: &[u32],
        active_rows: &[usize],
        arg_vec: Option<&Vector>,
    ) {
        if spec.func == AggFunc::Count && spec.arg_expr.is_none() {
            if let Self::Count(counts) = self {
                for &g in gids {
                    counts[g as usize] += 1;
                }
            }
            return;
        }
        let vec = arg_vec.expect("Non-COUNT(*) aggregate requires argument vector");
        let flat_holder;
        let flat = match vec {
            Vector::Flat(f) => f,
            Vector::Constant(c) => {
                if !c.value().is_null() {
                    for &g in gids {
                        self.add_scalar_at(g as usize, c.value());
                    }
                }
                return;
            }
            Vector::Dictionary(_) => {
                flat_holder = vec.to_flat();
                &flat_holder
            }
        };

        if let Self::ExtremumI64 {
            vals,
            has_val,
            is_min,
        } = self
        {
            let mut update = |g: usize, v: i64| {
                if has_val[g] == 0 || if *is_min { v < vals[g] } else { v > vals[g] } {
                    vals[g] = v;
                    has_val[g] = 1;
                }
            };
            goose_vector::macroweave::splice!(Kind in [Int8, Int16, Int32, UInt8, UInt16, UInt32, Date32] {
                match flat {
                    #(FlatVector::Kind { values, nulls } => for_each_grouped(values.as_slice(), nulls.as_ref(), gids, active_rows, |g, v| update(g, i64::from(v))),)*
                    FlatVector::Int64 {values, nulls} | FlatVector::TimestampMicros {values, nulls} => for_each_grouped(values.as_slice(), nulls.as_ref(), gids, active_rows, update),
                    FlatVector::UInt64 { values, nulls } => for_each_grouped(values.as_slice(), nulls.as_ref(), gids, active_rows, |g, v| update(g, (v as i64) ^ i64::MIN)),
                    _ => {}
                }
            });
            return;
        }
        macro_rules! update_pairs {
            ($col:expr) => {{
                if active_rows.is_empty() {
                    $col.update(flat, gids.iter().enumerate().map(|(r, &g)| (g as usize, r)));
                } else {
                    $col.update(
                        flat,
                        gids.iter().zip(active_rows).map(|(&g, &r)| (g as usize, r)),
                    );
                }
                return;
            }};
        }
        match self {
            Self::Distinct(col) => update_pairs!(col),
            Self::DistinctSum(col) => update_pairs!(col),
            Self::Numeric(col) => update_pairs!(col),
            Self::ViewExtrema(col) => update_pairs!(col),
            _ => {}
        }

        macro_rules! grouped_sum {
            ($sums:expr, $has_val:expr, $values:expr, $nulls:expr, |$gi:ident, $v:ident| $step:expr) => {
                for_each_grouped(
                    $values.as_slice(),
                    $nulls.as_ref(),
                    gids,
                    active_rows,
                    |$gi, $v| {
                        $step;
                        $has_val[$gi] = 1;
                    },
                )
            };
        }

        macro_rules! grouped_avg {
            ($sums:expr, $counts:expr, $values:expr, $nulls:expr, |$v:ident| $cast:expr) => {
                for_each_grouped(
                    $values.as_slice(),
                    $nulls.as_ref(),
                    gids,
                    active_rows,
                    |gi, $v| {
                        $sums[gi] += $cast;
                        $counts[gi] += 1;
                    },
                )
            };
        }

        macro_rules! grouped_extremum {
            ($vals:expr, $has_val:expr, $is_min:expr, $values:expr, $nulls:expr, $cast:ty, $lt:expr, $gt:expr) => {{
                let min = *$is_min;
                for_each_grouped(
                    $values.as_slice(),
                    $nulls.as_ref(),
                    gids,
                    active_rows,
                    |gi, raw| {
                        let v = raw as $cast;
                        if $has_val[gi] == 0
                            || if min {
                                $lt(v, $vals[gi])
                            } else {
                                $gt(v, $vals[gi])
                            }
                        {
                            $vals[gi] = v;
                            $has_val[gi] = 1;
                        }
                    },
                );
            }};
        }

        goose_vector::macroweave::splice!(Kind in [Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64] {
            match (&mut *self, flat) {
                #((Self::SumI64 { sums, has_val }, FlatVector::Kind { values, nulls }) => {
                    grouped_sum!(sums, has_val, values, nulls, |g, v| sums[g] = sums[g].saturating_add(i128::from(v)));
                    return;
                })*
                _ => {}
            }
        });
        match (self, flat) {
            (Self::Count(counts), _) => match flat.nulls() {
                None => {
                    for &g in gids {
                        counts[g as usize] += 1;
                    }
                }
                Some(n) if active_rows.is_empty() => {
                    for (r, &g) in gids.iter().enumerate() {
                        if n.is_set(r) {
                            counts[g as usize] += 1;
                        }
                    }
                }
                Some(n) => {
                    for (pos, &g) in gids.iter().enumerate() {
                        if n.is_set(active_rows[pos]) {
                            counts[g as usize] += 1;
                        }
                    }
                }
            },
            (Self::SumF64 { sums, has_val }, FlatVector::Float64 { values, nulls }) => {
                grouped_sum!(sums, has_val, values, nulls, |gi, v| sums[gi] += v);
            }
            (Self::SumF64 { sums, has_val }, FlatVector::Float32 { values, nulls }) => {
                grouped_sum!(sums, has_val, values, nulls, |gi, v| sums[gi] += v as f64);
            }
            (Self::SumF64 { sums, has_val }, FlatVector::Int64 { values, nulls }) => {
                grouped_sum!(sums, has_val, values, nulls, |gi, v| sums[gi] += v as f64);
            }
            (Self::SumF64 { sums, has_val }, FlatVector::Int32 { values, nulls }) => {
                grouped_sum!(sums, has_val, values, nulls, |gi, v| sums[gi] += v as f64);
            }
            (Self::Avg { sums, counts }, FlatVector::Float64 { values, nulls }) => {
                grouped_avg!(sums, counts, values, nulls, |v| v);
            }
            (Self::Avg { sums, counts }, FlatVector::Float32 { values, nulls }) => {
                grouped_avg!(sums, counts, values, nulls, |v| v as f64);
            }
            (Self::Avg { sums, counts }, FlatVector::Int64 { values, nulls }) => {
                grouped_avg!(sums, counts, values, nulls, |v| v as f64);
            }
            (Self::Avg { sums, counts }, FlatVector::Int32 { values, nulls }) => {
                grouped_avg!(sums, counts, values, nulls, |v| v as f64);
            }
            (
                Self::ExtremumF64 {
                    vals,
                    has_val,
                    is_min,
                },
                FlatVector::Float64 { values, nulls },
            ) => {
                grouped_extremum!(
                    vals, has_val, is_min, values, nulls, f64, f64_lt_sql, f64_gt_sql
                )
            }
            (
                Self::ExtremumF64 {
                    vals,
                    has_val,
                    is_min,
                },
                FlatVector::Float32 { values, nulls },
            ) => {
                grouped_extremum!(
                    vals, has_val, is_min, values, nulls, f64, f64_lt_sql, f64_gt_sql
                )
            }
            (col, _) => {
                if active_rows.is_empty() {
                    for (r, &g) in gids.iter().enumerate() {
                        let sv = flat.get_scalar(r);
                        if !sv.is_null() {
                            col.add_scalar_at(g as usize, &sv);
                        }
                    }
                } else {
                    for (pos, &g) in gids.iter().enumerate() {
                        let sv = flat.get_scalar(active_rows[pos]);
                        if !sv.is_null() {
                            col.add_scalar_at(g as usize, &sv);
                        }
                    }
                }
            }
        }
    }
}
