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

//! Within-batch L1 run collapse for clustered single-column integral group keys.
//!
//! When consecutive active rows share the same integral group key and every
//! aggregate is exact and associative in its input type (`SUM`, `MIN`, `MAX` on
//! integers or narrow decimals), folding each run before hashing and probing
//! avoids redundant hash/scatter/probe work and lets high-cardinality clustered
//! streams enter lock-free radix aggregation at their post-collapse cardinality.

use goose_ir::AggFunc;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::Vector;

use crate::operators::hash_agg::filtered;
use crate::operators::hash_agg::slot::AggSpec;

fn is_collapsible_arg(spec: &AggSpec, arg: &filtered::Argument) -> bool {
    if spec.distinct
        || spec.filter_expr.is_some()
        || spec.wide_decimal_sum
        || !spec.order_by.is_empty()
    {
        return false;
    }
    let filtered::Argument::Ordinary(Some(Vector::Flat(flat))) = arg else {
        return false;
    };
    match spec.func {
        AggFunc::Sum => matches!(
            flat,
            FlatVector::Int8 { .. }
                | FlatVector::Int16 { .. }
                | FlatVector::Int32 { .. }
                | FlatVector::Int64 { .. }
                | FlatVector::UInt8 { .. }
                | FlatVector::UInt16 { .. }
                | FlatVector::UInt32 { .. }
                | FlatVector::UInt64 { .. }
                | FlatVector::Decimal128 {
                    precision: 1..=18,
                    ..
                }
        ),
        AggFunc::Min | AggFunc::Max => matches!(
            flat,
            FlatVector::Int8 { .. }
                | FlatVector::Int16 { .. }
                | FlatVector::Int32 { .. }
                | FlatVector::Int64 { .. }
                | FlatVector::UInt8 { .. }
                | FlatVector::UInt16 { .. }
                | FlatVector::UInt32 { .. }
                | FlatVector::UInt64 { .. }
                | FlatVector::Date32 { .. }
                | FlatVector::TimestampMicros { .. }
                | FlatVector::Decimal128 { .. }
        ),
        _ => false,
    }
}

/// Scans `keys` for runs of equal adjacent values. Returns `None` if the prefix
/// sample is not clustered or if the full batch collapses by less than 2x.
fn find_runs_typed<T: Copy + Eq>(
    keys: &[T],
    nulls: Option<&Bitmap>,
    active_indices: &[usize],
    active_n: usize,
) -> Option<Vec<usize>> {
    let clustered = match nulls {
        None if active_indices.is_empty() => {
            crate::operators::has_clustered_prefix(keys[..active_n].iter().copied())
        }
        None => crate::operators::has_clustered_prefix(active_indices.iter().map(|&r| keys[r])),
        Some(bm) if active_indices.is_empty() => crate::operators::has_clustered_prefix(
            (0..active_n).map(|r| bm.is_set(r).then(|| keys[r])),
        ),
        Some(bm) => crate::operators::has_clustered_prefix(
            active_indices
                .iter()
                .map(|&r| bm.is_set(r).then(|| keys[r])),
        ),
    };
    if !clustered {
        return None;
    }

    let max_runs = active_n / 2;
    let mut run_ends = Vec::with_capacity(max_runs.min(256));
    match nulls {
        None if active_indices.is_empty() => {
            let mut prev = keys[0];
            for (pos, &k) in keys[..active_n].iter().enumerate().skip(1) {
                if k != prev {
                    run_ends.push(pos);
                    if run_ends.len() >= max_runs {
                        return None;
                    }
                    prev = k;
                }
            }
        }
        None => {
            let mut prev = keys[active_indices[0]];
            for (pos, &r) in active_indices.iter().enumerate().skip(1) {
                let k = keys[r];
                if k != prev {
                    run_ends.push(pos);
                    if run_ends.len() >= max_runs {
                        return None;
                    }
                    prev = k;
                }
            }
        }
        Some(bm) if active_indices.is_empty() => {
            let mut prev = bm.is_set(0).then(|| keys[0]);
            for (pos, &k) in keys[..active_n].iter().enumerate().skip(1) {
                let cur = bm.is_set(pos).then_some(k);
                if cur != prev {
                    run_ends.push(pos);
                    if run_ends.len() >= max_runs {
                        return None;
                    }
                    prev = cur;
                }
            }
        }
        Some(bm) => {
            let r0 = active_indices[0];
            let mut prev = bm.is_set(r0).then(|| keys[r0]);
            for (pos, &r) in active_indices.iter().enumerate().skip(1) {
                let cur = bm.is_set(r).then(|| keys[r]);
                if cur != prev {
                    run_ends.push(pos);
                    if run_ends.len() >= max_runs {
                        return None;
                    }
                    prev = cur;
                }
            }
        }
    }
    run_ends.push(active_n);
    Some(run_ends)
}

fn gather_run_keys<T: Copy + Default + Send + Sync + 'static>(
    keys: &[T],
    nulls: Option<&Bitmap>,
    active_indices: &[usize],
    run_ends: &[usize],
) -> (goose_vector::AlignedBuffer<T>, Option<Bitmap>) {
    let n = run_ends.len();
    let mut out = MutableBuffer::with_capacity(n);
    let mut valid: Option<MutableBitmap> = None;
    let mut start = 0usize;
    for (run_idx, &end) in run_ends.iter().enumerate() {
        let row = if active_indices.is_empty() {
            start
        } else {
            active_indices[start]
        };
        let is_valid = nulls.is_none_or(|bm| bm.is_set(row));
        if !is_valid && valid.is_none() {
            let mut bm = MutableBitmap::with_capacity(n);
            bm.append_range(None, run_idx);
            valid = Some(bm);
        }
        if let Some(bm) = &mut valid {
            bm.push(is_valid);
        }
        out.push(if is_valid { keys[row] } else { T::default() });
        start = end;
    }
    (out.freeze(), valid.map(MutableBitmap::freeze))
}

fn collapse_runs_with<T: Copy + Default + Send + Sync + 'static>(
    values: &[T],
    nulls: Option<&Bitmap>,
    active_indices: &[usize],
    run_ends: &[usize],
    mut combine: impl FnMut(T, T) -> Option<T>,
    mut check_final: impl FnMut(T) -> bool,
) -> Option<(goose_vector::AlignedBuffer<T>, Option<Bitmap>)> {
    let n = run_ends.len();
    let mut out = MutableBuffer::with_capacity(n);
    match nulls {
        None if active_indices.is_empty() => {
            let mut start = 0usize;
            for &end in run_ends {
                let mut acc = values[start];
                for &v in &values[start + 1..end] {
                    acc = combine(acc, v)?;
                }
                if !check_final(acc) {
                    return None;
                }
                out.push(acc);
                start = end;
            }
            Some((out.freeze(), None))
        }
        None => {
            let mut start = 0usize;
            for &end in run_ends {
                let mut acc = values[active_indices[start]];
                for &r in &active_indices[start + 1..end] {
                    acc = combine(acc, values[r])?;
                }
                if !check_final(acc) {
                    return None;
                }
                out.push(acc);
                start = end;
            }
            Some((out.freeze(), None))
        }
        Some(bm) => {
            let mut valid: Option<MutableBitmap> = None;
            let mut start = 0usize;
            for (run_idx, &end) in run_ends.iter().enumerate() {
                let mut acc: Option<T> = None;
                if active_indices.is_empty() {
                    for (r, &v) in values.iter().enumerate().take(end).skip(start) {
                        if bm.is_set(r) {
                            acc = Some(match acc {
                                None => v,
                                Some(cur) => combine(cur, v)?,
                            });
                        }
                    }
                } else {
                    for &r in &active_indices[start..end] {
                        if bm.is_set(r) {
                            let v = values[r];
                            acc = Some(match acc {
                                None => v,
                                Some(cur) => combine(cur, v)?,
                            });
                        }
                    }
                }
                match acc {
                    Some(v) => {
                        if !check_final(v) {
                            return None;
                        }
                        if let Some(vbm) = &mut valid {
                            vbm.push(true);
                        }
                        out.push(v);
                    }
                    None => {
                        if valid.is_none() {
                            let mut vbm = MutableBitmap::with_capacity(n);
                            vbm.append_range(None, run_idx);
                            valid = Some(vbm);
                        }
                        if let Some(vbm) = &mut valid {
                            vbm.push(false);
                        }
                        out.push(T::default());
                    }
                }
                start = end;
            }
            Some((out.freeze(), valid.map(MutableBitmap::freeze)))
        }
    }
}

fn collapse_arg(
    func: AggFunc,
    flat: &FlatVector,
    active_indices: &[usize],
    run_ends: &[usize],
) -> Option<Vector> {
    macro_rules! collapse_int {
        ($kind:ident, $values:expr, $nulls:expr) => {{
            let (values, nulls) = match func {
                AggFunc::Sum => collapse_runs_with(
                    $values.as_slice(),
                    $nulls.as_ref(),
                    active_indices,
                    run_ends,
                    |a, b| a.checked_add(b),
                    |_| true,
                )?,
                AggFunc::Min => collapse_runs_with(
                    $values.as_slice(),
                    $nulls.as_ref(),
                    active_indices,
                    run_ends,
                    |a, b| Some(a.min(b)),
                    |_| true,
                )?,
                AggFunc::Max => collapse_runs_with(
                    $values.as_slice(),
                    $nulls.as_ref(),
                    active_indices,
                    run_ends,
                    |a, b| Some(a.max(b)),
                    |_| true,
                )?,
                _ => return None,
            };
            Vector::Flat(FlatVector::$kind { values, nulls })
        }};
    }

    macro_rules! collapse_ord_only {
        ($kind:ident, $values:expr, $nulls:expr) => {{
            let (values, nulls) = match func {
                AggFunc::Min => collapse_runs_with(
                    $values.as_slice(),
                    $nulls.as_ref(),
                    active_indices,
                    run_ends,
                    |a, b| Some(a.min(b)),
                    |_| true,
                )?,
                AggFunc::Max => collapse_runs_with(
                    $values.as_slice(),
                    $nulls.as_ref(),
                    active_indices,
                    run_ends,
                    |a, b| Some(a.max(b)),
                    |_| true,
                )?,
                _ => return None,
            };
            Vector::Flat(FlatVector::$kind { values, nulls })
        }};
    }

    let collapsed = match flat {
        FlatVector::Int8 { values, nulls } => collapse_int!(Int8, values, nulls),
        FlatVector::Int16 { values, nulls } => collapse_int!(Int16, values, nulls),
        FlatVector::Int32 { values, nulls } => collapse_int!(Int32, values, nulls),
        FlatVector::Int64 { values, nulls } => collapse_int!(Int64, values, nulls),
        FlatVector::UInt8 { values, nulls } => collapse_int!(UInt8, values, nulls),
        FlatVector::UInt16 { values, nulls } => collapse_int!(UInt16, values, nulls),
        FlatVector::UInt32 { values, nulls } => collapse_int!(UInt32, values, nulls),
        FlatVector::UInt64 { values, nulls } => collapse_int!(UInt64, values, nulls),
        FlatVector::Date32 { values, nulls } => collapse_ord_only!(Date32, values, nulls),
        FlatVector::TimestampMicros { values, nulls } => {
            collapse_ord_only!(TimestampMicros, values, nulls)
        }
        FlatVector::Decimal128 {
            values,
            nulls,
            precision,
            scale,
        } => {
            let (values, nulls) = match func {
                AggFunc::Sum => {
                    if *precision == 0 || *precision > 18 {
                        return None;
                    }
                    let max_abs = 10_u128.pow(u32::from(*precision)) - 1;
                    collapse_runs_with(
                        values.as_slice(),
                        nulls.as_ref(),
                        active_indices,
                        run_ends,
                        |a, b| a.checked_add(b),
                        |v| v.unsigned_abs() <= max_abs,
                    )?
                }
                AggFunc::Min => collapse_runs_with(
                    values.as_slice(),
                    nulls.as_ref(),
                    active_indices,
                    run_ends,
                    |a, b| Some(a.min(b)),
                    |_| true,
                )?,
                AggFunc::Max => collapse_runs_with(
                    values.as_slice(),
                    nulls.as_ref(),
                    active_indices,
                    run_ends,
                    |a, b| Some(a.max(b)),
                    |_| true,
                )?,
                _ => return None,
            };
            Vector::Flat(FlatVector::Decimal128 {
                values,
                nulls,
                precision: *precision,
                scale: *scale,
            })
        }
        _ => return None,
    };
    Some(collapsed)
}

/// Attempts to collapse consecutive equal single-column integral keys within one raw batch.
pub(crate) fn try_collapse_i64_runs(
    key_vec: &Vector,
    agg_specs: &[AggSpec],
    args: &[filtered::Argument],
    active_indices: &[usize],
    active_n: usize,
) -> Option<(Vector, Vec<filtered::Argument>, usize)> {
    if active_n < 32 || agg_specs.is_empty() || agg_specs.len() != args.len() {
        return None;
    }
    let Vector::Flat(key_flat) = key_vec else {
        return None;
    };
    if !agg_specs
        .iter()
        .zip(args)
        .all(|(spec, arg)| is_collapsible_arg(spec, arg))
    {
        return None;
    }
    debug_assert!(if active_indices.is_empty() {
        active_n == key_flat.len()
    } else {
        active_indices.len() == active_n
    });

    macro_rules! find_and_gather_key {
        ($kind:ident, $values:expr, $nulls:expr) => {{
            let run_ends = find_runs_typed(
                $values.as_slice(),
                $nulls.as_ref(),
                active_indices,
                active_n,
            )?;
            let (values, nulls) = gather_run_keys(
                $values.as_slice(),
                $nulls.as_ref(),
                active_indices,
                &run_ends,
            );
            (run_ends, Vector::Flat(FlatVector::$kind { values, nulls }))
        }};
    }

    let (run_ends, collapsed_key) = match key_flat {
        FlatVector::Int8 { values, nulls } => find_and_gather_key!(Int8, values, nulls),
        FlatVector::Int16 { values, nulls } => find_and_gather_key!(Int16, values, nulls),
        FlatVector::Int32 { values, nulls } => find_and_gather_key!(Int32, values, nulls),
        FlatVector::Int64 { values, nulls } => find_and_gather_key!(Int64, values, nulls),
        FlatVector::UInt8 { values, nulls } => find_and_gather_key!(UInt8, values, nulls),
        FlatVector::UInt16 { values, nulls } => find_and_gather_key!(UInt16, values, nulls),
        FlatVector::UInt32 { values, nulls } => find_and_gather_key!(UInt32, values, nulls),
        FlatVector::UInt64 { values, nulls } => find_and_gather_key!(UInt64, values, nulls),
        FlatVector::Date32 { values, nulls } => find_and_gather_key!(Date32, values, nulls),
        FlatVector::TimestampMicros { values, nulls } => {
            find_and_gather_key!(TimestampMicros, values, nulls)
        }
        _ => return None,
    };

    let mut collapsed_args = Vec::with_capacity(args.len());
    for (spec, arg) in agg_specs.iter().zip(args) {
        let filtered::Argument::Ordinary(Some(Vector::Flat(arg_flat))) = arg else {
            return None;
        };
        let vec = collapse_arg(spec.func, arg_flat, active_indices, &run_ends)?;
        collapsed_args.push(filtered::Argument::Ordinary(Some(vec)));
    }
    let num_runs = run_ends.len();
    Some((collapsed_key, collapsed_args, num_runs))
}
