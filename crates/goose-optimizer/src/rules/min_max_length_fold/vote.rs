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

//! A5 / B1-B4 partition-bound voting (`ExactValue` / `Bound` / `Neutral` / `NoInfo`) for
//! [`crate::rules::MinMaxLengthFold`].

use std::cmp::Ordering;

use goose_ir::DataType;
use goose_ir::PartitionLengthSummary;
use goose_ir::ScalarValue;
use goose_ir::StatisticsProvider;

use crate::rules::min_max_length_fold::ExtractedScan;
use crate::rules::min_max_length_fold::FoldAgg;
use crate::rules::min_max_length_fold::LenMetric;
use crate::rules::min_max_length_fold::partition_eval::PartitionEvalCtx;
use crate::rules::min_max_length_fold::partition_eval::PartitionFilterOutcome;
use crate::rules::min_max_length_fold::partition_eval::collect_filter_columns;
use crate::rules::min_max_length_fold::partition_eval::scalar_is_nan;

/// Four-state partition classification for ungrouped `MIN`/`MAX` bound voting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartitionFold {
    ExactValue(u32),
    Bound(u32),
    Neutral,
    NoInfo,
}

/// Four-state partition classification for ungrouped value `MIN`/`MAX` bound voting.
#[derive(Debug, Clone, PartialEq)]
enum ValueFold {
    ExactValue(ScalarValue),
    Bound(ScalarValue),
    Neutral,
    NoInfo,
}

/// A5 partition-bound voting across stripes/partitions for filtered or mixed-file queries.
pub(crate) fn fold_with_partitions(
    extracted: &ExtractedScan<'_>,
    aggs: &[FoldAgg],
    stats: &dyn StatisticsProvider,
) -> Option<Vec<ScalarValue>> {
    let mut len_cols: Vec<String> = Vec::new();
    let mut flt_cols: Vec<String> = Vec::new();
    let mut intern_len = |name: &str| -> usize {
        if let Some(pos) = len_cols.iter().position(|c| c == name) {
            pos
        } else {
            len_cols.push(name.to_owned());
            len_cols.len() - 1
        }
    };
    let mut intern_flt = |name: &str| -> usize {
        if let Some(pos) = flt_cols.iter().position(|c| c == name) {
            pos
        } else {
            flt_cols.push(name.to_owned());
            flt_cols.len() - 1
        }
    };

    for col in &extracted.length_infallibility_cols {
        intern_len(col);
    }
    for agg in aggs {
        match agg {
            FoldAgg::MinLen { col_name, .. } | FoldAgg::MaxLen { col_name, .. } => {
                intern_len(col_name);
            }
            FoldAgg::MinVal { col_name, .. }
            | FoldAgg::MaxVal { col_name, .. }
            | FoldAgg::CountCol { col_name } => {
                intern_flt(col_name);
            }
            FoldAgg::CountStar => {}
        }
    }
    for atom in &extracted.filters {
        collect_filter_columns(atom, extracted.spec, &mut intern_len, &mut intern_flt);
    }

    let len_refs: Vec<&str> = len_cols.iter().map(String::as_str).collect();
    let flt_refs: Vec<&str> = flt_cols.iter().map(String::as_str).collect();
    let partitions =
        stats.table_length_partitions(&extracted.spec.table_name, &len_refs, &flt_refs)?;

    // Every `LENGTH`/`OCTET_LENGTH` expression referenced by a filter/project must be proven
    // `<= i32::MAX` across all non-empty partitions so folding can never suppress an overflow.
    for col in &extracted.length_infallibility_cols {
        let li = len_cols.iter().position(|c| c == col)?;
        for part in &partitions {
            if part.num_rows == 0 {
                continue;
            }
            let ls = part.length_stats.get(li).copied().flatten()?;
            if !ls.exact || (ls.has_non_null && i32::try_from(ls.max_byte_len).is_err()) {
                return None;
            }
        }
    }

    let ctx = PartitionEvalCtx {
        spec: extracted.spec,
        len_cols: &len_cols,
        flt_cols: &flt_cols,
    };
    let evals: Vec<PartitionFilterOutcome> = partitions
        .iter()
        .map(|part| ctx.eval_partition_filters(part, &extracted.filters))
        .collect();

    let mut row = Vec::with_capacity(aggs.len());
    for agg in aggs {
        match agg {
            FoldAgg::MinLen { col_name, metric } => {
                let col_idx = len_cols.iter().position(|c| c == col_name)?;
                row.push(vote_extremum(&partitions, &evals, col_idx, *metric, true)?);
            }
            FoldAgg::MaxLen { col_name, metric } => {
                let col_idx = len_cols.iter().position(|c| c == col_name)?;
                row.push(vote_extremum(&partitions, &evals, col_idx, *metric, false)?);
            }
            FoldAgg::MinVal {
                col_name,
                data_type,
            } => {
                let flt_idx = flt_cols.iter().position(|c| c == col_name)?;
                row.push(vote_value_extremum(
                    &partitions,
                    &evals,
                    flt_idx,
                    data_type,
                    true,
                )?);
            }
            FoldAgg::MaxVal {
                col_name,
                data_type,
            } => {
                let flt_idx = flt_cols.iter().position(|c| c == col_name)?;
                row.push(vote_value_extremum(
                    &partitions,
                    &evals,
                    flt_idx,
                    data_type,
                    false,
                )?);
            }
            FoldAgg::CountStar => {
                let mut total = 0u64;
                for (part, ev) in partitions.iter().zip(&evals) {
                    if ev.disjoint || part.num_rows == 0 {
                        continue;
                    }
                    if part.has_deletes || !ev.all_rows_tautology {
                        return None;
                    }
                    total = total.checked_add(part.num_rows)?;
                }
                row.push(ScalarValue::Int64(i64::try_from(total).ok()?));
            }
            FoldAgg::CountCol { col_name } => {
                let flt_idx = flt_cols.iter().position(|c| c == col_name)?;
                let len_idx_opt = len_cols.iter().position(|c| c == col_name);
                let mut total = 0u64;
                for (part, ev) in partitions.iter().zip(&evals) {
                    if ev.disjoint || part.num_rows == 0 {
                        continue;
                    }
                    if part.has_deletes {
                        return None;
                    }
                    let taut_ok = ev.all_rows_tautology
                        || ev.non_null_flt_tautology[flt_idx]
                        || len_idx_opt.is_some_and(|li| ev.non_null_len_tautology[li]);
                    if !taut_ok {
                        return None;
                    }
                    let null_count = len_idx_opt
                        .and_then(|li| {
                            part.length_stats
                                .get(li)?
                                .filter(|s| s.exact)
                                .map(|s| s.null_count)
                        })
                        .or_else(|| {
                            part.filter_stats
                                .get(flt_idx)?
                                .as_ref()
                                .and_then(|cs| cs.null_count)
                        })?;
                    let non_null = part.num_rows.checked_sub(null_count)?;
                    total = total.checked_add(non_null)?;
                }
                row.push(ScalarValue::Int64(i64::try_from(total).ok()?));
            }
        }
    }
    Some(row)
}

fn vote_value_extremum(
    partitions: &[PartitionLengthSummary],
    evals: &[PartitionFilterOutcome],
    flt_idx: usize,
    data_type: &DataType,
    is_min: bool,
) -> Option<ScalarValue> {
    let mut best_exact: Option<ScalarValue> = None;
    let mut best_bound: Option<ScalarValue> = None;

    for (part, ev) in partitions.iter().zip(evals) {
        match classify_value_fold(part, ev, flt_idx, data_type, is_min) {
            ValueFold::NoInfo => return None,
            ValueFold::Neutral => {}
            ValueFold::ExactValue(v) => {
                best_exact = Some(match best_exact {
                    Some(cur) => pick_extremum(cur, v, is_min)?,
                    None => v,
                });
            }
            ValueFold::Bound(v) => {
                best_bound = Some(match best_bound {
                    Some(cur) => pick_extremum(cur, v, is_min)?,
                    None => v,
                });
            }
        }
    }

    match (best_exact, best_bound) {
        // Every surviving partition is Neutral (empty, pruned, or all-NULL) -> NULL.
        (None, None) => Some(ScalarValue::Null(data_type.clone())),
        // A bound alone NEVER folds!
        (None, Some(_)) => None,
        (Some(exact), None) => Some(exact),
        (Some(exact), Some(bound)) => {
            let ord = exact.sql_partial_cmp(&bound)?;
            let wins = if is_min { !ord.is_gt() } else { !ord.is_lt() };
            wins.then_some(exact)
        }
    }
}

fn pick_extremum(a: ScalarValue, b: ScalarValue, is_min: bool) -> Option<ScalarValue> {
    let ord = b.sql_partial_cmp(&a)?;
    let take_b = if is_min {
        ord == Ordering::Less
    } else {
        ord == Ordering::Greater
    };
    Some(if take_b { b } else { a })
}

fn classify_value_fold(
    part: &PartitionLengthSummary,
    ev: &PartitionFilterOutcome,
    flt_idx: usize,
    data_type: &DataType,
    is_min: bool,
) -> ValueFold {
    if ev.disjoint || part.num_rows == 0 {
        return ValueFold::Neutral;
    }
    if part.has_deletes {
        return ValueFold::NoInfo;
    }
    let Some(Some(cs)) = part.filter_stats.get(flt_idx) else {
        return ValueFold::NoInfo;
    };
    let Some(nc) = cs.null_count else {
        return ValueFold::NoInfo;
    };
    if nc > part.num_rows {
        return ValueFold::NoInfo;
    }
    if nc == part.num_rows {
        return ValueFold::Neutral;
    }
    let (Some(lo), Some(hi)) = (&cs.min_value, &cs.max_value) else {
        return ValueFold::NoInfo;
    };
    if lo.data_type() != *data_type || hi.data_type() != *data_type {
        return ValueFold::NoInfo;
    }
    if data_type.is_float() && (cs.nan_count != Some(0) || scalar_is_nan(lo) || scalar_is_nan(hi)) {
        return ValueFold::NoInfo;
    }
    if !lo.sql_partial_cmp(hi).is_some_and(|o| !o.is_gt()) {
        return ValueFold::NoInfo;
    }
    if ev.all_rows_tautology || ev.non_null_flt_tautology[flt_idx] {
        return ValueFold::ExactValue(if is_min { lo.clone() } else { hi.clone() });
    }
    let Some((tight_lo, tight_hi)) = ev.tightened_val_bounds(flt_idx, lo, hi) else {
        return ValueFold::Neutral;
    };
    ValueFold::Bound(if is_min { tight_lo } else { tight_hi })
}

fn vote_extremum(
    partitions: &[PartitionLengthSummary],
    evals: &[PartitionFilterOutcome],
    col_idx: usize,
    metric: LenMetric,
    is_min: bool,
) -> Option<ScalarValue> {
    let mut best_exact: Option<u32> = None;
    let mut best_bound: Option<u32> = None;

    for (part, ev) in partitions.iter().zip(evals) {
        let fold = classify_partition_fold(part, ev, col_idx, metric, is_min);
        match fold {
            PartitionFold::NoInfo => return None,
            PartitionFold::Neutral => {}
            PartitionFold::ExactValue(v) => {
                best_exact = Some(match best_exact {
                    Some(cur) if is_min => cur.min(v),
                    Some(cur) => cur.max(v),
                    None => v,
                });
            }
            PartitionFold::Bound(v) => {
                best_bound = Some(match best_bound {
                    Some(cur) if is_min => cur.min(v),
                    Some(cur) => cur.max(v),
                    None => v,
                });
            }
        }
    }

    match (best_exact, best_bound) {
        // Every surviving partition is Neutral (empty, pruned, or all-NULL) -> NULL.
        (None, None) => Some(ScalarValue::Null(DataType::Int32)),
        // A bound alone NEVER folds!
        (None, Some(_)) => None,
        (Some(exact), bound) => {
            let wins = match bound {
                None => true,
                Some(b) if is_min => exact <= b,
                Some(b) => exact >= b,
            };
            if !wins {
                return None;
            }
            Some(ScalarValue::Int32(i32::try_from(exact).ok()?))
        }
    }
}

fn classify_partition_fold(
    part: &PartitionLengthSummary,
    ev: &PartitionFilterOutcome,
    col_idx: usize,
    metric: LenMetric,
    is_min: bool,
) -> PartitionFold {
    if ev.disjoint || part.num_rows == 0 {
        return PartitionFold::Neutral;
    }
    if part.has_deletes {
        return PartitionFold::NoInfo;
    }
    let Some(Some(ls)) = part.length_stats.get(col_idx) else {
        return PartitionFold::NoInfo;
    };
    if !ls.exact {
        return PartitionFold::NoInfo;
    }
    if !ls.has_non_null || ls.null_count == part.num_rows {
        return PartitionFold::Neutral;
    }
    // Never risk suppressing an i32 length overflow on a surviving partition.
    if i32::try_from(ls.max_byte_len).is_err() {
        return PartitionFold::NoInfo;
    }
    let (base_lo, base_hi) = match metric {
        LenMetric::Byte => (ls.min_byte_len, ls.max_byte_len),
        LenMetric::Char => (ls.min_char_len, ls.max_char_len),
    };
    if ev.all_rows_tautology || ev.non_null_len_tautology[col_idx] {
        return PartitionFold::ExactValue(if is_min { base_lo } else { base_hi });
    }
    let (tight_lo, tight_hi) = ev.tightened_bounds(col_idx, metric, ls.all_ascii, base_lo, base_hi);
    if tight_lo > tight_hi {
        return PartitionFold::Neutral;
    }
    PartitionFold::Bound(if is_min { tight_lo } else { tight_hi })
}
