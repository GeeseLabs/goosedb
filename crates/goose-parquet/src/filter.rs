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

mod feedback;
mod predicate;
mod shifted;

#[cfg(feature = "test-utils")]
pub mod test_utils {
    pub use crate::filter::predicate::ColumnPredicate;
    pub use crate::filter::predicate::column_predicate;
    pub use crate::filter::shifted::Shift;
}

use std::collections::HashMap;

pub use feedback::AdaptiveFilterFeedback;
pub use feedback::sparse_meets_savings_threshold;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::sparse_keys_exclude_scalars;
use goose_function::stats::ColumnStats;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::split_conjunction_ref;
use goose_vector::runtime_filter::IntFilterWidth;
use goose_vector::runtime_filter::IntMembership;
use goose_vector::runtime_filter::RuntimeFilter;
use goose_vector::runtime_filter::RuntimeFilterKind;
use parquet::file::metadata::FileMetaData;
use parquet::file::metadata::RowGroupMetaData;
pub use predicate::ColumnPredicate;
pub use predicate::column_predicate;

use crate::metadata::extract_rg_col_stats_with_order;

pub struct SparseRowGroups<'a>(Vec<(usize, &'a [i64])>);

impl<'a> SparseRowGroups<'a> {
    pub fn new(schema: &Schema, filters: &'a [RuntimeFilter]) -> Self {
        Self(
            filters
                .iter()
                .filter_map(|filter| {
                    let index = schema.index_of(&filter.column_name)?;
                    let keys = filter.sorted_integer_keys(&schema.field(index).data_type)?;
                    Some((index, keys))
                })
                .collect(),
        )
    }

    pub fn excludes_by<'b>(&self, col_stats: impl Fn(usize) -> Option<&'b ColumnStats>) -> bool {
        self.0.iter().any(|&(index, keys)| {
            col_stats(index).is_some_and(|stats| {
                stats
                    .min
                    .as_ref()
                    .zip(stats.max.as_ref())
                    .is_some_and(|(lo, hi)| sparse_keys_exclude_scalars(keys, lo, hi))
            })
        })
    }

    pub fn excludes(&self, columns: &[Option<ColumnStats>]) -> bool {
        self.excludes_by(|index| columns.get(index).and_then(Option::as_ref))
    }
}

pub struct FilterStage {
    pub col_idx: usize,
    pub output_pos: Option<usize>,
    pub est_selectivity: f64,
    pub compressed_bytes: i64,
    pub preds: Vec<EarlyPredicate>,
}

pub fn expr_only_uses_schema(expr: &Expr, schema: &Schema) -> bool {
    let mut cols = std::collections::HashSet::new();
    expr.referenced_columns(&mut cols);
    cols.iter().all(|name| schema.index_of(name).is_some())
}

fn scalar_compatible_with_col(sv: &ScalarValue, dt: &DataType) -> bool {
    match (sv, dt) {
        (ScalarValue::Boolean(_), DataType::Boolean)
        | (ScalarValue::Binary(_), DataType::Binary) => true,
        _ if dt.is_integer() && sv.data_type() == *dt => true,
        (ScalarValue::Int32(_) | ScalarValue::Int64(_), DataType::Int32 | DataType::Int64) => true,
        (ScalarValue::Date32(_), DataType::Date32) => true,
        (ScalarValue::TimestampMicros(_), DataType::TimestampMicros) => true,
        // The decoder compares ordered floats, including NaN. Metadata pruning
        // separately checks whether the stored bounds can exclude a value.
        (ScalarValue::Float32(_), DataType::Float32 | DataType::Float64)
        | (ScalarValue::Float64(_), DataType::Float64) => true,
        (ScalarValue::Int32(_) | ScalarValue::Int64(_), DataType::Float64) => true,
        (ScalarValue::Decimal128(_, _, s), DataType::Decimal(_, scale)) => s == scale,
        (ScalarValue::Utf8(_), DataType::Utf8) => true,
        _ => false,
    }
}

/// Only promise predicates that can be enforced by the decoder on every file.
/// Table sources that additionally filter aligned batches can accept the rest.
pub fn parquet_supports_exact_filter(schema: &Schema, expr: &Expr) -> bool {
    if let Expr::BinaryExpr {
        op: BinaryOp::And,
        left,
        right,
        ..
    } = expr
    {
        return parquet_supports_exact_filter(schema, left)
            && parquet_supports_exact_filter(schema, right);
    }
    column_predicate(schema, expr).is_some_and(|(_, pred)| pred.is_early())
}

pub fn parquet_supports_exact_runtime_filter(schema: &Schema, rf: &RuntimeFilter) -> bool {
    if !rf.is_exact() {
        return false;
    }
    let Some(field) = schema.field_by_name(&rf.column_name) else {
        return false;
    };
    match &rf.kind {
        RuntimeFilterKind::Empty => true,
        RuntimeFilterKind::Int {
            width,
            membership: IntMembership::Exact(_),
            ..
        } => match rf.logical_type() {
            Some(tag) => {
                *tag == field.data_type
                    && matches!(
                        (width, tag),
                        (IntFilterWidth::Int32, DataType::Date32)
                            | (
                                IntFilterWidth::Int64,
                                DataType::TimestampMicros | DataType::Decimal(..)
                            )
                    )
            }
            None => matches!(
                field.data_type,
                DataType::Int32 | DataType::Date32 | DataType::Int64
            ),
        },
        _ => false,
    }
}

/// Returns true when a stage filters an unprojected column using exclusively advisory
/// runtime filters (which a downstream join re-verifies), so it is safe to skip dynamically
/// if online feedback shows poor pruning selectivity.
#[inline]
pub fn is_unprojected_advisory_stage(stage: &FilterStage) -> bool {
    stage.output_pos.is_none()
        && !stage.preds.is_empty()
        && stage
            .preds
            .iter()
            .all(|p| matches!(p, EarlyPredicate::Runtime(rf) if rf.is_advisory()))
}

/// Reorders filter stages online using empirical nanoseconds spent per eliminated row once
/// every stage has passed warmup, while always keeping zero-match stages first.
pub fn reorder_stages_with_feedback_by<T>(
    stages: &mut [T],
    feedback: Option<&AdaptiveFilterFeedback>,
    key_col: impl Fn(&T) -> usize,
    is_empty: impl Fn(&T) -> bool,
) {
    if stages.len() < 2 {
        return;
    }
    let Some(fb) = feedback else {
        return;
    };
    if !stages
        .iter()
        .all(|s| fb.cost_per_eliminated_ns(key_col(s)).is_some())
    {
        return;
    }
    stages.sort_by_key(|s| {
        let col = key_col(s);
        let score = fb.cost_per_eliminated_ns(col).unwrap_or(u64::MAX / 2);
        (if is_empty(s) { 0u8 } else { 1u8 }, score, col)
    });
}

/// Reorders Parquet filter stages online using empirical nanoseconds spent per eliminated row once
/// every stage has passed warmup, while always keeping zero-match (`est_selectivity == 0.0`) stages
/// first.
pub fn reorder_stages_with_feedback(
    stages: &mut [FilterStage],
    feedback: Option<&AdaptiveFilterFeedback>,
) {
    reorder_stages_with_feedback_by(
        stages,
        feedback,
        |s| s.col_idx,
        |s| s.est_selectivity == 0.0,
    );
}

/// Only a filter checked again by a retained join may be deferred.
pub fn defer_sparse_stage(stage: &FilterStage, survivors: Option<&[u32]>) -> bool {
    is_unprojected_advisory_stage(stage)
        // A retained hash join reads a bucket and a candidate key (two cache lines).
        // Compare its remaining probe traffic with the compressed chunk to decode.
        && survivors.is_some_and(|s| stage.compressed_bytes.max(0) as u64 > (s.len() as u64).saturating_mul(128))
}

pub fn scan_runtime_filters(filters: &[RuntimeFilter]) -> Vec<&RuntimeFilter> {
    let mut kept: Vec<&RuntimeFilter> = Vec::with_capacity(filters.len());
    for rf in filters {
        if rf.is_advisory()
            && !rf.is_exact()
            && filters.iter().any(|other| {
                other.column_name == rf.column_name
                    && other.logical_type() == rf.logical_type()
                    && other.is_exact()
                    && other.estimated_selectivity <= rf.estimated_selectivity
            })
        {
            continue;
        }
        if rf.is_exact()
            && let Some(prev) = kept.iter_mut().find(|p| {
                p.column_name == rf.column_name
                    && p.logical_type() == rf.logical_type()
                    && p.kind == rf.kind
            })
        {
            if prev.is_advisory() && !rf.is_advisory() {
                *prev = rf;
            }
            continue;
        }
        kept.push(rf);
    }
    kept
}

fn for_each_early_predicate<'a>(
    runtime_filters: impl IntoIterator<Item = &'a RuntimeFilter>,
    scan_filters: &[Expr],
    schema: &Schema,
    mut derived: impl FnMut(&Expr) -> Option<(usize, EarlyPredicate)>,
    mut on_pred: impl FnMut(usize, EarlyPredicate),
) {
    for rf in runtime_filters {
        if let Some(idx) = schema.index_of(&rf.column_name) {
            on_pred(idx, EarlyPredicate::Runtime(rf.clone()));
        }
    }
    for f in scan_filters {
        for conj in split_conjunction_ref(f) {
            if let Some((idx, predicate)) = column_predicate(schema, conj) {
                predicate.for_each_early(|pred| on_pred(idx, pred));
            } else if let Some((idx, predicate)) = derived(conj) {
                on_pred(idx, predicate);
            }
        }
    }
}

fn cmp_int_interval(
    op: BinaryOp,
    lit: &ScalarValue,
    dt: Option<&DataType>,
) -> Option<(i128, i128)> {
    let v = scalar_as_i128(lit, dt)?;
    match op {
        BinaryOp::Eq => Some((v, v)),
        BinaryOp::Lt => Some((i128::MIN, v.saturating_sub(1))),
        BinaryOp::LtEq => Some((i128::MIN, v)),
        BinaryOp::Gt => Some((v.saturating_add(1), i128::MAX)),
        BinaryOp::GtEq => Some((v, i128::MAX)),
        _ => None,
    }
}

fn pred_int_interval(pred: &EarlyPredicate, dt: &DataType) -> Option<(i128, i128)> {
    match pred {
        EarlyPredicate::Cmp { op, lit } => cmp_int_interval(*op, lit, Some(dt)),
        EarlyPredicate::Between { low, high } => Some((
            scalar_as_i128(low, Some(dt))?,
            scalar_as_i128(high, Some(dt))?,
        )),
        _ => None,
    }
}

pub fn is_rg_tautology(
    pred: &EarlyPredicate,
    dt: &DataType,
    non_null: bool,
    col_stats: Option<&ColumnStats>,
) -> bool {
    if !non_null {
        return false;
    }
    match pred {
        EarlyPredicate::IsNotNull => true,
        EarlyPredicate::Cmp { op, lit } => {
            scalar_compatible_with_col(lit, dt) && covers_int_range(*op, lit, dt, col_stats)
        }
        EarlyPredicate::Runtime(rf) => covers_int_runtime_range(rf, dt, col_stats),
        _ => false,
    }
}

/// Combined continuous selectivity for all predicates on one column in a row group or stripe.
///
/// Discrete range bounds (`Cmp`/`Between` on integer, date/timestamp, or fixed-scale decimal
/// columns) on the same column are intersected into a single interval before computing overlap
/// against min/max statistics, and runtime filters are always composed alongside range predicates.
/// When `col_ndv` is provided (e.g. `.goose` catalog exact/HLL distinct count), equality, `IN`,
/// and range denominators refine selectivity using that distinct count.
pub fn estimate_column_selectivity(
    preds: &[EarlyPredicate],
    dt: &DataType,
    non_null: bool,
    col_stats: Option<&ColumnStats>,
    col_ndv: Option<f64>,
) -> f64 {
    let ndv = col_ndv.filter(|&n| n > 0.0);
    let rg_bounds = rg_int_bounds(col_stats, Some(dt));
    let stats_span = rg_bounds
        .filter(|&(lo, hi)| hi >= lo)
        .map(|(lo, hi)| hi.abs_diff(lo) as f64 + 1.0);
    let mut int_range: Option<(i128, i128)> = None;
    let mut sel = 1.0;
    for pred in preds {
        if rg_bounds.is_some()
            && let Some((lo, hi)) = pred_int_interval(pred, dt)
        {
            int_range = Some(match int_range {
                Some((a, b)) => (a.max(lo), b.min(hi)),
                None => (lo, hi),
            });
            continue;
        }
        sel *= match pred {
            EarlyPredicate::Runtime(rf) => estimate_rf_rg_selectivity(rf, col_stats),
            EarlyPredicate::IsNull => {
                if non_null {
                    0.0
                } else {
                    0.04
                }
            }
            EarlyPredicate::IsNotNull => 0.96,
            EarlyPredicate::Cmp {
                op: BinaryOp::Eq, ..
            } => ndv.map_or(0.01, |n| (1.0 / n).clamp(1e-9, 1.0)),
            EarlyPredicate::Cmp { .. } | EarlyPredicate::Like(_) | EarlyPredicate::NotLike(_) => {
                0.5
            }
            EarlyPredicate::Between { .. } => 0.25,
            EarlyPredicate::InSet(vals) => {
                if vals.is_empty() {
                    0.0
                } else {
                    let denom = match (stats_span, ndv) {
                        (Some(span), Some(n)) => Some(span.max(n)),
                        (Some(span), None) => Some(span),
                        (None, Some(n)) => Some(n),
                        (None, None) => None,
                    };
                    match denom {
                        Some(d) if d > 0.0 => (vals.len() as f64 / d).clamp(1e-6, 1.0),
                        _ => (vals.len() as f64 * 0.02).clamp(1e-5, 0.5),
                    }
                }
            }
        };
    }
    if let (Some((rg_lo, rg_hi)), Some((lo, hi))) = (rg_bounds, int_range) {
        if hi < lo || hi < rg_lo || lo > rg_hi {
            return 0.0;
        }
        let ov_lo = rg_lo.max(lo);
        let ov_hi = rg_hi.min(hi);
        let rg_span = rg_hi.abs_diff(rg_lo) as f64 + 1.0;
        let ov_span = ov_hi.abs_diff(ov_lo) as f64 + 1.0;
        let denom = ndv.map_or(rg_span, |n| rg_span.max(n)).max(1.0);
        let min_clamp = if ndv.is_some() { 1e-9 } else { 1e-6 };
        sel *= (ov_span / denom).clamp(min_clamp, 1.0);
    }
    sel.clamp(0.0, 1.0)
}

fn stage_rg_selectivity(
    preds: &[EarlyPredicate],
    dt: &DataType,
    non_null: bool,
    col_stats: Option<&ColumnStats>,
) -> f64 {
    estimate_column_selectivity(preds, dt, non_null, col_stats, None)
}

/// Relative per-row predicate work in machine words. Bitmaps and scalar bounds
/// check one word; blocked Blooms hash and probe three bits; string probes scan bytes.
fn pred_probe_words(pred: &EarlyPredicate) -> i64 {
    match pred {
        EarlyPredicate::Runtime(rf) => match &rf.kind {
            RuntimeFilterKind::Empty => 0,
            RuntimeFilterKind::Int { membership, .. } => match membership {
                IntMembership::Bloom(_) => 4,
                IntMembership::Exact(_) | IntMembership::RangeOnly => 1,
            },
            RuntimeFilterKind::Utf8 { .. } => 6,
            RuntimeFilterKind::Range { .. } => 1,
        },
        EarlyPredicate::IsNull | EarlyPredicate::IsNotNull => 0,
        EarlyPredicate::Cmp { .. } | EarlyPredicate::Between { .. } => 1,
        EarlyPredicate::InSet(vals) => {
            if vals.len() <= 4 {
                1
            } else {
                2
            }
        }
        EarlyPredicate::Like(_) | EarlyPredicate::NotLike(_) => 6,
    }
}

pub fn collect_early_stages(
    proj_indices: &[usize],
    full_schema: &Schema,
    rg_meta: &RowGroupMetaData,
    file_meta: Option<&FileMetaData>,
    runtime_filters: &[RuntimeFilter],
    scan_filters: &[Expr],
) -> Vec<FilterStage> {
    let mut col_idx_to_out_pos: HashMap<usize, usize> = HashMap::with_capacity(proj_indices.len());
    for (pos, &schema_idx) in proj_indices.iter().enumerate() {
        col_idx_to_out_pos.entry(schema_idx).or_insert(pos);
    }

    let mut cached_stats: HashMap<usize, (bool, Option<ColumnStats>)> = HashMap::new();
    let mut grouped: HashMap<usize, Vec<EarlyPredicate>> = HashMap::new();
    let push_pred = |col_idx: usize, pred: EarlyPredicate| {
        let dt = &full_schema.field(col_idx).data_type;
        let (non_null, col_stats) = cached_stats.entry(col_idx).or_insert_with(|| {
            let col_order = file_meta.map(|meta| meta.column_order(col_idx));
            let column = rg_meta.column(col_idx);
            let non_null = column.column_descr().max_def_level() == 0
                || column.statistics().and_then(|s| s.null_count_opt()) == Some(0);
            let stats = extract_rg_col_stats_with_order(rg_meta, col_idx, dt, col_order);
            (non_null, stats)
        });
        if is_rg_tautology(&pred, dt, *non_null, col_stats.as_ref()) {
            return;
        }
        grouped.entry(col_idx).or_default().push(pred);
    };

    for_each_early_predicate(
        scan_runtime_filters(runtime_filters),
        scan_filters,
        full_schema,
        |expr| shifted::at_row_group(expr, full_schema, rg_meta, file_meta?),
        push_pred,
    );

    let mut stages: Vec<FilterStage> = grouped
        .into_iter()
        .map(|(col_idx, mut preds)| {
            let (non_null, col_stats) = cached_stats
                .get(&col_idx)
                .map(|(nn, st)| (*nn, st.as_ref()))
                .unwrap_or((false, None));
            let dt = &full_schema.field(col_idx).data_type;
            if preds.len() > 1 {
                preds.sort_by_key(|p| {
                    let sel =
                        stage_rg_selectivity(std::slice::from_ref(p), dt, non_null, col_stats);
                    let work = pred_probe_words(p).max(1) as f64;
                    let reject = (1.0 - sel).max(0.0);
                    let cost = if reject > 0.0 {
                        work / reject
                    } else {
                        f64::INFINITY
                    };
                    (sel > 0.0, cost.to_bits())
                });
            }
            FilterStage {
                col_idx,
                output_pos: col_idx_to_out_pos.get(&col_idx).copied(),
                est_selectivity: stage_rg_selectivity(&preds, dt, non_null, col_stats),
                compressed_bytes: rg_meta.column(col_idx).compressed_size(),
                preds,
            }
        })
        .collect();
    if stages.len() > 1 {
        let rg_rows = rg_meta.num_rows().max(0);
        stages.sort_by_key(|s| {
            let column = rg_meta.column(s.col_idx);
            let probe_words: i64 = s.preds.iter().map(pred_probe_words).sum();
            let probe_bytes =
                rg_rows.saturating_mul(probe_words.saturating_mul(size_of::<u64>() as i64));
            let work = (s.compressed_bytes.max(0) as f64)
                + (column.uncompressed_size().max(0) as f64)
                + (probe_bytes.max(0) as f64);
            let reject = (1.0 - s.est_selectivity).max(0.0);
            let cost = if reject > 0.0 {
                work / reject
            } else {
                f64::INFINITY
            };
            (s.est_selectivity > 0.0, cost.to_bits(), s.col_idx)
        });
    }
    stages
}

/// Extracts `(table_col_idx, predicates)` for exact scan & runtime filter evaluation
/// against an already-adapted `RowVector` (e.g. evolved Iceberg files or equality deletes).
pub fn collect_table_early_predicates(
    full_schema: &Schema,
    runtime_filters: &[RuntimeFilter],
    scan_filters: &[Expr],
) -> Vec<(usize, Vec<EarlyPredicate>)> {
    let mut grouped: HashMap<usize, Vec<EarlyPredicate>> = HashMap::new();
    for_each_early_predicate(
        runtime_filters,
        scan_filters,
        full_schema,
        |_| None,
        |col_idx, pred| {
            grouped.entry(col_idx).or_default().push(pred);
        },
    );
    let mut out: Vec<(usize, Vec<EarlyPredicate>)> = grouped.into_iter().collect();
    out.sort_by_key(|(col_idx, _)| *col_idx);
    out
}

fn scalar_as_i128(sv: &ScalarValue, dt: Option<&DataType>) -> Option<i128> {
    if let Some(target @ DataType::Decimal(..)) = dt {
        let cast = if sv.data_type() == *target {
            sv.clone()
        } else {
            sv.cast_to(target).ok()?
        };
        return match cast {
            ScalarValue::Decimal128(v, ..)
                if cast
                    .sql_partial_cmp(sv)
                    .is_some_and(std::cmp::Ordering::is_eq) =>
            {
                Some(v)
            }
            _ => None,
        };
    }
    match sv {
        ScalarValue::Int8(v) => Some(i128::from(*v)),
        ScalarValue::Int16(v) => Some(i128::from(*v)),
        ScalarValue::Int32(v) | ScalarValue::Date32(v) => Some(i128::from(*v)),
        ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => Some(i128::from(*v)),
        ScalarValue::UInt8(v) => Some(i128::from(*v)),
        ScalarValue::UInt16(v) => Some(i128::from(*v)),
        ScalarValue::UInt32(v) => Some(i128::from(*v)),
        ScalarValue::UInt64(v) => Some(i128::from(*v)),
        ScalarValue::Decimal128(v, ..) if dt.is_none() => Some(*v),
        _ => None,
    }
}

fn rg_int_bounds(col_stats: Option<&ColumnStats>, dt: Option<&DataType>) -> Option<(i128, i128)> {
    let st = col_stats?;
    let min = st.min.as_ref()?;
    let max = st.max.as_ref()?;
    if min.data_type() != max.data_type() {
        return None;
    }
    let lo = scalar_as_i128(min, dt)?;
    let hi = scalar_as_i128(max, dt)?;
    (hi >= lo).then_some((lo, hi))
}

/// A range-only integer runtime filter passes every value within its bounds. Exact
/// bitsets and Bloom filters can still reject such a value, and `Empty` rejects all.
fn covers_int_runtime_range(
    rf: &RuntimeFilter,
    dt: &DataType,
    stats: Option<&ColumnStats>,
) -> bool {
    let (min, max) = match &rf.kind {
        RuntimeFilterKind::Int {
            min,
            max,
            membership: IntMembership::RangeOnly,
            ..
        } => (i128::from(*min), i128::from(*max)),
        _ => return false,
    };
    // Decimal statistics are unscaled, so the bounds must carry the column's scale.
    if matches!(dt, DataType::Decimal(..)) && rf.logical_type() != Some(dt) {
        return false;
    }
    rg_int_bounds(stats, Some(dt)).is_some_and(|(lo, hi)| min <= lo && hi <= max)
}

/// The estimated pass rate can round to one even when an endpoint fails the predicate.
fn covers_int_range(
    op: BinaryOp,
    lit: &ScalarValue,
    dt: &DataType,
    stats: Option<&ColumnStats>,
) -> bool {
    let Some(((lo, hi), value)) = rg_int_bounds(stats, Some(dt)).zip(scalar_as_i128(lit, Some(dt)))
    else {
        return false;
    };
    match op {
        BinaryOp::Lt => hi < value,
        BinaryOp::LtEq => hi <= value,
        BinaryOp::Gt => lo > value,
        BinaryOp::GtEq => lo >= value,
        _ => false,
    }
}

fn estimate_rg_int_overlap(rg_lo: i128, rg_hi: i128, pred_lo: i128, pred_hi: i128) -> f64 {
    if rg_hi < rg_lo || pred_hi < pred_lo || pred_hi < rg_lo || pred_lo > rg_hi {
        return 0.0;
    }
    let ov_lo = rg_lo.max(pred_lo);
    let ov_hi = rg_hi.min(pred_hi);
    let rg_span = rg_hi.abs_diff(rg_lo) as f64 + 1.0;
    let ov_span = ov_hi.abs_diff(ov_lo) as f64 + 1.0;
    (ov_span / rg_span).clamp(1e-6, 1.0)
}

fn estimate_int_rf_selectivity(
    estimated_selectivity: f64,
    min: i128,
    max: i128,
    has_exact_or_bloom: bool,
    col_stats: Option<&ColumnStats>,
) -> f64 {
    let clamped = estimated_selectivity.clamp(1e-6, 1.0);
    if let Some((rg_lo, rg_hi)) = rg_int_bounds(col_stats, None) {
        let range_sel = estimate_rg_int_overlap(rg_lo, rg_hi, min, max);
        return if has_exact_or_bloom {
            range_sel.min(clamped)
        } else {
            range_sel
        };
    }
    clamped
}

pub(crate) fn estimate_rf_rg_selectivity(
    rf: &RuntimeFilter,
    col_stats: Option<&ColumnStats>,
) -> f64 {
    match &rf.kind {
        RuntimeFilterKind::Empty => 0.0,
        RuntimeFilterKind::Int {
            min,
            max,
            membership,
            ..
        } => estimate_int_rf_selectivity(
            rf.estimated_selectivity,
            i128::from(*min),
            i128::from(*max),
            !matches!(membership, IntMembership::RangeOnly),
            col_stats,
        ),
        RuntimeFilterKind::Utf8 { .. } | RuntimeFilterKind::Range { .. } => {
            rf.estimated_selectivity.clamp(1e-6, 1.0)
        }
    }
}

#[cfg(feature = "test-utils")]
pub(crate) fn estimate_cmp_rg_selectivity(
    op: BinaryOp,
    lit: &ScalarValue,
    col_stats: Option<&ColumnStats>,
) -> Option<f64> {
    if op == BinaryOp::Eq {
        return None;
    }
    let (rg_lo, rg_hi) = rg_int_bounds(col_stats, None)?;
    let (lo, hi) = cmp_int_interval(op, lit, None)?;
    Some(estimate_rg_int_overlap(rg_lo, rg_hi, lo, hi))
}

fn push_unique_col(out: &mut Vec<usize>, col_idx: usize) {
    if !out.contains(&col_idx) {
        out.push(col_idx);
    }
}

/// Generic adaptive column prefetch planner returning `(eager_cols, deferred_cols)`:
/// - If unfiltered or (`expected_surviving >= 1.0` and `!force_defer_payload`): prefetch ALL filter
///   + projected columns together (`deferred_cols` is empty).
/// - Otherwise (ultra-selective or `force_defer_payload`): prefetch only the prefix of filter
///   stages needed to drop expected surviving rows below `1.0` and place remaining filter +
///   projected columns into `deferred_cols`.
pub fn select_prefetch_columns_by<T>(
    proj_indices: &[usize],
    stages: &[T],
    rows: usize,
    col_of: impl Fn(&T) -> usize,
    sel_of: impl Fn(&T) -> f64,
    force_defer_payload: bool,
) -> (Vec<usize>, Vec<usize>) {
    let mut eager = Vec::with_capacity(proj_indices.len() + stages.len());
    let mut deferred = Vec::new();
    if stages.is_empty() {
        for &ci in proj_indices {
            push_unique_col(&mut eager, ci);
        }
        return (eager, deferred);
    }

    let combined_sel: f64 = stages.iter().map(&sel_of).product();
    let expected_surviving = combined_sel * (rows as f64);
    if expected_surviving >= 1.0 && !force_defer_payload {
        for stage in stages {
            push_unique_col(&mut eager, col_of(stage));
        }
        for &ci in proj_indices {
            push_unique_col(&mut eager, ci);
        }
        return (eager, deferred);
    }

    // Selective regime: prefetch filter columns up to the stage that drops E[rows] < 1.0.
    let mut running_expected = rows as f64;
    let mut eager_cut = 0usize;
    for (idx, stage) in stages.iter().enumerate() {
        push_unique_col(&mut eager, col_of(stage));
        running_expected *= sel_of(stage);
        eager_cut = idx + 1;
        if running_expected < 1.0 {
            break;
        }
    }
    for stage in &stages[eager_cut..] {
        let ci = col_of(stage);
        if !eager.contains(&ci) {
            push_unique_col(&mut deferred, ci);
        }
    }
    for &ci in proj_indices {
        if !eager.contains(&ci) {
            push_unique_col(&mut deferred, ci);
        }
    }
    (eager, deferred)
}

/// Adaptive column prefetch planner for a surviving row group:
/// - If unfiltered or expected surviving rows per RG `>= 1.0`: prefetch ALL filter + projected
///   columns in ONE coalesced/parallel lookahead batch (hides 100% of TTFB while CPU still does
///   staged late materialization).
/// - If ultra-selective (`expected_surviving < 1.0`): prefetch only the prefix of filter stages
///   needed to drop expected surviving rows below `1.0`, withholding payload columns so zero-match
///   row groups never transfer payload bytes.
pub fn select_prefetch_columns(
    proj_indices: &[usize],
    stages: &[FilterStage],
    rg_rows: usize,
) -> Vec<usize> {
    select_prefetch_columns_by(
        proj_indices,
        stages,
        rg_rows,
        |s| s.col_idx,
        |s| s.est_selectivity,
        false,
    )
    .0
}
