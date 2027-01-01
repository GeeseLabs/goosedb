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

//! Format-agnostic column zone-map statistics, range aggregation, and `eval_range` pruning.

use std::cmp::Ordering;

use goose_ir::BinaryOp;
use goose_ir::ColumnLengthStats;
use goose_ir::ColumnStatistics;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
pub use goose_vector::DataRange;
use goose_vector::NullRange;
use goose_vector::runtime_filter::IntFilterWidth;
use goose_vector::runtime_filter::IntMembership;
use goose_vector::runtime_filter::RuntimeFilterKind;

use crate::eval_expr_range_with;
use crate::predicate::EarlyPredicate;
use crate::predicate::sparse_keys_exclude_scalars;

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnStats {
    pub min: Option<ScalarValue>,
    pub max: Option<ScalarValue>,
    pub null_count: Option<u64>,
    pub nan_count: Option<u64>,
}

impl ColumnStats {
    pub fn from_ir(stats: &ColumnStatistics) -> Self {
        Self {
            min: stats.min_value.clone(),
            max: stats.max_value.clone(),
            null_count: stats.null_count,
            nan_count: stats.nan_count,
        }
    }

    pub fn exact(val: ScalarValue) -> Self {
        if val.is_null() {
            return Self {
                min: None,
                max: None,
                null_count: None,
                nan_count: Some(0),
            };
        }
        let nan_count = (!is_nan(&val)).then_some(0);
        Self {
            min: Some(val.clone()),
            max: Some(val),
            null_count: Some(0),
            nan_count,
        }
    }

    /// Statistics of two units taken together.
    ///
    /// A bound of the result covers both units, so a bound missing on either side is missing from
    /// the result. A NaN bound says nothing about the finite values: it counts as missing, and a
    /// NaN count that denies it becomes unknown.
    pub fn merge(&self, other: &Self) -> Self {
        let bound = |a: Option<&ScalarValue>, b: Option<&ScalarValue>, keep_right: Ordering| {
            let (a, b) = (finite_bound(a)?, finite_bound(b)?);
            Some(if b.cmp(a) == keep_right { b } else { a }.clone())
        };
        let count = |a: Option<u64>, b: Option<u64>| a?.checked_add(b?);
        Self {
            min: bound(self.min.as_ref(), other.min.as_ref(), Ordering::Less),
            max: bound(self.max.as_ref(), other.max.as_ref(), Ordering::Greater),
            null_count: count(self.null_count, other.null_count),
            nan_count: count(self.known_nan_count(), other.known_nan_count()),
        }
    }

    /// The NaN count, unless a NaN bound contradicts a count of zero.
    fn known_nan_count(&self) -> Option<u64> {
        let has_nan_bound = [&self.min, &self.max].into_iter().flatten().any(is_nan);
        self.nan_count.filter(|&count| count > 0 || !has_nan_bound)
    }

    /// Converts column min/max/null statistics into a [`DataRange`] for unified `eval_range`
    /// pruning through `goose-function`.
    pub fn to_data_range(&self, data_type: &DataType) -> Option<DataRange> {
        let contains_null = self.null_count.is_none_or(|c| c > 0);
        if self.min.is_none() && self.max.is_none() {
            return None;
        }
        // Physical upper bounds may omit NaNs. SQL orders NaN last, so only a zero NaN count
        // lets a finite maximum exclude it. The float order has end points of its own, which
        // stand in for a missing or NaN bound.
        let has_nan = self.known_nan_count() != Some(0);
        let float_ends = match data_type {
            DataType::Float32 => Some((
                ScalarValue::Float32(f32::NEG_INFINITY),
                ScalarValue::Float32(if has_nan { f32::NAN } else { f32::INFINITY }),
            )),
            DataType::Float64 => Some((
                ScalarValue::Float64(f64::NEG_INFINITY),
                ScalarValue::Float64(if has_nan { f64::NAN } else { f64::INFINITY }),
            )),
            _ => None,
        };
        let Some((lowest, highest)) = float_ends else {
            return DataRange::from_min_max(
                data_type,
                self.min.as_ref(),
                self.max.as_ref(),
                contains_null,
            );
        };
        let min = finite_bound(self.min.as_ref()).unwrap_or(&lowest);
        let max = finite_bound(self.max.as_ref())
            .filter(|_| !has_nan)
            .unwrap_or(&highest);
        DataRange::from_min_max(data_type, Some(min), Some(max), contains_null)
    }

    /// Converts partition-level column statistics (with exact partition row count) into a
    /// [`DataRange`], preserving all-NULL partitions as `DataRange::all_null` and rejecting
    /// inverted non-NaN bounds.
    pub fn to_partition_range(&self, data_type: &DataType, num_rows: u64) -> Option<DataRange> {
        if self.null_count == Some(num_rows) {
            return Some(DataRange::all_null(data_type));
        }
        if let (Some(lo), Some(hi)) = (
            finite_bound(self.min.as_ref()),
            finite_bound(self.max.as_ref()),
        ) && lo.sql_partial_cmp(hi).is_none_or(Ordering::is_gt)
        {
            return None;
        }
        self.to_data_range(data_type)
    }
}

/// Converts exact persisted [`ColumnLengthStats`] for one partition into an `Int32` [`DataRange`]
/// suitable for `eval_expr_range_with` over `LENGTH` / `OCTET_LENGTH`.
pub fn column_length_to_range(
    ls: &ColumnLengthStats,
    use_byte_len: bool,
    num_rows: u64,
) -> Option<DataRange> {
    if !ls.exact {
        return None;
    }
    if !ls.has_non_null || ls.null_count == num_rows {
        return Some(DataRange::all_null(&DataType::Int32));
    }
    let (lo, hi) = if use_byte_len {
        (ls.min_byte_len, ls.max_byte_len)
    } else {
        (ls.min_char_len, ls.max_char_len)
    };
    let (Ok(lo), Ok(hi)) = (i32::try_from(lo), i32::try_from(hi)) else {
        return None;
    };
    if lo > hi {
        return None;
    }
    Some(DataRange::Int32(NullRange::new(
        (lo, hi),
        ls.null_count > 0,
    )))
}

/// Builds a boolean [`DataRange`] carrying only exact nullability (`has_non_null`,
/// `contains_null`) for `IS NULL` / `IS NOT NULL` evaluation when min/max value bounds are absent.
pub fn nullability_range(has_non_null: bool, contains_null: bool) -> DataRange {
    if !has_non_null {
        DataRange::all_null(&DataType::Boolean)
    } else {
        DataRange::Boolean(NullRange::new((false, true), contains_null))
    }
}

/// Returns `true` when this boolean range evaluates strictly to `true` (never `false` or `NULL`).
pub fn range_is_always_true(range: &DataRange) -> bool {
    matches!(
        range,
        DataRange::Boolean(NullRange::Range {
            range: (true, true),
            contains_null: false,
        })
    )
}

/// Drops the `NULL` possibility from `range`, returning `None` if the range is strictly all-NULL.
pub fn range_without_nulls(range: &DataRange) -> Option<DataRange> {
    let (lo, hi, _) = range.to_min_max();
    DataRange::from_min_max(&range.data_type(), lo.as_ref(), hi.as_ref(), false)
}

pub(crate) fn is_nan(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::Float32(v) => v.is_nan(),
        ScalarValue::Float64(v) => v.is_nan(),
        _ => false,
    }
}

/// A bound on the values other than NaN.
fn finite_bound(bound: Option<&ScalarValue>) -> Option<&ScalarValue> {
    bound.filter(|value| !is_nan(value))
}

/// Inclusive width of two physical integer endpoints. A full-width domain may span
/// 2^64 values; the observed row count still fits in u64.
pub fn integer_domain_span(lo: i128, hi: i128) -> Option<u64> {
    let width = hi.checked_sub(lo)?.checked_add(1)?;
    u64::try_from(width.min(i128::from(u64::MAX)))
        .ok()
        .filter(|n| *n > 0)
}

/// Streaming accumulator that combines complete per-file/per-unit column bounds into
/// whole-table planning statistics without materializing all manifest entries at once.
///
/// An all-NULL or all-NaN unit contributes to null/nan counts without widening the value
/// range. Any missing non-null bounds mark the range incomplete so partial metadata can
/// never masquerade as whole-table bounds.
#[derive(Debug, Clone)]
pub struct PlanningStatsAccumulator {
    rows: u64,
    nulls: Option<u64>,
    nans: Option<u64>,
    bounds: Option<(ScalarValue, ScalarValue)>,
    complete: bool,
    valid: bool,
}

impl Default for PlanningStatsAccumulator {
    fn default() -> Self {
        Self::new()
    }
}

impl PlanningStatsAccumulator {
    pub fn new() -> Self {
        Self {
            rows: 0,
            nulls: Some(0),
            nans: Some(0),
            bounds: None,
            complete: true,
            valid: true,
        }
    }

    /// Feeds one unit's row count and column statistics. Passing `None` (or overflowing
    /// total row count) invalidates the accumulator so [`Self::finish`] returns `None`.
    pub fn push(&mut self, unit: Option<(u64, ColumnStats)>) -> bool {
        if !self.valid {
            return false;
        }
        let Some((count, stats)) = unit else {
            self.valid = false;
            return false;
        };
        let Some(rows) = self.rows.checked_add(count) else {
            self.valid = false;
            return false;
        };
        self.rows = rows;
        self.nulls = self
            .nulls
            .zip(stats.null_count)
            .and_then(|(a, b)| a.checked_add(b));
        let known_nans = stats.known_nan_count();
        self.nans = self
            .nans
            .zip(known_nans)
            .and_then(|(a, b)| a.checked_add(b));
        if count == 0
            || stats.null_count == Some(count)
            || known_nans
                .is_some_and(|n| n.checked_add(stats.null_count.unwrap_or(0)) == Some(count))
        {
            return true;
        }
        match finite_bound(stats.min.as_ref()).zip(finite_bound(stats.max.as_ref())) {
            Some((lo, hi)) if self.complete => {
                self.bounds = Some(match self.bounds.take() {
                    Some((old_lo, old_hi)) => (old_lo.min(lo.clone()), old_hi.max(hi.clone())),
                    None => (lo.clone(), hi.clone()),
                });
            }
            _ => self.complete = false,
        }
        true
    }

    pub fn finish(self) -> Option<goose_ir::ColumnStatistics> {
        if !self.valid {
            return None;
        }
        let (min_value, max_value) = if self.complete {
            self.bounds.unzip()
        } else {
            (None, None)
        };
        let distinct_count = match min_value.as_ref().zip(max_value.as_ref()) {
            Some((lo, hi)) if lo == hi && !lo.data_type().is_float() => Some(1),
            Some((lo, hi)) => lo
                .as_integer()
                .zip(hi.as_integer())
                .and_then(|(a, b)| integer_domain_span(a, b)),
            None if self.nulls == Some(self.rows) => Some(0),
            _ => None,
        }
        .map(|n| {
            n.saturating_add(u64::from(self.nulls != Some(0)))
                .min(self.rows)
        });
        Some(goose_ir::ColumnStatistics {
            min_value,
            max_value,
            null_count: self.nulls,
            nan_count: self.nans,
            distinct_count: distinct_count.map(|limit| goose_ir::stats::Estimate::Upper {
                limit,
                source: goose_ir::stats::Provenance::ColumnRange,
            }),
        })
    }
}

/// Combines complete per-unit bounds for planning. An all-NULL unit contributes to
/// null counts but cannot widen the value range. Any missing non-null bounds keep
/// the range unknown, so a partial cache can never look like a whole-table statistic.
pub fn planning_stats(
    units: impl Iterator<Item = Option<(u64, ColumnStats)>>,
) -> Option<goose_ir::ColumnStatistics> {
    let mut acc = PlanningStatsAccumulator::new();
    for unit in units {
        if !acc.push(unit) {
            return None;
        }
    }
    acc.finish()
}

/// Conservative zone-map pruning backed by `goose-function`'s co-located `eval_range`:
/// returns `true` ONLY when `filters` mathematically guarantee that zero rows in a chunk
/// with `col_stats` can match.
pub fn can_prune_with_stats<'a>(
    filters: &[Expr],
    schema: &Schema,
    col_stats: impl Fn(usize) -> Option<&'a ColumnStats>,
) -> bool {
    let range =
        |index: usize| col_stats(index)?.to_data_range(&schema.fields.get(index)?.data_type);
    filters.iter().any(|f| {
        eval_expr_range_with(f, schema, &range).is_some_and(|r| r.is_always_false_or_null())
    })
}

/// Conservative zone-map pruning backed by `goose-function`'s co-located `eval_range`:
/// returns `true` ONLY when `filters` mathematically guarantee that zero rows in a chunk
/// with `col_stats` can match.
pub fn can_prune_with_filters(
    filters: &[Expr],
    schema: &Schema,
    col_stats: &[Option<ColumnStats>],
) -> bool {
    can_prune_with_stats(filters, schema, |index| col_stats.get(index)?.as_ref())
}

// =============================================================================
// Unified Tri-State Column-Statistics Predicate Algebra (Prune | Filter | AlwaysTrue)
// =============================================================================

/// Tri-state outcome of evaluating one or more [`EarlyPredicate`]s against column statistics
/// (file, row group, stripe, or data page).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatsPredicateOutcome {
    /// Mathematically guaranteed that zero rows in the unit can satisfy the predicate(s).
    Prune,
    /// Some rows may match and some may fail; row-level evaluation is required.
    Filter,
    /// Mathematically guaranteed that every row in the unit satisfies the predicate(s).
    AlwaysTrue,
}

impl StatsPredicateOutcome {
    #[inline]
    pub const fn is_pruned(self) -> bool {
        matches!(self, Self::Prune)
    }

    #[inline]
    pub const fn is_always_true(self) -> bool {
        matches!(self, Self::AlwaysTrue)
    }

    #[inline]
    pub const fn may_match(self) -> bool {
        !self.is_pruned()
    }

    /// Conjunction (`AND`) of two tri-state predicate outcomes on the same unit.
    #[inline]
    pub const fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::Prune, _) | (_, Self::Prune) => Self::Prune,
            (Self::AlwaysTrue, Self::AlwaysTrue) => Self::AlwaysTrue,
            _ => Self::Filter,
        }
    }
}

/// Statistics descriptor for one storage unit (file, row group, stripe, or page).
#[derive(Debug, Clone, Copy)]
pub struct ColumnStatsUnit<'a> {
    pub stats: Option<&'a ColumnStats>,
    pub num_rows: Option<u64>,
    pub all_null: bool,
    pub non_null: bool,
}

impl<'a> ColumnStatsUnit<'a> {
    /// Builds a unit descriptor from [`ColumnStats`] and an optional exact row count.
    pub fn from_stats(stats: &'a ColumnStats, num_rows: Option<u64>) -> Self {
        let all_null = num_rows.is_some_and(|n| stats.null_count == Some(n));
        let non_null = stats.null_count == Some(0);
        Self {
            stats: Some(stats),
            num_rows,
            all_null,
            non_null,
        }
    }

    /// Builds a unit descriptor when nullability flags are known independently of [`ColumnStats`]
    /// (e.g. Parquet `is_null_page` / `max_def_level == 0`).
    pub fn from_parts(stats: Option<&'a ColumnStats>, all_null: bool, non_null: bool) -> Self {
        Self {
            stats,
            num_rows: None,
            all_null,
            non_null: non_null || (!all_null && stats.is_some_and(|s| s.null_count == Some(0))),
        }
    }
}

fn scalar_comparable_with_type(sv: &ScalarValue, dt: &DataType) -> bool {
    match (sv, dt) {
        (ScalarValue::Boolean(_), DataType::Boolean)
        | (ScalarValue::Binary(_), DataType::Binary)
        | (ScalarValue::Utf8(_), DataType::Utf8)
        | (ScalarValue::Date32(_), DataType::Date32)
        | (ScalarValue::TimestampMicros(_), DataType::TimestampMicros)
        | (ScalarValue::Decimal128(..), DataType::Decimal(..))
        | (
            ScalarValue::Float32(_) | ScalarValue::Float64(_),
            DataType::Float32 | DataType::Float64,
        )
        | (ScalarValue::Int32(_) | ScalarValue::Int64(_), DataType::Float64) => true,
        _ => dt.is_integer() && sv.data_type().is_integer(),
    }
}

fn usable_bounds(stats: &ColumnStats) -> Option<(&ScalarValue, &ScalarValue)> {
    let (lo, hi) = (stats.min.as_ref()?, stats.max.as_ref()?);
    matches!(
        lo.sql_partial_cmp(hi),
        Some(Ordering::Less | Ordering::Equal)
    )
    .then_some((lo, hi))
}

fn eval_cmp_bounds(
    op: BinaryOp,
    lit: &ScalarValue,
    dt: &DataType,
    min: &ScalarValue,
    max: &ScalarValue,
    allow_always_true: bool,
) -> StatsPredicateOutcome {
    if lit.is_null() {
        return StatsPredicateOutcome::Prune;
    }
    if !scalar_comparable_with_type(lit, dt) {
        return StatsPredicateOutcome::Filter;
    }
    let (Some(lo), Some(hi)) = (min.sql_partial_cmp(lit), max.sql_partial_cmp(lit)) else {
        return StatsPredicateOutcome::Filter;
    };
    let pruned = match op {
        BinaryOp::Eq => lo.is_gt() || hi.is_lt(),
        BinaryOp::NotEq => lo.is_eq() && hi.is_eq(),
        BinaryOp::Lt => lo.is_ge(),
        BinaryOp::LtEq => lo.is_gt(),
        BinaryOp::Gt => hi.is_le(),
        BinaryOp::GtEq => hi.is_lt(),
        _ => false,
    };
    if pruned {
        return StatsPredicateOutcome::Prune;
    }
    if allow_always_true {
        let tautology = match op {
            BinaryOp::Eq => lo.is_eq() && hi.is_eq(),
            BinaryOp::NotEq => hi.is_lt() || lo.is_gt(),
            BinaryOp::Lt => hi.is_lt(),
            BinaryOp::LtEq => hi.is_le(),
            BinaryOp::Gt => lo.is_gt(),
            BinaryOp::GtEq => lo.is_ge(),
            _ => false,
        };
        if tautology {
            return StatsPredicateOutcome::AlwaysTrue;
        }
    }
    StatsPredicateOutcome::Filter
}

fn eval_between_bounds(
    low: &ScalarValue,
    high: &ScalarValue,
    dt: &DataType,
    min: &ScalarValue,
    max: &ScalarValue,
    allow_always_true: bool,
) -> StatsPredicateOutcome {
    eval_cmp_bounds(BinaryOp::GtEq, low, dt, min, max, allow_always_true).and(eval_cmp_bounds(
        BinaryOp::LtEq,
        high,
        dt,
        min,
        max,
        allow_always_true,
    ))
}

fn runtime_int_bound(
    value: i64,
    narrow: bool,
    dt: &DataType,
    logical_type: Option<&DataType>,
) -> Option<ScalarValue> {
    Some(match dt {
        DataType::Decimal(p, s) if !narrow && logical_type == Some(dt) => {
            ScalarValue::Decimal128(value.into(), *p, *s)
        }
        DataType::Date32 if narrow => ScalarValue::Date32(i32::try_from(value).ok()?),
        DataType::TimestampMicros if !narrow => ScalarValue::TimestampMicros(value),
        DataType::Int32 | DataType::Int64 if narrow => {
            ScalarValue::Int32(i32::try_from(value).ok()?)
        }
        DataType::Int32 | DataType::Int64 => ScalarValue::Int64(value),
        _ => return None,
    })
}

fn eval_predicate_on_interval(
    pred: &EarlyPredicate,
    dt: &DataType,
    min: &ScalarValue,
    max: &ScalarValue,
    allow_always_true: bool,
) -> StatsPredicateOutcome {
    match pred {
        EarlyPredicate::Cmp { op, lit } => {
            eval_cmp_bounds(*op, lit, dt, min, max, allow_always_true)
        }
        EarlyPredicate::Between { low, high } => {
            eval_between_bounds(low, high, dt, min, max, allow_always_true)
        }
        EarlyPredicate::InSet(values) => {
            if values.is_empty() {
                return StatsPredicateOutcome::Prune;
            }
            let mut all_pruned = true;
            let mut any_always_true = false;
            for v in values {
                match eval_cmp_bounds(BinaryOp::Eq, v, dt, min, max, allow_always_true) {
                    StatsPredicateOutcome::Prune => {}
                    StatsPredicateOutcome::AlwaysTrue => {
                        all_pruned = false;
                        any_always_true = true;
                    }
                    StatsPredicateOutcome::Filter => {
                        all_pruned = false;
                    }
                }
            }
            if all_pruned {
                StatsPredicateOutcome::Prune
            } else if any_always_true {
                StatsPredicateOutcome::AlwaysTrue
            } else {
                StatsPredicateOutcome::Filter
            }
        }
        EarlyPredicate::Like(pattern) => {
            let (ScalarValue::Utf8(lo), ScalarValue::Utf8(hi)) = (min, max) else {
                return StatsPredicateOutcome::Filter;
            };
            // Literal prefix before the first wildcard or escape character.
            let prefix = &pattern[..pattern.find(['%', '_', '\\']).unwrap_or(pattern.len())];
            if !prefix.is_empty()
                && (hi.as_str() < prefix || (lo.as_str() > prefix && !lo.starts_with(prefix)))
            {
                return StatsPredicateOutcome::Prune;
            }
            if allow_always_true
                && *dt == DataType::Utf8
                && let Some(pure_prefix) = pattern
                    .strip_suffix('%')
                    .filter(|p| !p.contains(['%', '_', '\\']))
                && lo.starts_with(pure_prefix)
                && hi.starts_with(pure_prefix)
            {
                return StatsPredicateOutcome::AlwaysTrue;
            }
            StatsPredicateOutcome::Filter
        }
        EarlyPredicate::Runtime(filter) => {
            if let Some(keys) = filter.sorted_integer_keys(dt)
                && sparse_keys_exclude_scalars(keys, min, max)
            {
                return StatsPredicateOutcome::Prune;
            }
            match &filter.kind {
                RuntimeFilterKind::Empty => StatsPredicateOutcome::Prune,
                RuntimeFilterKind::Int {
                    width,
                    min: rf_lo,
                    max: rf_hi,
                    membership,
                } => {
                    let narrow = *width == IntFilterWidth::Int32;
                    let Some((lo, hi)) =
                        runtime_int_bound(*rf_lo, narrow, dt, filter.logical_type())
                            .zip(runtime_int_bound(*rf_hi, narrow, dt, filter.logical_type()))
                    else {
                        return StatsPredicateOutcome::Filter;
                    };
                    // Exact bitsets and Bloom filters can still reject keys inside [min, max].
                    let range_always_true =
                        allow_always_true && *membership == IntMembership::RangeOnly;
                    eval_between_bounds(&lo, &hi, dt, min, max, range_always_true)
                }
                RuntimeFilterKind::Range {
                    min: rf_lo,
                    max: rf_hi,
                } => eval_between_bounds(rf_lo, rf_hi, dt, min, max, allow_always_true),
                RuntimeFilterKind::Utf8 {
                    min: rf_lo,
                    max: rf_hi,
                    ..
                } => match (min, max) {
                    (ScalarValue::Utf8(lo), ScalarValue::Utf8(hi)) if hi < rf_lo || lo > rf_hi => {
                        StatsPredicateOutcome::Prune
                    }
                    _ => StatsPredicateOutcome::Filter,
                },
            }
        }
        EarlyPredicate::IsNull | EarlyPredicate::IsNotNull | EarlyPredicate::NotLike(_) => {
            StatsPredicateOutcome::Filter
        }
    }
}

/// Evaluates one [`EarlyPredicate`] against column statistics (`unit`), returning a sound
/// tri-state [`StatsPredicateOutcome`] (`Prune | Filter | AlwaysTrue`).
pub fn eval_predicate_on_stats(
    pred: &EarlyPredicate,
    unit: ColumnStatsUnit<'_>,
    dt: &DataType,
) -> StatsPredicateOutcome {
    if unit.num_rows == Some(0) {
        return StatsPredicateOutcome::AlwaysTrue;
    }
    match pred {
        EarlyPredicate::IsNull => {
            return if unit.all_null {
                StatsPredicateOutcome::AlwaysTrue
            } else if unit.non_null {
                StatsPredicateOutcome::Prune
            } else {
                StatsPredicateOutcome::Filter
            };
        }
        EarlyPredicate::IsNotNull => {
            return if unit.all_null {
                StatsPredicateOutcome::Prune
            } else if unit.non_null {
                StatsPredicateOutcome::AlwaysTrue
            } else {
                StatsPredicateOutcome::Filter
            };
        }
        EarlyPredicate::Runtime(filter) if filter.logical_type().is_some_and(|tag| tag != dt) => {
            return StatsPredicateOutcome::Filter;
        }
        _ if unit.all_null => return StatsPredicateOutcome::Prune,
        EarlyPredicate::Runtime(filter) if matches!(filter.kind, RuntimeFilterKind::Empty) => {
            return StatsPredicateOutcome::Prune;
        }
        _ => {}
    }

    let Some(stats) = unit.stats else {
        return StatsPredicateOutcome::Filter;
    };
    let Some((min, max)) = usable_bounds(stats) else {
        return StatsPredicateOutcome::Filter;
    };

    // Never certify AlwaysTrue on float value comparisons (NaN / signed-zero edge cases).
    let allow_always_true = unit.non_null && !dt.is_float();
    let outcome = eval_predicate_on_interval(pred, dt, min, max, allow_always_true);
    if outcome != StatsPredicateOutcome::Prune {
        return outcome;
    }

    // For floating-point columns whose stats omit NaNs, include the NaN singleton interval
    // unless `nan_count == Some(0)` explicitly rules out NaN values.
    if stats.known_nan_count() == Some(0) {
        return StatsPredicateOutcome::Prune;
    }
    let nan = match dt {
        DataType::Float32 => ScalarValue::Float32(f32::NAN),
        DataType::Float64 => ScalarValue::Float64(f64::NAN),
        _ => return StatsPredicateOutcome::Prune,
    };
    if eval_predicate_on_interval(pred, dt, &nan, &nan, false).may_match() {
        StatsPredicateOutcome::Filter
    } else {
        StatsPredicateOutcome::Prune
    }
}

/// Evaluates a conjunction of [`EarlyPredicate`]s on one column unit, returning `Prune` if any
/// predicate prunes the unit, `AlwaysTrue` if every predicate is guaranteed true on every row,
/// and `Filter` otherwise.
pub fn eval_predicates_on_stats(
    preds: &[EarlyPredicate],
    unit: ColumnStatsUnit<'_>,
    dt: &DataType,
) -> StatsPredicateOutcome {
    if preds.is_empty() || unit.num_rows == Some(0) {
        return StatsPredicateOutcome::AlwaysTrue;
    }
    let mut combined = StatsPredicateOutcome::AlwaysTrue;
    for pred in preds {
        combined = combined.and(eval_predicate_on_stats(pred, unit, dt));
        if combined.is_pruned() {
            return StatsPredicateOutcome::Prune;
        }
    }
    combined
}
