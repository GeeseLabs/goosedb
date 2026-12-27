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

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::DataRange;

use crate::eval_expr_range_with;

#[derive(Debug, Clone, PartialEq)]
pub struct ColumnStats {
    pub min: Option<ScalarValue>,
    pub max: Option<ScalarValue>,
    pub null_count: Option<u64>,
    pub nan_count: Option<u64>,
}

impl ColumnStats {
    pub fn exact(val: ScalarValue) -> Self {
        Self {
            min: Some(val.clone()),
            max: Some(val),
            null_count: Some(0),
            nan_count: None,
        }
    }

    pub fn merge(&self, other: &Self) -> Self {
        let min = match (&self.min, &other.min) {
            (Some(a), Some(b)) => Some(if a <= b { a.clone() } else { b.clone() }),
            (Some(a), None) | (None, Some(a)) => Some(a.clone()),
            (None, None) => None,
        };
        let max = match (&self.max, &other.max) {
            (Some(a), Some(b)) => Some(if a >= b { a.clone() } else { b.clone() }),
            (Some(a), None) | (None, Some(a)) => Some(a.clone()),
            (None, None) => None,
        };
        let null_count = match (self.null_count, other.null_count) {
            (Some(a), Some(b)) => Some(a + b),
            _ => None,
        };
        Self {
            min,
            max,
            null_count,
            nan_count: self
                .nan_count
                .zip(other.nan_count)
                .and_then(|(a, b)| a.checked_add(b)),
        }
    }

    /// Converts column min/max/null statistics into a [`DataRange`] for unified `eval_range`
    /// pruning through `goose-function`.
    pub fn to_data_range(&self, data_type: &DataType) -> Option<DataRange> {
        let contains_null = self.null_count.is_none_or(|c| c > 0);
        if self.min.is_none() && self.max.is_none() {
            return None;
        }
        // Physical upper bounds may omit NaNs. SQL orders NaN last, so a finite
        // maximum alone cannot exclude it during pruning.
        let max = match (data_type, self.max.as_ref()) {
            (_, max) if self.nan_count == Some(0) => max,
            (DataType::Float32, Some(_)) => Some(&ScalarValue::Float32(f32::NAN)),
            (DataType::Float64, Some(_)) => Some(&ScalarValue::Float64(f64::NAN)),
            (_, max) => max,
        };
        DataRange::from_min_max(data_type, self.min.as_ref(), max, contains_null)
    }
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
        self.nans = self
            .nans
            .zip(stats.nan_count)
            .and_then(|(a, b)| a.checked_add(b));
        if count == 0
            || stats.null_count == Some(count)
            || stats
                .nan_count
                .is_some_and(|n| n.checked_add(stats.null_count.unwrap_or(0)) == Some(count))
        {
            return true;
        }
        match stats.min.zip(stats.max) {
            Some((lo, hi)) if self.complete => {
                self.bounds = Some(match self.bounds.take() {
                    Some((old_lo, old_hi)) => (old_lo.min(lo), old_hi.max(hi)),
                    None => (lo, hi),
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
