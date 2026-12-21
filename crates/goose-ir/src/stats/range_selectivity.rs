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
use std::collections::BTreeMap;
use std::collections::HashSet;

use super::ColumnHistogram;
use super::ColumnStatistics;
use super::Estimate;
use super::Provenance;
use crate::BinaryOp;
use crate::DataType;
use crate::Expr;
use crate::Field;
use crate::ScalarValue;
use crate::Schema;
use crate::domain::DomainCut as Cut;
use crate::domain::ObservedDomain;
use crate::domain::ProvenDomain;
use crate::properties::MAX_DOMAIN_RANGES;
use crate::properties::widen_domain;

/// Estimates conjunctions using column statistics and a fallback for terms without usable
/// statistics. Returns `None` when the caller can use its existing estimate for all terms.
pub fn estimate_filter_selectivity(
    filters: &[Expr],
    schema: &Schema,
    column_stats: impl Fn(&Field) -> Option<(ColumnStatistics, f64)>,
    fallback: impl Fn(&Expr) -> f64,
) -> Option<f64> {
    with_frequency(filters, schema, column_stats, |_, _| None, fallback)
}

pub fn with_frequency(
    filters: &[Expr],
    schema: &Schema,
    column_stats: impl Fn(&Field) -> Option<(ColumnStatistics, f64)>,
    frequency: impl Fn(&Field, &ScalarValue) -> Option<f64>,
    fallback: impl Fn(&Expr) -> f64,
) -> Option<f64> {
    conjunction_fraction(filters, schema, &column_stats, &frequency, |e| {
        (fallback(e), Provenance::PredicateDefault)
    })
    .map(|x| x.0)
}

/// Add branch estimates only when a common column equals a different non-NULL
/// literal in every arm. Disjointness is proven; selectivity inside each arm
/// still uses the existing estimates for conjunctions.
#[cfg(feature = "test-utils")]
pub fn disjoint_branch_fraction(
    term: &Expr,
    schema: &Schema,
    column_stats: &impl Fn(&Field) -> Option<(ColumnStatistics, f64)>,
    frequency: &impl Fn(&Field, &ScalarValue) -> Option<f64>,
) -> Option<(f64, Provenance)> {
    disjoint_branch_fraction_with_histogram(term, schema, column_stats, &|_| None, frequency)
}

fn disjoint_branch_fraction_with_histogram(
    term: &Expr,
    schema: &Schema,
    column_stats: &impl Fn(&Field) -> Option<(ColumnStatistics, f64)>,
    column_histogram: &impl Fn(&Field) -> Option<ColumnHistogram>,
    frequency: &impl Fn(&Field, &ScalarValue) -> Option<f64>,
) -> Option<(f64, Provenance)> {
    let arms = super::bounds::disjunction_arms(term);
    if arms.len() < 2 {
        return None;
    }
    let mut discriminators = BTreeMap::<usize, HashSet<ScalarValue>>::new();
    for (i, arm) in arms.iter().enumerate() {
        let mut points = BTreeMap::new();
        for term in crate::split_conjunction((*arm).clone()) {
            if let Some((i, d)) = ProvenDomain::from_predicate(&term, schema)
                && let Some(value) = d.singleton_literal()
            {
                points.insert(i, value);
            }
        }
        if i == 0 {
            discriminators.extend(points.into_iter().map(|(k, v)| (k, HashSet::from([v]))));
        } else {
            discriminators.retain(|k, values| points.remove(k).is_some_and(|v| values.insert(v)));
        }
        if discriminators.is_empty() {
            return None;
        }
    }
    let mut sum = 0.0;
    let mut source = None;
    for arm in arms {
        let mut missing = false;
        let (fraction, origin) = conjunction_fraction_with_histogram(
            std::slice::from_ref(arm),
            schema,
            column_stats,
            column_histogram,
            frequency,
            |_| {
                missing = true;
                (1.0, Provenance::PredicateDefault)
            },
        )?;
        sum += fraction;
        source = Some(origin.combine(source));
        if missing {
            return None;
        }
    }
    Some((sum.min(1.0), source?))
}

pub(super) fn conjunction_fraction(
    filters: &[Expr],
    schema: &Schema,
    column_stats: &impl Fn(&Field) -> Option<(ColumnStatistics, f64)>,
    frequency: &impl Fn(&Field, &ScalarValue) -> Option<f64>,
    fallback: impl FnMut(&Expr) -> (f64, Provenance),
) -> Option<(f64, Provenance)> {
    conjunction_fraction_with_histogram(
        filters,
        schema,
        column_stats,
        &|_| None,
        frequency,
        fallback,
    )
}

pub(super) fn conjunction_fraction_with_histogram(
    filters: &[Expr],
    schema: &Schema,
    column_stats: &impl Fn(&Field) -> Option<(ColumnStatistics, f64)>,
    column_histogram: &impl Fn(&Field) -> Option<ColumnHistogram>,
    frequency: &impl Fn(&Field, &ScalarValue) -> Option<f64>,
    mut fallback: impl FnMut(&Expr) -> (f64, Provenance),
) -> Option<(f64, Provenance)> {
    let mut seen = HashSet::new();
    let mut columns = BTreeMap::<usize, (ColumnDistribution, ProvenDomain)>::new();
    let mut remaining = Vec::new();
    for term in filters.iter().cloned().flat_map(crate::split_conjunction) {
        if !seen.insert(term.clone()) {
            continue;
        }
        let estimated =
            ProvenDomain::from_predicate(&term, schema).and_then(|(index, condition)| {
                let field = schema.field(index);
                let condition = widen_domain(condition, MAX_DOMAIN_RANGES);
                let literal = super::literal_domain(&term, &field.name).is_some();
                if let Some((dist, previous)) = columns.get_mut(&index) {
                    if !dist.supports(&condition) {
                        return None;
                    }
                    *previous = widen_domain(previous.intersect(&condition), MAX_DOMAIN_RANGES);
                    dist.literal |= literal;
                } else {
                    let (stats, rows) = column_stats(field)?;
                    let mut dist = ColumnDistribution::new(stats, rows, field);
                    if let Some(hist) = column_histogram(field) {
                        dist = dist.with_histogram(hist);
                    }
                    dist.literal = literal;
                    if !dist.supports(&condition) {
                        return None;
                    }
                    columns.insert(index, (dist, condition));
                }
                Some(())
            });
        if estimated.is_none() {
            remaining.push(term);
        }
    }
    let mut covered: HashSet<_> = columns
        .keys()
        .map(|&idx| schema.field(idx).column_id())
        .filter(|id| id.is_bound())
        .collect();
    let mut used_stats = !columns.is_empty();
    let mut factors = Vec::with_capacity(remaining.len() + columns.len());
    let mut source = None;
    for term in &remaining {
        let mut refs = HashSet::new();
        term.referenced_ids_in(schema, &mut refs);
        if let Some((fraction, origin)) = refs
            .is_disjoint(&covered)
            .then(|| {
                disjoint_branch_fraction_with_histogram(
                    term,
                    schema,
                    column_stats,
                    column_histogram,
                    frequency,
                )
            })
            .flatten()
        {
            covered.extend(refs);
            source = Some(origin.combine(source));
            factors.push(fraction);
            used_stats = true;
        } else {
            let (rate, origin) = fallback(term);
            source = Some(origin.combine(source));
            factors.push(rate);
        }
    }
    if !used_stats {
        return None;
    }
    for (index, (dist, condition)) in columns {
        let (rate, origin) = dist.selectivity(&condition, |v| frequency(schema.field(index), v));
        factors.push(rate);
        source = Some(origin.combine(source));
    }
    Some((
        super::combine_conjunctive_selectivities(&mut factors),
        source?,
    ))
}

/// Fold a union of two overlapping closed numeric intervals using the same
/// lossless endpoint conversion and three-valued calculus as selectivity.
pub fn merge_closed_ranges(left: &Expr, right: &Expr, schema: &Schema) -> Option<Expr> {
    fn exact_number(dt: &DataType) -> bool {
        dt.is_integer() || matches!(dt, DataType::Decimal(..))
    }
    let arm = |expr: &Expr| {
        let comparison = |e: &Expr| matches!(e, Expr::BinaryExpr { op, .. } if op.is_comparison());
        match expr {
            Expr::Between { negated: false, .. } => {}
            Expr::BinaryExpr {
                left,
                op: BinaryOp::And,
                right,
                ..
            } if comparison(left) && comparison(right) => {}
            _ => return None,
        }
        let domain = ProvenDomain::from_predicate(expr, schema)?;
        // A successful parse here proves that every operand is a column or literal.
        // Non-null exact numbers make the predicate two-valued away from a null key.
        let mut unsupported = |e: &Expr| matches!(e, Expr::Literal(v) if v.is_null() || !exact_number(&v.data_type()));
        (!expr.any_expr(&mut unsupported)).then_some(domain)
    };
    let ((i, a), (j, b)) = (arm(left)?, arm(right)?);
    let field = schema.field(i);
    if i != j || a.intersect(&b).is_empty() || !exact_number(&field.data_type) {
        return None;
    }
    let ranges = a.union(&b);
    let [range] = ranges.ranges() else {
        return None;
    };
    let (Cut::Before(lo), Cut::After(hi)) = (range.start(), range.end()) else {
        return None;
    };
    let mut column = crate::properties::resolved_col_ref(schema, i)?;
    // A unique bound ID fixes the slot independently of its display qualifier.
    // For ID-less fields only the spelling checked above is safe.
    if let Expr::Column { id, qualifier, .. } = &mut column
        && id.is_bound()
    {
        qualifier.clone_from(&field.qualifier);
    }
    Some(Expr::Between {
        expr: Box::new(column),
        low: Box::new(Expr::Literal(lo.clone())),
        high: Box::new(Expr::Literal(hi.clone())),
        negated: false,
    })
}

pub struct ColumnDistribution {
    bounds: Option<(ScalarValue, ScalarValue)>,
    observed: ObservedDomain,
    distinct: Option<Estimate<u64>>,
    nan_fraction: Option<f64>,
    default_nulls: bool,
    literal: bool,
    null_fraction: f64,
    histogram: Option<ColumnHistogram>,
}

impl ColumnDistribution {
    pub fn new(stats: ColumnStatistics, rows: f64, field: &Field) -> Self {
        let observed = ObservedDomain::from_stats(&field.data_type, &stats, rows as u64);
        let bounds = stats.min_value.zip(stats.max_value).filter(|(lo, hi)| {
            lo.data_type() == field.data_type
                && hi.data_type() == field.data_type
                && lo
                    .sql_partial_cmp(hi)
                    .is_some_and(|ordering| !ordering.is_gt())
                && position(lo, lo, hi).is_some()
        });
        let null_fraction = if field.nullable {
            stats
                .null_count
                .filter(|_| rows.is_finite() && rows > 0.0)
                .map_or(0.05, |nulls| (nulls as f64 / rows).clamp(0.0, 1.0))
        } else {
            0.0
        };
        Self {
            bounds,
            observed,
            nan_fraction: stats
                .nan_count
                .map(|n| (n as f64 / rows.max(1.0)).min(1.0 - null_fraction)),
            distinct: stats.distinct_count.filter(|n| n.point().is_some()),
            default_nulls: field.nullable && stats.null_count.is_none(),
            literal: false,
            null_fraction,
            histogram: None,
        }
    }

    pub fn with_histogram(mut self, histogram: ColumnHistogram) -> Self {
        self.histogram = Some(histogram);
        self
    }

    pub(super) fn supports(&self, d: &ProvenDomain) -> bool {
        self.bounds.is_some()
            || self.histogram.is_some()
            || self.observed.ranges().is_empty()
            || d.ranges().is_empty()
            || d.ranges() == ProvenDomain::all(d.data_type().clone()).ranges()
    }

    fn point_mass(&self, lo: &ScalarValue, hi: &ScalarValue) -> f64 {
        if lo.sql_partial_cmp(hi).is_some_and(Ordering::is_eq) {
            return 1.0;
        }
        self.distinct
            .map_or(0.05, |n| 1.0 / n.costing_value().max(2) as f64)
    }

    pub fn range_mass(&self, start: &Cut, end: &Cut) -> f64 {
        // The observed domain has already clipped both endpoints.
        let Some((lo, hi)) = &self.bounds else {
            return 1.0;
        };
        let start = start.value().unwrap_or(lo);
        let end = end.value().unwrap_or(hi);
        if let Some((min, max)) = discrete(lo).zip(discrete(hi)) {
            let span = discrete(start).unwrap().abs_diff(discrete(end).unwrap());
            return (span as f64 + 1.0) / (min.abs_diff(max) as f64 + 1.0);
        }
        if start.sql_partial_cmp(end).is_some_and(Ordering::is_eq) {
            return self.point_mass(lo, hi);
        }

        // A point has its own estimate. Adding that mass at every inclusive cut
        // would make the interpolation non-monotonic across nearby values.
        let ratio = |value: &ScalarValue| {
            if value.sql_partial_cmp(lo).is_some_and(Ordering::is_eq) {
                0.0
            } else if value.sql_partial_cmp(hi).is_some_and(Ordering::is_eq) {
                1.0
            } else {
                position(value, lo, hi).unwrap_or_default().clamp(0.0, 1.0)
            }
        };
        (ratio(end) - ratio(start)).max(f64::MIN_POSITIVE)
    }

    pub(super) fn selectivity(
        &self,
        condition: &ProvenDomain,
        frequency: impl Fn(&ScalarValue) -> Option<f64>,
    ) -> (f64, Provenance) {
        let selected = self.observed.intersect(&condition.to_observed());
        let nulls = if selected.may_be_null() {
            self.null_fraction
        } else {
            0.0
        };
        let mut source: Option<Provenance> = None;
        let mut mass = 0.0;
        let ordinary_fraction =
            (1.0 - self.null_fraction - self.nan_fraction.unwrap_or(0.0)).max(0.0);
        for r in selected.ranges() {
            if let Some(v) = r.exact_point() {
                if let Some(f) = frequency(v) {
                    source = Some(Provenance::Distribution.combine(source));
                    mass += f;
                    continue;
                }
                if let Some(hist) = &self.histogram
                    && let Some(f) = hist.point_selectivity(v)
                {
                    source = Some(Provenance::Distribution.combine(source));
                    mass += f;
                    continue;
                }
            }
            if r.exact_point().is_none()
                && let Some(hist) = &self.histogram
                && let Some(f) = hist.range_selectivity(r.start(), r.end())
            {
                source = Some(Provenance::Distribution.combine(source));
                mass += f;
                continue;
            }
            if self.literal
                && r.exact_point().is_some()
                && let Some(ndv) = self.distinct
            {
                let has_known_nan = self.nan_fraction.is_some_and(|f| f > 0.0);
                let ordinary_ndv = if has_known_nan {
                    ndv.costing_value().saturating_sub(1).max(1)
                } else {
                    ndv.costing_value().max(1)
                };
                source = Some(ndv.source().combine(source));
                mass += ordinary_fraction / ordinary_ndv as f64;
                continue;
            }
            let range_source = if r.exact_point().is_some()
                && self
                    .bounds
                    .as_ref()
                    .is_some_and(|(lo, hi)| lo != hi && discrete(lo).is_none())
            {
                self.distinct
                    .map_or(Provenance::MixedDefault, Estimate::source)
            } else {
                Provenance::Distribution
            };
            source = Some(range_source.combine(source));
            mass += self.range_mass(r.start(), r.end()) * ordinary_fraction;
        }
        let mut source = source.unwrap_or(Provenance::Distribution);
        if selected.may_be_nan() {
            // With no count, retain a possible match above the numeric maximum.
            mass += self.nan_fraction.unwrap_or_else(|| {
                if mass == 0.0 {
                    source = Provenance::MixedDefault;
                    0.05
                } else {
                    0.0
                }
            });
        }
        if self.default_nulls && !selected.is_empty() {
            source = Provenance::MixedDefault;
        }
        (
            (mass.min(1.0 - self.null_fraction) + nulls).clamp(0.0, 1.0),
            source,
        )
    }
}

pub(super) fn discrete_value(value: &ScalarValue) -> Option<i128> {
    discrete(value)
}

pub(super) fn scalar_position(
    value: &ScalarValue,
    lo: &ScalarValue,
    hi: &ScalarValue,
) -> Option<f64> {
    position(value, lo, hi)
}

fn discrete(value: &ScalarValue) -> Option<i128> {
    match value {
        ScalarValue::Decimal128(n, ..) => Some(*n),
        ScalarValue::Date32(n) => Some(i128::from(*n)),
        ScalarValue::TimestampMicros(n) => Some(i128::from(*n)),
        n => n.as_integer(),
    }
}

fn position(value: &ScalarValue, lo: &ScalarValue, hi: &ScalarValue) -> Option<f64> {
    if let (Some(x), Some(lo), Some(hi)) = (discrete(value), discrete(lo), discrete(hi)) {
        let span = lo.abs_diff(hi).max(1);
        return Some(lo.abs_diff(x) as f64 / span as f64);
    }
    match (value, lo, hi) {
        (ScalarValue::Float32(x), ScalarValue::Float32(lo), ScalarValue::Float32(hi)) => Some(
            float_fraction(f64::from(*x), f64::from(*lo), f64::from(*hi)),
        ),
        (ScalarValue::Float64(x), ScalarValue::Float64(lo), ScalarValue::Float64(hi)) => {
            Some(float_fraction(*x, *lo, *hi))
        }
        (ScalarValue::Utf8(x), ScalarValue::Utf8(lo), ScalarValue::Utf8(hi)) => {
            let common = lo
                .bytes()
                .zip(hi.bytes())
                .take_while(|(a, b)| a == b)
                .count();
            let prefix_value = |s: &str| {
                let mut bytes = [0; 8];
                for (slot, byte) in bytes.iter_mut().zip(s.bytes().skip(common)) {
                    *slot = byte;
                }
                u64::from_be_bytes(bytes)
            };
            let (x, low, high) = (prefix_value(x), prefix_value(lo), prefix_value(hi));
            Some(x.saturating_sub(low) as f64 / high.saturating_sub(low).max(1) as f64)
        }
        _ => None,
    }
}

fn float_fraction(value: f64, lo: f64, hi: f64) -> f64 {
    let finite = |n: f64| n.clamp(-f64::MAX, f64::MAX);
    let (value, lo, hi) = (finite(value), finite(lo), finite(hi));
    let span = hi - lo;
    if span.is_infinite() {
        (value * 0.5 - lo * 0.5) / (hi * 0.5 - lo * 0.5)
    } else if span > 0.0 {
        (value - lo) / span
    } else if value == hi {
        1.0
    } else {
        0.0
    }
}
