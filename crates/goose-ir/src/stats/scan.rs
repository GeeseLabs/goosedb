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

use std::collections::HashMap;
use std::collections::HashSet;

use crate::BinaryOp;
use crate::Expr;
use crate::StatisticsProvider;
use crate::TableScanSpec;
use crate::stats::Estimate;
use crate::stats::Provenance;
use crate::stats::estimate_predicate_selectivity;
use crate::stats::scan_bounds;
/// An equality or IN-list provides a domain bound even without footer distinct-value counts.
pub(crate) fn literal_domain(e: &Expr, name: &str) -> Option<u64> {
    let bare = |e: &Expr| matches!(e, Expr::Column {name: n,..} if n == name);
    match e {
        Expr::BinaryExpr {
            op: BinaryOp::Eq,
            left,
            right,
            ..
        } if (bare(left) && matches!(**right, Expr::Literal(_)))
            || (bare(right) && matches!(**left, Expr::Literal(_))) =>
        {
            Some(1)
        }
        Expr::InList {
            expr,
            list,
            negated: false,
        } if bare(expr) && list.iter().all(|v| matches!(v, Expr::Literal(_))) => {
            Some(list.iter().collect::<HashSet<_>>().len() as u64)
        }
        Expr::BinaryExpr {
            op: BinaryOp::And,
            left,
            right,
            ..
        } => literal_domain(left, name)
            .into_iter()
            .chain(literal_domain(right, name))
            .min(),
        Expr::BinaryExpr {
            op: BinaryOp::Or,
            left,
            right,
            ..
        } => Some(literal_domain(left, name)?.saturating_add(literal_domain(right, name)?)),
        _ => None,
    }
}

/// Default selectivity without column statistics, keeping the tightest conjunct per column.
pub fn default_filter_selectivity(filters: &[Expr]) -> f64 {
    filter_domains(filters, None, None).0
}

fn filter_domains(
    filters: &[Expr],
    scan: Option<(&TableScanSpec, f64)>,
    stats: Option<&dyn StatisticsProvider>,
) -> (f64, Provenance) {
    if filters.is_empty() {
        return (1.0, Provenance::Unfiltered);
    }
    let terms: Vec<_> = filters
        .iter()
        .flat_map(crate::split_conjunction_ref)
        .collect();
    let hints: HashSet<_> = scan
        .into_iter()
        .flat_map(|(s, _)| terms.iter().flat_map(|f| scan_bounds(f, &s.schema)))
        .collect();
    let mut seen = HashSet::new();
    let terms: Vec<_> = terms
        .into_iter()
        .filter(|&f| !hints.contains(f) && seen.insert(f))
        .collect();
    let fallback = |e: &Expr| {
        let mut columns = HashSet::new();
        e.referenced_columns(&mut columns);
        let name = (columns.len() == 1).then(|| columns.into_iter().next().unwrap());
        let rate = name
            .as_ref()
            .and_then(|name| {
                let n = literal_domain(e, name)?;
                let (spec, _) = scan?;
                let ndv = stats?.distinct_estimate(&spec.table_name, name)?;
                let source = match ndv.source() {
                    Provenance::Unspecified => Provenance::LiteralOverNdv,
                    p => p,
                };
                Some(((n as f64 / ndv.point()?.max(1) as f64).min(1.0), source))
            })
            .unwrap_or_else(|| {
                (
                    estimate_predicate_selectivity(e),
                    Provenance::PredicateDefault,
                )
            });
        (name, rate)
    };
    if let Some((spec, base)) = scan
        && let Some(sel) = crate::stats::range_selectivity::conjunction_fraction(
            terms.iter().copied(),
            &spec.schema,
            &|field| Some((stats?.column_stats(&spec.table_name, &field.name)?, base)),
            &|field, literal| {
                (base > 0.0).then_some(())?;
                Some(stats?.equality_rows(&spec.table_name, &field.name, literal)? / base)
            },
            |e| fallback(e).1,
        )
    {
        return sel;
    }
    let mut source = None;
    let mut rates = HashMap::<String, f64>::new();
    let mut other = Vec::new();
    for term in &terms {
        let (name, (rate, origin)) = fallback(term);
        source = Some(origin.combine(source));
        match (name, rate) {
            (Some(name), r) => {
                rates.entry(name).and_modify(|x| *x = x.min(r)).or_insert(r);
            }
            (None, r) => other.push(r),
        }
    }
    other.extend(rates.into_values());
    (
        crate::stats::combine_conjunctive_selectivities(&mut other).clamp(1e-5, 1.0),
        source.unwrap_or(Provenance::PredicateDefault),
    )
}

/// Marginal statistics cannot price a predicate the estimate defaulted on, and
/// multiplying per-column fractions assumes the constrained columns are independent.
fn marginals_misprice(filters: &[Expr], origin: Provenance) -> bool {
    let mut columns = HashSet::new();
    for filter in filters {
        filter.referenced_columns(&mut columns);
    }
    origin.uses_default() || columns.len() > 1
}

/// Base rows and rows after filtering, with independent evidence.
#[derive(Debug, Clone, Copy)]
pub struct RowEstimate {
    pub base: Estimate<f64>,
    pub output: Estimate<f64>,
}

impl RowEstimate {
    pub fn uses_default(self) -> bool {
        self.base.source().uses_default() || self.output.source().uses_default()
    }

    pub fn cardinality(self) -> crate::stats::CardinalityEstimate {
        crate::stats::CardinalityEstimate {
            base_rows: self.base.costing_value(),
            est_rows: self.output.costing_value(),
        }
    }
    pub(crate) fn modeled(rows: crate::stats::CardinalityEstimate, source: Provenance) -> Self {
        Self {
            base: Estimate::Point {
                value: rows.base_rows,
                source,
            },
            output: Estimate::Point {
                value: rows.est_rows,
                source,
            },
        }
    }
}

/// Estimate scan cardinality from a `StatisticsProvider`, optional measured
/// single-equality row count, and optional default base rows.
pub fn scan_cardinality(
    spec: &TableScanSpec,
    filters: &[Expr],
    stats: Option<&dyn StatisticsProvider>,
    matching: Option<f64>,
    fallback: Option<f64>,
) -> Option<RowEstimate> {
    let base = stats
        .and_then(|s| s.table_stats(&spec.table_name)?.num_rows)
        .map(Estimate::as_rows)
        .or_else(|| {
            fallback.map(|value| Estimate::Point {
                value,
                source: Provenance::DefaultBase,
            })
        })
        .or_else(|| {
            matching.map(|value| Estimate::Point {
                value,
                source: Provenance::SourceMatching,
            })
        })?;
    let base_rows = base.costing_value();
    let mut output = if let Some(value) = matching {
        Estimate::Point {
            value,
            source: Provenance::SourceMatching,
        }
    } else {
        let (fraction, origin) = filter_domains(filters, Some((spec, base_rows)), stats);
        let sampled = stats
            .filter(|_| origin != Provenance::Unfiltered && marginals_misprice(filters, origin))
            .and_then(|s| s.sampled_selectivity(&spec.table_name, filters));
        if origin == Provenance::Unfiltered {
            base
        } else if let Some(fraction) = sampled {
            Estimate::Point {
                value: base_rows * fraction.clamp(0.0, 1.0),
                source: Provenance::SampledFilter,
            }
        } else {
            Estimate::Point {
                value: base_rows * fraction,
                source: if (base.source().uses_default()
                    || base.source() == Provenance::SourceMatching)
                    && !origin.uses_default()
                {
                    Provenance::MixedDefault
                } else {
                    origin
                },
            }
        }
    };
    if let Some(n) = spec.limit {
        let limit = Estimate::Upper {
            limit: n as u64,
            source: Provenance::Limit,
        }
        .as_rows();
        if limit.costing_value() < output.costing_value() {
            output = limit;
        }
    }
    if let Estimate::Point {
        value,
        source: point_source,
    } = output
        && let Some((limit, limit_source)) = base.certificate()
    {
        output = Estimate::Capped {
            point: value.min(limit),
            point_source,
            limit,
            limit_source,
        };
    }
    Some(RowEstimate { base, output })
}
