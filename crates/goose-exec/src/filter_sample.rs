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

//! Offline filter selectivity sampler over a bounded slice of a source's storage ranges.
//!
//! Marginal statistics price each conjunct alone and multiply the fractions, so
//! correlated columns, pattern matches and derived expressions can be wrong by
//! orders of magnitude. Evaluating the conjunction on a few stored ranges
//! measures the joint fraction directly. Zone maps first discard ranges that
//! cannot match; only the surviving ranges are sampled and the measured
//! fraction is scaled by the rows they hold.
//!
//! This module performs storage I/O and is intended exclusively for **offline**
//! statistics collection outside logical optimization and physical planning.

use std::collections::BTreeSet;
use std::collections::HashSet;

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::Transformed;
use goose_ir::split_conjunction;
use goose_ir::transform_expr_up_infallible;
use goose_vector::IoMorsel;
use goose_vector::TableSource;

use crate::expr_compile::PreparedFilter;

/// Reads at most this many rows per measurement.
pub const MAX_SAMPLE_ROWS: usize = 65_536;
/// Number of evenly spaced ranges read, so one clustered range does not decide alone.
const SAMPLE_RANGES: usize = 2;
const SAMPLE_BATCH_ROWS: usize = 8_192;
/// A sampled range without a match still bounds the fraction by half a row.
const UNMATCHED_ROWS: f64 = 0.5;

/// Measured joint selectivity of a conjunction and the evidence behind it.
#[derive(Debug, Clone, PartialEq)]
pub struct FilterSample {
    /// Rows the source reports before filtering.
    pub source_rows: u64,
    /// Rows in the storage ranges that zone maps cannot exclude.
    pub surviving_rows: u64,
    pub sampled_rows: u64,
    /// Storage bytes the sampled ranges planned to read, when the source reports them.
    pub sampled_bytes: u64,
    pub matched_rows: u64,
    /// Estimated fraction of `source_rows` that satisfies every conjunct.
    pub fraction: f64,
}

/// Conjuncts of `filters` with storage column names, ordered and deduplicated so
/// logically identical predicates share one cache entry.
pub fn normalize_sample_filters(filters: &[Expr]) -> Vec<Expr> {
    let mut terms: Vec<_> = filters
        .iter()
        .cloned()
        .flat_map(split_conjunction)
        .map(|term| {
            transform_expr_up_infallible(term, &mut |expr| match &expr {
                Expr::Column {
                    name, data_type, ..
                } => Transformed::yes(Expr::Column {
                    id: ColumnId::UNBOUND,
                    qualifier: None,
                    name: name.clone(),
                    data_type: data_type.clone(),
                }),
                _ => Transformed::no(expr),
            })
            .data
        })
        .collect();
    terms.sort_by_cached_key(ToString::to_string);
    terms.dedup();
    terms
}

/// Canonical string key for normalized filter conjuncts.
pub fn sample_predicate_key(terms: &[Expr]) -> String {
    terms
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(" AND ")
}

/// Evaluates normalized `terms` on at most [`MAX_SAMPLE_ROWS`] rows of `source`.
///
/// Returns `None` when the source has no row count, a term references a column
/// the source does not store or contains a subquery, or reading fails.
pub fn sample_filter_selectivity(source: &dyn TableSource, terms: &[Expr]) -> Option<FilterSample> {
    let source_rows = source.estimated_row_count()?.costing_value();
    if source_rows == 0 || terms.is_empty() || terms.iter().any(Expr::contains_subquery) {
        return None;
    }
    let mut names = HashSet::new();
    for term in terms {
        term.referenced_columns(&mut names);
    }
    let schema = source.schema();
    let projection: Vec<usize> = names
        .iter()
        .map(|name| schema.index_of(name))
        .collect::<Option<BTreeSet<_>>>()?
        .into_iter()
        .collect();
    let (ranges, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            Some(&projection),
            terms,
            MAX_SAMPLE_ROWS / SAMPLE_RANGES,
        ))
        .ok()?;
    let surviving_rows: u64 = ranges.iter().map(|r| r.estimated_rows() as u64).sum();
    if surviving_rows == 0 {
        return Some(FilterSample {
            source_rows,
            surviving_rows,
            sampled_rows: 0,
            sampled_bytes: 0,
            matched_rows: 0,
            fraction: 0.0,
        });
    }
    let predicate = goose_ir::combine_conjunction(terms.to_vec())?;
    let prepared_filter = PreparedFilter::default();
    let (mut sampled_rows, mut sampled_bytes, mut matched_rows) = (0_u64, 0_u64, 0_u64);
    for range in evenly_spaced(&ranges, SAMPLE_RANGES) {
        if sampled_rows as usize + range.estimated_rows() > MAX_SAMPLE_ROWS && sampled_rows > 0 {
            break;
        }
        // Sources may already drop rows that fail pushed predicates, so count
        // the planned range rather than the returned rows.
        sampled_rows += range.estimated_rows() as u64;
        sampled_bytes += range.planned_scan_bytes().unwrap_or(0);
        for batch in source.read_morsel(range, SAMPLE_BATCH_ROWS).ok()? {
            let batch = batch.compact();
            matched_rows += prepared_filter
                .eval(&predicate, &batch)
                .ok()?
                .active_count() as u64;
        }
    }
    if sampled_rows == 0 {
        return None;
    }
    let in_range = (matched_rows as f64).max(UNMATCHED_ROWS) / sampled_rows as f64;
    let fraction = (in_range.min(1.0) * surviving_rows as f64 / source_rows as f64).min(1.0);
    Some(FilterSample {
        source_rows,
        surviving_rows,
        sampled_rows,
        sampled_bytes,
        matched_rows,
        fraction,
    })
}

fn evenly_spaced(ranges: &[IoMorsel], count: usize) -> impl Iterator<Item = &IoMorsel> {
    let count = count.min(ranges.len());
    (0..count).map(move |i| &ranges[(2 * i + 1) * ranges.len() / (2 * count)])
}
