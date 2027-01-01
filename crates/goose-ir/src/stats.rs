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

mod bounds;
mod cost;
mod evidence;
pub use cost::CostProfile;
pub use cost::ExchangeStrategy;
pub use cost::JoinCostModel;
pub use cost::JoinExchangeInputs;
pub use cost::PhysicalCost;
pub use cost::join_step_work;
pub use evidence::Estimate;
pub use evidence::Provenance;
pub mod cardinality;
mod join_risk;
pub mod reduction;
mod scan;
pub mod sharing;
pub use scan::RowEstimate;
pub use scan::default_filter_selectivity;
pub use scan::literal_domain;
pub use scan::scan_cardinality;
mod range_selectivity;
pub use bounds::disjunction_arms;
pub use bounds::scan_bounds;
pub use range_selectivity::merge_closed_ranges;
use stacksafe::stacksafe;

use crate::BinaryOp;
use crate::Expr;
use crate::JoinType;
use crate::ScalarFunc;
use crate::ScalarValue;
/// Logical table statistics exposed to the optimizer without binding `goose-ir`
/// to storage or I/O implementations.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableStatistics {
    pub num_rows: Option<Estimate<u64>>,
    pub total_byte_size: Option<u64>,
}

/// Marginal column statistics in the column's SQL type.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ColumnStatistics {
    pub min_value: Option<ScalarValue>,
    pub max_value: Option<ScalarValue>,
    pub null_count: Option<u64>,
    /// Missing counts leave NaN membership unknown.
    pub nan_count: Option<u64>,
    pub distinct_count: Option<Estimate<u64>>,
}

/// Persisted byte and character length bounds for a `Utf8` or `Binary` column, separate from
/// SQL value min/max bounds (`ColumnStatistics`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnLengthStats {
    pub min_byte_len: u32,
    pub max_byte_len: u32,
    pub min_char_len: u32,
    pub max_char_len: u32,
    pub total_rows: u64,
    pub null_count: u64,
    pub has_non_null: bool,
    pub all_ascii: bool,
    pub exact: bool,
}

/// Per-partition (e.g., stripe) length and filter-column statistics used by optimizer
/// partition-bound voting (`MinMaxLengthFold`).
#[derive(Debug, Clone, PartialEq)]
pub struct PartitionLengthSummary {
    pub num_rows: u64,
    /// `true` when row-level deletes may apply to this partition (forces conservative `NoInfo`).
    pub has_deletes: bool,
    /// Persisted length bounds for each requested target length column (in caller order).
    /// `None` indicates missing/legacy stats (`NoInfo` unless the partition is pruned).
    pub length_stats: Vec<Option<ColumnLengthStats>>,
    /// Marginal value statistics for each requested filter column (in caller order).
    pub filter_stats: Vec<Option<ColumnStatistics>>,
}

/// Read-only statistics provider used by cost-based optimization rules and physical planning.
pub trait StatisticsProvider: Send + Sync {
    fn distinct_estimate(&self, table: &str, column: &str) -> Option<Estimate<u64>> {
        self.column_stats(table, column)
            .and_then(|s| s.distinct_count)
            .or_else(|| {
                self.column_distinct_count(table, column)
                    .map(|value| Estimate::Point {
                        value,
                        source: Provenance::Unspecified,
                    })
            })
    }

    /// Domain used for ordinary equality joins. Sources that distinguish NULL
    /// from matchable values can provide the non-NULL domain here.
    fn equi_join_distinct_estimate(&self, table: &str, column: &str) -> Option<Estimate<u64>> {
        self.distinct_estimate(table, column)
    }

    /// Recorded during preparation and read only when explaining a plan.
    fn ignored_statistics(&self, _table: &str) -> Vec<&'static str> {
        Vec::new()
    }
    /// Inclusive non-NULL integer bounds certified for the complete bound source.
    fn integer_bounds(&self, _table: &str, _column: &str) -> Option<(i128, i128)> {
        None
    }

    fn table_stats(&self, table_name: &str) -> Option<TableStatistics>;
    fn column_stats(&self, _table: &str, _column: &str) -> Option<ColumnStatistics> {
        None
    }
    /// Persisted byte/character length range summary for a `Utf8` or `Binary` column when
    /// available across all contributing files without invalidating deletes.
    fn column_length_stats(&self, _table: &str, _column: &str) -> Option<ColumnLengthStats> {
        None
    }
    /// Per-partition length and filter-column statistics for partition-bound aggregate voting.
    /// Returns `None` when the table cannot expose immutable, delete-aware partition summaries.
    fn table_length_partitions(
        &self,
        _table: &str,
        _length_columns: &[&str],
        _filter_columns: &[&str],
    ) -> Option<Vec<PartitionLengthSummary>> {
        None
    }
    /// Estimated matching rows in the unfiltered source, summed over physical splits.
    fn equality_rows(&self, _table: &str, _column: &str, _value: &ScalarValue) -> Option<f64> {
        None
    }
    /// Matching rows when `filters` hold exactly one equality with a literal. Splits can share
    /// values, so their summed frequencies answer it better than table-wide distinct counts.
    fn split_equality_rows(&self, table: &str, filters: &[Expr]) -> Option<f64> {
        let (column, value) = single_equality(filters)?;
        self.equality_rows(table, column, value)
    }
    fn column_distinct_count(&self, _table: &str, _column: &str) -> Option<u64> {
        None
    }
    /// Fraction of source rows satisfying every predicate in `filters`, measured
    /// by evaluating them on a bounded sample of stored rows. Unlike the other
    /// lookups this may read data, so a provider answers only when sampling is
    /// enabled and caches the result for the query's later lookups.
    fn sampled_selectivity(&self, _table: &str, _filters: &[Expr]) -> Option<f64> {
        None
    }

    /// Returns `true` when storage can physically project `projection` of base column `col` on
    /// `table` without decoding full column payloads.
    fn supports_sub_column_projection(
        &self,
        _table: &str,
        _col: usize,
        _projection: crate::ColumnProjection,
    ) -> bool {
        false
    }
}

/// The column and literal of `filters` when every entry repeats one equality.
pub fn single_equality(filters: &[Expr]) -> Option<(&str, &ScalarValue)> {
    let (predicate, rest) = filters.split_first()?;
    let Expr::BinaryExpr {
        left,
        op: BinaryOp::Eq,
        right,
        ..
    } = predicate
    else {
        return None;
    };
    match (left.as_ref(), right.as_ref()) {
        (Expr::Column { name, .. }, Expr::Literal(value))
        | (Expr::Literal(value), Expr::Column { name, .. })
            if rest.iter().all(|other| other == predicate) =>
        {
            Some((name, value))
        }
        _ => None,
    }
}

/// Decoded volume at a nominal row width, rounded once for the whole estimate.
pub fn estimated_bytes(rows: f64, row_bytes: usize) -> u64 {
    (rows * row_bytes as f64).ceil() as u64
}

/// Admission width for cold scans and newly computed variable-width columns.
/// Reserve room for long values until decoded column measurements are available.
pub fn cold_row_bytes(schema: &crate::Schema) -> usize {
    const UNMEASURED_VARIABLE_BYTES: usize = 512;
    schema
        .fields
        .iter()
        .map(|field| {
            if field.data_type.is_variable_width() {
                UNMEASURED_VARIABLE_BYTES
            } else {
                field.data_type.nominal_byte_width()
            }
        })
        .sum::<usize>()
        .max(1)
}

/// A 12-byte hash entry and an 8-byte directory slot at 1.5 slots per row.
pub const HASH_ENTRY_OVERHEAD_BYTES: usize = 24;

/// Retained hash table including the directory and the decoded build payload.
pub fn hash_table_bytes(payload: u64, rows: u64) -> u64 {
    payload.saturating_add(rows.saturating_mul(HASH_ENTRY_OVERHEAD_BYTES as u64))
}

/// Fixed-point denominator for operator and exchange weights.
pub const COST_SCALE_MILLI: u64 = 1_000;

/// Preserve nonzero work for a positive weight, even on a single byte.
pub const fn scale_milli(bytes: u64, weight: u32) -> u64 {
    let scaled = bytes as u128 * weight as u128 / COST_SCALE_MILLI as u128;
    if scaled > u64::MAX as u128 {
        u64::MAX
    } else if scaled == 0 && bytes != 0 && weight != 0 {
        1
    } else {
        scaled as u64
    }
}

/// Exchange prices in equivalent wire bytes. Logical search uses the defaults.
#[derive(Clone, Copy, Debug)]
pub struct ExchangeWeights {
    pub hash_milli: u32,
    pub wire_milli: u32,
    pub build_amp_milli: u32,
    pub overhead_per_worker: u64,
}

impl Default for ExchangeWeights {
    fn default() -> Self {
        Self {
            hash_milli: 1_000,
            wire_milli: 1_000,
            build_amp_milli: 500,
            overhead_per_worker: 64 * 1024,
        }
    }
}

impl ExchangeWeights {
    /// Charge framing and coordination only for a nonempty shuffle.
    pub fn repartition(self, bytes: u64, threshold: u64, workers: usize) -> u64 {
        if bytes == 0 {
            return 0;
        }
        let overhead = (threshold / 256)
            .min(self.overhead_per_worker)
            .saturating_mul(workers.saturating_sub(1) as u64)
            .min(threshold);
        scale_milli(bytes, self.hash_milli).saturating_add(overhead)
    }

    pub fn broadcast_wire(self, bytes: u64, workers: usize) -> u64 {
        scale_milli(replicated_bytes(bytes, workers), self.wire_milli)
    }

    /// Completed exchanges can report different wire and retained build sizes.
    pub fn broadcast(self, wire: u64, build: u64, workers: usize) -> u64 {
        self.broadcast_wire(wire, workers)
            .saturating_add(scale_milli(
                replicated_bytes(build, workers),
                self.build_amp_milli,
            ))
    }

    pub fn broadcast_net(
        self,
        build: u64,
        probe: u64,
        hash: Option<u64>,
        threshold: u64,
        workers: usize,
    ) -> Option<u64> {
        let cost = self.broadcast(build, build, workers);
        let allowed =
            build <= threshold && (build <= threshold / 8 || probe >= build.saturating_mul(2));
        let eligible_tie =
            hash != Some(cost) || (cost > 0 && build <= (threshold / 64).min(256 * 1024));
        (allowed && eligible_tie).then_some(cost)
    }
}

/// Extra copies beyond the worker that owns each input row.
pub fn replicated_bytes(bytes: u64, workers: usize) -> u64 {
    bytes.saturating_mul(workers.saturating_sub(1) as u64)
}

/// Effective cost of hash-repartitioning one or both join inputs.
pub fn repartition_exchange_cost(hash_bytes: u64, threshold: u64, workers: usize) -> u64 {
    ExchangeWeights::default().repartition(hash_bytes, threshold, workers)
}

/// Effective broadcast build threshold bounded by both the worker memory pool
/// and cluster width.
///
/// - `config_limit == 0` stays disabled (`0`).
/// - When `memory_limit_bytes` is bounded (`< u64::MAX`), caps single-build broadcast state at
///   `memory_limit_bytes / 8` so replicating a build table leaves headroom for hash-table overhead,
///   probe state, and concurrent stages.
/// - Above 16 workers, scales down smoothly as `1 / sqrt(workers / 16)` using deterministic
///   fixed-point integer arithmetic (`<=16w -> 1.0x`, `32w -> ~0.71x`, `64w -> 0.50x`, `128w ->
///   ~0.35x`, `256w -> 0.25x`) to curb wide-cluster egress fan-out and N-copy build memory
///   amplification without forcing huge fact shuffles on 16-node clusters.
pub fn effective_broadcast_threshold(
    config_limit: u64,
    memory_limit_bytes: Option<u64>,
    workers: usize,
) -> u64 {
    if config_limit == 0 || workers <= 1 {
        return config_limit;
    }
    let pool_cap = match memory_limit_bytes.filter(|&limit| limit < u64::MAX) {
        Some(limit) => config_limit.min(limit / 8),
        None => config_limit,
    };
    if workers <= 16 || pool_cap == 0 {
        return pool_cap;
    }
    const SCALE_SHIFT: u32 = 10;
    const SCALE_UNIT: u128 = 1u128 << SCALE_SHIFT;
    let denom = (u128::from(workers as u64) * ((SCALE_UNIT * SCALE_UNIT) / 16)).isqrt();
    ((u128::from(pool_cap) * SCALE_UNIT) / denom.max(SCALE_UNIT)) as u64
}

/// Additional cluster-wide CPU and memory amplification from constructing
/// `workers` redundant hash tables for a broadcast build instead of a single
/// hash-partitioned build (`(workers - 1)` extra copies weighted at half a wire
/// byte per duplicated build byte).
pub fn broadcast_build_amplification(build: u64, workers: usize) -> u64 {
    ExchangeWeights::default().broadcast(0, build, workers)
}

/// Estimated total distributed cost of a legal broadcast, combining wire
/// fan-out bytes (`build * (workers - 1)`) with N-copy hash-table build
/// CPU/memory amplification ([`broadcast_build_amplification`]). Physical
/// planning independently checks join type, key coercion and whether a flipped
/// build is representable.
pub fn broadcast_exchange_cost(
    build: u64,
    probe: u64,
    hash: Option<u64>,
    threshold: u64,
    workers: usize,
) -> Option<u64> {
    ExchangeWeights::default().broadcast_net(build, probe, hash, threshold, workers)
}

/// Combine conjunctive predicate selectivities with exponential correlation backoff
/// (`s_0 * s_1^(1/2) * s_2^(1/4) * ...`, ordered most-selective first).
///
/// Single-predicate inputs keep their exact selectivity, and any proven-zero factor
/// short-circuits to `0.0`.
pub fn combine_conjunctive_selectivities(rates: &mut [f64]) -> f64 {
    if rates.is_empty() {
        return 1.0;
    }
    if rates.iter().any(|&r| r.is_finite() && r <= 0.0) {
        return 0.0;
    }
    rates.sort_by(|a, b| a.total_cmp(b));
    let mut acc = 1.0_f64;
    let mut idx = 0usize;
    for &rate in rates.iter() {
        if !rate.is_finite() {
            continue;
        }
        let exp = 0.5_f64.powi(idx.min(4) as i32);
        acc *= rate.clamp(0.0, 1.0).powf(exp);
        idx += 1;
    }
    acc.clamp(0.0, 1.0)
}

/// Decay a column's distinct value count after filtering to `selected_rows` out of `total_rows`
/// (and optional direct range selectivity `col_selectivity` on the column itself) using the
/// Cardenas / Yao occupancy model.
///
/// - When `col_selectivity` is provided (`0.0 < s <= 1.0`), the column's own value domain first
///   contracts proportionally to `s` (`d_eff = (d * s).clamp(1.0, d)`).
/// - Then Cardenas / Yao occupancy computes the expected surviving distinct values when
///   `selected_rows` tuples are drawn from the remaining domain.
fn cardenas_distinct_count(
    distinct: u64,
    total_rows: Option<f64>,
    selected_rows: Option<f64>,
    col_selectivity: Option<f64>,
) -> u64 {
    if distinct == 0 {
        return 0;
    }
    if distinct == 1 {
        return 1;
    }
    let d_base = distinct as f64;
    let d_domain = match col_selectivity {
        Some(s) if s.is_finite() => {
            if s <= 0.0 {
                return 1;
            }
            (d_base * s.min(1.0)).clamp(1.0, d_base)
        }
        _ => d_base,
    };
    let Some(k_raw) = selected_rows.filter(|k| k.is_finite()) else {
        return (d_domain.round() as u64).clamp(1, distinct);
    };
    if k_raw <= 0.0 {
        return 1;
    }
    let k = k_raw.max(1.0);
    let expected = if let Some(n_raw) = total_rows.filter(|n| n.is_finite() && *n > 0.0) {
        let n_eff = match col_selectivity {
            Some(s) if s.is_finite() && s > 0.0 => (n_raw * s.min(1.0)).max(1.0),
            _ => n_raw,
        };
        if k >= n_eff {
            d_domain
        } else if d_domain <= 1.0 {
            1.0
        } else {
            // Yao without-replacement occupancy when bucket size `b = n_eff / d_domain >= 1`,
            // falling back smoothly to Cardenas occupancy `d * (1 - (1 - 1/d)^k)`.
            let b = n_eff / d_domain;
            if b >= 1.0 {
                if k >= n_eff - b {
                    d_domain
                } else {
                    let frac = (k / n_eff).clamp(0.0, 1.0 - f64::EPSILON);
                    let hit = -(b * (-frac).ln_1p()).exp_m1();
                    d_domain * hit.clamp(0.0, 1.0)
                }
            } else {
                let hit = -(k * (-1.0 / d_domain).ln_1p()).exp_m1();
                d_domain * hit.clamp(0.0, 1.0)
            }
        }
    } else if d_domain <= 1.0 {
        1.0
    } else {
        let hit = -(k * (-1.0 / d_domain).ln_1p()).exp_m1();
        d_domain * hit.clamp(0.0, 1.0)
    };
    (expected.min(k).round() as u64).clamp(1, distinct)
}

#[stacksafe]
fn collect_and_selectivities(expr: &Expr, out: &mut Vec<f64>) {
    if let Expr::BinaryExpr {
        left,
        op: BinaryOp::And,
        right,
        ..
    } = expr
    {
        collect_and_selectivities(left, out);
        collect_and_selectivities(right, out);
    } else {
        out.push(estimate_predicate_selectivity(expr));
    }
}

#[stacksafe]
pub fn estimate_predicate_selectivity(expr: &Expr) -> f64 {
    match expr {
        Expr::Literal(ScalarValue::Boolean(true)) => 1.0,
        Expr::Literal(ScalarValue::Boolean(false)) | Expr::Literal(ScalarValue::Null(_)) => 0.0001,
        Expr::IsNull(_) => 0.05,
        Expr::IsNotNull(_) => 0.95,
        Expr::Between { negated, .. } => {
            if *negated {
                0.85
            } else {
                0.15
            }
        }
        Expr::InList { list, negated, .. } => {
            if *negated {
                0.70
            } else if list.is_empty() {
                0.0001
            } else {
                ((list.len() as f64) * 0.05).clamp(0.05, 0.50)
            }
        }
        Expr::UnaryExpr {
            op: crate::UnaryOp::Not,
            expr,
            ..
        } => (1.0 - estimate_predicate_selectivity(expr)).clamp(0.01, 0.99),
        Expr::BinaryExpr {
            left, op, right, ..
        } => match op {
            BinaryOp::And => {
                let mut sels = Vec::new();
                collect_and_selectivities(left, &mut sels);
                collect_and_selectivities(right, &mut sels);
                combine_conjunctive_selectivities(&mut sels).clamp(1e-6, 1.0)
            }
            BinaryOp::Or => {
                let s1 = estimate_predicate_selectivity(left);
                let s2 = estimate_predicate_selectivity(right);
                (1.0 - (1.0 - s1) * (1.0 - s2)).clamp(1e-6, 1.0)
            }
            BinaryOp::Eq => 0.05,
            BinaryOp::NotEq => 0.95,
            BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq => 0.33,
            _ => 0.50,
        },
        Expr::ScalarFunction { func, args, .. }
            if matches!(func, ScalarFunc::Like | ScalarFunc::Contains) =>
        {
            match func {
                ScalarFunc::Contains => 0.20,
                ScalarFunc::Like => match args.get(1) {
                    Some(Expr::Literal(ScalarValue::Utf8(pat))) => {
                        if !pat.is_empty() && pat.chars().all(|c| c == '%') {
                            0.95
                        } else if !pat.contains('%') && !pat.contains('_') {
                            0.05
                        } else if !pat.starts_with('%') && !pat.starts_with('_') {
                            let prefix_len =
                                pat.chars().take_while(|&c| c != '%' && c != '_').count();
                            0.05 + 0.10 * 0.5_f64.powi(prefix_len.saturating_sub(1).min(8) as i32)
                        } else if pat.starts_with('%') && pat.ends_with('%') && pat.len() > 2 {
                            0.20
                        } else {
                            0.25
                        }
                    }
                    _ => 0.50,
                },
                _ => unreachable!(),
            }
        }
        _ => 0.50,
    }
}

/// Estimated output and base row counts used for join ordering and build/probe selection.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CardinalityEstimate {
    pub est_rows: f64,
    pub base_rows: f64,
}

// Extra equalities often correlate with the first key. Cap the discount.
pub fn extra_key_selectivity(extra: usize) -> f64 {
    0.75_f64.powi(extra.min(4) as i32)
}

/// Estimate grouped output from distinct key domains, bounded by the input.
pub fn estimate_group_count(input_rows: f64, key_ndvs: &[Option<u64>]) -> f64 {
    if input_rows <= 0.0 {
        return 0.0;
    }
    let product = key_ndvs
        .iter()
        .try_fold(1.0, |n, key| Some(n * (*key)? as f64));
    product
        .unwrap_or(input_rows * 0.35)
        .max(1.0)
        .min(input_rows)
}

/// Combines per-key distinct counts with exponential backoff
/// (`d0 * d1^0.5 * d2^0.25 ...`) capped by `cap` (a side's base row count).
pub fn damped_composite_domain(ndvs: impl Iterator<Item = f64>, cap: f64) -> f64 {
    let cap = cap.max(1.0);
    let mut acc = 1.0_f64;
    for (idx, d) in ndvs.enumerate() {
        let d = d.max(1.0);
        let factor = if idx == 0 {
            d
        } else {
            d.powf(0.5_f64.powi(idx.min(4) as i32))
        };
        acc = (acc * factor).min(cap);
    }
    acc.max(1.0)
}

/// Computes the canonical composite equijoin domain from per-key `(left_ndv, right_ndv)` pairs
/// sorted by `max(left_ndv, right_ndv)` descending.
///
/// Shared by [`estimate_join_cardinality_with_ndvs`] and join-reordering pair pricing so both
/// use a single source of truth for composite-key join cardinality.
pub fn composite_join_domain(
    sorted_pairs: &[(f64, f64)],
    base_l: f64,
    base_r: f64,
) -> (f64, f64, f64) {
    let comp_l = damped_composite_domain(sorted_pairs.iter().map(|(nl, _)| *nl), base_l);
    let comp_r = damped_composite_domain(sorted_pairs.iter().map(|(_, nr)| *nr), base_r);
    (comp_l.min(comp_r), comp_l.max(comp_r), comp_r)
}

pub fn estimate_join_cardinality_with_ndvs(
    l: CardinalityEstimate,
    r: CardinalityEstimate,
    kind: JoinType,
    keys: usize,
    key_ndvs: &[(Option<u64>, Option<u64>)],
    filter: Option<&Expr>,
) -> CardinalityEstimate {
    if kind == JoinType::RightSemi {
        // A right semi join keeps the right rows a left semi join with swapped inputs keeps.
        let swapped: Vec<_> = key_ndvs.iter().map(|&(a, b)| (b, a)).collect();
        return estimate_join_cardinality_with_ndvs(
            r,
            l,
            JoinType::LeftSemi,
            keys,
            &swapped,
            filter,
        );
    }
    // Sort observed key NDV pairs from most selective to least selective. For
    // multi-key equi-joins, combine distinct counts with exponential backoff
    // (`d0 * d1^0.5 * d2^0.25 ...`) capped by each side's base row count so
    // composite foreign-key joins (e.g. `(partkey, suppkey)`) do not explode
    // while still respecting correlation on non-unique attributes.
    //
    // When a foreign-key side has a strictly narrower active key domain than a
    // filtered unique/primary-key dimension (e.g. 5 years of `store_sales` dates
    // vs. a 200-year `date_dim` calendar filtered to 1 year), dividing by the
    // unfiltered dimension NDV assumes most filtered dimension keys fall outside
    // the fact table's active range and underestimates the join by an order of
    // magnitude. Clamp the filtered PK side's domain to its surviving rows only
    // when those surviving rows fit inside the active FK domain (`est_rows < nl`),
    // so capped single-row-group FK NDV estimates do not erase dimension filter
    // selectivity.
    let mut known_pairs: Vec<(f64, f64)> = key_ndvs
        .iter()
        .filter_map(|(left, right)| {
            let nl = (*left)? as f64;
            let nr = (*right)? as f64;
            let nl_eff = if nl >= 0.95 * l.base_rows
                && l.est_rows < l.base_rows
                && l.est_rows < nr
                && nr < nl
            {
                nl.min(l.est_rows.max(1.0))
            } else {
                nl
            };
            let nr_eff = if nr >= 0.95 * r.base_rows
                && r.est_rows < r.base_rows
                && r.est_rows < nl
                && nl < nr
            {
                nr.min(r.est_rows.max(1.0))
            } else {
                nr
            };
            Some((nl_eff, nr_eff))
        })
        .collect();
    known_pairs.sort_by(|(al, ar), (bl, br)| br.max(*bl).total_cmp(&ar.max(*al)));
    let known = known_pairs.first().copied();
    let unique_side = key_ndvs.iter().find_map(|(a, b)| match (a, b) {
        (Some(n), None) if *n as f64 >= 0.95 * l.base_rows => Some(l.base_rows),
        (None, Some(n)) if *n as f64 >= 0.95 * r.base_rows => Some(r.base_rows),
        _ => None,
    });
    if keys > 0
        && (known.is_some() || unique_side.is_some())
        && !matches!(
            kind,
            JoinType::Cross | JoinType::Single | JoinType::LeftMark | JoinType::LeftMarkIn
        )
    {
        let single_max = known
            .map(|(nl, nr)| nl.max(nr))
            .or(unique_side)
            .unwrap_or(1.)
            .max(1.);
        let (domain, coverage_denom, effective_nr, extra_keys) = if known_pairs.len() >= 2 {
            let (comp_domain, comp_max, comp_r) =
                composite_join_domain(&known_pairs, l.base_rows, r.base_rows);
            if comp_domain > single_max {
                (
                    comp_domain,
                    comp_max,
                    Some(comp_r),
                    keys.saturating_sub(known_pairs.len()),
                )
            } else {
                (
                    single_max,
                    single_max,
                    known.map(|(_, nr)| nr),
                    keys.saturating_sub(1),
                )
            }
        } else {
            (
                single_max,
                single_max,
                known.map(|(_, nr)| nr),
                keys.saturating_sub(1),
            )
        };
        let residual = filter.map_or(1.0, estimate_predicate_selectivity);
        let coverage = effective_nr
            .map_or((r.est_rows / r.base_rows.max(1.)).min(1.), |nr| {
                nr.min(r.est_rows) / coverage_denom
            })
            .clamp(0.0, 1.0);
        let selectivity = extra_key_selectivity(extra_keys) * residual;
        let matched = l.est_rows * r.est_rows / domain * selectivity;
        let est_rows = match kind {
            JoinType::LeftSemi => l.est_rows * coverage * selectivity,
            JoinType::LeftAnti => l.est_rows * (1. - coverage * selectivity),
            JoinType::Left => matched.max(l.est_rows),
            JoinType::Right => matched.max(r.est_rows),
            JoinType::Full => matched.max(l.est_rows).max(r.est_rows),
            _ => matched,
        };
        return CardinalityEstimate {
            est_rows: est_rows.max(1.0),
            base_rows: if matches!(kind, JoinType::LeftAnti | JoinType::LeftSemi) {
                l.base_rows
            } else {
                l.base_rows.max(r.base_rows)
            },
        };
    }
    let residual = filter.map_or(1.0, estimate_predicate_selectivity);
    let mut est = match kind {
        JoinType::RightSemi => unreachable!("estimated as a left semi join with swapped inputs"),
        JoinType::Single | JoinType::LeftMark | JoinType::LeftMarkIn => l.est_rows,
        JoinType::Cross => (l.est_rows * r.est_rows * residual).max(1.0),
        JoinType::LeftSemi | JoinType::LeftAnti => {
            let r_sel = (r.est_rows / r.base_rows.max(1.0)).clamp(1e-4, 1.0);
            if kind == JoinType::LeftSemi {
                // A semi join needs one matching key. Row selectivity on the right
                // understates coverage when many surviving rows repeat keys.
                // Without key distinct-value counts, use a square-root distinct-domain prior and
                // the occupied fraction after sampling the surviving rows.
                let domain = r.base_rows.max(1.0).sqrt();
                let coverage = -(-r.est_rows / domain).exp_m1();
                (l.est_rows * coverage.max(r_sel) * residual).max(1.0)
            } else {
                // A selective residual filter reduces the probability of a right-side match,
                // increasing surviving left rows for anti-join (mirroring the NDV branch above).
                (l.est_rows * (1.0 - r_sel * residual).max(0.05)).max(1.0)
            }
        }
        JoinType::Left => {
            let r_sel = (r.est_rows / r.base_rows.max(1.0)).clamp(1e-4, 1.0);
            (l.est_rows * r_sel.max(0.5) * residual).max(l.est_rows)
        }
        JoinType::Full => (l.est_rows.max(r.est_rows) * residual)
            .max(l.est_rows)
            .max(r.est_rows),
        JoinType::Right => {
            let l_sel = (l.est_rows / l.base_rows.max(1.0)).clamp(1e-4, 1.0);
            (r.est_rows * l_sel.max(0.5) * residual).max(r.est_rows)
        }
        JoinType::Inner => {
            let base = if keys == 0 {
                l.est_rows * r.est_rows
            } else {
                let l_sel = (l.est_rows / l.base_rows.max(1.0)).clamp(1e-4, 1.0);
                let r_sel = (r.est_rows / r.base_rows.max(1.0)).clamp(1e-4, 1.0);
                // Assume star/PK-FK fanout bounded by max base size * product of selectivities
                l.base_rows.max(r.base_rows) * l_sel * r_sel * extra_key_selectivity(keys - 1)
            };
            (base * residual).max(1.0)
        }
    };
    est = match kind {
        JoinType::Left => est.max(l.est_rows),
        JoinType::Right => est.max(r.est_rows),
        JoinType::Full => est.max(l.est_rows).max(r.est_rows),
        _ => est,
    };
    CardinalityEstimate {
        est_rows: est,
        base_rows: if matches!(kind, JoinType::LeftSemi | JoinType::LeftAnti) {
            l.base_rows
        } else {
            l.base_rows.max(r.base_rows)
        },
    }
}

#[cfg(feature = "test-utils")]
pub mod test_utils {
    pub use crate::stats::join_risk::input_product;
    pub use crate::stats::range_selectivity::ColumnDistribution;
    pub use crate::stats::range_selectivity::disjoint_branch_fraction;
    pub use crate::stats::range_selectivity::estimate_filter_selectivity;
    pub use crate::stats::range_selectivity::with_frequency;
}
