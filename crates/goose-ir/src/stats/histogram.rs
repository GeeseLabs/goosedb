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

//! Lightweight equi-depth quantile histograms and Top-K most-common-value (MCV)
//! frequency tables for skew-aware point and range selectivity estimation.

use std::cmp::Ordering;
use std::collections::HashMap;

use super::ColumnStatistics;
use super::Estimate;
use super::Provenance;
use super::StatisticsProvider;
use super::TableStatistics;
use super::range_selectivity::discrete_value;
use super::range_selectivity::scalar_position;
use crate::ScalarValue;
use crate::domain::DomainCut as Cut;

/// One high-frequency value tracked outside the equi-depth buckets.
#[derive(Debug, Clone, PartialEq)]
pub struct McvEntry {
    pub value: ScalarValue,
    /// Fraction of all table rows (including NULLs/NaNs) equal to `value`, in `(0.0, 1.0]`.
    pub frequency: f64,
}

/// One equi-depth quantile bucket covering non-MCV, non-NULL, non-NaN values in `[low, high]`.
#[derive(Debug, Clone, PartialEq)]
pub struct HistogramBucket {
    pub low: ScalarValue,
    pub high: ScalarValue,
    /// Fraction of all table rows (including NULLs/NaNs) falling in this bucket's non-MCV mass.
    pub frequency: f64,
    /// Distinct non-MCV values represented in this bucket (`>= 1`).
    pub distinct: u64,
}

/// Optional skew profile attached to a column: exact/sampled Top-K MCV frequencies
/// paired with disjoint equi-depth buckets over the remaining ordinary values.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ColumnHistogram {
    pub mcvs: Vec<McvEntry>,
    pub buckets: Vec<HistogramBucket>,
    /// Total fraction of table rows in `buckets` (ordinary non-MCV rows).
    pub non_mcv_fraction: f64,
    /// Distinct count among non-MCV ordinary values.
    pub non_mcv_distinct: u64,
    /// Number of rows inspected to construct this profile.
    pub sample_rows: u64,
}

impl ColumnHistogram {
    pub const DEFAULT_MAX_MCVS: usize = 16;
    pub const DEFAULT_NUM_BUCKETS: usize = 32;
    pub const DEFAULT_SAMPLE_ROWS: usize = 8_192;

    /// Build marginal [`ColumnStatistics`] and a [`ColumnHistogram`] from an in-memory
    /// column slice using deterministic stride sampling capped at [`Self::DEFAULT_SAMPLE_ROWS`].
    pub fn from_sample(
        values: &[ScalarValue],
        max_mcvs: usize,
        num_buckets: usize,
    ) -> Option<(ColumnStatistics, Self)> {
        Self::from_sample_with_limit(values, Self::DEFAULT_SAMPLE_ROWS, max_mcvs, num_buckets)
    }

    /// Build marginal [`ColumnStatistics`] and a [`ColumnHistogram`] from an in-memory
    /// column slice with an explicit sample cap.
    pub fn from_sample_with_limit(
        values: &[ScalarValue],
        max_sample: usize,
        max_mcvs: usize,
        num_buckets: usize,
    ) -> Option<(ColumnStatistics, Self)> {
        if values.is_empty() {
            return None;
        }
        let max_sample = max_sample.max(1);
        let total_rows = values.len();
        let sampled = total_rows > max_sample;
        let target_n = total_rows.min(max_sample);

        let mut sample_n = 0usize;
        let mut null_n = 0usize;
        let mut nan_n = 0usize;
        let mut ordinary = Vec::with_capacity(target_n);

        for s in 0..target_n {
            let idx = if sampled {
                ((s as u128 * total_rows as u128) / target_n as u128) as usize
            } else {
                s
            };
            let v = &values[idx];
            sample_n += 1;
            if v.is_null() {
                null_n += 1;
            } else if is_nan_scalar(v) {
                nan_n += 1;
            } else {
                ordinary.push(v.clone());
            }
        }
        if sample_n == 0 {
            return None;
        }

        let scale = total_rows as f64 / sample_n as f64;
        let scaled_nulls = ((null_n as f64) * scale).round() as u64;
        let scaled_nans = ((nan_n as f64) * scale).round() as u64;

        if ordinary.is_empty() {
            let stats = ColumnStatistics {
                min_value: None,
                max_value: None,
                null_count: Some(scaled_nulls.min(total_rows as u64)),
                nan_count: Some(scaled_nans.min(total_rows as u64)),
                distinct_count: Some(if sampled {
                    Estimate::Point {
                        value: u64::from(nan_n > 0),
                        source: Provenance::SampledFilter,
                    }
                } else {
                    Estimate::Exact {
                        value: u64::from(nan_n > 0),
                        source: Provenance::Distribution,
                    }
                }),
            };
            let hist = Self {
                mcvs: Vec::new(),
                buckets: Vec::new(),
                non_mcv_fraction: 0.0,
                non_mcv_distinct: 0,
                sample_rows: sample_n as u64,
            };
            return Some((stats, hist));
        }

        // Reject unorderable types (e.g., Variant/List/Struct) cleanly.
        let first = &ordinary[0];
        if ordinary
            .iter()
            .any(|v| v.data_type() != first.data_type() || v.sql_partial_cmp(first).is_none())
        {
            return None;
        }

        ordinary.sort_by(|a, b| a.sql_partial_cmp(b).unwrap_or(Ordering::Equal));
        let min_value = ordinary.first().cloned();
        let max_value = ordinary.last().cloned();

        // Collapse sorted values into `(value, count)` runs.
        let mut runs: Vec<(ScalarValue, usize)> = Vec::new();
        for v in ordinary {
            if let Some((last_val, count)) = runs.last_mut()
                && last_val.sql_partial_cmp(&v).is_some_and(Ordering::is_eq)
            {
                *count += 1;
            } else {
                runs.push((v, 1));
            }
        }

        let ordinary_n: usize = runs.iter().map(|(_, c)| *c).sum();
        let total_distinct = runs.len();
        let avg_count = ordinary_n as f64 / total_distinct.max(1) as f64;
        let sample_f = sample_n as f64;

        // Identify Top-K MCV indices.
        let mut candidate_indices: Vec<usize> = if max_mcvs == 0 {
            Vec::new()
        } else if total_distinct <= max_mcvs {
            (0..total_distinct).collect()
        } else {
            runs.iter()
                .enumerate()
                .filter(|(_, (_, count))| {
                    *count >= 2
                        && ((*count as f64) / sample_f >= 0.01
                            || (*count as f64) >= avg_count * 1.5)
                })
                .map(|(i, _)| i)
                .collect()
        };
        candidate_indices.sort_by(|&a, &b| runs[b].1.cmp(&runs[a].1).then_with(|| a.cmp(&b)));
        candidate_indices.truncate(max_mcvs);

        let mut is_mcv = vec![false; total_distinct];
        for &i in &candidate_indices {
            is_mcv[i] = true;
        }

        let mut mcvs = Vec::with_capacity(candidate_indices.len());
        let mut non_mcv_runs = Vec::with_capacity(total_distinct - candidate_indices.len());
        for (i, (val, count)) in runs.into_iter().enumerate() {
            if is_mcv[i] {
                mcvs.push(McvEntry {
                    value: val,
                    frequency: (count as f64 / sample_f).clamp(0.0, 1.0),
                });
            } else {
                non_mcv_runs.push((val, count));
            }
        }

        let non_mcv_distinct = non_mcv_runs.len() as u64;
        let non_mcv_rows: usize = non_mcv_runs.iter().map(|(_, c)| *c).sum();
        let non_mcv_fraction = (non_mcv_rows as f64 / sample_f).clamp(0.0, 1.0);

        let mut buckets = Vec::new();
        if !non_mcv_runs.is_empty() && num_buckets > 0 {
            let actual_buckets = num_buckets.min(non_mcv_runs.len());
            let target_depth = (non_mcv_rows as f64 / actual_buckets as f64).max(1.0);
            let mut cursor = 0usize;
            while cursor < non_mcv_runs.len() {
                let remaining_buckets = actual_buckets.saturating_sub(buckets.len());
                let low = non_mcv_runs[cursor].0.clone();
                let mut high = low.clone();
                let mut acc_rows = 0usize;
                let mut acc_distinct = 0u64;
                while cursor < non_mcv_runs.len() {
                    let (ref v, c) = non_mcv_runs[cursor];
                    high = v.clone();
                    acc_rows += c;
                    acc_distinct += 1;
                    cursor += 1;
                    let remaining_runs = non_mcv_runs.len() - cursor;
                    if remaining_buckets > 1
                        && (acc_rows as f64) >= target_depth
                        && remaining_runs >= remaining_buckets - 1
                    {
                        break;
                    }
                }
                buckets.push(HistogramBucket {
                    low,
                    high,
                    frequency: (acc_rows as f64 / sample_f).clamp(0.0, 1.0),
                    distinct: acc_distinct.max(1),
                });
            }
        }

        // Estimate population distinct count when sampled (simple Good-Turing / singleton-aware
        // cap).
        let est_distinct = if !sampled {
            (total_distinct as u64).saturating_add(u64::from(nan_n > 0))
        } else {
            let scaled = ((total_distinct as f64) * scale.sqrt()).round() as u64;
            scaled
                .max(total_distinct as u64)
                .min(total_rows as u64)
                .saturating_add(u64::from(nan_n > 0))
                .min(total_rows as u64)
        };

        let stats = ColumnStatistics {
            min_value,
            max_value,
            null_count: Some(scaled_nulls.min(total_rows as u64)),
            nan_count: Some(scaled_nans.min(total_rows as u64)),
            distinct_count: Some(if sampled {
                Estimate::Point {
                    value: est_distinct.max(1),
                    source: Provenance::SampledFilter,
                }
            } else {
                Estimate::Exact {
                    value: est_distinct.max(1),
                    source: Provenance::Distribution,
                }
            }),
        };

        let hist = Self {
            mcvs,
            buckets,
            non_mcv_fraction,
            non_mcv_distinct,
            sample_rows: sample_n as u64,
        };
        Some((stats, hist))
    }

    /// Look up the exact MCV frequency if `value` is in the Top-K MCV list.
    pub fn mcv_frequency(&self, value: &ScalarValue) -> Option<f64> {
        self.mcvs.iter().find_map(|entry| {
            entry
                .value
                .sql_partial_cmp(value)
                .is_some_and(Ordering::is_eq)
                .then_some(entry.frequency)
        })
    }

    /// Estimate equality selectivity (`col = value`) as a fraction of all table rows.
    ///
    /// - MCV hit returns its recorded frequency directly.
    /// - MCV miss distributes the remaining non-MCV mass (preferring the enclosing bucket's local
    ///   density, bounded by the least-frequent MCV so cold keys never outweigh hot keys).
    pub fn point_selectivity(&self, value: &ScalarValue) -> Option<f64> {
        if let Some(freq) = self.mcv_frequency(value) {
            return Some(freq.clamp(0.0, 1.0));
        }
        if self.non_mcv_distinct == 0 || self.non_mcv_fraction <= 0.0 {
            return Some(0.0);
        }
        let min_mcv = self
            .mcvs
            .iter()
            .map(|e| e.frequency)
            .fold(1.0_f64, f64::min);
        let avg_non_mcv = (self.non_mcv_fraction / self.non_mcv_distinct.max(1) as f64)
            .min(min_mcv)
            .clamp(0.0, 1.0);

        if self.buckets.is_empty() {
            return Some(avg_non_mcv);
        }

        for bucket in &self.buckets {
            let ge_low = value
                .sql_partial_cmp(&bucket.low)
                .is_some_and(|o| !o.is_lt());
            let le_high = value
                .sql_partial_cmp(&bucket.high)
                .is_some_and(|o| !o.is_gt());
            if ge_low && le_high {
                let local = (bucket.frequency / bucket.distinct.max(1) as f64).min(min_mcv);
                return Some(local.clamp(0.0, 1.0));
            }
        }

        // Value lies outside all non-MCV buckets (either between disjoint buckets or outside).
        let in_overall_span =
            self.buckets
                .first()
                .zip(self.buckets.last())
                .is_some_and(|(first, last)| {
                    value
                        .sql_partial_cmp(&first.low)
                        .is_some_and(|o| !o.is_lt())
                        && value
                            .sql_partial_cmp(&last.high)
                            .is_some_and(|o| !o.is_gt())
                });
        if in_overall_span {
            Some((avg_non_mcv * 0.25).clamp(0.0, 1.0))
        } else {
            Some(0.0)
        }
    }

    /// Estimate range selectivity over `(start, end)` as a fraction of all table rows by
    /// summing exact MCV frequencies falling in the range and interpolating disjoint
    /// equi-depth buckets.
    pub fn range_selectivity(&self, start: &Cut, end: &Cut) -> Option<f64> {
        if self.mcvs.is_empty() && self.buckets.is_empty() {
            return None;
        }
        let mut mass = 0.0_f64;

        // 1. Add all MCVs strictly satisfying the range cuts.
        for entry in &self.mcvs {
            if value_in_range(&entry.value, start, end) {
                mass += entry.frequency;
            }
        }

        // 2. Add full and interpolated partial equi-depth buckets (strictly disjoint from MCVs).
        for bucket in &self.buckets {
            // Completely disjoint check.
            if !satisfies_lower(&bucket.high, start) || !satisfies_upper(&bucket.low, end) {
                continue;
            }
            // Fully contained check.
            if satisfies_lower(&bucket.low, start) && satisfies_upper(&bucket.high, end) {
                mass += bucket.frequency;
                continue;
            }
            let overlap = bucket_overlap_fraction(bucket, start, end);
            mass += bucket.frequency * overlap;
        }

        Some(mass.clamp(0.0, 1.0))
    }
}

fn is_nan_scalar(v: &ScalarValue) -> bool {
    match v {
        ScalarValue::Float32(x) => x.is_nan(),
        ScalarValue::Float64(x) => x.is_nan(),
        _ => false,
    }
}

fn satisfies_lower(v: &ScalarValue, start: &Cut) -> bool {
    match start {
        Cut::Start => true,
        Cut::End => false,
        Cut::Before(lo) => v.sql_partial_cmp(lo).is_some_and(|o| !o.is_lt()),
        Cut::After(lo) => v.sql_partial_cmp(lo).is_some_and(Ordering::is_gt),
    }
}

fn satisfies_upper(v: &ScalarValue, end: &Cut) -> bool {
    match end {
        Cut::End => true,
        Cut::Start => false,
        Cut::After(hi) => v.sql_partial_cmp(hi).is_some_and(|o| !o.is_gt()),
        Cut::Before(hi) => v.sql_partial_cmp(hi).is_some_and(Ordering::is_lt),
    }
}

fn value_in_range(v: &ScalarValue, start: &Cut, end: &Cut) -> bool {
    satisfies_lower(v, start) && satisfies_upper(v, end)
}

fn bucket_overlap_fraction(bucket: &HistogramBucket, start: &Cut, end: &Cut) -> f64 {
    if bucket
        .low
        .sql_partial_cmp(&bucket.high)
        .is_some_and(Ordering::is_eq)
    {
        return if value_in_range(&bucket.low, start, end) {
            1.0
        } else {
            0.0
        };
    }

    if let (Some(b_lo), Some(b_hi)) = (discrete_value(&bucket.low), discrete_value(&bucket.high)) {
        let q_lo = match start {
            Cut::Start => b_lo,
            Cut::End => return 0.0,
            Cut::Before(v) => discrete_value(v).unwrap_or(b_lo).max(b_lo),
            Cut::After(v) => discrete_value(v)
                .map_or(b_lo, |x| x.saturating_add(1))
                .max(b_lo),
        };
        let q_hi = match end {
            Cut::End => b_hi,
            Cut::Start => return 0.0,
            Cut::After(v) => discrete_value(v).unwrap_or(b_hi).min(b_hi),
            Cut::Before(v) => discrete_value(v)
                .map_or(b_hi, |x| x.saturating_sub(1))
                .min(b_hi),
        };
        if q_lo > q_hi {
            return 0.0;
        }
        let span = b_lo.abs_diff(b_hi) as f64 + 1.0;
        let overlap = q_lo.abs_diff(q_hi) as f64 + 1.0;
        return (overlap / span).clamp(0.0, 1.0);
    }

    let lo_ratio = match start.value() {
        Some(v) if v.sql_partial_cmp(&bucket.low).is_some_and(Ordering::is_gt) => {
            scalar_position(v, &bucket.low, &bucket.high)
                .unwrap_or(0.0)
                .clamp(0.0, 1.0)
        }
        _ => 0.0,
    };
    let hi_ratio = match end.value() {
        Some(v) if v.sql_partial_cmp(&bucket.high).is_some_and(Ordering::is_lt) => {
            scalar_position(v, &bucket.low, &bucket.high)
                .unwrap_or(1.0)
                .clamp(0.0, 1.0)
        }
        _ => 1.0,
    };
    if hi_ratio <= lo_ratio {
        return (1.0 / bucket.distinct.max(2) as f64).min(1.0);
    }
    (hi_ratio - lo_ratio).clamp(0.0, 1.0)
}

#[derive(Debug, Clone, Default)]
struct InMemoryTableEntry {
    table_stats: TableStatistics,
    columns: HashMap<String, (ColumnStatistics, ColumnHistogram)>,
}

/// In-memory [`StatisticsProvider`] that automatically builds [`TableStatistics`],
/// [`ColumnStatistics`], and [`ColumnHistogram`] (equi-depth buckets + Top-K MCVs)
/// from in-memory column value slices via bounded deterministic sampling.
#[derive(Debug, Clone, Default)]
pub struct InMemoryStatisticsProvider {
    tables: HashMap<String, InMemoryTableEntry>,
    max_sample: usize,
    max_mcvs: usize,
    num_buckets: usize,
}

impl InMemoryStatisticsProvider {
    pub fn new() -> Self {
        Self {
            tables: HashMap::new(),
            max_sample: ColumnHistogram::DEFAULT_SAMPLE_ROWS,
            max_mcvs: ColumnHistogram::DEFAULT_MAX_MCVS,
            num_buckets: ColumnHistogram::DEFAULT_NUM_BUCKETS,
        }
    }

    pub fn with_sampling(mut self, max_sample: usize, max_mcvs: usize, num_buckets: usize) -> Self {
        self.max_sample = max_sample.max(1);
        self.max_mcvs = max_mcvs;
        self.num_buckets = num_buckets;
        self
    }

    /// Profile an in-memory table from `(column_name, values)` slices.
    pub fn register_table<'a>(
        &mut self,
        table_name: impl Into<String>,
        num_rows: u64,
        columns: impl IntoIterator<Item = (impl Into<String>, &'a [ScalarValue])>,
    ) {
        let mut entry = InMemoryTableEntry {
            table_stats: TableStatistics {
                num_rows: Some(Estimate::Exact {
                    value: num_rows,
                    source: Provenance::Catalog,
                }),
                total_byte_size: None,
            },
            columns: HashMap::new(),
        };
        for (col_name, vals) in columns {
            if let Some(profile) = ColumnHistogram::from_sample_with_limit(
                vals,
                self.max_sample,
                self.max_mcvs,
                self.num_buckets,
            ) {
                entry.columns.insert(col_name.into(), profile);
            }
        }
        self.tables.insert(table_name.into(), entry);
    }
}

impl StatisticsProvider for InMemoryStatisticsProvider {
    fn table_stats(&self, table_name: &str) -> Option<TableStatistics> {
        self.tables.get(table_name).map(|e| e.table_stats.clone())
    }

    fn column_stats(&self, table: &str, column: &str) -> Option<ColumnStatistics> {
        self.tables
            .get(table)?
            .columns
            .get(column)
            .map(|(s, _)| s.clone())
    }

    fn column_histogram(&self, table: &str, column: &str) -> Option<ColumnHistogram> {
        self.tables
            .get(table)?
            .columns
            .get(column)
            .map(|(_, h)| h.clone())
    }
}
