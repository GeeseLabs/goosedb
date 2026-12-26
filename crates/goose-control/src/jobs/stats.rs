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

//! Per-column summary statistics, histograms, and top-value frequency tables for job results.

use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use serde_json::Value;

use super::results::PageError;
use super::results::ResultData;
use crate::scalar_to_json;

#[derive(serde::Serialize)]
pub struct JobColumnStats {
    pub total_rows: usize,
    pub columns: Vec<ColumnStatsDto>,
}

#[derive(serde::Serialize)]
pub struct HistogramBinDto {
    pub from: f64,
    pub to: f64,
    pub count: usize,
}

#[derive(serde::Serialize)]
pub struct TopValueDto {
    pub label: String,
    pub count: usize,
    pub pct: f64,
}

#[derive(serde::Serialize)]
pub struct ColumnStatsDto {
    pub name: String,
    pub data_type: String,
    pub non_null: usize,
    pub null_count: usize,
    pub null_pct: f64,
    pub distinct: usize,
    pub distinct_capped: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub avg: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub histogram: Option<Vec<HistogramBinDto>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub top_values: Option<Vec<TopValueDto>>,
}

pub(super) fn column_stats_from_opener(
    schema: &Schema,
    mut open: impl FnMut() -> Result<ResultData, PageError>,
) -> Result<JobColumnStats, PageError> {
    const MAX_NUMERIC_DISTINCT: usize = 65_536;
    const MAX_CAT_DISTINCT: usize = 10_000;

    let mut accs: Vec<ColStatsAcc> = schema
        .fields
        .iter()
        .map(|f| ColStatsAcc::new(f.name.clone(), &f.data_type))
        .collect();
    let mut total_rows = 0usize;

    open()?.visit(0, usize::MAX, |batch| {
        total_rows += batch.num_rows;
        for (c, acc) in accs.iter_mut().enumerate() {
            let Some(vec) = batch.columns.get(c) else {
                continue;
            };
            for row in 0..batch.num_rows {
                let val = vec.get_scalar(row);
                acc.observe(&val, MAX_NUMERIC_DISTINCT, MAX_CAT_DISTINCT);
            }
        }
        Ok(())
    })?;

    let mut need_hist = false;
    for a in &mut accs {
        if a.prepare_histogram() {
            need_hist = true;
        }
    }
    if need_hist {
        open()?.visit(0, usize::MAX, |batch| {
            for (c, acc) in accs.iter_mut().enumerate() {
                if acc.hist_bins <= 1 {
                    continue;
                }
                let Some(vec) = batch.columns.get(c) else {
                    continue;
                };
                for row in 0..batch.num_rows {
                    let val = vec.get_scalar(row);
                    acc.observe_histogram(&val);
                }
            }
            Ok(())
        })?;
    }

    Ok(JobColumnStats {
        total_rows,
        columns: accs.into_iter().map(|a| a.finish(total_rows)).collect(),
    })
}

struct ColStatsAcc {
    name: String,
    data_type: String,
    numeric: bool,
    non_null: usize,
    finite_count: usize,
    null_count: usize,
    num_min: f64,
    num_max: f64,
    num_sum: f64,
    num_distinct: HashSet<u64>,
    cat_freq: HashMap<String, usize>,
    distinct_capped: bool,
    hist_bins: usize,
    hist_counts: Vec<usize>,
}

fn is_numeric_type(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal(_, _)
    )
}

fn scalar_as_f64(val: &ScalarValue) -> Option<f64> {
    let n = match val {
        ScalarValue::Int8(v) => f64::from(*v),
        ScalarValue::Int16(v) => f64::from(*v),
        ScalarValue::Int32(v) => f64::from(*v),
        ScalarValue::Int64(v) => *v as f64,
        ScalarValue::UInt8(v) => f64::from(*v),
        ScalarValue::UInt16(v) => f64::from(*v),
        ScalarValue::UInt32(v) => f64::from(*v),
        ScalarValue::UInt64(v) => *v as f64,
        ScalarValue::Float32(v) => f64::from(*v),
        ScalarValue::Float64(v) => *v,
        ScalarValue::Decimal128(v, _, scale) => (*v as f64) / 10_f64.powi(i32::from(*scale)),
        _ => return None,
    };
    n.is_finite().then_some(n)
}

fn scalar_label(val: &ScalarValue) -> String {
    match val {
        ScalarValue::Utf8(s) => s.clone(),
        ScalarValue::Boolean(b) => b.to_string(),
        other => match scalar_to_json(other) {
            Value::String(s) => s,
            Value::Null => String::new(),
            v => v.to_string(),
        },
    }
}

fn fmt_num_stat(n: f64) -> String {
    if n.fract() == 0.0 && n.abs() < 9_007_199_254_740_992.0 {
        format!("{}", n as i64)
    } else {
        format!("{n:.2}")
    }
}

impl ColStatsAcc {
    fn new(name: String, dt: &DataType) -> Self {
        Self {
            name,
            data_type: dt.to_string(),
            numeric: is_numeric_type(dt),
            non_null: 0,
            finite_count: 0,
            null_count: 0,
            num_min: f64::INFINITY,
            num_max: f64::NEG_INFINITY,
            num_sum: 0.0,
            num_distinct: HashSet::new(),
            cat_freq: HashMap::new(),
            distinct_capped: false,
            hist_bins: 0,
            hist_counts: Vec::new(),
        }
    }

    fn observe(&mut self, val: &ScalarValue, max_num_distinct: usize, max_cat_distinct: usize) {
        if matches!(val, ScalarValue::Null(_)) {
            self.null_count += 1;
            return;
        }
        self.non_null += 1;
        if self.numeric {
            if let Some(n) = scalar_as_f64(val) {
                self.finite_count += 1;
                if n < self.num_min {
                    self.num_min = n;
                }
                if n > self.num_max {
                    self.num_max = n;
                }
                self.num_sum += n;
                let bits = if n == 0.0 {
                    0.0_f64.to_bits()
                } else {
                    n.to_bits()
                };
                if self.num_distinct.len() < max_num_distinct {
                    self.num_distinct.insert(bits);
                } else if !self.num_distinct.contains(&bits) {
                    self.distinct_capped = true;
                }
            }
        } else {
            let key = scalar_label(val);
            if let Some(count) = self.cat_freq.get_mut(&key) {
                *count += 1;
            } else if self.cat_freq.len() < max_cat_distinct {
                self.cat_freq.insert(key, 1);
            } else {
                self.distinct_capped = true;
            }
        }
    }

    fn prepare_histogram(&mut self) -> bool {
        if !self.numeric
            || self.finite_count == 0
            || !self.num_min.is_finite()
            || !self.num_max.is_finite()
        {
            return false;
        }
        if self.num_max <= self.num_min {
            self.hist_bins = 1;
            self.hist_counts = vec![self.finite_count];
            return false;
        }
        let bins = if !self.distinct_capped && self.num_distinct.len() <= 12 {
            self.num_distinct.len().max(2)
        } else {
            12
        };
        self.hist_bins = bins;
        self.hist_counts = vec![0; bins];
        true
    }

    fn observe_histogram(&mut self, val: &ScalarValue) {
        let Some(n) = scalar_as_f64(val) else {
            return;
        };
        let span = self.num_max - self.num_min;
        if span <= 0.0 || self.hist_bins == 0 {
            return;
        }
        let idx = (((n - self.num_min) / span) * (self.hist_bins as f64))
            .floor()
            .clamp(0.0, (self.hist_bins - 1) as f64) as usize;
        self.hist_counts[idx] += 1;
    }

    fn finish(self, total_rows: usize) -> ColumnStatsDto {
        let null_pct = if total_rows > 0 {
            (self.null_count as f64 / total_rows as f64) * 100.0
        } else {
            0.0
        };
        let (distinct, min, max, avg, histogram, top_values) = if self.numeric {
            let has_num =
                self.finite_count > 0 && self.num_min.is_finite() && self.num_max.is_finite();
            let histogram = if has_num && !self.hist_counts.is_empty() {
                let bins = self.hist_counts.len();
                let width = if bins == 1 {
                    0.0
                } else {
                    (self.num_max - self.num_min) / (bins as f64)
                };
                Some(
                    self.hist_counts
                        .into_iter()
                        .enumerate()
                        .map(|(i, count)| HistogramBinDto {
                            from: self.num_min + (i as f64) * width,
                            to: if i + 1 == bins {
                                self.num_max
                            } else {
                                self.num_min + ((i + 1) as f64) * width
                            },
                            count,
                        })
                        .collect(),
                )
            } else {
                None
            };
            (
                self.num_distinct.len(),
                has_num.then(|| fmt_num_stat(self.num_min)),
                has_num.then(|| fmt_num_stat(self.num_max)),
                has_num.then_some(self.num_sum / (self.finite_count as f64)),
                histogram,
                None,
            )
        } else {
            let distinct = self.cat_freq.len();
            let mut entries: Vec<(String, usize)> = self.cat_freq.into_iter().collect();
            entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            let top_values = entries
                .into_iter()
                .take(6)
                .map(|(label, count)| TopValueDto {
                    label,
                    count,
                    pct: if self.non_null > 0 {
                        (count as f64 / self.non_null as f64) * 100.0
                    } else {
                        0.0
                    },
                })
                .collect();
            (distinct, None, None, None, None, Some(top_values))
        };
        ColumnStatsDto {
            name: self.name,
            data_type: self.data_type,
            non_null: self.non_null,
            null_count: self.null_count,
            null_pct,
            distinct,
            distinct_capped: self.distinct_capped,
            min,
            max,
            avg,
            histogram,
            top_values,
        }
    }
}
