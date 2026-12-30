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

//! Costing statistics, NDV bounds, frequency bands, and exact footer endpoints for
//! [`ParquetTableSource`].

use std::collections::BTreeMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_function::stats::ColumnStats;
use goose_function::stats::can_prune_with_stats;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_parquet::endpoints::EndpointFold;
use goose_vector::ColumnEndpoints;

use crate::IoError;
use crate::parquet_reader::ParquetFiles;
use crate::parquet_reader::ParquetTableSource;
use crate::parquet_reader::alignment::requested_columns;
use crate::parquet_reader::metadata;
use crate::parquet_reader::metadata::row_group_rows;
use crate::table_source::TableSource;

#[derive(Clone, Copy)]
pub(crate) struct DistinctCounts {
    pub(crate) including_null: Estimate<u64>,
    pub(crate) non_null: Estimate<u64>,
}

/// Groups with equal bounds and NDV contribute the same fraction for any literal.
pub(crate) struct FrequencyBand {
    pub(crate) min: ScalarValue,
    pub(crate) max: ScalarValue,
    pub(crate) distinct: Option<u64>,
    pub(crate) rows: u64,
}

#[derive(Clone, Default)]
pub struct ColumnEstimates {
    pub(crate) ndv: OnceLock<Option<DistinctCounts>>,
    pub(crate) frequencies: OnceLock<Option<Arc<[FrequencyBand]>>>,
    pub(crate) bounds: OnceLock<Option<goose_ir::ColumnStatistics>>,
}

impl ParquetTableSource {
    pub(crate) fn distinct_counts(&self, name: &str) -> Option<DistinctCounts> {
        let col = self.schema.index_of(name)?;
        if col >= self.physical_schema.len() || self.files.is_lazy() {
            return None;
        }
        *self.column_estimates[col]
            .ndv
            .get_or_init(|| self.column_ndv(col))
    }

    fn column_ndv(&self, col: usize) -> Option<DistinctCounts> {
        let expected_decimal_scale = match self.schema.field(col).data_type {
            DataType::Decimal(_, scale) => Some(scale),
            _ => None,
        };
        let integer = |v: &ScalarValue| match v {
            ScalarValue::Boolean(b) => Some(i128::from(*b)),
            ScalarValue::Date32(n) => Some(i128::from(*n)),
            ScalarValue::Decimal128(n, _, s) if expected_decimal_scale == Some(*s) => Some(*n),
            _ => v.as_integer(),
        };
        let mut lo = i128::MAX;
        let mut hi = i128::MIN;
        let mut all_ranges = true;
        let mut single_value = None;
        let mut same_value = true;
        let mut bytes = matches!(
            self.schema.field(col).data_type,
            DataType::Utf8 | DataType::Binary
        )
        .then(metadata::ByteDomain::default);
        let mut distinct_sum = Some(0u64);
        let mut logical_distinct_sum = Some(0u64);
        let mut largest_group = 0;
        let mut proven_largest_group = 0;
        let mut endpoints = HashSet::<&ScalarValue>::new();
        // Collect per-row-group `(min, max, logical_count)` intervals for exact
        // weighted-interval-scheduling lower bound on distinct values (handles both
        // unsorted row groups and partially-overlapping sliding windows such as
        // `cs_ship_date_sk`).
        let mut intervals: Vec<(&ScalarValue, &ScalarValue, u64)> = Vec::new();
        let mut all_interval_bounds = true;
        let mut proven_null = false;
        let mut has_null = false;
        for file in self.files.eager_slice() {
            let col_stats = file.column_rg_stats(col)?;
            for (rg, st) in file.metadata.row_groups().iter().zip(col_stats) {
                let rows = u64::try_from(rg.num_rows()).ok()?;
                if rows == 0 {
                    continue;
                }
                let Some(root) = file.col_map[col] else {
                    // Schema alignment materializes a missing column as NULL.
                    has_null = true;
                    proven_null = true;
                    continue;
                };
                let st = st.as_ref()?;
                has_null |= st.null_count != Some(0);
                proven_null |= st.null_count.is_some_and(|n| n > 0);
                if st.null_count == Some(rows) {
                    continue;
                }
                if let Some((l, h)) = st
                    .min
                    .as_ref()
                    .and_then(integer)
                    .zip(st.max.as_ref().and_then(integer))
                {
                    lo = lo.min(l);
                    hi = hi.max(h);
                } else {
                    all_ranges = false;
                }
                // Floating bounds omit NaNs, so equal bounds alone cannot prove a constant.
                let constant = st.min.as_ref().filter(|v| {
                    !matches!(v, ScalarValue::Float32(_) | ScalarValue::Float64(_))
                        && st.max.as_ref() == Some(*v)
                });
                if let Some(value) = constant {
                    same_value &= single_value.get_or_insert(value) == &value;
                } else {
                    same_value = false;
                }
                let leaves = &file.root_leaf_ranges[root];
                let chunk = (leaves.len() == 1).then(|| rg.column(leaves.start));
                bytes = bytes.and_then(|domain| {
                    domain.add(st, rows, chunk?.unencoded_byte_array_data_bytes()?)
                });
                let parquet_stats = chunk.and_then(|c| c.statistics());
                let group_no_null = st.null_count == Some(0);
                let count = constant
                    .map(|_| 1)
                    .or_else(|| parquet_stats.and_then(|s| s.distinct_count_opt()));
                // Parquet's `distinct_count` is measured in the physical domain and
                // does not standardize whether NULL is included. Keep raw `count`
                // for upper bounds (decoding can only merge values, never split);
                // only accept physical `distinct_count` as a non-null lower bound
                // when decoding is injective into the logical domain, subtracting 1
                // on groups that may contain NULLs.
                let logical_distinct_count = chunk.is_some_and(|c| {
                    let dt = &self.schema.field(col).data_type;
                    if dt.is_float() {
                        return false;
                    }
                    if matches!(dt, DataType::Decimal(_, _))
                        && c.column_descr().physical_type() == parquet::basic::Type::BYTE_ARRAY
                    {
                        return false;
                    }
                    matches!(
                        metadata::scalar_encoding(c.column_descr()),
                        Ok(None
                            | Some(
                                metadata::ScalarEncoding::TimestampMillis
                                    | metadata::ScalarEncoding::TimeMillis
                                    | metadata::ScalarEncoding::Uuid
                            ))
                    )
                });
                let logical_count = constant.map(|_| 1).or_else(|| {
                    logical_distinct_count
                        .then(|| parquet_stats.and_then(|s| s.distinct_count_opt()))
                        .flatten()
                });
                let non_null_lower_count = constant.map(|_| 1).or_else(|| {
                    logical_count.map(|n| {
                        if group_no_null {
                            n
                        } else {
                            n.saturating_sub(1)
                        }
                    })
                });
                // Count row-group endpoints as witnessed values only when proven:
                // - ByteArray / FixedLenByteArray preserve Thrift exactness flags.
                // - Integer/boolean stats drop explicit exact=false in parquet-rs, so require a
                //   dense unscaled interval on a proven-no-NULL (or constant) group where
                //   `non_null_lower_count == span`, proving every value in [min, max] occurs.
                let unscaled_discrete = |v: &ScalarValue| match v {
                    ScalarValue::Boolean(b) => Some(i128::from(*b)),
                    ScalarValue::Date32(n) => Some(i128::from(*n)),
                    ScalarValue::TimestampMicros(n) => Some(i128::from(*n)),
                    ScalarValue::Decimal128(n, _, _) => Some(*n),
                    _ => v.as_integer(),
                };
                let (min_witnessed, max_witnessed) = match parquet_stats {
                    Some(
                        s @ (parquet::file::statistics::Statistics::ByteArray(_)
                        | parquet::file::statistics::Statistics::FixedLenByteArray(_)),
                    ) => (s.min_is_exact(), s.max_is_exact()),
                    Some(
                        parquet::file::statistics::Statistics::Boolean(_)
                        | parquet::file::statistics::Statistics::Int32(_)
                        | parquet::file::statistics::Statistics::Int64(_),
                    ) => {
                        let unscaled = chunk.is_some_and(|c| {
                            metadata::scalar_encoding(c.column_descr())
                                .ok()
                                .flatten()
                                .is_none()
                        });
                        let dense = unscaled
                            && (constant.is_some() || group_no_null)
                            && non_null_lower_count.is_some()
                            && st
                                .min
                                .as_ref()
                                .and_then(unscaled_discrete)
                                .zip(st.max.as_ref().and_then(unscaled_discrete))
                                .and_then(|(l, h)| {
                                    goose_function::stats::integer_domain_span(l, h)
                                })
                                == non_null_lower_count;
                        (dense, dense)
                    }
                    _ => (false, false),
                };
                let valid_witness = |v: &ScalarValue| {
                    !matches!(
                        v,
                        ScalarValue::Float32(_) | ScalarValue::Float64(_) | ScalarValue::Null(_)
                    )
                };
                if let Some(v) = st
                    .min
                    .as_ref()
                    .filter(|v| min_witnessed && valid_witness(v))
                {
                    endpoints.insert(v);
                }
                if let Some(v) = st
                    .max
                    .as_ref()
                    .filter(|v| max_witnessed && valid_witness(v))
                {
                    endpoints.insert(v);
                }
                if let (Some(low), Some(high), Some(w)) =
                    (st.min.as_ref(), st.max.as_ref(), logical_count)
                {
                    if !low.data_type().is_float()
                        && low
                            .sql_partial_cmp(high)
                            .is_some_and(|ord| ord != std::cmp::Ordering::Greater)
                    {
                        intervals.push((low, high, w));
                    } else {
                        all_interval_bounds = false;
                    }
                } else {
                    all_interval_bounds = false;
                }
                largest_group = largest_group.max(logical_count.unwrap_or(0));
                proven_largest_group = proven_largest_group.max(non_null_lower_count.unwrap_or(0));
                logical_distinct_sum = logical_distinct_sum
                    .zip(logical_count)
                    .map(|(sum, n)| sum.saturating_add(n));
                distinct_sum = distinct_sum
                    .zip(count)
                    .map(|(sum, n)| sum.saturating_add(n));
            }
        }
        let span = all_ranges
            .then(|| goose_function::stats::integer_domain_span(lo, hi))
            .flatten();
        let estimate = if same_value {
            u64::from(single_value.is_some())
        } else {
            span.into_iter()
                .chain(distinct_sum)
                .chain(bytes.and_then(metadata::ByteDomain::ndv))
                .min()?
        };
        let point_lower = largest_group.max(endpoints.len() as u64);
        let proven_non_null_lower = proven_largest_group.max(endpoints.len() as u64);
        // Weighted interval scheduling over row-group `[min, max]` ranges proves a
        // sound lower bound on the union NDV: any strictly disjoint chain (`hi_a < lo_b`)
        // contributes its full distinct count, and integer ranges touching at one shared
        // boundary (`hi_a == lo_b`) share at most that single value (`weight - 1`).
        let interval_lower = (all_interval_bounds && !intervals.is_empty()).then(|| {
            intervals.sort_by(|a, b| {
                a.1.sql_partial_cmp(b.1)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| {
                        a.0.sql_partial_cmp(b.0)
                            .unwrap_or(std::cmp::Ordering::Equal)
                    })
            });
            let mut dp: Vec<u64> = Vec::with_capacity(intervals.len());
            for (i, &(low, _high, weight)) in intervals.iter().enumerate() {
                let prev = if i == 0 { 0 } else { dp[i - 1] };
                // Largest j < i with intervals[j].max < low (strictly disjoint).
                let strict_end = intervals[..i].partition_point(|iv| {
                    iv.1.sql_partial_cmp(low) == Some(std::cmp::Ordering::Less)
                });
                let strict_val = if strict_end > 0 {
                    dp[strict_end - 1].saturating_add(weight)
                } else {
                    weight
                };
                // Largest j < i with intervals[j].max <= low (touching at `low`, sharing <= 1).
                let touch_val = if integer(low).is_some() {
                    let touch_end = intervals[..i].partition_point(|iv| {
                        iv.1.sql_partial_cmp(low)
                            .is_some_and(|ord| ord != std::cmp::Ordering::Greater)
                    });
                    if touch_end > strict_end {
                        dp[touch_end - 1].saturating_add(weight.saturating_sub(1))
                    } else {
                        0
                    }
                } else {
                    0
                };
                dp.push(prev.max(strict_val).max(touch_val));
            }
            dp.last().copied().unwrap_or(0)
        });
        let point = logical_distinct_sum
            .filter(|_| point_lower > 0 && !same_value)
            .map(|_| interval_lower.unwrap_or(point_lower).max(point_lower));
        let domain = |include_null: bool| {
            let limit = estimate
                .saturating_add(u64::from(include_null && has_null))
                .min(self.total_rows.costing_value());
            let proven_lower = proven_non_null_lower
                .saturating_add(u64::from(include_null && proven_null))
                .min(limit);
            if proven_lower == limit {
                return Estimate::Exact {
                    value: limit,
                    source: Provenance::ParquetFooter,
                };
            }
            match point {
                Some(value) => Estimate::Capped {
                    point: value
                        .saturating_add(u64::from(include_null && proven_null))
                        .min(limit),
                    point_source: Provenance::Distribution,
                    limit,
                    limit_source: Provenance::ParquetFooter,
                },
                None => Estimate::Upper {
                    limit,
                    source: Provenance::ParquetFooter,
                },
            }
        };
        Some(DistinctCounts {
            including_null: domain(true),
            non_null: domain(false),
        })
    }

    pub(crate) fn frequency_bands(&self, col: usize) -> Option<Arc<[FrequencyBand]>> {
        let mut bands = BTreeMap::<_, u64>::new();
        for file in self.files.eager_slice() {
            let Some(root) = file.col_map[col] else {
                continue;
            };
            let leaves = &file.root_leaf_ranges[root];
            if leaves.len() != 1 {
                return None;
            }
            let col_stats = file.column_rg_stats(col)?;
            for (group, column) in file.metadata.row_groups().iter().zip(col_stats) {
                let column = column.as_ref()?;
                let rows = u64::try_from(group.num_rows())
                    .ok()?
                    .checked_sub(column.null_count?)?;
                if rows == 0 {
                    continue;
                }
                let (lo, hi) = (column.min.as_ref()?, column.max.as_ref()?);
                let ndv = if lo == hi {
                    Some(1)
                } else {
                    group
                        .column(leaves.start)
                        .statistics()
                        .and_then(|s| s.distinct_count_opt())
                };
                let sum = bands.entry((lo.clone(), hi.clone(), ndv)).or_default();
                *sum = sum.checked_add(rows)?;
            }
        }
        Some(
            bands
                .into_iter()
                .map(|((min, max, distinct), rows)| FrequencyBand {
                    min,
                    max,
                    distinct,
                    rows,
                })
                .collect(),
        )
    }

    pub(crate) fn estimated_split_count_impl(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<usize, IoError> {
        // Admission must not start prefetch or fetch a lazy footer. An unopened file
        // contributes one provisional split until execution discovers its row groups.
        let mut splits = 0usize;
        let tests = self.partition_tests(req.filters, &[]);
        for i in 0..self.files.len() {
            if self.partition_rejected(i, &tests)?
                || self.hive.can_prune_file(
                    i,
                    &self.schema,
                    self.physical_schema.len(),
                    req.filters,
                )
            {
                continue;
            }
            let Some(file) = self.files.loaded_at(i) else {
                splits = splits.saturating_add(1);
                continue;
            };
            for (rg_idx, group) in file.metadata.row_groups().iter().enumerate() {
                if req.filters.is_empty()
                    || !can_prune_with_stats(req.filters, &self.physical_schema, |col| {
                        file.rg_col_stats(rg_idx, col)
                    })
                {
                    splits = splits
                        .saturating_add(row_group_rows(group)?.div_ceil(req.morsel_size.max(1)));
                }
            }
        }
        Ok(splits)
    }

    pub(crate) fn estimated_scan_input_bytes_impl(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> Option<u64> {
        let physical = &self.physical_schema;
        let columns = match projection {
            None => (0..physical.len()).collect(),
            // Direct scans receive the input projection. Hive scans can receive
            // only output columns, with physical filter inputs still implicit.
            Some(cols) if self.schema().len() > physical.len() => {
                requested_columns(physical, cols, filters, &[])
            }
            Some(cols) => cols.to_vec(),
        };
        let mut bytes = 0u64;
        let tests = self.partition_tests(filters, &[]);
        for i in 0..self.files.len() {
            if self.partition_rejected(i, &tests).ok()?
                || self
                    .hive
                    .can_prune_file(i, &self.schema, physical.len(), filters)
            {
                continue;
            }
            let file = self.files.loaded_at(i)?;
            let roots: Vec<_> = columns
                .iter()
                .filter_map(|&col| file.col_map.get(col).copied().flatten())
                .collect();
            for (rg_idx, group) in file.metadata.row_groups().iter().enumerate() {
                if filters.is_empty()
                    || !can_prune_with_stats(filters, physical, |col| {
                        file.rg_col_stats(rg_idx, col)
                    })
                {
                    bytes = bytes.saturating_add(file.projected_bytes(group, &roots));
                }
            }
        }
        Some(bytes)
    }

    pub(crate) fn estimated_key_spread_impl(&self, column: &str, filters: &[Expr]) -> Option<f64> {
        let physical = &self.physical_schema;
        let index = self.schema.index_of(column)?;
        let tests = self.partition_tests(filters, &[]);
        let mut spread = crate::table_source::KeySpread::default();
        for i in 0..self.files.len() {
            if self.partition_rejected(i, &tests).ok()?
                || self
                    .hive
                    .can_prune_file(i, &self.schema, physical.len(), filters)
            {
                continue;
            }
            let file = self.files.loaded_at(i)?;
            if let Some(partition) = index.checked_sub(physical.len()) {
                let value = self.hive.per_file_values.get(i)?.get(partition)?;
                if !value.is_null() {
                    spread.add(file.total_rows, &ColumnStats::exact(value.clone()))?;
                }
                continue;
            }
            for (rg_idx, group) in file.metadata.row_groups().iter().enumerate() {
                if filters.is_empty()
                    || !can_prune_with_stats(filters, physical, |col| {
                        file.rg_col_stats(rg_idx, col)
                    })
                {
                    let rows = u64::try_from(group.num_rows()).ok()?;
                    spread.add(rows, file.rg_col_stats(rg_idx, index)?)?;
                }
            }
        }
        spread.finish()
    }

    pub(crate) fn row_count_upper_bound_impl(&self) -> Option<u64> {
        match &self.files {
            ParquetFiles::Eager(_) => self.total_rows.upper_bound(),
            ParquetFiles::Lazy(lazy) => lazy.iter().try_fold(0u64, |rows, file| {
                let loaded = file.loaded.get().map(|cf| cf.total_rows);
                rows.checked_add(loaded.or(file.known_rows)?)
            }),
        }
    }

    pub(crate) fn statistics_version_impl(&self) -> Option<String> {
        let mut fp = crate::table_source::StatsFingerprint::new("parquet");
        let eager = self.files.eager_slice();
        fp.u64(eager.len() as u64);
        for file in eager {
            fp.str(&file.key);
            fp.u64(file.file_size);
            fp.u64(file.total_rows);
            if let Some(footer) = &file.footer_bytes {
                fp.u64(1);
                fp.bytes(footer);
            } else {
                fp.u64(0);
                fp.u64(file.metadata.num_row_groups() as u64);
                for rg in file.metadata.row_groups() {
                    fp.u64(rg.num_rows() as u64);
                    fp.u64(rg.total_byte_size() as u64);
                    for col in rg.columns() {
                        fp.u64(col.compressed_size() as u64);
                        fp.u64(col.data_page_offset() as u64);
                    }
                }
            }
        }
        let lazy = self.files.lazy_slice();
        fp.u64(lazy.len() as u64);
        for file in lazy {
            fp.str(&file.key);
            fp.opt_u64(file.known_size);
            fp.opt_u64(file.known_rows);
        }
        Some(fp.finish("parquet"))
    }

    pub(crate) fn estimated_decoded_column_bytes_impl(&self, index: usize) -> Option<u64> {
        let field = self.physical_schema.fields.get(index)?;
        if !field.data_type.is_variable_width() {
            return self
                .estimated_row_count()
                .map(goose_ir::stats::Estimate::costing_value)?
                .checked_mul(field.data_type.nominal_byte_width() as u64);
        }
        if !matches!(field.data_type, DataType::Utf8 | DataType::Binary) {
            return None;
        }
        let mut bytes = 0u64;
        for i in 0..self.files.len() {
            let file = self.files.loaded_at(i)?;
            bytes = bytes.checked_add(file.total_rows.checked_mul(16)?)?;
            if let Some(root) = *file.col_map.get(index)? {
                let leaves = file.root_leaf_ranges.get(root)?;
                if leaves.len() != 1 {
                    return None;
                }
                for group in file.metadata.row_groups() {
                    let payload = group
                        .column(leaves.start)
                        .unencoded_byte_array_data_bytes()?;
                    bytes = bytes.checked_add(u64::try_from(payload).ok()?)?;
                }
            }
        }
        Some(bytes)
    }

    pub(crate) fn exact_column_endpoints_impl(
        &self,
        name: &str,
        interrupt: &(dyn Fn() -> exn::Result<(), IoError> + Sync),
        reserve: &mut dyn FnMut(usize) -> bool,
    ) -> exn::Result<Option<ColumnEndpoints>, IoError> {
        /// Deferred footers loaded together, or row groups folded, between two interrupt
        /// checks. Loading also checks for every file and while decoding its footer.
        const INTERRUPT_EVERY: usize = 1024;

        let Some(col) = self.physical_schema.index_of(name) else {
            return Ok(None);
        };
        let data_type = &self.physical_schema.field(col).data_type;
        // Nested values are not ordered by their leaves, and a NULL leaf in every row
        // does not make its parent NULL.
        let Some(mut fold) = EndpointFold::new(data_type) else {
            return Ok(None);
        };
        // Footers are metadata: loading a deferred one decodes no data page.
        let lazy_len = self.files.lazy_slice().len();
        let mut batch = Vec::with_capacity(lazy_len.min(INTERRUPT_EVERY));
        for start in (0..lazy_len).step_by(INTERRUPT_EVERY) {
            interrupt()?;
            let end = (start + INTERRUPT_EVERY).min(lazy_len);
            batch.clear();
            batch.extend(start..end);
            self.prefetch_lazy_files_with(&batch, interrupt)?;
        }
        for idx in 0..self.files.len() {
            interrupt()?;
            let file = match &self.files {
                ParquetFiles::Eager(files) => &files[idx],
                ParquetFiles::Lazy(_) => self.ensure_lazy_file_with(idx, interrupt)?,
            };
            // Report the schema errors an ordinary scan reports, including for empty files.
            file.validate_selected(&self.physical_schema, &[col])?;
            let Some(root) = file.col_map[col] else {
                // Schema alignment materializes a missing column as NULL.
                continue;
            };
            let roots = file.metadata.file_metadata().schema_descr().root_schema();
            let primitive = roots.get_fields().get(root).is_some_and(|field| {
                field.is_primitive()
                    && field.get_basic_info().repetition() != parquet::basic::Repetition::REPEATED
            });
            let leaves = &file.root_leaf_ranges[root];
            if !primitive
                || leaves.len() != 1
                || file.file_schema.field(root).data_type != *data_type
            {
                return Ok(None);
            }
            let groups = file.metadata.row_groups();
            let Some(exactness) = &file.exactness else {
                return Ok(None);
            };
            if exactness.row_groups() != groups.len() {
                return Ok(None);
            }
            let leaf = leaves.start;
            let order = file.metadata.file_metadata().column_order(leaf);
            for (i, group) in groups.iter().enumerate() {
                if i % INTERRUPT_EVERY == INTERRUPT_EVERY - 1 {
                    interrupt()?;
                }
                let Ok(rows) = u64::try_from(group.num_rows()) else {
                    return Ok(None);
                };
                if rows == 0 {
                    continue;
                }
                let (Some(chunk), Some(flags)) =
                    (group.columns().get(leaf), exactness.get(i, leaf))
                else {
                    return Ok(None);
                };
                if !fold.add(chunk, rows, order, flags) {
                    return Ok(None);
                }
            }
        }
        interrupt()?;
        // Only the two winning values are copied, once admitted.
        if !reserve(fold.payload_bytes()) {
            return Ok(None);
        }
        Ok(fold.finish())
    }

    pub(crate) fn column_stats_impl(&self, name: &str) -> Option<goose_ir::ColumnStatistics> {
        let index = self.physical_schema.index_of(name)?;
        if self.files.is_lazy() {
            return None;
        }
        self.column_estimates[index]
            .bounds
            .get_or_init(|| {
                let mut stats = goose_function::stats::planning_stats(
                    self.files.eager_slice().iter().flat_map(|file| {
                        let missing = file.col_map.get(index).is_some_and(Option::is_none);
                        let col_stats = (!missing).then(|| file.column_rg_stats(index)).flatten();
                        file.metadata
                            .row_groups()
                            .iter()
                            .enumerate()
                            .map(move |(rg_idx, group)| {
                                let rows = u64::try_from(group.num_rows()).ok()?;
                                let column = if missing {
                                    ColumnStats {
                                        min: None,
                                        max: None,
                                        null_count: Some(rows),
                                        nan_count: None,
                                    }
                                } else {
                                    col_stats?.get(rg_idx)?.clone()?
                                };
                                Some((rows, column))
                            })
                    }),
                )?;
                stats.distinct_count = self.distinct_estimate(name);
                Some(stats)
            })
            .clone()
    }

    pub(crate) fn estimated_equality_rows_impl(
        &self,
        name: &str,
        value: &ScalarValue,
    ) -> Option<f64> {
        let col = self.physical_schema.index_of(name)?;
        if self.files.is_lazy()
            || value.is_null()
            || value.data_type().is_float()
            || self.physical_schema.field(col).data_type != value.data_type()
        {
            return None;
        }
        let bands = self.column_estimates[col]
            .frequencies
            .get_or_init(|| self.frequency_bands(col))
            .as_ref()?;
        let mut selected = 0.0;
        for band in bands.iter() {
            if !value.sql_partial_cmp(&band.min)?.is_lt()
                && !value.sql_partial_cmp(&band.max)?.is_gt()
            {
                selected += band.rows as f64 / band.distinct?.max(1) as f64;
            }
        }
        Some(selected)
    }
}
