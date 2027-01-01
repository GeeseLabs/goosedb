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

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use exn::Result;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::WireGrantEntry;
use goose_vector::source::TableStorage;

use crate::IoError;
use crate::goose_db::catalog::ColumnViewStatsExt as _;
use crate::goose_db::codec::schema::FormatResultExt as _;
use crate::goose_db::codec::schema::format_scalar_to_ir;
use crate::goose_db::root::LocationReader;
use crate::goose_db::scan::GooseMorsel;
use crate::goose_db::scan::GooseMorselLease;
use crate::goose_db::scan::GooseTableSource;
use crate::goose_db::scan::SharedStripeMeta;
use crate::goose_db::scan::planning::page_start_row;
use crate::goose_db::stripe::DistinctCount;
#[cfg(feature = "test-utils")]
use crate::table_source::AdaptiveFilterFeedback;

impl TableSource for GooseTableSource {
    fn storage(&self) -> TableStorage<'_> {
        TableStorage::Goose(self.keys())
    }

    fn append_options(&self) -> exn::Result<Option<goose_ir::SinkOptions>, IoError> {
        Ok(Some(self.write_options().to_sink_options()))
    }

    fn prefers_cache_affinity(&self) -> bool {
        true
    }

    fn host_page_cache(&self) -> bool {
        self.files
            .iter()
            .all(|f| matches!(f.reader, LocationReader::Local(_)))
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        &self.name
    }
    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_scan_input_bytes(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> Option<u64> {
        let cols: Vec<usize> = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..self.schema.len()).collect());
        if filters.is_empty() {
            // A table with rows but no recorded column bytes falls back to its stripes.
            let summed = cols.iter().try_fold(0u64, |bytes, &idx| {
                let sum = self.column_summaries.get(idx)?;
                (sum.storage_bytes > 0 || self.total_rows == 0)
                    .then(|| bytes.saturating_add(sum.storage_bytes))
            });
            if summed.is_some() {
                return summed;
            }
        }
        let mut bytes = 0u64;
        for f in &self.files {
            for s_idx in 0..f.file.num_stripes() {
                let sv = f.file.stripe(s_idx).ok()?;
                if self.prune(sv, filters).unwrap_or(false) {
                    continue;
                }
                for &idx in &cols {
                    if let Ok(col) = sv.column(idx) {
                        bytes = bytes.saturating_add(col.storage_bytes());
                    }
                }
            }
        }
        Some(bytes)
    }

    fn estimated_key_spread(&self, column: &str, filters: &[Expr]) -> Option<f64> {
        let index = self.schema.index_of(column)?;
        let mut spread = crate::table_source::KeySpread::default();
        for f in &self.files {
            for s_idx in 0..f.file.num_stripes() {
                let sv = f.file.stripe(s_idx).ok()?;
                if self.prune(sv, filters).unwrap_or(false) {
                    continue;
                }
                let stats = sv
                    .column(index)
                    .ok()?
                    .stats(&self.schema.field(index).data_type)
                    .ok()?;
                spread.add(sv.num_rows(), &stats)?;
            }
        }
        spread.finish()
    }

    fn statistics_version(&self) -> Option<String> {
        let mut fp = crate::table_source::StatsFingerprint::new("goose");
        fp.u64(self.total_rows);
        fp.u64(self.total_storage_bytes);
        fp.u64(self.keys.len() as u64);
        for key in &self.keys {
            fp.str(key);
        }
        fp.u64(self.column_summaries.len() as u64);
        for sum in &self.column_summaries {
            fp.u64(sum.storage_bytes);
            fp.u64(sum.logical_bytes);
            fp.u64(sum.null_count);
            if let Some(min) = sum.min_value() {
                fp.u64(1);
                fp.str(&format!("{min:?}"));
            } else {
                fp.u64(0);
            }
            if let Some(max) = sum.max_value() {
                fp.u64(1);
                fp.str(&format!("{max:?}"));
            } else {
                fp.u64(0);
            }
        }
        fp.u64(self.files.len() as u64);
        for f in &self.files {
            fp.str(&f.location);
            fp.u64(f.data_end);
            fp.u64(f.file.file_len);
            fp.bytes(&f.file.trailer.encode());
            fp.u64(f.file.num_stripes() as u64);
            for s_idx in 0..f.file.num_stripes() {
                if let Ok(sv) = f.file.stripe(s_idx) {
                    fp.u64(sv.num_rows());
                }
            }
        }
        Some(fp.finish("goose"))
    }

    fn integer_bounds(&self, name: &str) -> Option<(i128, i128)> {
        let stats = self.column_stats(name)?;
        Some((
            stats.min_value?.as_integer()?,
            stats.max_value?.as_integer()?,
        ))
    }

    fn exact_column_endpoints(
        &self,
        name: &str,
        interrupt: &(dyn Fn() -> exn::Result<(), IoError> + Sync),
        reserve: &mut dyn FnMut(usize) -> bool,
    ) -> exn::Result<Option<goose_vector::ColumnEndpoints>, IoError> {
        const INTERRUPT_EVERY: usize = 1024;
        let Some(col) = self.schema.index_of(name) else {
            return Ok(None);
        };
        let dt = &self.schema.field(col).data_type;
        let is_varlen = matches!(dt, goose_ir::DataType::Utf8 | goose_ir::DataType::Binary);
        let provable = matches!(
            dt,
            goose_ir::DataType::Int8
                | goose_ir::DataType::Int16
                | goose_ir::DataType::Int32
                | goose_ir::DataType::Int64
                | goose_ir::DataType::UInt8
                | goose_ir::DataType::UInt16
                | goose_ir::DataType::UInt32
                | goose_ir::DataType::UInt64
                | goose_ir::DataType::Date32
                | goose_ir::DataType::TimestampMicros
                | goose_ir::DataType::Decimal(..)
                | goose_ir::DataType::Utf8
                | goose_ir::DataType::Binary
        );
        if !provable {
            return Ok(None);
        }
        let mut best: Option<(goose_ir::ScalarValue, goose_ir::ScalarValue)> = None;
        let mut step = 0usize;
        for f in &self.files {
            for s_idx in 0..f.file.num_stripes() {
                if step.is_multiple_of(INTERRUPT_EVERY) {
                    interrupt()?;
                }
                step += 1;
                let sv = f.file.stripe(s_idx)?;
                let rows = sv.num_rows();
                if rows == 0 {
                    continue;
                }
                let Ok(col_view) = sv.column(col) else {
                    return Ok(None);
                };
                let Ok(stats) = col_view.stats(dt) else {
                    return Ok(None);
                };
                if stats.null_count == Some(rows) {
                    continue;
                }
                // Variable-width bounds in `.goose` are truncated/bumped beyond
                // `MAX_SCALAR_BYTES_LEN` (64 B); persisted length stats prove zero truncation.
                if is_varlen
                    && !f.file.stripe_length_range(s_idx, col).is_some_and(|r| {
                        r.exact
                            && r.max_byte_len <= goose_format::schema::MAX_SCALAR_BYTES_LEN as u32
                    })
                {
                    return Ok(None);
                }
                let (Some(min), Some(max)) = (stats.min, stats.max) else {
                    return Ok(None);
                };
                if min.is_null()
                    || max.is_null()
                    || min.sql_partial_cmp(&max).is_none_or(|o| o.is_gt())
                {
                    return Ok(None);
                }
                best = match best {
                    None => Some((min, max)),
                    Some((cur_min, cur_max)) => {
                        let (Some(below), Some(above)) =
                            (min.sql_partial_cmp(&cur_min), max.sql_partial_cmp(&cur_max))
                        else {
                            return Ok(None);
                        };
                        Some((
                            if below.is_lt() { min } else { cur_min },
                            if above.is_gt() { max } else { cur_max },
                        ))
                    }
                };
            }
        }
        interrupt()?;
        let Some((min, max)) = best else {
            return Ok(Some(goose_vector::ColumnEndpoints::NoValue));
        };
        let payload_bytes = match (&min, &max) {
            (goose_ir::ScalarValue::Utf8(a), goose_ir::ScalarValue::Utf8(b)) => a.len() + b.len(),
            (goose_ir::ScalarValue::Binary(a), goose_ir::ScalarValue::Binary(b)) => {
                a.len() + b.len()
            }
            _ => 0,
        };
        if payload_bytes > 0 && !reserve(payload_bytes) {
            return Ok(None);
        }
        Ok(Some(goose_vector::ColumnEndpoints::Range { min, max }))
    }

    fn split_sort_bounds(
        &self,
        split: &IoMorsel,
        output: usize,
        reserve: &mut dyn FnMut(usize) -> bool,
    ) -> Option<goose_vector::SplitSortBounds> {
        let gm = split.downcast_custom::<GooseMorsel>()?;
        if gm.pushed_agg.is_some()
            || gm.output_projection(output) != goose_ir::ColumnProjection::Full
        {
            return None;
        }
        let local_col = *gm.projection.get(output)?;
        let orig_col = *gm.needed_cols.get(local_col)?;
        let field = self.schema.fields.get(orig_col)?;
        let sv = gm.file.stripe(gm.stripe_idx).ok()?;
        let rows = sv.num_rows();
        let col_view = sv.column(orig_col).ok()?;
        let stats = col_view.stats(&field.data_type).ok()?;
        let may_contain_nulls = stats.null_count != Some(0);
        if stats.null_count == Some(rows) {
            return Some(goose_vector::SplitSortBounds {
                values: None,
                may_contain_nulls: rows != 0,
            });
        }
        let (min, max) = (stats.min?, stats.max?);
        let is_nan = |v: &goose_ir::ScalarValue| match v {
            goose_ir::ScalarValue::Float32(f) => f.is_nan(),
            goose_ir::ScalarValue::Float64(f) => f.is_nan(),
            _ => false,
        };
        if min.is_null() || max.is_null() || is_nan(&min) || is_nan(&max) {
            return None;
        }
        let payload_bytes = match (&min, &max) {
            (goose_ir::ScalarValue::Utf8(a), goose_ir::ScalarValue::Utf8(b)) => a.len() + b.len(),
            (goose_ir::ScalarValue::Binary(a), goose_ir::ScalarValue::Binary(b)) => {
                a.len() + b.len()
            }
            _ => 0,
        };
        if payload_bytes > 0 && !reserve(payload_bytes) {
            return None;
        }
        Some(goose_vector::SplitSortBounds {
            values: Some((min, max)),
            may_contain_nulls,
        })
    }

    fn replayable_integer_bounds(&self, split: &IoMorsel, output: usize) -> Option<(i64, i64)> {
        let gm = split.downcast_custom::<GooseMorsel>()?;
        if !matches!(gm.source_ctx.reader, LocationReader::Local(_)) {
            return None;
        }
        if !gm.stages.is_empty()
            || gm.page_range.is_some()
            || gm.delete_positions.is_some()
            || gm.pushed_agg.is_some()
            || gm.output_projection(output) != goose_ir::ColumnProjection::Full
        {
            return None;
        }
        let local_idx = *gm.projection.get(output)?;
        let field = gm.schema.fields.get(local_idx)?;
        if !matches!(
            field.data_type,
            goose_ir::DataType::Int32 | goose_ir::DataType::Int64
        ) {
            return None;
        }
        let stripe_col = *gm.needed_cols.get(local_idx)?;
        let sv = gm.file.stripe(gm.stripe_idx).ok()?;
        let st = sv.column(stripe_col).ok()?.stats(&field.data_type).ok()?;
        if st.null_count != Some(0) {
            return None;
        }
        let lo = i64::try_from(st.min?.as_integer()?).ok()?;
        let hi = i64::try_from(st.max?.as_integer()?).ok()?;
        (lo <= hi).then_some((lo, hi))
    }

    fn estimated_decoded_column_bytes(&self, index: usize) -> Option<u64> {
        self.schema.fields.get(index)?;
        let bytes = self.column_summaries.get(index)?.logical_bytes;
        (bytes > 0 || self.total_rows == 0).then_some(bytes)
    }

    fn column_stats(&self, name: &str) -> Option<goose_ir::ColumnStatistics> {
        let index = self.schema.index_of(name)?;
        self.stats_cache
            .get(index)?
            .get_or_init(|| {
                let sum = self.column_summaries.get(index)?;
                let mut stats = goose_function::stats::planning_stats(std::iter::once(Some((
                    self.total_rows,
                    goose_function::stats::ColumnStats {
                        min: sum.min_value().cloned().map(format_scalar_to_ir),
                        max: sum.max_value().cloned().map(format_scalar_to_ir),
                        null_count: Some(sum.null_count),
                        nan_count: None,
                    },
                ))))?;
                stats.distinct_count = self.cached_ndv(index).map(|n| n.including_null);
                Some(stats)
            })
            .clone()
    }

    fn column_length_stats(&self, name: &str) -> Option<goose_ir::ColumnLengthStats> {
        if self.pre_pruned > 0 {
            return None;
        }
        let index = self.schema.index_of(name)?;
        let sum = self.column_summaries.get(index)?;
        let lr = sum.length_range.known()?;
        Some(goose_ir::ColumnLengthStats {
            min_byte_len: lr.min_byte_len,
            max_byte_len: lr.max_byte_len,
            min_char_len: lr.min_char_len,
            max_char_len: lr.max_char_len,
            total_rows: self.total_rows,
            null_count: sum.null_count,
            has_non_null: lr.has_non_null,
            all_ascii: lr.all_ascii,
            exact: lr.exact,
        })
    }

    fn length_partitions(
        &self,
        length_columns: &[&str],
        filter_columns: &[&str],
    ) -> Option<Vec<goose_ir::PartitionLengthSummary>> {
        if self.pre_pruned > 0 {
            return None;
        }
        let len_indices: Vec<usize> = length_columns
            .iter()
            .map(|name| self.schema.index_of(name))
            .collect::<Option<_>>()?;
        let flt_indices: Vec<usize> = filter_columns
            .iter()
            .map(|name| self.schema.index_of(name))
            .collect::<Option<_>>()?;

        let mut partitions = Vec::new();
        for f in &self.files {
            for s_idx in 0..f.file.num_stripes() {
                let sv = f.file.stripe(s_idx).ok()?;
                let s_rows = sv.num_rows();
                let mut length_stats = Vec::with_capacity(len_indices.len());
                for &col_idx in &len_indices {
                    let lr = f.file.stripe_length_range(s_idx, col_idx);
                    let null_count = sv.column(col_idx).ok().map(|c| c.null_count());
                    length_stats.push(lr.zip(null_count).map(|(lr, nc)| {
                        goose_ir::ColumnLengthStats {
                            min_byte_len: lr.min_byte_len,
                            max_byte_len: lr.max_byte_len,
                            min_char_len: lr.min_char_len,
                            max_char_len: lr.max_char_len,
                            total_rows: s_rows,
                            null_count: nc,
                            has_non_null: lr.has_non_null,
                            all_ascii: lr.all_ascii,
                            exact: lr.exact,
                        }
                    }));
                }
                let mut filter_stats = Vec::with_capacity(flt_indices.len());
                for &col_idx in &flt_indices {
                    let dt = &self.schema.field(col_idx).data_type;
                    let cs = sv.column(col_idx).ok().and_then(|c| {
                        let st = c.stats(dt).ok()?;
                        // Float stripes in `.goose` omit min/max whenever any NaN is present,
                        // so `Some(min)` & `Some(max)` proves zero NaNs in this stripe.
                        let nan_count = if dt.is_float() {
                            (st.min.is_some() && st.max.is_some()).then_some(0)
                        } else {
                            Some(0)
                        };
                        Some(goose_ir::ColumnStatistics {
                            min_value: st.min,
                            max_value: st.max,
                            null_count: st.null_count,
                            nan_count,
                            distinct_count: None,
                        })
                    });
                    filter_stats.push(cs);
                }
                partitions.push(goose_ir::PartitionLengthSummary {
                    num_rows: s_rows,
                    has_deletes: false,
                    length_stats,
                    filter_stats,
                });
            }
        }
        Some(partitions)
    }

    fn distinct_estimate(&self, name: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        let index = self.schema.index_of(name)?;
        Some(self.cached_ndv(index)?.including_null)
    }

    fn equi_join_distinct_estimate(&self, name: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        let index = self.schema.index_of(name)?;
        Some(self.cached_ndv(index)?.non_null)
    }

    fn estimated_equality_rows(&self, name: &str, value: &goose_ir::ScalarValue) -> Option<f64> {
        let index = self.schema.index_of(name)?;
        if value.is_null()
            || value.data_type().is_float()
            || self.schema.field(index).data_type != value.data_type()
        {
            return None;
        }
        let mut selected = 0.0f64;
        for f in &self.files {
            for s_idx in 0..f.file.num_stripes() {
                let sv = f.file.stripe(s_idx).ok()?;
                let col = sv.column(index).ok()?;
                let st = col.stats(&self.schema.field(index).data_type).ok()?;
                let rows = sv.num_rows().checked_sub(st.null_count?)?;
                if rows == 0 {
                    continue;
                }
                let (lo, hi) = (st.min.as_ref()?, st.max.as_ref()?);
                if !value.sql_partial_cmp(lo)?.is_lt() && !value.sql_partial_cmp(hi)?.is_gt() {
                    let ndv = if lo == hi {
                        1
                    } else {
                        match col.distinct_count()? {
                            DistinctCount::Exact(n) | DistinctCount::Approximate(n) => n,
                        }
                    };
                    selected += rows as f64 / ndv.max(1) as f64;
                }
            }
        }
        Some(selected)
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(self.total_storage_bytes)
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        Some(goose_ir::stats::Estimate::Exact {
            value: self.total_rows,
            source: goose_ir::stats::Provenance::NativeCatalog,
        })
    }

    fn supports_distributed_scan(&self) -> bool {
        true
    }

    fn storage_credentials_wire(&self) -> Vec<WireGrantEntry> {
        self.credentials.to_wire_entries()
    }

    fn encode_stage_source(&self, filters: &[Expr]) -> Result<Option<Vec<u8>>, IoError> {
        // Stripe positions in a descriptor refer to the whole file, not to the subset that a
        // decoded stage scan exposes.
        if self.files.iter().any(|f| f.file.is_stripe_selection()) {
            return Ok(None);
        }
        Ok(Some(crate::stage_scan::encode_io_stage_scan(
            &crate::stage_scan::IoStageScanPayload::Goose(self.stage_scan(filters)?),
            &[],
            self.credentials.location_policy().http,
        )?))
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_owned_stripes(req, None)
    }

    fn supports_sub_column_projection(
        &self,
        col: usize,
        projection: goose_ir::ColumnProjection,
    ) -> bool {
        match projection {
            goose_ir::ColumnProjection::Full | goose_ir::ColumnProjection::IsValid => {
                col < self.schema.len()
            }
            goose_ir::ColumnProjection::ByteLen | goose_ir::ColumnProjection::CharLen => {
                self.schema.fields.get(col).is_some_and(|f| {
                    matches!(
                        f.data_type,
                        goose_ir::DataType::Utf8 | goose_ir::DataType::Binary
                    )
                })
            }
        }
    }

    fn supports_native_sub_column_scan(&self) -> bool {
        true
    }

    fn supports_exact_filter(&self, expr: &Expr) -> bool {
        crate::parquet_reader::parquet_supports_exact_filter(&self.schema, expr)
    }

    fn supports_exact_sub_column_filter(
        &self,
        expr: &Expr,
        scan_fields: &[goose_ir::ScanField],
    ) -> bool {
        let (filter_schema, _) = self.build_sub_column_filter_schema(scan_fields, &[]);
        crate::parquet_reader::parquet_supports_exact_filter(&filter_schema, expr)
    }
    fn supports_exact_runtime_filter(&self, filter: &RuntimeFilter) -> bool {
        crate::parquet_reader::parquet_supports_exact_runtime_filter(&self.schema, filter)
    }
    fn supports_unprojected_filters(&self) -> bool {
        true
    }

    fn split_scan_bytes_from_ranges(&self) -> bool {
        true
    }

    /// Lists the stripes that the catalog's zone maps keep under the filters every worker
    /// holds, named by stripe ID and weighted by stored bytes, before any Bloom filter is
    /// read. Every worker holds the same catalog, so each derives the same listing.
    fn plan_worker_files(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
        shared_filters: usize,
        assign: &mut goose_vector::source::FileOwners<'_>,
    ) -> Result<Option<(Vec<IoMorsel>, ScanPlanStats)>, IoError> {
        let shared = &req.runtime_filters[..shared_filters.min(req.runtime_filters.len())];
        let mut zone_filters = req.filters.to_vec();
        zone_filters.extend(
            shared
                .iter()
                .map(|rf| rf.to_zone_map_expr_for_schema(&self.schema)),
        );
        let num_stripes = self.total_stripes();
        let mut listed = Vec::with_capacity(num_stripes);
        let mut names = Vec::with_capacity(num_stripes);
        let mut global_s_idx = 0usize;
        for f in &self.files {
            for local_idx in 0..f.file.num_stripes() {
                let sv = f.file.stripe(local_idx)?;
                if !self.prune(sv, &zone_filters)? {
                    let mut bytes = 0u64;
                    for col in 0..sv.num_columns() {
                        bytes = bytes.saturating_add(sv.column(col).into_io()?.storage_bytes());
                    }
                    names.push((format!("{}#stripe={}", f.location, sv.stripe_id()), bytes));
                    listed.push(global_s_idx);
                }
                global_s_idx += 1;
            }
        }
        if listed.is_empty() {
            return Ok(None);
        }
        let stripes: Vec<(&str, u64)> = names
            .iter()
            .map(|(name, bytes)| (name.as_str(), *bytes))
            .collect();
        let Some(owners) = assign(&stripes).filter(|owners| owners.len() == stripes.len()) else {
            return Ok(None);
        };
        let mut owned = vec![false; num_stripes];
        for (&s_idx, &own) in listed.iter().zip(&owners) {
            owned[s_idx] = own;
        }
        let (morsels, mut stats) = self.plan_owned_stripes(req, Some(&owned))?;
        // The owner of the first listed stripe also reports the stripes pruned before listing.
        if owners[0] {
            let unlisted = self.pre_pruned + (num_stripes - listed.len());
            stats.total_files += unlisted;
            stats.pruned_files += unlisted;
            stats.total_row_groups += unlisted;
            stats.pruned_row_groups += unlisted;
        }
        Ok(Some((morsels, stats)))
    }

    fn arm_morsels(&self, morsels: &[IoMorsel]) {
        crate::parquet_reader::arm_prefetch_tickets(
            morsels,
            crate::goose_db::scan::goose_prefetch_ticket,
        );
    }

    fn arm_morsels_ranked(
        &self,
        morsels: &[IoMorsel],
        skip: &[Option<goose_vector::SplitSkipCheck>],
        cancelled: &dyn Fn() -> bool,
    ) {
        if crate::parquet_reader::plan_prefetch_tickets(
            morsels,
            skip,
            cancelled,
            crate::goose_db::scan::goose_prefetch_ticket,
        ) {
            crate::parquet_reader::arm_prefetch_tickets(
                morsels,
                crate::goose_db::scan::goose_prefetch_ticket,
            );
        }
    }

    fn release_morsel(&self, morsel: &IoMorsel) {
        if let Some(gm) = morsel.downcast_custom::<GooseMorsel>() {
            gm.release_resources();
        }
    }

    fn open_morsel_cursor(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> Result<Option<Box<dyn goose_vector::MorselBatchCursor>>, IoError> {
        crate::goose_db::scan::cursor::open_goose_morsel_cursor(
            morsel,
            None,
            None,
            batch_size,
            max_window_bytes,
        )
    }

    fn create_local_prefetchers(
        &self,
        num_drivers: usize,
    ) -> Vec<Box<dyn goose_vector::LocalScanPrefetcher>> {
        crate::goose_db::scan::local_uring::create_goose_local_prefetchers(&self.files, num_drivers)
    }

    fn read_morsel(&self, morsel: &IoMorsel, batch_size: usize) -> Result<Vec<RowVector>, IoError> {
        crate::table_source::collect_morsel(self, morsel, batch_size)
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> Result<bool, IoError>,
    ) -> Result<(), IoError> {
        let gm = morsel
            .downcast_custom::<GooseMorsel>()
            .ok_or_else(|| IoError::data_corruption("Expected a Goose morsel"))?;
        if !self.keys.iter().any(|k| k == &gm.location) {
            exn::bail!(IoError::data_corruption(
                "Goose morsel belongs to another file"
            ));
        }
        let cursor = crate::goose_db::scan::cursor::open_goose_morsel_cursor(
            morsel,
            None,
            None,
            batch_size,
            max_window_bytes,
        )?
        .ok_or_else(|| IoError::internal("Goose morsel has no cursor"))?;
        crate::table_source::drive_cursor_blocking(cursor, on_batch)
    }

    fn scan_tail_rows(&self, split: &IoMorsel) -> usize {
        let Some(gm) = split.downcast_custom::<GooseMorsel>() else {
            return 0;
        };
        self.tail_pages(gm).map_or(0, |(page_rows, start, end)| {
            page_start_row(gm, page_rows, end) - page_start_row(gm, page_rows, start)
        })
    }

    fn split_scan_tail(
        &self,
        split: &IoMorsel,
        grain: usize,
    ) -> Result<Option<(IoMorsel, IoMorsel)>, IoError> {
        let Some(gm) = split.downcast_custom::<GooseMorsel>() else {
            return Ok(None);
        };
        let Some((page_rows, start, end)) = self.tail_pages(gm) else {
            return Ok(None);
        };
        let grain = grain.max(1);
        let row = |page: usize| page_start_row(gm, page_rows, page);
        let middle = (row(start) + row(end)) / 2;
        let Some(at) = (start + 1..end)
            .filter(|&page| row(page) - row(start) >= grain && row(end) - row(page) >= grain)
            .min_by_key(|&page| row(page).abs_diff(middle))
        else {
            return Ok(None);
        };
        // Both halves share the stripe's decoded metadata. The split morsel's own lease
        // releases its count when it is dropped.
        let shared = gm.shared_meta().cloned().unwrap_or_else(|| {
            Arc::new(SharedStripeMeta {
                cols: parking_lot::Mutex::new(vec![None; gm.needed_cols.len()]),
                remaining_morsels: AtomicUsize::new(0),
            })
        });
        shared.remaining_morsels.fetch_add(2, Ordering::AcqRel);
        let left_bytes = u64::try_from(
            u128::from(gm.estimated_bytes) * (at - start) as u128 / (end - start) as u128,
        )
        .unwrap_or(gm.estimated_bytes);
        let child = |pages: (usize, usize), estimated_bytes: u64| {
            let mut child = gm.clone();
            child.page_range = Some(pages);
            child.estimated_rows = row(pages.1) - row(pages.0);
            child.estimated_bytes = estimated_bytes;
            child.lease = GooseMorselLease::new(Some(Arc::clone(&shared)), None);
            IoMorsel::custom(child)
        };
        Ok(Some((
            child((start, at), left_bytes),
            child((at, end), gm.estimated_bytes - left_bytes),
        )))
    }
}

#[cfg(feature = "test-utils")]
impl GooseTableSource {
    /// Scan-wide bytes planned by the prefetch hub serving `morsel`.
    pub(crate) fn hub_planned_bytes(morsel: &IoMorsel) -> Option<u64> {
        let gm = morsel.downcast_custom::<GooseMorsel>()?;
        Some(gm.prefetch()?.planned_bytes())
    }

    /// The filter feedback `morsel` reports to.
    pub(crate) fn morsel_filter_feedback(morsel: &IoMorsel) -> Option<Arc<AdaptiveFilterFeedback>> {
        morsel
            .downcast_custom::<GooseMorsel>()?
            .filter_feedback
            .clone()
    }
}
