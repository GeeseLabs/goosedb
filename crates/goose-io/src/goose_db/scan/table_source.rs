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
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use exn::Result;
use goose_format::file::GooseFileFooter;
use goose_format::predicate::EarlyPredicate;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::IoMorsel;
use goose_vector::IoSignalWaker;
use goose_vector::IoWakeSignal;
use goose_vector::MorselPoll;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::WireGrantEntry;
use roaring::RoaringTreemap;

use super::GooseFilterStage;
use super::GooseMorsel;
use super::GooseMorselLease;
use super::GooseMorselSourceCtx;
use super::GooseStageFileEntry;
use super::GooseStageScan;
use super::GooseTableSource;
use super::SharedStripeMeta;
use super::SortedStripeBounds;
use super::extract_ordered_i128_bounds;
use super::prefetch::check_coalesce_whole_col;
use super::prefetch::estimate_col_selectivity;
use super::with_goose_delete_positions;
use crate::IoError;
use crate::goose_db::catalog::MergedColumnSummary;
use crate::goose_db::paged::V2_PAGE_ROWS;
use crate::goose_db::root::LocationReader;
use crate::goose_db::skip_index::bloom_can_prune;
use crate::goose_db::skip_index::bloom_excludes;
use crate::goose_db::stripe::BlockSpan;
use crate::goose_db::stripe::DistinctCount;
use crate::prefetch::MorselPrefetchHub;
use crate::prefetch::ObjectStoreScanMode;
use crate::prefetch::PrefetchMorselTicket;
use crate::prefetch::RgPrefetchPlan;
use crate::stage_scan::IoStageScanPayload;
use crate::stage_scan::encode_io_stage_scan;
use crate::table_source::AdaptiveFilterFeedback;

impl TableSource for GooseTableSource {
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
        let mut spread = crate::stats::KeySpread::default();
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
                spread.add(sv.num_rows(), &crate::goose_db::to_io_column_stats(stats))?;
            }
        }
        spread.finish()
    }

    fn row_count_upper_bound(&self) -> Option<u64> {
        Some(self.total_rows)
    }

    fn statistics_version(&self) -> Option<String> {
        let mut fp = crate::stats::StatsFingerprint::new("goose");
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
            if let Some(min) = &sum.min {
                fp.u64(1);
                fp.str(&format!("{min:?}"));
            } else {
                fp.u64(0);
            }
            if let Some(max) = &sum.max {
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

    fn replayable_integer_bounds(&self, split: &IoMorsel, output: usize) -> Option<(i64, i64)> {
        let gm = split.downcast_custom::<GooseMorsel>()?;
        if !matches!(gm.source_ctx.reader, LocationReader::Local(_)) {
            return None;
        }
        if !gm.stages.is_empty()
            || gm.page_range.is_some()
            || gm.delete_positions.is_some()
            || gm.pushed_agg.is_some()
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
                let mut stats = crate::stats::planning_stats(std::iter::once(Some((
                    self.total_rows,
                    crate::stats::ColumnStats {
                        min: sum.min.clone(),
                        max: sum.max.clone(),
                        null_count: Some(sum.null_count),
                        nan_count: None,
                    },
                ))))?;
                stats.distinct_count = self.cached_ndv(index).map(|n| n.including_null);
                Some(stats)
            })
            .clone()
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
        let mut pre_pruned = self.pre_pruned;
        let mut stage_files = Vec::with_capacity(self.files.len());
        for f in &self.files {
            let mut kept_stripes = Vec::new();
            let mut file_pruned = 0usize;
            let mut column_summaries = vec![MergedColumnSummary::default(); self.schema.len()];
            for s_idx in 0..f.file.num_stripes() {
                let sv = f.file.stripe(s_idx)?;
                if self.prune(sv, filters)? {
                    file_pruned += 1;
                } else {
                    let owned = sv.to_owned_meta(&self.schema)?;
                    for (summary, c) in column_summaries.iter_mut().zip(&owned.columns) {
                        summary.record_stripe_col(c, owned.num_rows, None);
                    }
                    kept_stripes.push(owned);
                }
            }
            pre_pruned += file_pruned;
            // Unpruned files keep their recorded summaries, including distinct-count sketches.
            if file_pruned == 0 && f.file.column_summaries.len() == self.schema.len() {
                column_summaries.clone_from(&f.file.column_summaries);
            }
            let footer = GooseFileFooter::from_owned_stripes(
                &self.schema,
                &kept_stripes,
                &column_summaries,
                Default::default(),
                BTreeMap::new(),
                Vec::new(),
            )?;
            stage_files.push(GooseStageFileEntry {
                location: f.location.clone(),
                data_end: f.data_end,
                footer_bytes: footer.encode_raw()?,
            });
        }
        let scan = GooseStageScan {
            pre_pruned,
            files: stage_files,
        };
        let payload = IoStageScanPayload::Goose(scan);
        Ok(Some(encode_io_stage_scan(
            &payload,
            &[],
            self.credentials.location_policy().http,
        )?))
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        morsel_size: usize,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_morsels_for_drivers(projection, filters, &[], morsel_size, 1)
    }

    fn supports_exact_filter(&self, expr: &Expr) -> bool {
        crate::parquet_reader::parquet_supports_exact_filter(&self.schema, expr)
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

    fn plan_morsels_with_runtime_filters(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_morsels_for_drivers(projection, filters, runtime_filters, morsel_size, 1)
    }

    fn plan_morsels_for_drivers(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        _morsel_size: usize,
        drivers: usize,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_owned_stripes(projection, filters, runtime_filters, drivers, None)
    }

    /// Lists the stripes that the catalog's zone maps keep under the filters every worker
    /// holds, named by stripe ID and weighted by stored bytes, before any Bloom filter is
    /// read. Every worker holds the same catalog, so each derives the same listing.
    fn plan_worker_files(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        shared_filters: usize,
        _morsel_size: usize,
        drivers: usize,
        assign: &mut goose_vector::source::FileOwners<'_>,
    ) -> Result<Option<(Vec<IoMorsel>, ScanPlanStats)>, IoError> {
        let shared = &runtime_filters[..shared_filters.min(runtime_filters.len())];
        let mut zone_filters = filters.to_vec();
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
                        bytes = bytes.saturating_add(sv.column(col)?.storage_bytes());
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
        let (morsels, mut stats) =
            self.plan_owned_stripes(projection, filters, runtime_filters, drivers, Some(&owned))?;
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
        for morsel in morsels {
            if let Some(gm) = morsel.downcast_custom::<GooseMorsel>()
                && let Some(ticket) = gm.prefetch()
            {
                ticket.arm();
            }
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
        super::cursor::open_goose_morsel_cursor(morsel, None, None, batch_size, max_window_bytes)
    }

    fn create_local_prefetchers(
        &self,
        num_drivers: usize,
    ) -> Vec<Box<dyn goose_vector::LocalScanPrefetcher>> {
        super::local_uring::create_goose_local_prefetchers(&self.files, num_drivers)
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
        let mut cursor = super::cursor::open_goose_morsel_cursor(
            morsel,
            None,
            None,
            batch_size,
            max_window_bytes,
        )?
        .ok_or_else(|| IoError::internal("Goose morsel has no cursor"))?;
        loop {
            match cursor.poll_next_batch()? {
                MorselPoll::Batch(batch) => {
                    if !on_batch(batch)? {
                        return Ok(());
                    }
                }
                MorselPoll::PendingIo { signal, observed } => wait_for_io(&signal, observed)?,
                MorselPoll::Done => return Ok(()),
            }
        }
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
        let shared = gm.shared_meta.clone().unwrap_or_else(|| {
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
            child.shared_meta = Some(Arc::clone(&shared));
            child.lease = GooseMorselLease::new(Some(Arc::clone(&shared)), None);
            IoMorsel::custom(child)
        };
        Ok(Some((
            child((start, at), left_bytes),
            child((at, end), gm.estimated_bytes - left_bytes),
        )))
    }
}

/// A split planned by [`GooseTableSource::plan_morsels_with_shared_state`] and the index of
/// its remote prefetch plan.
pub(crate) type PlannedGooseMorsel = (IoMorsel, Option<usize>);

/// Selectivity below which a remote prefetch of a stripe whose payload spans more than one
/// coalesced request reads filter columns first and fetches payload pages with surviving rows.
const SELECTIVE_PAYLOAD_DEFERRAL: f64 = 0.30;

/// Largest Bloom filter read of one stripe, and the unit of the planning reads in flight.
const MAX_BLOOM_READ_BATCH_BYTES: usize = 8 << 20;

/// Batches of Bloom filter reads requested concurrently, which bounds the filter bytes held at
/// once while a scan with many stripes is planned.
fn bloom_read_batches_in_flight() -> usize {
    (goose_ir::GlobalContext::current().available_parallelism() / 2).clamp(2, 16)
}

/// First row of `page` in `gm`'s stripe when every page holds `page_rows` rows except the last.
fn page_start_row(gm: &GooseMorsel, page_rows: usize, page: usize) -> usize {
    page.saturating_mul(page_rows).min(gm.num_rows)
}

/// Parks a thread reading a split outside the executor until its pending read completes.
#[derive(Default)]
struct IoWaiter {
    woken: parking_lot::Mutex<bool>,
    changed: parking_lot::Condvar,
}

impl IoSignalWaker for IoWaiter {
    fn wake(&self) {
        *self.woken.lock() = true;
        self.changed.notify_all();
    }
}

fn wait_for_io(signal: &Arc<dyn IoWakeSignal>, observed: u64) -> Result<(), IoError> {
    let waiter = Arc::new(IoWaiter::default());
    if !signal.subscribe(Arc::clone(&waiter) as Arc<dyn IoSignalWaker>, observed) {
        return Ok(());
    }
    let deadline = crate::object_store::io_deadline();
    let mut woken = waiter.woken.lock();
    while !*woken {
        match deadline.remaining_ms() {
            Some(0) => exn::bail!(IoError::new(
                goose_ir::ErrorCode::Cancelled,
                "Goose read deadline expired"
            )),
            Some(ms) => {
                waiter
                    .changed
                    .wait_for(&mut woken, std::time::Duration::from_millis(ms));
            }
            None => waiter.changed.wait(&mut woken),
        }
    }
    Ok(())
}

impl GooseTableSource {
    /// Completes a split planned by [`Self::plan_morsels_with_shared_state`] with its
    /// prefetch ticket and the Iceberg position deletes of its file.
    pub(crate) fn finish_planned_morsel(
        morsel: &IoMorsel,
        ticket: Option<Arc<PrefetchMorselTicket>>,
        delete_positions: Option<&Arc<RoaringTreemap>>,
    ) -> Result<IoMorsel, IoError> {
        let gm = morsel
            .downcast_custom::<GooseMorsel>()
            .ok_or_else(|| IoError::internal("Expected a planned Goose morsel"))?;
        let mut next = gm.clone();
        next.lease = GooseMorselLease::new(next.shared_meta.clone(), ticket);
        let next = IoMorsel::custom(next);
        Ok(match delete_positions {
            Some(deleted) => {
                with_goose_delete_positions(&next, Arc::clone(deleted)).unwrap_or(next)
            }
            None => next,
        })
    }

    /// Reads the Bloom filters named by `probes` (`(stripe position, span, local column,
    /// predicates)`) and returns, for each of `stripes` positions, whether a filter proves that
    /// no row of the stripe matches. One stripe's filters separated by at most the coalescing
    /// gap are read by one request; a request never bridges two stripes, whose column data lie
    /// between their filters. Requests are issued concurrently in waves of at most
    /// `BLOOM_READ_BATCHES_IN_FLIGHT` batches of `MAX_BLOOM_READ_BATCH_BYTES`. A filter whose
    /// bytes do not match their checksum or format prunes nothing.
    fn probe_bloom_filters(
        &self,
        probes: &[(usize, usize, BlockSpan, usize, &[EarlyPredicate])],
        stripes: usize,
        schema: &Schema,
    ) -> Result<Vec<bool>, IoError> {
        let mut pruned = vec![false; stripes];
        if probes.is_empty() {
            return Ok(pruned);
        }
        let mut order: Vec<usize> = (0..probes.len()).collect();
        order.sort_by_key(|&i| (probes[i].1, probes[i].0, probes[i].2.offset));
        // `(file_idx, stripe position, offset, length)` of each request, and the request of each
        // probe.
        let mut reads: Vec<(usize, usize, u64, usize)> = Vec::new();
        let mut probe_read = vec![0usize; probes.len()];
        for &i in &order {
            let (pos, file_idx, span, ..) = &probes[i];
            let gap = self.coalesce_gap_for(&self.files[*file_idx].reader, false);
            let start = span.offset;
            let end = start.saturating_add(u64::from(span.compressed_len));
            match reads.last_mut() {
                Some((last_file, last_pos, offset, len))
                    if *last_file == *file_idx
                        && *last_pos == *pos
                        && start <= (*offset + *len as u64).saturating_add(gap)
                        && end - *offset <= MAX_BLOOM_READ_BATCH_BYTES as u64 =>
                {
                    *len = (*len).max((end - *offset) as usize);
                }
                _ => reads.push((*file_idx, *pos, start, (end - start) as usize)),
            }
            probe_read[i] = reads.len() - 1;
        }
        let mut buffers = Vec::with_capacity(reads.len());
        let mut rest = &reads[..];
        let max_wave_bytes = MAX_BLOOM_READ_BATCH_BYTES * bloom_read_batches_in_flight();
        while !rest.is_empty() {
            let file_idx = rest[0].0;
            let mut wave_bytes = 0usize;
            let count = rest
                .iter()
                .take_while(|(f, _, _, len)| {
                    if *f != file_idx {
                        return false;
                    }
                    wave_bytes = wave_bytes.saturating_add(*len);
                    wave_bytes <= max_wave_bytes
                })
                .count()
                .max(1);
            let (wave, tail) = rest.split_at(count);
            rest = tail;
            let ranges: Vec<(u64, usize)> =
                wave.iter().map(|&(_, _, off, len)| (off, len)).collect();
            let opened = &self.files[file_idx];
            // Remote reads of the wave's ranges are requested concurrently.
            let (filters, bytes_read) =
                opened
                    .reader
                    .read_ranges_coalesced_with_gap(&opened.location, &ranges, 0)?;
            self.scan_metrics
                .bytes_read
                .fetch_add(bytes_read, Ordering::Relaxed);
            buffers.extend(filters);
        }
        for ((pos, _, span, local_col, preds), &read) in probes.iter().zip(&probe_read) {
            let (_, _, offset, _) = reads[read];
            let at = (span.offset - offset) as usize;
            let Some(filter) = buffers[read].get(at..at + span.compressed_len as usize) else {
                exn::bail!(IoError::data_corruption("Short Goose Bloom filter read"));
            };
            if !pruned[*pos]
                && span.verify(filter).is_ok()
                && bloom_excludes(filter, &schema.field(*local_col).data_type, preds)
            {
                pruned[*pos] = true;
            }
        }
        Ok(pruned)
    }

    /// A view of this table whose columns are named `names`, for a scan that addresses the
    /// stored columns by other names. Splits planned through the view read through either.
    pub(crate) fn with_field_names(&self, names: &[&str]) -> Result<Self, IoError> {
        if names.len() != self.schema.len() {
            exn::bail!(IoError::internal(
                "Goose column names do not match the schema"
            ));
        }
        let schema = Schema::new(
            self.schema
                .fields
                .iter()
                .zip(names)
                .map(|(field, &name)| {
                    let mut field = field.clone();
                    field.name = name.to_owned();
                    field
                })
                .collect(),
        );
        let col_count = schema.len();
        Ok(Self {
            name: self.name.clone(),
            keys: self.keys.clone(),
            files: self.files.clone(),
            pre_pruned: self.pre_pruned,
            schema,
            total_rows: self.total_rows,
            total_storage_bytes: self.total_storage_bytes,
            column_summaries: self.column_summaries.clone(),
            write_options: self.write_options.clone(),
            scan_options: self.scan_options.clone(),
            credentials: self.credentials.clone(),
            scan_metrics: Arc::clone(&self.scan_metrics),
            stats_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            ndv_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
            sorted_bounds_cache: (0..col_count).map(|_| OnceLock::new()).collect(),
        })
    }

    /// Rows per page and the page range of a split whose unread pages drivers can divide:
    /// its needed columns share one page layout, no prefetch ticket holds its bytes, and
    /// stripe metadata does not answer it.
    fn tail_pages(&self, gm: &GooseMorsel) -> Option<(usize, usize, usize)> {
        if !self.keys.iter().any(|k| k == &gm.location)
            || gm.prefetch().is_some()
            || gm.is_instant_count_star()
            || gm.needed_cols.is_empty()
            || (gm.stages.is_empty()
                && gm.pushed_agg.is_none()
                && gm.active_output_local_cols().is_empty())
        {
            return None;
        }
        let sv = gm.file.stripe(gm.stripe_idx).ok()?;
        let mut page_count = None;
        for &col in &gm.needed_cols {
            let pages = sv.column(col).ok()?.paged_meta().ok()?.page_count as usize;
            if *page_count.get_or_insert(pages) != pages {
                return None;
            }
        }
        let page_count = page_count?;
        let page_rows = self.write_options.page_rows.unwrap_or(V2_PAGE_ROWS);
        if page_rows == 0 || gm.num_rows.div_ceil(page_rows) != page_count {
            return None;
        }
        let (start, end) = gm.page_range.unwrap_or((0, page_count));
        (start + 1 < end && end <= page_count).then_some((page_rows, start, end))
    }

    /// Plans the splits of this table as one file of a larger scan. Remote prefetch plans are
    /// appended to `prefetch_plans`, which the caller serves from one hub; each split carries
    /// the index of its plan and must be completed by [`Self::finish_planned_morsel`].
    /// `filter_feedback` is shared with the scan's other files when their column indices
    /// match this table's. `skip_stripe(stripe_idx, first_row, rows)` prunes stripes the
    /// caller proves empty, such as stripes whose rows are all deleted.
    #[expect(
        clippy::too_many_arguments,
        reason = "carries the scan inputs and the state shared across the scan's files"
    )]
    pub(crate) fn plan_morsels_with_shared_state(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        drivers: usize,
        filter_feedback: Option<&Arc<AdaptiveFilterFeedback>>,
        prefetch_plans: &mut Vec<RgPrefetchPlan>,
        skip_stripe: &mut dyn FnMut(usize, u64, u64) -> Result<bool, IoError>,
    ) -> Result<(Vec<PlannedGooseMorsel>, ScanPlanStats), IoError> {
        self.plan_stripes(
            projection,
            filters,
            runtime_filters,
            drivers,
            filter_feedback,
            prefetch_plans,
            skip_stripe,
            None,
        )
    }

    /// Plans this table's splits, of only the stripes that `owned` marks by position when it
    /// is given, and serves their remote prefetch plans from one hub.
    fn plan_owned_stripes(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        drivers: usize,
        owned: Option<&[bool]>,
    ) -> Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let mut prefetch_plans = Vec::new();
        let (planned, stats) = self.plan_stripes(
            projection,
            filters,
            runtime_filters,
            drivers,
            None,
            &mut prefetch_plans,
            &mut |_, _, _| Ok(false),
            owned,
        )?;
        let hub = self.files.first().and_then(|f| match &f.reader {
            LocationReader::Remote(store) if !prefetch_plans.is_empty() => {
                Some(MorselPrefetchHub::new_deferred(
                    Arc::clone(store),
                    self.scan_options.clone(),
                    prefetch_plans,
                ))
            }
            _ => None,
        });
        let morsels = planned
            .into_iter()
            .map(|(morsel, slot)| {
                let ticket = hub
                    .as_ref()
                    .zip(slot)
                    .map(|(hub, slot)| hub.new_ticket(slot));
                Self::finish_planned_morsel(&morsel, ticket, None)
            })
            .collect::<Result<_, _>>()?;
        Ok((morsels, stats))
    }

    /// Plans the splits of [`Self::plan_morsels_with_shared_state`], of only the stripes that
    /// `owned` marks by position when it is given. Stripe counts then cover only the owned
    /// stripes, without the stripes pruned before planning, and only owned stripes read their
    /// Bloom filters.
    #[expect(
        clippy::too_many_arguments,
        reason = "extends `plan_morsels_with_shared_state` with a worker's owned stripes"
    )]
    fn plan_stripes(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        drivers: usize,
        filter_feedback: Option<&Arc<AdaptiveFilterFeedback>>,
        prefetch_plans: &mut Vec<RgPrefetchPlan>,
        skip_stripe: &mut dyn FnMut(usize, u64, u64) -> Result<bool, IoError>,
        owned: Option<&[bool]>,
    ) -> Result<(Vec<PlannedGooseMorsel>, ScanPlanStats), IoError> {
        let mut combined = filters.to_vec();
        combined.extend(
            runtime_filters
                .iter()
                .map(|rf| rf.to_zone_map_expr_for_schema(&self.schema)),
        );
        let eligible: Vec<_> = filters
            .iter()
            .filter(|expr| self.supports_exact_filter(expr))
            .cloned()
            .collect();
        let mut predicates = crate::parquet_reader::collect_table_early_predicates(
            &self.schema,
            runtime_filters,
            &eligible,
        )
        .into_iter()
        .map(|(index, preds)| {
            (
                index,
                preds
                    .into_iter()
                    .map(crate::goose_db::to_format_predicate)
                    .collect::<Vec<_>>(),
            )
        })
        .collect::<Vec<_>>();
        let projection = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..self.schema.len()).collect());
        let fields = projection
            .iter()
            .map(|&i| {
                self.schema
                    .fields
                    .get(i)
                    .cloned()
                    .ok_or_else(|| IoError::invalid_sql("Invalid Goose scan projection"))
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let output_schema = Arc::new(Schema::new(fields));
        let mut needed = projection.clone();
        needed.extend(predicates.iter().map(|(idx, _)| *idx));
        needed.sort_unstable();
        needed.dedup();
        let local = |i: &usize| needed.binary_search(i).expect("planned column");
        let projection = projection.iter().map(local).collect::<Vec<_>>();
        for (i, _) in &mut predicates {
            *i = local(i);
        }
        let schema = Arc::new(Schema::new(
            needed
                .iter()
                .map(|&i| self.schema.field(i).clone())
                .collect(),
        ));
        let num_stripes = self.total_stripes();
        let mut stripe_locs = Vec::with_capacity(num_stripes);
        let mut stripe_row_offsets = Vec::with_capacity(num_stripes);
        for (file_idx, f) in self.files.iter().enumerate() {
            let mut row_acc = 0u64;
            for local_idx in 0..f.file.num_stripes() {
                stripe_locs.push((file_idx, local_idx));
                stripe_row_offsets.push(row_acc);
                row_acc = row_acc.saturating_add(f.file.stripe(local_idx)?.num_rows());
            }
        }
        let is_owned = |s_idx: usize| owned.is_none_or(|owned| owned[s_idx]);
        let pre_pruned = if owned.is_some() { 0 } else { self.pre_pruned };
        let owned_stripes = owned.map_or(num_stripes, |owned| {
            owned.iter().filter(|&&own| own).count()
        });
        let mut stats = ScanPlanStats {
            total_files: owned_stripes.saturating_add(pre_pruned),
            pruned_files: pre_pruned,
            ..Default::default()
        };
        struct SurvivingStripe {
            file_idx: usize,
            local_idx: usize,
            stripe_id: u64,
            stripe_row_offset: u64,
            num_rows: usize,
            est_bytes: u64,
            /// Common page count across all needed columns when every needed column uses `Paged`
            /// layout with `>= 2` pages (eligible for sub-stripe page-range morsel splitting).
            split_pages: Option<usize>,
        }
        // Narrow the stripe scan window in O(log S) when any conjunctive predicate targets a
        // column with monotonic non-decreasing stripe bounds.
        let mut stripe_lo = 0usize;
        let mut stripe_hi = num_stripes;
        let mut bounds_for_pages: Option<&SortedStripeBounds> = None;
        if num_stripes >= 8 && !predicates.is_empty() {
            for (local_col, preds) in &predicates {
                let orig_col = needed[*local_col];
                let col_type = &self.schema.field(orig_col).data_type;
                let Some((lo_b, hi_b)) = extract_ordered_i128_bounds(preds, col_type) else {
                    continue;
                };
                if let Some(sb) = self.sorted_stripe_bounds(orig_col) {
                    bounds_for_pages = Some(sb);
                    if let (Some(l), Some(h)) = (lo_b, hi_b)
                        && l > h
                    {
                        stripe_lo = num_stripes;
                        stripe_hi = num_stripes;
                        break;
                    }
                    if let Some(l) = lo_b {
                        let c_lo = sb.maxs.partition_point(|&mx| mx < l);
                        stripe_lo = stripe_lo.max(c_lo);
                    }
                    if let Some(h) = hi_b {
                        let c_hi = sb.mins.partition_point(|&mn| mn <= h);
                        stripe_hi = stripe_hi.min(c_hi);
                    }
                    if stripe_lo >= stripe_hi {
                        stripe_lo = num_stripes;
                        stripe_hi = num_stripes;
                        break;
                    }
                }
            }
        }
        if let Some(sb) = bounds_for_pages {
            let (skipped_stripes, skipped_pages) = match owned {
                None => (
                    stripe_lo + (num_stripes - stripe_hi),
                    sb.prefix_pages[stripe_lo]
                        + (sb.prefix_pages[num_stripes] - sb.prefix_pages[stripe_hi]),
                ),
                Some(_) => (0..stripe_lo)
                    .chain(stripe_hi..num_stripes)
                    .filter(|&s| is_owned(s))
                    .fold((0, 0), |(stripes, pages), s| {
                        (
                            stripes + 1,
                            pages + sb.prefix_pages[s + 1] - sb.prefix_pages[s],
                        )
                    }),
            };
            if skipped_stripes > 0 {
                stats.pruned_files += skipped_stripes;
                if skipped_pages > 0 {
                    self.scan_metrics
                        .total_pages
                        .fetch_add(skipped_pages, Ordering::Relaxed);
                    self.scan_metrics
                        .pruned_pages
                        .fetch_add(skipped_pages, Ordering::Relaxed);
                }
            }
        }

        // Zone maps first; stripes they keep read the Bloom filters of columns with equality or
        // `IN` predicates, in batches, and only then.
        let bloom_cols: Vec<_> = predicates
            .iter()
            .filter(|(local_col, preds)| {
                bloom_can_prune(&schema.field(*local_col).data_type, preds)
            })
            .collect();
        let mut kept = Vec::with_capacity(stripe_hi.saturating_sub(stripe_lo));
        let mut bloom_probes = Vec::new();
        for s_idx in (stripe_lo..stripe_hi).filter(|&s| is_owned(s)) {
            let (file_idx, local_idx) = stripe_locs[s_idx];
            let sv = self.files[file_idx].file.stripe(local_idx)?;
            let zone_pruned = self.prune(sv, &combined)?;
            if !zone_pruned {
                for &(local_col, preds) in &bloom_cols {
                    if let Some(span) = sv.column(needed[*local_col])?.bloom_span() {
                        bloom_probes.push((
                            kept.len(),
                            file_idx,
                            span,
                            *local_col,
                            preds.as_slice(),
                        ));
                    }
                }
            }
            kept.push((s_idx, file_idx, local_idx, zone_pruned));
        }
        let bloom_pruned = self.probe_bloom_filters(&bloom_probes, kept.len(), &schema)?;

        let mut surviving = Vec::with_capacity(kept.len());
        for (pos, &(s_idx, file_idx, local_idx, zone_pruned)) in kept.iter().enumerate() {
            let stripe_row_offset = stripe_row_offsets[s_idx];
            let sv = self.files[file_idx].file.stripe(local_idx)?;
            if zone_pruned
                || bloom_pruned[pos]
                || skip_stripe(s_idx, stripe_row_offset, sv.num_rows())?
            {
                stats.pruned_files += 1;
                for c_idx in 0..sv.num_columns() {
                    if let Ok(p) = sv.column(c_idx).and_then(|c| c.paged_meta()) {
                        let p_cnt = u64::from(p.page_count);
                        self.scan_metrics
                            .total_pages
                            .fetch_add(p_cnt, Ordering::Relaxed);
                        self.scan_metrics
                            .pruned_pages
                            .fetch_add(p_cnt, Ordering::Relaxed);
                        break;
                    }
                }
                continue;
            }
            let mut est_bytes = 0u64;
            let mut split_pages: Option<usize> = None;
            let mut all_paged_splittable = !needed.is_empty();
            for &col_i in &needed {
                let col_v = sv.column(col_i)?;
                est_bytes = est_bytes.saturating_add(col_v.storage_bytes());
                if all_paged_splittable {
                    if let Ok(p) = col_v.paged_meta() {
                        let pc = p.page_count as usize;
                        if pc == 0 {
                            all_paged_splittable = false;
                        } else if let Some(prev) = split_pages {
                            if prev != pc {
                                all_paged_splittable = false;
                            }
                        } else {
                            split_pages = Some(pc);
                        }
                    } else {
                        all_paged_splittable = false;
                    }
                }
            }
            stats.bytes_scanned = stats.bytes_scanned.saturating_add(est_bytes);
            surviving.push(SurvivingStripe {
                file_idx,
                local_idx,
                stripe_id: sv.stripe_id(),
                stripe_row_offset,
                num_rows: sv.num_rows() as usize,
                est_bytes,
                split_pages: all_paged_splittable.then_some(split_pages).flatten(),
            });
        }

        // Mirror Parquet's `parallel_row_group_threshold(drivers) = 2 * drivers`: when fewer
        // stripes survive than needed to saturate drivers, split paged stripes along aligned
        // page boundaries into disjoint `[p_start..p_end)` morsels.
        let target_morsels = if drivers <= 1 || drivers == usize::MAX {
            0
        } else {
            drivers.saturating_mul(2)
        };
        let is_single_stripe_eq_lookup = surviving.len() == 1
            && predicates.iter().any(|(_, ps)| {
                ps.iter().any(|p| {
                    matches!(
                        p,
                        EarlyPredicate::Cmp {
                            op: goose_ir::BinaryOp::Eq,
                            ..
                        }
                    )
                })
            });
        let split_stride: Option<usize> = if target_morsels > surviving.len()
            && !surviving.is_empty()
            && !is_single_stripe_eq_lookup
            && surviving
                .iter()
                .any(|s| s.split_pages.is_some_and(|p| p >= 2))
        {
            let total_pages: usize = surviving.iter().map(|s| s.split_pages.unwrap_or(1)).sum();
            let min_grain = if self.host_page_cache() { 1 } else { 4 };
            Some(total_pages.div_ceil(target_morsels).max(min_grain))
        } else {
            None
        };

        let mut morsels = Vec::with_capacity(surviving.len().max(target_morsels));
        let remote_prefetch = self.files.len() == 1
            && matches!(self.files[0].reader, LocationReader::Remote(_))
            && self.scan_options.mode == ObjectStoreScanMode::AsyncPrefetchCoalesced
            && !needed.is_empty()
            && !(surviving.len() == 1 && is_single_stripe_eq_lookup);
        let mut morsel_slot_ids: Vec<Option<usize>> =
            Vec::with_capacity(surviving.len().max(target_morsels));
        let mut projected_local_set = vec![false; needed.len()];
        for &p in &projection {
            projected_local_set[p] = true;
        }
        let filter_feedback = (!predicates.is_empty()).then(|| {
            filter_feedback.map_or_else(
                || AdaptiveFilterFeedback::new(self.schema.len()),
                Arc::clone,
            )
        });
        let source_ctxs: Vec<Arc<GooseMorselSourceCtx>> = self
            .files
            .iter()
            .map(|f| {
                Arc::new(GooseMorselSourceCtx {
                    reader: f.reader.clone(),
                    scan_options: self.scan_options.clone(),
                    scan_metrics: Arc::clone(&self.scan_metrics),
                    scratch_pool: Arc::new(parking_lot::Mutex::new(Vec::new())),
                })
            })
            .collect();
        let max_col_prefetch_bytes = self.scan_options.max_prefetch_bytes.max(16 << 20);

        for s in surviving {
            let opened = &self.files[s.file_idx];
            let source_ctx = &source_ctxs[s.file_idx];
            let sv = opened.file.stripe(s.local_idx)?;
            let mut stripe_stages = Vec::with_capacity(predicates.len());
            for (local_col, preds) in &predicates {
                let orig_col = needed[*local_col];
                let col_type = &self.schema.field(orig_col).data_type;
                let is_projected = projected_local_set[*local_col];
                if !is_projected
                    && let Ok(st) = sv.column(orig_col).and_then(|c| c.stats(col_type))
                    && super::packed_exec::stripe_always_true_by_predicates(
                        &st,
                        s.num_rows as u64,
                        col_type,
                        preds,
                    )
                {
                    continue;
                }
                let is_unprojected_advisory = !is_projected
                    && preds
                        .iter()
                        .all(|p| matches!(p, EarlyPredicate::Runtime(rf) if rf.is_advisory()));
                let est_selectivity = estimate_col_selectivity(sv, orig_col, col_type, preds);
                stripe_stages.push(GooseFilterStage {
                    local_col: *local_col,
                    orig_col,
                    est_selectivity,
                    is_unprojected_advisory,
                    preds: preds.clone(),
                });
            }
            stripe_stages.sort_by(|a, b| {
                a.est_selectivity
                    .total_cmp(&b.est_selectivity)
                    .then_with(|| a.orig_col.cmp(&b.orig_col))
            });

            let morsel_count = if stripe_stages.is_empty() && projection.is_empty() {
                1
            } else {
                match (split_stride, s.split_pages) {
                    (Some(stride), Some(p_cnt)) if p_cnt > stride => p_cnt.div_ceil(stride),
                    _ => 1,
                }
            };
            let slot_id = if remote_prefetch {
                let mut active_local_cols = Vec::with_capacity(needed.len());
                for st in &stripe_stages {
                    if !active_local_cols.contains(&st.local_col) {
                        active_local_cols.push(st.local_col);
                    }
                }
                for &p in &projection {
                    if !active_local_cols.contains(&p) {
                        active_local_cols.push(p);
                    }
                }
                let selectivity = stripe_stages
                    .iter()
                    .map(|st| st.est_selectivity)
                    .product::<f64>();
                let expected_surviving = selectivity * (s.num_rows as f64);
                // Selective filters read their columns first; payload pages are fetched
                // once rows survive, or with the slot when observed pass rates predict
                // surviving rows. Withholding payload costs another request, so a stripe
                // expected to keep rows withholds it only when the payload spans more than
                // one coalesced request anyway.
                let payload_bytes = projection
                    .iter()
                    .filter(|&&lc| !stripe_stages.iter().any(|st| st.local_col == lc))
                    .filter_map(|&lc| sv.column(needed[lc]).ok()?.paged_meta().ok())
                    .map(|p| p.storage_bytes())
                    .fold(0u64, u64::saturating_add);
                let large_payload =
                    payload_bytes > self.scan_options.coalesce.max_coalesced_bytes as u64;
                let defer_payload = !stripe_stages.is_empty()
                    && (expected_surviving < 1.0
                        || (selectivity < SELECTIVE_PAYLOAD_DEFERRAL && large_payload));
                let mut plan_cols: Vec<(usize, u64, usize)> = Vec::new();
                let mut deferred_cols: Vec<(usize, u64, usize)> = Vec::new();
                let push_col = |local_i: usize, dst: &mut Vec<(usize, u64, usize)>| {
                    let orig_col = needed[local_i];
                    if dst.iter().any(|&(c, ..)| c == orig_col) {
                        return;
                    }
                    if let Ok(p) = sv.column(orig_col).and_then(|c| c.paged_meta())
                        && let Some(contiguous_len) = check_coalesce_whole_col(&p)
                            .filter(|&len| len <= max_col_prefetch_bytes)
                    {
                        dst.push((orig_col, p.data_offset, contiguous_len));
                    }
                };
                if !defer_payload {
                    for &lc in &active_local_cols {
                        push_col(lc, &mut plan_cols);
                    }
                } else {
                    let mut running = s.num_rows as f64;
                    let mut eager_cut = 0usize;
                    for (idx, st) in stripe_stages.iter().enumerate() {
                        push_col(st.local_col, &mut plan_cols);
                        running *= st.est_selectivity;
                        eager_cut = idx + 1;
                        if running < 1.0 {
                            break;
                        }
                    }
                    for st in &stripe_stages[eager_cut..] {
                        if !plan_cols.iter().any(|&(c, ..)| c == st.orig_col) {
                            push_col(st.local_col, &mut deferred_cols);
                        }
                    }
                    for &lc in &projection {
                        let orig = needed[lc];
                        if !plan_cols.iter().any(|&(c, ..)| c == orig) {
                            push_col(lc, &mut deferred_cols);
                        }
                    }
                }
                if plan_cols.is_empty() && deferred_cols.is_empty() {
                    None
                } else {
                    let stage_static_sels = stripe_stages
                        .iter()
                        .map(|st| (st.orig_col, st.est_selectivity))
                        .collect();
                    let id = prefetch_plans.len();
                    prefetch_plans.push(RgPrefetchPlan {
                        file_key: opened.location.clone(),
                        file_len: opened.data_end,
                        cols: plan_cols,
                        morsel_count,
                        deferred_cols,
                        sparse_deferred_cols: Vec::new(),
                        dict_first_cols: Vec::new(),
                        stage_static_sels,
                        rg_rows: s.num_rows,
                        filter_feedback: filter_feedback.clone(),
                    });
                    Some(id)
                }
            } else {
                None
            };

            let narrow_init = vec![false; needed.len()];
            if let (Some(stride), Some(p_cnt)) = (split_stride, s.split_pages)
                && p_cnt > stride
            {
                let shared_meta = Arc::new(SharedStripeMeta {
                    cols: parking_lot::Mutex::new(vec![None; needed.len()]),
                    remaining_morsels: std::sync::atomic::AtomicUsize::new(morsel_count),
                });
                let mut p_start = 0usize;
                while p_start < p_cnt {
                    let p_end = (p_start + stride).min(p_cnt);
                    let frac_pages = p_end - p_start;
                    let sub_rows =
                        ((s.num_rows as u128 * frac_pages as u128) / p_cnt as u128).max(1) as usize;
                    let sub_bytes = crate::table_source::ParquetMorsel::projected_range_bytes(
                        s.est_bytes,
                        p_cnt,
                        p_start,
                        frac_pages,
                    );
                    morsel_slot_ids.push(slot_id);
                    morsels.push(GooseMorsel {
                        source_ctx: Arc::clone(source_ctx),
                        location: opened.location.clone(),
                        file: Arc::clone(&opened.file),
                        stripe_idx: s.local_idx,
                        stripe_id: s.stripe_id,
                        stripe_row_offset: s.stripe_row_offset,
                        delete_positions: None,
                        num_rows: s.num_rows,
                        estimated_rows: sub_rows,
                        page_range: Some((p_start, p_end)),
                        shared_meta: Some(Arc::clone(&shared_meta)),
                        lease: GooseMorselLease::new(None, None),
                        estimated_bytes: sub_bytes,
                        needed_cols: needed.clone(),
                        schema: schema.clone(),
                        stages: stripe_stages.clone(),
                        filter_feedback: filter_feedback.clone(),
                        projection: projection.clone(),
                        output_schema: output_schema.clone(),
                        narrow_decimal_cols: narrow_init.clone(),
                        pushed_agg: None,
                    });
                    p_start = p_end;
                }
                continue;
            }
            morsel_slot_ids.push(slot_id);
            morsels.push(GooseMorsel {
                source_ctx: Arc::clone(source_ctx),
                location: opened.location.clone(),
                file: Arc::clone(&opened.file),
                stripe_idx: s.local_idx,
                stripe_id: s.stripe_id,
                stripe_row_offset: s.stripe_row_offset,
                delete_positions: None,
                num_rows: s.num_rows,
                estimated_rows: s.num_rows,
                page_range: None,
                shared_meta: None,
                lease: GooseMorselLease::new(None, None),
                estimated_bytes: s.est_bytes,
                needed_cols: needed.clone(),
                schema: schema.clone(),
                stages: stripe_stages,
                filter_feedback: filter_feedback.clone(),
                projection: projection.clone(),
                output_schema: output_schema.clone(),
                narrow_decimal_cols: narrow_init,
                pushed_agg: None,
            });
        }

        stats.total_row_groups = stats.total_files;
        stats.pruned_row_groups = stats.pruned_files;
        let morsels = morsels
            .into_iter()
            .map(IoMorsel::custom)
            .zip(morsel_slot_ids)
            .collect();
        Ok((morsels, stats))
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
