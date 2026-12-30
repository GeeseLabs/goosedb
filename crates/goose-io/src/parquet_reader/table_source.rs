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

//! [`TableSource`] implementation for [`crate::parquet_reader::ParquetTableSource`].

use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::stats::Estimate;
use goose_parquet::filter;
use goose_vector::ColumnEndpoints;
use goose_vector::LocalScanPrefetcher;
use goose_vector::MorselBatchCursor;
use goose_vector::RowVector;
use goose_vector::runtime_filter::RuntimeFilter;
use goose_vector::runtime_filter::RuntimeFilterKind;
use goose_vector::source::TableStorage;

use crate::IoError;
use crate::local_scan::LocalUringDriver;
use crate::parquet_reader::MAX_STAGE_INLINE_FOOTER_BYTES;
use crate::parquet_reader::ParquetFiles;
use crate::parquet_reader::ParquetLocalPrefetcher;
use crate::parquet_reader::ParquetTableSource;
use crate::parquet_reader::arm_parquet_prefetch;
use crate::parquet_reader::indexed_morsel;
use crate::parquet_reader::open_scan_cursor_in;
use crate::parquet_reader::parquet_supports_exact_runtime_filter;
use crate::parquet_reader::plan_parquet_prefetch;
use crate::parquet_reader::stream_parquet_or_hive_in;
use crate::parquet_reader::tail_morsel;
use crate::stage_scan::IoStageScanPayload;
use crate::stage_scan::ParquetStageFile;
use crate::stage_scan::ParquetStageScan;
use crate::stage_scan::WireField;
use crate::stage_scan::WireScalar;
use crate::stage_scan::WireSchema;
use crate::stage_scan::encode_io_stage_scan;
use crate::table_source::IoMorsel;
use crate::table_source::ParquetMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;

impl TableSource for ParquetTableSource {
    /// Re-list the declared roots and open exactly the files that were stamped.
    fn refresh_snapshot(
        &self,
        roots: Option<&[String]>,
    ) -> exn::Result<Option<Arc<dyn TableSource>>, IoError> {
        let Some(roots) = roots else { return Ok(None) };
        let listing =
            crate::parquet_reader::ParquetListing::expand(roots, &self.storage_credentials)?;
        let keys = listing
            .files
            .iter()
            .map(|f| f.uri.clone())
            .collect::<Vec<_>>();
        let revision = crate::object_store::file_stamps(&keys, self.object_store.as_ref())?;
        if revision.is_some() && revision == self.revision {
            return Ok(None);
        }
        let mut fresh = Self::open_expanded_locations(
            &self.name,
            &listing.files,
            &listing.sizes,
            self.storage_credentials.clone(),
            listing.has_glob_or_dir,
            self.hive_partitioning,
        )?;
        if let Some(stamps) = &revision {
            for (file, (_, len, version)) in fresh.files.eager_slice().iter().zip(stamps.iter()) {
                if file.file_size != *len
                    || file
                        .pread
                        .as_ref()
                        .map(|p| p.version())
                        .transpose()?
                        .is_some_and(|v| v != (*len, *version))
                {
                    exn::bail!(IoError::cas_conflict(
                        "Parquet file changed while opening the snapshot"
                    ));
                }
            }
        }
        if self.visible_schema.is_none() {
            fresh = fresh.with_filename();
        }
        fresh.object_store_opts = self.object_store_opts.clone();
        fresh.revision = revision;
        Ok(Some(Arc::new(fresh)))
    }

    fn snapshot_files(&self) -> Option<&[(String, u64, u64)]> {
        self.revision.as_deref()
    }

    fn storage(&self) -> TableStorage<'_> {
        TableStorage::Parquet {
            keys: self.keys(),
            paths: self.paths(),
        }
    }

    fn partition_columns(&self) -> Vec<String> {
        self.partition_columns()
    }

    fn with_declared_partition_columns(&self, declared: &[String]) -> Option<Arc<dyn TableSource>> {
        Some(Arc::new(self.with_declared_partition_columns(declared)))
    }

    fn append_options(&self) -> exn::Result<Option<goose_ir::SinkOptions>, IoError> {
        Ok(Some(Default::default()))
    }

    fn supports_stable_rescan(&self) -> bool {
        true
    }

    fn arm_morsels(&self, morsels: &[IoMorsel]) {
        if self.object_store.is_some() {
            arm_parquet_prefetch(morsels);
        }
    }

    fn arm_morsels_ranked(
        &self,
        morsels: &[IoMorsel],
        skip: &[Option<goose_vector::SplitSkipCheck>],
        cancelled: &dyn Fn() -> bool,
    ) {
        if self.object_store.is_some() && plan_parquet_prefetch(morsels, skip, cancelled) {
            arm_parquet_prefetch(morsels);
        }
    }

    fn scan_tail_rows(&self, split: &IoMorsel) -> usize {
        tail_morsel(split).map_or(0, |m| m.num_rows)
    }

    fn split_scan_tail(
        &self,
        split: &IoMorsel,
        grain: usize,
    ) -> exn::Result<Option<(IoMorsel, IoMorsel)>, IoError> {
        let Some(m) = tail_morsel(split) else {
            return Ok(None);
        };
        let grain = grain.max(1);
        if m.num_rows / 2 < grain {
            return Ok(None);
        }
        let projection = m
            .projection
            .as_deref()
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..m.full_schema.len()).collect());
        if projection.is_empty() {
            return Ok(None);
        }
        let file = self
            .loaded_file(&m.file_key)
            .ok_or_else(|| IoError::internal("Missing planned Parquet footer"))?;
        if !projection.iter().all(|&c| file.is_flat_scalar_root(c)) {
            return Ok(None);
        }
        let leaf_projection: Vec<usize> = projection
            .iter()
            .map(|&c| file.root_leaf_ranges[c].start)
            .collect();
        let pages = match m.plan.as_deref().and_then(|p| p.pages.as_ref()) {
            Some(pages) => pages.clone(),
            None => {
                let Some(pages) = file.index_cache.plan(
                    &file.into(),
                    m.row_group_idx,
                    &leaf_projection,
                    None,
                    None,
                    self.object_store_opts.coalesce,
                )?
                else {
                    return Ok(None);
                };
                pages
            }
        };
        let Some(first) = pages.columns.get(&leaf_projection[0]) else {
            return Ok(None);
        };
        let start = m.start_row_in_rg;
        let end = start + m.num_rows;
        let middle = start + m.num_rows / 2;
        let Some(at) = first
            .iter()
            .map(|p| p.rows.start)
            .filter(|&row| row >= start + grain && row <= end - grain)
            .filter(|row| {
                leaf_projection.iter().all(|col| {
                    pages.columns.get(col).is_some_and(|col| {
                        col.binary_search_by_key(row, |page| page.rows.start)
                            .is_ok()
                    })
                })
            })
            .min_by_key(|row| row.abs_diff(middle))
        else {
            return Ok(None);
        };
        let range = |start, end| {
            let mut inner = m.clone();
            inner.start_row_in_rg = start;
            inner.num_rows = end - start;
            indexed_morsel(inner, Some(pages.clone()))
        };
        Ok(Some((range(start, at), range(at, end))))
    }

    fn host_page_cache(&self) -> bool {
        self.object_store
            .as_ref()
            .is_none_or(|store| store.supports_local_replay())
    }

    fn prefers_cache_affinity(&self) -> bool {
        true
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn supports_distributed_scan(&self) -> bool {
        true
    }

    fn storage_credentials_wire(&self) -> Vec<goose_vector::WireGrantEntry> {
        self.storage_credentials.to_wire_entries()
    }

    fn encode_stage_source(&self, filters: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
        let phys_len = self.physical_schema.len();
        let num_files = self.files.len();
        let mut stage_files = Vec::with_capacity(num_files);
        let mut footer_blobs: Vec<bytes::Bytes> = Vec::new();
        let mut inline_footer_bytes = 0usize;
        let mut pre_pruned_files = self.pre_pruned_files;
        let tests = self.partition_tests(filters, &[]);
        for file_idx in 0..num_files {
            if self.partition_rejected(file_idx, &tests)?
                || self
                    .hive
                    .can_prune_file(file_idx, &self.schema, phys_len, filters)
            {
                pre_pruned_files += 1;
                continue;
            }
            let (key, loaded_opt, recorded) = match &self.files {
                ParquetFiles::Lazy(lazy) => {
                    let lf = &lazy[file_idx];
                    (
                        lf.key.clone(),
                        lf.loaded.get(),
                        (lf.known_size, lf.known_rows),
                    )
                }
                ParquetFiles::Eager(eager) => {
                    let cf = &eager[file_idx];
                    (cf.key.clone(), Some(cf), (None, None))
                }
            };
            let (file_size, file_rows, footer_blob_idx) = match loaded_opt {
                Some(cf) => {
                    // Only a remote worker decodes an inline footer. Past the budget it
                    // reads the footer of a file it plans, by its recorded length.
                    let bidx = cf
                        .footer_bytes
                        .as_ref()
                        .filter(|b| {
                            crate::is_remote_uri(&key)
                                && inline_footer_bytes + b.len() <= MAX_STAGE_INLINE_FOOTER_BYTES
                        })
                        .map(|b| {
                            inline_footer_bytes += b.len();
                            footer_blobs.push(b.clone());
                            footer_blobs.len() - 1
                        });
                    (Some(cf.file_size), Some(cf.total_rows), bidx)
                }
                None => (recorded.0, recorded.1, None),
            };
            let hive_values = self
                .hive
                .per_file_values
                .get(file_idx)
                .map(|vals| vals.iter().map(WireScalar::from).collect())
                .unwrap_or_default();
            if self
                .physical_hive_values
                .get(file_idx)
                .is_some_and(|values| !values.is_empty())
            {
                return Ok(None);
            }
            stage_files.push(ParquetStageFile {
                key,
                hive_values,
                file_size,
                file_rows,
                footer_blob_idx,
            });
        }
        let denom = (num_files.max(1)) as u64;
        let fallback_rows_per_file = if self.total_rows.costing_value() > 0 {
            (self.total_rows.costing_value() / denom).max(1)
        } else {
            0
        };
        let fallback_bytes_per_file = if self.total_bytes > 0 {
            (self.total_bytes / denom).max(1)
        } else {
            0
        };
        let scan = ParquetStageScan {
            hidden_virtual_cols: self.schema.len() - self.schema().len(),
            physical_schema: WireSchema::from(&self.physical_schema),
            hive_fields: self.hive.fields.iter().map(WireField::from).collect(),
            files: stage_files,
            pre_pruned_files,
            fallback_rows_per_file,
            fallback_bytes_per_file,
        };
        let encoded = encode_io_stage_scan(
            &IoStageScanPayload::Parquet(scan),
            &footer_blobs,
            self.storage_credentials.location_policy().http,
        )?;
        Ok(Some(encoded))
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn schema(&self) -> &Schema {
        self.visible_schema.as_ref().unwrap_or(&self.schema)
    }

    fn scan_schema(&self) -> &Schema {
        &self.schema
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.estimated_totals().map(|(_, bytes)| bytes)
    }

    fn estimated_split_count(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<usize, IoError> {
        self.estimated_split_count_impl(req)
    }

    fn estimated_scan_input_bytes(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
    ) -> Option<u64> {
        self.estimated_scan_input_bytes_impl(projection, filters)
    }

    fn estimated_key_spread(&self, column: &str, filters: &[Expr]) -> Option<f64> {
        self.estimated_key_spread_impl(column, filters)
    }

    fn estimated_row_count(&self) -> Option<Estimate<u64>> {
        self.estimated_totals().map(|(rows, _)| rows)
    }

    fn replayable_integer_bounds(&self, split: &IoMorsel, output: usize) -> Option<(i64, i64)> {
        let m = split.downcast_custom::<ParquetMorsel>()?;
        if m.plan.as_deref().is_some_and(|p| {
            p.alignment.is_some() || p.arrow_cache.is_some() || p.filters.is_some()
        }) {
            return None;
        }
        m.integer_bounds(output)
    }

    fn split_sort_bounds(
        &self,
        split: &IoMorsel,
        output: usize,
        reserve: &mut dyn FnMut(usize) -> bool,
    ) -> Option<goose_vector::SplitSortBounds> {
        // Batch filters only remove rows, so the stored bounds still enclose the output.
        let m = split.downcast_custom::<ParquetMorsel>()?;
        if m.plan
            .as_deref()
            .is_some_and(|p| p.alignment.is_some() || p.arrow_cache.is_some())
        {
            return None;
        }
        m.sort_bounds(output, reserve)
    }

    /// Retires the split's prefetch slot as consumed. An untouched ticket dropped later
    /// would otherwise stop speculative reads for every remaining split of the scan.
    fn release_morsel(&self, morsel: &IoMorsel) {
        if let Some(ticket) = morsel
            .downcast_custom::<ParquetMorsel>()
            .and_then(|m| m.object_store.as_ref())
            .and_then(|ctx| ctx.prefetch_ticket.as_ref())
        {
            ticket.release();
        }
    }

    fn row_count_upper_bound(&self) -> Option<u64> {
        self.row_count_upper_bound_impl()
    }

    fn statistics_version(&self) -> Option<String> {
        self.statistics_version_impl()
    }

    fn estimated_decoded_column_bytes(&self, index: usize) -> Option<u64> {
        self.estimated_decoded_column_bytes_impl(index)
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
    ) -> exn::Result<Option<ColumnEndpoints>, IoError> {
        self.exact_column_endpoints_impl(name, interrupt, reserve)
    }

    fn column_stats(&self, name: &str) -> Option<goose_ir::ColumnStatistics> {
        self.column_stats_impl(name)
    }

    fn estimated_equality_rows(&self, name: &str, value: &ScalarValue) -> Option<f64> {
        self.estimated_equality_rows_impl(name, value)
    }

    fn distinct_estimate(&self, name: &str) -> Option<Estimate<u64>> {
        Some(self.distinct_counts(name)?.including_null)
    }

    fn equi_join_distinct_estimate(&self, name: &str) -> Option<Estimate<u64>> {
        Some(self.distinct_counts(name)?.non_null)
    }

    fn supports_exact_filter(&self, expr: &Expr) -> bool {
        goose_ir::split_conjunction_ref(expr)
            .into_iter()
            .all(|e| filter::column_predicate(&self.schema, e).is_some())
    }

    fn supports_exact_runtime_filter(&self, rf: &RuntimeFilter) -> bool {
        parquet_supports_exact_runtime_filter(&self.schema, rf)
    }

    fn supports_unprojected_filters(&self) -> bool {
        true
    }

    fn split_scan_bytes_from_ranges(&self) -> bool {
        true
    }

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let drivers = req.drivers.unwrap_or(usize::MAX);
        let tests = self.partition_tests(req.filters, req.runtime_filters);
        if tests.is_empty() {
            return self.plan_filtered_files(
                req.projection,
                req.filters,
                req.runtime_filters,
                req.morsel_size,
                drivers,
                None,
            );
        }
        // Select files before the lazy planner issues footer reads. Passing a file
        // mask transfers accounting for omitted files to this caller.
        let count = self.files.len();
        let mut keep = Vec::with_capacity(count);
        for i in 0..count {
            keep.push(!self.partition_rejected(i, &tests)?);
        }
        let (morsels, mut stats) = self.plan_filtered_files(
            req.projection,
            req.filters,
            req.runtime_filters,
            req.morsel_size,
            drivers,
            Some(&keep),
        )?;
        let skipped = self.pre_pruned_files + keep.iter().filter(|&&v| !v).count();
        stats.total_files += skipped;
        stats.pruned_files += skipped;
        Ok((morsels, stats))
    }

    /// Lists the files that the hive partition values and the filters every worker holds keep,
    /// with the lengths recorded when the source was planned, before any footer is read.
    /// Every worker of a stage decodes the same descriptor, so each derives the same listing.
    fn plan_worker_files(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
        shared_filters: usize,
        assign: &mut goose_vector::source::FileOwners<'_>,
    ) -> exn::Result<Option<(Vec<IoMorsel>, ScanPlanStats)>, IoError> {
        let shared = &req.runtime_filters[..shared_filters.min(req.runtime_filters.len())];
        if shared
            .iter()
            .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty))
        {
            return Ok(None);
        }
        let mut zone_filters = req.filters.to_vec();
        zone_filters.extend(
            shared
                .iter()
                .map(|rf| rf.to_zone_map_expr_for_schema(&self.schema)),
        );
        let num_files = self.files.len();
        let phys_len = self.physical_schema.len();
        let tests = self.partition_tests(req.filters, shared);
        let mut listed = Vec::with_capacity(num_files);
        let mut files = Vec::with_capacity(num_files);
        for file_idx in 0..num_files {
            if self.partition_rejected(file_idx, &tests)?
                || self
                    .hive
                    .can_prune_file(file_idx, &self.schema, phys_len, &zone_filters)
            {
                continue;
            }
            // Only recorded lengths: whether a worker has loaded a footer must not change
            // the listing.
            files.push(match &self.files {
                ParquetFiles::Lazy(lazy) => {
                    let lf = &lazy[file_idx];
                    (lf.key.as_str(), lf.known_size.unwrap_or(0))
                }
                ParquetFiles::Eager(eager) => {
                    let cf = &eager[file_idx];
                    (cf.key.as_str(), cf.file_size)
                }
            });
            listed.push(file_idx);
        }
        if files.is_empty() {
            return Ok(None);
        }
        let Some(owners) = assign(&files).filter(|owners| owners.len() == files.len()) else {
            return Ok(None);
        };
        // Worker-local runtime filters must not affect the shared file listing.
        let local = self.partition_tests(&[], &req.runtime_filters[shared.len()..]);
        let mut local_skipped = 0;
        let mut owned = vec![false; num_files];
        for (&idx, &own) in listed.iter().zip(&owners) {
            if own && self.partition_rejected(idx, &local)? {
                local_skipped += 1;
            } else {
                owned[idx] = own;
            }
        }
        let (morsels, mut stats) = self.plan_filtered_files(
            req.projection,
            req.filters,
            req.runtime_filters,
            req.morsel_size,
            req.drivers.unwrap_or(usize::MAX),
            Some(&owned),
        )?;
        stats.total_files += local_skipped;
        stats.pruned_files += local_skipped;
        // The owner of the first listed file also reports the files pruned before listing.
        if owners[0] {
            let unlisted = self.pre_pruned_files + (num_files - files.len());
            stats.total_files += unlisted;
            stats.pruned_files += unlisted;
        }
        Ok(Some((morsels, stats)))
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        crate::table_source::collect_morsel(self, morsel, batch_size)
    }

    fn open_morsel_cursor(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
    ) -> exn::Result<Option<Box<dyn MorselBatchCursor>>, IoError> {
        open_scan_cursor_in(
            Some(Arc::clone(&self.io)),
            morsel,
            None,
            None,
            batch_size,
            max_window_bytes,
        )
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        stream_parquet_or_hive_in(
            Some(Arc::clone(&self.io)),
            morsel,
            batch_size,
            max_window_bytes,
            on_batch,
        )
    }

    fn create_local_prefetchers(&self, num_drivers: usize) -> Vec<Box<dyn LocalScanPrefetcher>> {
        if self.object_store.is_some() {
            return Vec::new();
        }
        LocalUringDriver::acquire_for_files_for_host(
            Arc::clone(&self.host),
            Arc::clone(&self.io),
            self.files
                .eager_slice()
                .iter()
                .filter_map(|f| f.pread.as_ref()),
            num_drivers,
        )
        .into_iter()
        .map(|driver| {
            Box::new(ParquetLocalPrefetcher {
                driver,
                io: Arc::clone(&self.io),
            }) as Box<dyn LocalScanPrefetcher>
        })
        .collect()
    }
}
