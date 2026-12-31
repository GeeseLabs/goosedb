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

//! Plan scan morsels and page index reads for the files assigned to this worker.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_function::stats::can_prune_with_filters;
use goose_ir::Expr;
use goose_parquet::filter::SparseRowGroups;
use goose_vector::runtime_filter::RuntimeFilter;
use goose_vector::runtime_filter::RuntimeFilterKind;

use crate::IoError;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::reader::IcebergTableSource;
use crate::iceberg::reader::PrunedManifestScan;
use crate::iceberg::reader::SurvivingDataEntry;
use crate::iceberg::reader::TrackedFile;
use crate::iceberg::reader::deletes::bind_equality_deletes;
use crate::iceberg::reader::evolution;
use crate::iceberg::reader::evolution::adapted_rg_stats;
use crate::iceberg::reader::evolution::build_direct_parquet_plan;
use crate::iceberg::reader::evolution::build_file_column_mapping;
use crate::iceberg::reader::goose_file::GooseScanPlanner;
use crate::iceberg::reader::goose_file::GooseScanRequest;
use crate::iceberg::reader::morsel;
use crate::iceberg::reader::morsel::IcebergAdaptedMorsel;
use crate::iceberg::reader::morsel::RowFilterMode;
use crate::parquet_reader::page_index::BloomProbeState;
use crate::parquet_reader::page_index::IndexFile;
use crate::parquet_reader::page_index::PageIndexProbeState;
use crate::parquet_reader::page_index::PageScanPlan;
use crate::parquet_reader::page_index::bloom_excludes_leaves;
use crate::parquet_reader::prefetch::MorselPrefetchHub;
use crate::parquet_reader::prefetch::ObjectStoreScanMode;
use crate::parquet_reader::prefetch::ObjectStoreScanOptions;
use crate::parquet_reader::prefetch::RgPrefetchPlan;
use crate::parquet_reader::rg_compressed_bytes;
use crate::table_source::IoMorsel;
use crate::table_source::ObjectStoreMorselContext;
use crate::table_source::ParquetMorsel;
use crate::table_source::ScanPlanStats;

/// Largest page-index region of one Parquet file that planning reads in one request.
const MAX_PAGE_INDEX_PREFETCH_BYTES: u64 = 4 << 20;

/// Upper bound on concurrent Parquet page-index prefetches per wave, derived from
/// `HostIoScheduler::object_capacity()` so it scales with node cores and
/// `GOOSE_OBJECT_IO_CONCURRENCY`.
fn page_index_prefetch_width(host: &goose_ir::GlobalContext) -> usize {
    goose_vector::io_scheduler::HostIoScheduler::current_for_host(host)
        .object_capacity()
        .clamp(32, 256)
}

impl IcebergTableSource {
    /// Reads, for each remote flat Parquet file of `entries`, the bytes from its first column
    /// or offset index to the end of the file, when the scan has page predicates. Writers
    /// place the page indexes in front of the footer, so these bytes serve every row group's
    /// page planning from memory instead of one round trip per row group. Files are read
    /// `PAGE_INDEX_PREFETCH_WIDTH` at a time. A region over `MAX_PAGE_INDEX_PREFETCH_BYTES`,
    /// or past the scan's prefetch budget, is left to the per-row-group reads. Returns the
    /// bytes by resolved file key.
    fn prefetch_page_index_regions(
        &self,
        entries: &[SurvivingDataEntry<'_>],
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        scan_opts: &ObjectStoreScanOptions,
    ) -> exn::Result<HashMap<String, bytes::Bytes>, IoError> {
        let mut regions = HashMap::new();
        let Some(store) = self.store.as_ref() else {
            return Ok(regions);
        };
        if crate::parquet_reader::collect_table_early_predicates(
            &self.schema,
            runtime_filters,
            filters,
        )
        .is_empty()
        {
            return Ok(regions);
        }
        let memory = goose_vector::ContainerMemory::current();
        let mut budget = scan_opts.effective_max_prefetch_bytes(memory.as_ref()) as u64;
        // `(resolved key, region start, bytes before the footer tail, footer tail)`.
        let mut requests = Vec::new();
        for entry in entries {
            let df = &entry.tracked.file;
            if IcebergDataFormat::of_manifest(&df.file_format) == Some(IcebergDataFormat::Goose) {
                continue;
            }
            let resolved_key = self.resolve_checked_location(&df.file_path)?;
            let known_len = (df.file_size_in_bytes > 0).then_some(df.file_size_in_bytes as u64);
            let footer = self.load_footer_cached(&resolved_key, known_len)?;
            let meta = footer.metadata.as_ref();
            if crate::parquet_variant::has_nested_parquet_fields(meta) {
                continue;
            }
            let tail = footer.tail_bytes.clone().unwrap_or_default();
            let Some(tail_start) = footer.file_len.checked_sub(tail.len() as u64) else {
                continue;
            };
            let first_index = meta
                .row_groups()
                .iter()
                .flat_map(|rg| rg.columns())
                .flat_map(|column| [column.column_index_range(), column.offset_index_range()])
                .flatten()
                .filter(|range| range.start < range.end && range.end <= footer.file_len)
                .map(|range| range.start)
                .min();
            let Some(start) = first_index.filter(|&start| start < tail_start) else {
                continue;
            };
            let len = tail_start - start;
            if len > MAX_PAGE_INDEX_PREFETCH_BYTES || len > budget {
                continue;
            }
            budget -= len;
            requests.push((resolved_key, start, len as usize, tail));
        }
        for wave in requests.chunks(page_index_prefetch_width(&self.host)) {
            let store = Arc::clone(store);
            let ranges: Vec<(String, u64, usize)> = wave
                .iter()
                .map(|(key, start, len, _)| (key.clone(), *start, *len))
                .collect();
            let fetched = crate::run_io(async move {
                let reads = ranges
                    .iter()
                    .map(|(key, start, len)| {
                        store.get_with_hint(key, *start, *len, crate::CacheHint::HotMetadata)
                    })
                    .collect();
                crate::object_store::JoinAllResults::new(reads).await
            })?;
            for ((key, _, len, tail), bytes) in wave.iter().zip(fetched) {
                if bytes.len() != *len {
                    exn::bail!(IoError::data_corruption(format!(
                        "Short Parquet page index read of '{key}'"
                    )));
                }
                let mut region = bytes::BytesMut::with_capacity(len + tail.len());
                region.extend_from_slice(&bytes);
                region.extend_from_slice(tail);
                regions.insert(key.clone(), region.freeze());
            }
        }
        Ok(regions)
    }

    /// Zone-map predicates of a scan under `filters` and `runtime_filters`, and whether a
    /// runtime filter admits no row.
    pub(crate) fn zone_filters(
        &self,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
    ) -> (Vec<Expr>, bool) {
        let has_empty_rf = runtime_filters
            .iter()
            .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty));
        let mut zone_filters = filters.to_vec();
        for rf in runtime_filters {
            zone_filters.push(rf.to_zone_map_expr_for_schema(&self.schema));
        }
        (zone_filters, has_empty_rf)
    }

    /// Plans the scan's splits, of only the data files whose manifest paths `owned` holds
    /// when it is given.
    pub(crate) fn plan_scan(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
        owned: Option<&HashSet<String>>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let projection = req.projection;
        let filters = req.filters;
        let runtime_filters = req.runtime_filters;
        let m_size = req.morsel_size.max(1);
        let drivers = req.drivers.unwrap_or(usize::MAX);
        let scan_opts = self
            .object_store_opts
            .with_prefetch_limit(req.prefetch_limit);
        let proj_opt = projection.map(|p| p.to_vec());
        let proj_indices: Vec<usize> = match projection {
            Some(p) => p.to_vec(),
            None => (0..self.schema.len()).collect(),
        };
        if proj_indices.iter().any(|&col| col >= self.schema.len()) {
            return Err(exn::Exn::new(IoError::internal(
                "Iceberg projection index is outside the table schema",
            )));
        }
        enum PendingIcebergMorsel {
            Parquet(ParquetMorsel, Option<Arc<PageScanPlan>>),
            Adapted(Box<IcebergAdaptedMorsel>),
            /// The next split planned by the scan's [`GooseScanPlanner`].
            Goose,
        }
        let mut raw_morsels: Vec<PendingIcebergMorsel> = Vec::new();
        let (zone_filters, has_empty_rf) = self.zone_filters(filters, runtime_filters);
        let rf_arc = Arc::new(runtime_filters.to_vec());
        let sf_arc = Arc::new(filters.to_vec());

        // Phase 1 & 2: Interleaved async prefetch of manifests + surviving Parquet footers,
        // then deterministic manifest-list & data-file pruning over cached entries.
        let _open_goose_files = self.prefetch_staged_manifests_and_footers(
            &zone_filters,
            has_empty_rf,
            true,
            true,
            owned,
            &scan_opts,
        )?;
        let (surviving_manifests, mut stats) =
            self.prune_data_manifests(&zone_filters, has_empty_rf, owned)?;
        let PrunedManifestScan {
            surviving: surviving_entries,
            legacy_pos_deletes,
            legacy_eq_deletes,
        } = self.collect_surviving_data_entries(
            &surviving_manifests,
            &zone_filters,
            owned,
            &mut stats,
        )?;

        if surviving_entries.is_empty() {
            return Ok((Vec::new(), stats));
        }

        // Phase 3: Lazily load ONLY deletes applicable to the surviving data files.
        let surviving_refs: Vec<(String, &TrackedFile)> = surviving_entries
            .iter()
            .map(|entry| (entry.file_key.clone(), entry.tracked))
            .collect();
        let (pos_deletes, eq_deletes_map) = self.resolve_deletes_for_surviving_files(
            &surviving_refs,
            &legacy_pos_deletes,
            &legacy_eq_deletes,
            &zone_filters,
        )?;

        let enable_prefetch = self.store.is_some()
            && self.object_store_opts.mode == ObjectStoreScanMode::AsyncPrefetchCoalesced;
        let mut rg_plans: Vec<RgPrefetchPlan> = Vec::new();
        let mut morsel_slot_ids: Vec<Option<usize>> = Vec::new();
        let shared_filter_feedback = (!filters.is_empty() || !runtime_filters.is_empty())
            .then(|| crate::table_source::AdaptiveFilterFeedback::new(self.schema.len()));
        let mut goose_planner = GooseScanPlanner::new(shared_filter_feedback.clone());
        let goose_request = GooseScanRequest {
            projection,
            proj_indices: &proj_indices,
            filters,
            runtime_filters,
            zone_filters: &zone_filters,
            rf_arc: &rf_arc,
            drivers,
            prefetch_limit: req.prefetch_limit,
        };

        let mut index_regions = self.prefetch_page_index_regions(
            &surviving_entries,
            filters,
            runtime_filters,
            &scan_opts,
        )?;

        let sparse = SparseRowGroups::new(&self.schema, runtime_filters);
        let bloom_state = BloomProbeState::for_columns(self.schema.len());
        let mut page_state = PageIndexProbeState::default();
        // Phase 4: Plan row-group morsels using cached Parquet footers.
        for SurvivingDataEntry {
            file_key,
            tracked,
            lineage,
        } in surviving_entries
        {
            let df = &tracked.file;
            let part_spec = self.partition_specs.get(&tracked.spec_id);
            let resolved_key = self.resolve_checked_location(&df.file_path)?;
            let resolved_key_arc: Arc<str> = Arc::from(resolved_key.as_str());

            let delete_positions = pos_deletes.get(&file_key).cloned();
            let raw_eq_deletes = eq_deletes_map.get(&file_key);
            if IcebergDataFormat::of_manifest(&df.file_format) == Some(IcebergDataFormat::Goose) {
                let planned = goose_planner.len();
                self.plan_goose_data_file(
                    &goose_request,
                    crate::iceberg::reader::goose_file::GooseFilePlanInput {
                        resolved_key: &resolved_key,
                        tracked,
                        lineage,
                        delete_positions,
                        raw_eq_deletes,
                    },
                    &mut goose_planner,
                    &mut stats,
                )?;
                for _ in planned..goose_planner.len() {
                    morsel_slot_ids.push(None);
                    raw_morsels.push(PendingIcebergMorsel::Goose);
                }
                continue;
            }
            // The manifest states the data file's length, so the footer range read
            // needs no size probe. A zero means the writer did not record it.
            let known_len = (df.file_size_in_bytes > 0).then_some(df.file_size_in_bytes as u64);
            let footer = self.load_footer_cached(&resolved_key, known_len)?;
            let meta = footer.metadata.as_ref();

            let (target_schema, target_fields, bound_eq_deletes) =
                bind_equality_deletes(self, raw_eq_deletes)?;
            let (mut column_sources, _) = build_file_column_mapping(
                meta,
                &target_schema,
                &target_fields,
                self.name_mapping.as_deref(),
                df,
                part_spec,
                lineage,
            )?;
            let direct_plan = if bound_eq_deletes.is_empty() {
                build_direct_parquet_plan(
                    meta,
                    &self.schema,
                    &column_sources,
                    &proj_indices,
                    filters,
                    runtime_filters,
                )
            } else {
                None
            };
            let use_fast_path = direct_plan.is_some();
            let file_filter_feedback = direct_plan.as_ref().and_then(|plan| {
                if filters.is_empty() && runtime_filters.is_empty() {
                    None
                } else if plan.is_identity && plan.file_schema.len() == self.schema.len() {
                    shared_filter_feedback.clone()
                } else {
                    Some(crate::table_source::AdaptiveFilterFeedback::new(
                        plan.file_schema.len(),
                    ))
                }
            });
            let eq_deletes_arc = Arc::new(bound_eq_deletes);
            let adapted = if !use_fast_path {
                let (schema, _) = crate::parquet_variant::top_level_parquet_schema_lenient(meta)?;
                let template = ParquetMorsel {
                    file_key: Arc::clone(&resolved_key_arc),
                    row_group_idx: 0,
                    start_row_in_rg: 0,
                    num_rows: 0,
                    rg_file_row_offset: 0,
                    rg_planned_bytes: 0,
                    rg_rows: 0,
                    projection: None,
                    struct_leaf_paths: None,
                    full_schema: Arc::new(schema),
                    delete_positions: None,
                    cached_metadata: Some(Arc::clone(&footer.metadata)),
                    exactness: footer.exactness.clone(),
                    pread_file: footer.local.clone(),
                    runtime_filters: Arc::default(),
                    scan_filters: Arc::default(),
                    filter_feedback: None,
                    object_store: self.store.as_ref().map(|store| {
                        Box::new(ObjectStoreMorselContext {
                            file_metadata: Arc::clone(&footer.metadata),
                            file_len: footer.file_len,
                            store: Arc::clone(store),
                            opts: scan_opts.clone(),
                            prefetch_ticket: None,
                        })
                    }),
                    plan: None,
                };
                let mut cache = crate::parquet_variant::ArrowScanCache::default();
                let mut delete_projections = HashMap::new();
                for (ci, (source, field)) in
                    column_sources.iter_mut().zip(&target_fields).enumerate()
                {
                    if let evolution::FileColumnSource::Nested { root, leaves } = source
                        && field.ty.as_primitive().is_none()
                    {
                        let first = leaves.first().copied().ok_or_else(|| {
                            IoError::data_corruption("Iceberg nested root has no leaves")
                        })?;
                        let projection = if ci < self.schema.len() {
                            &mut cache
                        } else {
                            delete_projections.entry(ci).or_default()
                        };
                        *leaves = projection.select_iceberg_children(
                            meta,
                            *root,
                            first,
                            field,
                            self.name_mapping.as_ref(),
                        )?;
                    }
                }
                Some(Arc::new(morsel::PhysicalColumns {
                    delete_projections,
                    projected: Default::default(),
                    template,
                    metadata: Arc::clone(&footer.metadata),
                    cache,
                }))
            } else {
                None
            };
            let col_sources_arc = (!use_fast_path).then(|| Arc::new(column_sources.clone()));
            // Page statistics use physical leaf ordinals and file types. Constants, promoted
            // values and nested roots are evaluated after schema adaptation.
            let flat = !crate::parquet_variant::has_nested_parquet_fields(meta);
            let direct = |ci: usize| match column_sources.get(ci)? {
                evolution::FileColumnSource::Direct { file_col_idx } => Some(*file_col_idx),
                _ => None,
            };
            let early_predicates = crate::parquet_reader::collect_table_early_predicates(
                &target_schema,
                runtime_filters,
                filters,
            );
            let planned_leaves = evolution::planned_leaves(
                &column_sources,
                proj_indices
                    .iter()
                    .copied()
                    .chain(early_predicates.iter().map(|(column, _)| *column))
                    .chain(
                        eq_deletes_arc
                            .iter()
                            .flat_map(|delete| delete.table_col_indices.iter().copied()),
                    ),
            );
            let page_predicates = early_predicates
                .into_iter()
                .filter_map(|(ci, preds)| Some((direct(ci)?, preds)))
                .collect::<Vec<_>>();
            let index_region = index_regions.remove(&resolved_key);
            let index_file = IndexFile {
                key: &resolved_key,
                metadata: meta,
                file_size: footer.file_len,
                file_schema: direct_plan.as_ref().map_or_else(
                    || {
                        adapted
                            .as_ref()
                            .map_or(&self.schema, |f| &f.template.full_schema)
                    },
                    |p| p.file_schema.as_ref(),
                ),
                leaf_schema: None,
                pread: footer.local.as_ref(),
                regions: Default::default(),
                tail_bytes: index_region.as_ref().or(footer.tail_bytes.as_ref()),
            };
            // Evolved files can assign different physical ordinals to a predicate.
            let mut file_page_state = PageIndexProbeState::default();
            let probe = if direct_plan.as_ref().is_some_and(|p| p.is_identity) {
                &mut page_state
            } else {
                &mut file_page_state
            };
            let file_flat_leaves = (0..meta.file_metadata().schema_descr().num_columns())
                .map(|i| i..i + 1)
                .collect::<Vec<_>>();
            let file_bloom_state = if direct_plan.as_ref().is_some_and(|p| p.is_identity) {
                None
            } else {
                Some(BloomProbeState::for_columns(file_flat_leaves.len()))
            };
            let mut rg_offset = 0u64;
            let mut surviving_groups = Vec::new();
            for rg_idx in 0..meta.num_row_groups() {
                stats.total_row_groups += 1;
                let rg_meta = meta.row_group(rg_idx);
                let (cur_offset, rg_rows) =
                    crate::parquet_reader::row_group_span(rg_meta, &mut rg_offset)?;

                let rg_stats = adapted_rg_stats(
                    &column_sources,
                    &self.schema,
                    rg_meta,
                    meta.file_metadata(),
                    rg_rows,
                );

                if can_prune_with_filters(&zone_filters, &self.schema, &rg_stats)
                    || sparse.excludes(&rg_stats)
                    || (use_fast_path
                        && flat
                        && bloom_excludes_leaves(
                            &index_file,
                            &file_flat_leaves,
                            rg_idx,
                            &page_predicates,
                            self.store.as_ref(),
                            self.object_store_opts.coalesce,
                            file_bloom_state.as_ref().unwrap_or(&bloom_state),
                        )?)
                {
                    stats.pruned_row_groups += 1;
                    continue;
                }
                let pages = if flat {
                    footer.indexes.plan_probed(
                        &index_file,
                        &crate::parquet_reader::page_index::PagePlanRequest {
                            rg_idx,
                            projection: &planned_leaves,
                            predicates: Some(&page_predicates),
                            store: self.store.as_ref(),
                            coalesce: self.object_store_opts.coalesce,
                        },
                        self.store.is_some().then_some(&mut *probe),
                    )?
                } else {
                    None
                };
                if pages.as_ref().is_some_and(|p| p.rows.is_empty()) {
                    stats.pruned_row_groups += 1;
                    continue;
                }
                let rg_planned_bytes = rg_compressed_bytes(rg_meta, Some(&planned_leaves));
                stats.bytes_scanned = stats.bytes_scanned.saturating_add(rg_planned_bytes);

                if rg_rows > 0 {
                    surviving_groups.push((rg_idx, rg_rows, cur_offset, pages, rg_planned_bytes));
                }
            }

            // Footers are loaded lazily. Decide from groups that survived in this
            // file, without opening other files just to size the current scan.
            let enough_groups = surviving_groups.len()
                >= crate::parquet_reader::parallel_row_group_threshold(drivers);
            for (rg_idx, rg_rows, cur_offset, pages, rg_planned_bytes) in surviving_groups {
                let rg_meta = meta.row_group(rg_idx);
                let stride =
                    crate::parquet_reader::row_group_stride(rg_rows, m_size, enough_groups);
                let num_morsels_in_rg = rg_rows.div_ceil(stride);
                let slot_id_opt = if pages.is_none()
                    && let Some(direct) = direct_plan.as_ref()
                    && enable_prefetch
                    && num_morsels_in_rg > 0
                {
                    let plan = index_file.build_rg_prefetch_plan(
                        rg_meta,
                        rg_rows,
                        num_morsels_in_rg,
                        &crate::parquet_reader::planning::RgPrefetchSpec {
                            proj_indices: &direct.projection,
                            runtime_filters,
                            scan_filters: filters,
                            filter_feedback: file_filter_feedback.as_ref(),
                            coalesce: self.object_store_opts.coalesce,
                        },
                    )?;
                    let sid = rg_plans.len();
                    rg_plans.push(plan);
                    Some(sid)
                } else {
                    None
                };

                let all = 0..rg_rows;
                let ranges = pages
                    .as_ref()
                    .map_or(std::slice::from_ref(&all), |p| p.rows.as_slice());
                for range in ranges {
                    for start in range.clone().step_by(stride) {
                        let count = (range.end - start).min(stride);
                        if let Some(direct) = direct_plan.as_ref() {
                            morsel_slot_ids.push(slot_id_opt);
                            raw_morsels.push(PendingIcebergMorsel::Parquet(
                                ParquetMorsel {
                                    file_key: Arc::clone(&resolved_key_arc),
                                    row_group_idx: rg_idx,
                                    start_row_in_rg: start,
                                    num_rows: count,
                                    rg_file_row_offset: cur_offset,
                                    rg_rows,
                                    rg_planned_bytes,
                                    projection: Some(Arc::clone(&direct.projection)),
                                    struct_leaf_paths: None,
                                    full_schema: Arc::clone(&direct.file_schema),
                                    delete_positions: delete_positions
                                        .clone()
                                        .map(crate::delete_mask::RoaringDeleteMask::from_arc),
                                    cached_metadata: Some(Arc::clone(&footer.metadata)),
                                    exactness: footer.exactness.clone(),
                                    pread_file: footer.local.clone(),
                                    runtime_filters: Arc::clone(&rf_arc),
                                    scan_filters: Arc::clone(&sf_arc),
                                    filter_feedback: file_filter_feedback.as_ref().map(Arc::clone),
                                    object_store: self.store.as_ref().map(|store| {
                                        Box::new(ObjectStoreMorselContext {
                                            file_metadata: Arc::clone(&footer.metadata),
                                            file_len: footer.file_len,
                                            store: Arc::clone(store),
                                            opts: scan_opts.clone(),
                                            prefetch_ticket: None,
                                        })
                                    }),
                                    plan: None,
                                },
                                pages.clone(),
                            ));
                        } else {
                            morsel_slot_ids.push(None);
                            raw_morsels.push(PendingIcebergMorsel::Adapted(Box::new(
                                IcebergAdaptedMorsel {
                                    pages: pages.clone(),
                                    projected: None,
                                    file_key: resolved_key.clone(),
                                    row_group_idx: rg_idx,
                                    start_row_in_rg: start,
                                    num_rows: count,
                                    rg_file_row_offset: cur_offset,
                                    rg_rows,
                                    rg_planned_bytes,
                                    projection: proj_opt.clone().or_else(|| {
                                        (target_schema.len() != self.schema.len())
                                            .then(|| (0..self.schema.len()).collect())
                                    }),
                                    full_schema: target_schema.clone(),
                                    physical: adapted.as_ref().unwrap().clone(),
                                    column_sources: Arc::clone(col_sources_arc.as_ref().unwrap()),
                                    row_filter: RowFilterMode::Exclude(delete_positions.clone()),
                                    eq_deletes: Arc::clone(&eq_deletes_arc),
                                    runtime_filters: Arc::clone(&rf_arc),
                                    scan_filters: Arc::clone(&sf_arc),
                                },
                            )));
                        }
                    }
                }
            }
        }

        if enable_prefetch && !rg_plans.is_empty() {
            let store = Arc::clone(self.store.as_ref().expect("store checked"));
            let hub = MorselPrefetchHub::new_deferred(store, scan_opts.clone(), rg_plans);
            for (morsel, slot_id_opt) in raw_morsels.iter_mut().zip(morsel_slot_ids) {
                if let (PendingIcebergMorsel::Parquet(pm, _), Some(slot_id)) = (morsel, slot_id_opt)
                    && let Some(os_ctx) = pm.object_store.as_mut()
                {
                    os_ctx.prefetch_ticket = Some(hub.new_ticket(slot_id));
                }
            }
        }

        let mut goose_morsels = goose_planner
            .finish(self.store.as_ref(), &scan_opts)?
            .into_iter();
        let morsels = raw_morsels
            .into_iter()
            .map(|m| match m {
                PendingIcebergMorsel::Parquet(pm, pages) => {
                    Ok(crate::parquet_reader::indexed_morsel(pm, pages))
                }
                PendingIcebergMorsel::Adapted(am) => Ok(IoMorsel::custom(*am)),
                PendingIcebergMorsel::Goose => goose_morsels
                    .next()
                    .ok_or_else(|| IoError::internal("Missing planned Goose split").into()),
            })
            .collect::<exn::Result<_, IoError>>()?;
        Ok((morsels, stats))
    }
}
