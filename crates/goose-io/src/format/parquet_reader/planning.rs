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

//! Split cached and lazy Parquet files into row groups and plan column prefetches.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_function::stats::can_prune_with_stats;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_parquet::pruning::bloom::ADAPTIVE_BAILOUT_PROBES;
use goose_vector::runtime_filter::RuntimeFilter;
use goose_vector::runtime_filter::RuntimeFilterKind;
use parquet::file::metadata::RowGroupMetaData;

use crate::IoError;
use crate::object_store::ObjectStore;
use crate::object_store::memory::MemoryBytesStore;
use crate::object_store::meta_pipeline::local_metadata_threads;
use crate::parquet_decoder::EarlyPredicate;
use crate::parquet_reader::CachedParquetFile;
use crate::parquet_reader::ParquetAlignment;
use crate::parquet_reader::ParquetMorselPlan;
use crate::parquet_reader::ParquetTableSource;
use crate::parquet_reader::filter::SparseRowGroups;
use crate::parquet_reader::filter::collect_early_stages;
use crate::parquet_reader::filter::collect_table_early_predicates;
use crate::parquet_reader::filter::expr_only_uses_schema;
use crate::parquet_reader::filter::select_prefetch_columns;
use crate::parquet_reader::morsel;
use crate::parquet_reader::page_index::BloomProbeState;
use crate::parquet_reader::page_index::IndexFile;
use crate::parquet_reader::page_index::PageIndexProbeState;
use crate::parquet_reader::page_index::PagePlanRequest;
use crate::parquet_reader::page_index::bloom_excludes_leaves;
use crate::parquet_reader::parallel_row_group_threshold;
use crate::parquet_reader::prefetch::MorselPrefetchHub;
use crate::parquet_reader::prefetch::ObjectStoreScanMode;
use crate::parquet_reader::prefetch::ObjectStoreScanOptions;
use crate::parquet_reader::prefetch::RgPrefetchPlan;
use crate::parquet_reader::requested_columns;
use crate::parquet_reader::row_group_stride;
use crate::table_source::AdaptiveFilterFeedback;
use crate::table_source::IoMorsel;
use crate::table_source::ObjectStoreMorselContext;
use crate::table_source::ParquetMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;

const LOCAL_PARALLEL_PLAN_MIN_FILES: usize = 16;

struct FileRowGroupPlan<'a> {
    file_schema: &'a Schema,
    full_schema: &'a Arc<Schema>,
    projection: &'a [usize],
    morsel_projection: Option<&'a Arc<[usize]>>,
    page_predicates: &'a [(usize, Vec<crate::parquet_decoder::EarlyPredicate>)],
    planned_columns: &'a [usize],
    runtime_filters: &'a Arc<Vec<RuntimeFilter>>,
    scan_filters: &'a Arc<Vec<Expr>>,
    filter_feedback: Option<&'a Arc<AdaptiveFilterFeedback>>,
    alignment: Option<&'a Arc<ParquetAlignment>>,
    scan_opts: &'a ObjectStoreScanOptions,
    m_size: usize,
    whole_groups: bool,
    file_prefetch: bool,
}

impl ParquetTableSource {
    /// Plans the scan's splits, of only the files that `owned` marks, by position across
    /// `files` or `lazy_files`, when it is given. File counts then cover only the owned
    /// files, without the files pruned before planning.
    pub(crate) fn plan_files(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
        owned: Option<&[bool]>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let projection = req.projection;
        let filters = req.filters;
        let runtime_filters = req.runtime_filters;
        let morsel_size = req.morsel_size;
        let drivers = req.drivers.unwrap_or(usize::MAX);
        let pre_pruned = if owned.is_some() {
            0
        } else {
            self.pre_pruned_files
        };
        if self.files.is_empty() {
            return Ok((
                Vec::new(),
                ScanPlanStats {
                    total_files: pre_pruned,
                    pruned_files: pre_pruned,
                    ..Default::default()
                },
            ));
        }
        let physical = &self.physical_schema;
        if self.files.is_lazy()
            || self
                .files
                .eager_slice()
                .iter()
                .any(|file| !file.is_identity(physical))
            || self.schema().len() != physical.len()
            || projection.is_some_and(|cols| cols.iter().any(|&i| i >= physical.len()))
            || filters.iter().any(|e| !expr_only_uses_schema(e, physical))
            || runtime_filters
                .iter()
                .any(|f| physical.index_of(&f.column_name).is_none())
        {
            return self.plan_lazy_or_hive_morsels(req, owned);
        }
        let scan_opts = self
            .object_store_opts
            .with_prefetch_limit(req.prefetch_limit);
        let m_size = morsel_size.max(1);
        let proj_opt = projection.map(|p| p.to_vec());
        let mut pending = Vec::new();
        let files: Vec<&CachedParquetFile> = self
            .files
            .eager_slice()
            .iter()
            .enumerate()
            .filter(|&(idx, _)| owned.is_none_or(|owned| owned[idx]))
            .map(|(_, cf)| cf)
            .collect();
        let mut stats = ScanPlanStats {
            total_files: files.len() + pre_pruned,
            pruned_files: pre_pruned,
            ..Default::default()
        };

        let has_empty_rf = runtime_filters
            .iter()
            .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty));
        let mut zone_filters = filters.to_vec();
        for rf in runtime_filters {
            zone_filters.push(rf.to_zone_map_expr_for_schema(&self.physical_schema));
        }

        let sparse = SparseRowGroups::new(&self.physical_schema, runtime_filters);
        let excludes = |cf: &CachedParquetFile, rg_idx: usize| {
            sparse.excludes_by(|col| cf.rg_col_stats(rg_idx, col))
                || can_prune_with_stats(&zone_filters, &self.physical_schema, |col| {
                    cf.rg_col_stats(rg_idx, col)
                })
        };
        let threshold = parallel_row_group_threshold(drivers);
        let whole_groups = !has_empty_rf
            && files
                .iter()
                .map(|cf| cf.metadata.num_row_groups())
                .sum::<usize>()
                >= threshold
            && files
                .iter()
                .flat_map(|cf| (0..cf.metadata.num_row_groups()).map(move |rg| (*cf, rg)))
                .filter(|&(cf, rg)| !excludes(cf, rg))
                .take(threshold)
                .count()
                == threshold;
        let rf_arc = Arc::new(runtime_filters.to_vec());
        let sf_arc = Arc::new(filters.to_vec());
        let full_schema_arc = Arc::new(self.physical_schema.clone());
        let morsel_proj_arc: Option<Arc<[usize]>> = proj_opt.as_deref().map(Arc::from);
        let proj_indices: Vec<usize> = match projection {
            Some(p) => p.to_vec(),
            None => (0..self.schema().len()).collect(),
        };
        if proj_indices
            .iter()
            .any(|&col| col >= self.physical_schema.len())
        {
            return Err(exn::Exn::new(IoError::internal(
                "Parquet projection index is outside the table schema",
            )));
        }
        let is_zero_col_unfiltered =
            proj_indices.is_empty() && filters.is_empty() && runtime_filters.is_empty();
        let enable_prefetch = self.object_store.is_some()
            && self.object_store_opts.mode == ObjectStoreScanMode::AsyncPrefetchCoalesced
            && !is_zero_col_unfiltered;
        let mut rg_plans: Vec<RgPrefetchPlan> = Vec::new();
        let mut rg_sparse_pages: HashMap<
            usize,
            HashMap<usize, crate::parquet_reader::prefetch::SparsePrefetchColumn>,
        > = HashMap::new();
        let filter_feedback = (!filters.is_empty() || !runtime_filters.is_empty())
            .then(|| AdaptiveFilterFeedback::new(self.physical_schema.len()));

        let requested = requested_columns(physical, &proj_indices, filters, runtime_filters);
        let page_predicates = collect_table_early_predicates(physical, runtime_filters, filters);
        let planned_columns = scan_chunk_columns(&proj_indices, &page_predicates);
        let bloom_state = BloomProbeState::for_columns(physical.len());
        let parallel_workers =
            if self.object_store.is_none() && files.len() >= LOCAL_PARALLEL_PLAN_MIN_FILES {
                local_metadata_threads(files.len())
            } else {
                1
            };
        if parallel_workers > 1 {
            let base_plan = FileRowGroupPlan {
                file_schema: &self.physical_schema,
                full_schema: &full_schema_arc,
                projection: &proj_indices,
                morsel_projection: morsel_proj_arc.as_ref(),
                page_predicates: &page_predicates,
                planned_columns: &planned_columns,
                runtime_filters: &rf_arc,
                scan_filters: &sf_arc,
                filter_feedback: filter_feedback.as_ref(),
                alignment: None,
                scan_opts: &scan_opts,
                m_size,
                whole_groups,
                file_prefetch: false,
            };
            let planned = crate::parquet_reader::metadata::try_map_for_host(
                &self.host,
                &files,
                parallel_workers,
                || (PageIndexProbeState::default(), Vec::new(), HashMap::new()),
                |&cf, (unused_page_state, unused_rg_plans, unused_sparse_pages)| {
                    let mut file_stats = ScanPlanStats::default();
                    let mut file_pending = Vec::new();
                    cf.validate_selected(physical, &requested)?;
                    self.plan_cached_file_row_groups(
                        cf,
                        &base_plan,
                        |rg_idx| has_empty_rf || excludes(cf, rg_idx),
                        &mut RowGroupPlanAcc {
                            bloom_state: &bloom_state,
                            page_state: unused_page_state,
                            stats: &mut file_stats,
                            rg_plans: unused_rg_plans,
                            rg_sparse_pages: unused_sparse_pages,
                            pending: &mut file_pending,
                        },
                    )?;
                    Ok((file_stats, file_pending))
                },
            )?;
            let total_morsels: usize = planned.iter().map(|(_, p)| p.len()).sum();
            pending.reserve(total_morsels);
            for (file_stats, mut file_pending) in planned {
                stats.pruned_files += file_stats.pruned_files;
                stats.total_row_groups += file_stats.total_row_groups;
                stats.pruned_row_groups += file_stats.pruned_row_groups;
                stats.bytes_scanned += file_stats.bytes_scanned;
                pending.append(&mut file_pending);
            }
        } else {
            let mut page_state = PageIndexProbeState::default();
            for cf in files {
                cf.validate_selected(physical, &requested)?;
                self.plan_cached_file_row_groups(
                    cf,
                    &FileRowGroupPlan {
                        file_schema: &self.physical_schema,
                        full_schema: &full_schema_arc,
                        projection: &proj_indices,
                        morsel_projection: morsel_proj_arc.as_ref(),
                        page_predicates: &page_predicates,
                        planned_columns: &planned_columns,
                        runtime_filters: &rf_arc,
                        scan_filters: &sf_arc,
                        filter_feedback: filter_feedback.as_ref(),
                        alignment: None,
                        scan_opts: &scan_opts,
                        m_size,
                        whole_groups,
                        file_prefetch: enable_prefetch
                            && cf.resident_object().is_none()
                            && !crate::parquet_variant::has_nested_parquet_fields(&cf.metadata),
                    },
                    |rg_idx| has_empty_rf || excludes(cf, rg_idx),
                    &mut RowGroupPlanAcc {
                        bloom_state: &bloom_state,
                        page_state: &mut page_state,
                        stats: &mut stats,
                        rg_plans: &mut rg_plans,
                        rg_sparse_pages: &mut rg_sparse_pages,
                        pending: &mut pending,
                    },
                )?;
            }
        }

        Ok((
            self.finish_morsels(pending, rg_plans, rg_sparse_pages, &scan_opts),
            stats,
        ))
    }

    fn plan_lazy_or_hive_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
        owned: Option<&[bool]>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let projection = req.projection;
        let filters = req.filters;
        let runtime_filters = req.runtime_filters;
        let morsel_size = req.morsel_size;
        let drivers = req.drivers.unwrap_or(usize::MAX);
        let scan_opts = self
            .object_store_opts
            .with_prefetch_limit(req.prefetch_limit);
        let m_size = morsel_size.max(1);
        let num_files = self.files.len();
        let (listed_files, pre_pruned) = match owned {
            Some(owned) => (owned.iter().filter(|&&own| own).count(), 0),
            None => (num_files, self.pre_pruned_files),
        };
        let mut stats = ScanPlanStats {
            total_files: listed_files + pre_pruned,
            pruned_files: pre_pruned,
            ..Default::default()
        };

        let full_proj: Vec<usize> = match projection {
            Some(p) => p.to_vec(),
            None => (0..self.schema().len()).collect(),
        };
        if full_proj.iter().any(|&col| col >= self.schema.len()) {
            return Err(exn::Exn::new(IoError::internal(
                "Parquet projection index is outside the table schema",
            )));
        }

        let has_empty_rf = runtime_filters
            .iter()
            .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty));
        let mut zone_filters = filters.to_vec();
        for rf in runtime_filters {
            zone_filters.push(rf.to_zone_map_expr_for_schema(&self.schema));
        }

        let phys_len = self.physical_schema.len();
        let phys_proj: Vec<usize> = full_proj
            .iter()
            .copied()
            .filter(|&index| index < phys_len)
            .collect();

        // Only push physical-only filters down to Parquet row-group decoding; Hive filters
        // prune files below before reading column data.
        let phys_filters: Vec<Expr> = filters
            .iter()
            .cloned()
            .flat_map(goose_ir::split_conjunction)
            .filter(|e| expr_only_uses_schema(e, &self.physical_schema))
            .collect();
        let phys_rfs: Vec<RuntimeFilter> = runtime_filters
            .iter()
            .filter(|rf| self.physical_schema.index_of(&rf.column_name).is_some())
            .cloned()
            .collect();
        let sparse = SparseRowGroups::new(&self.physical_schema, &phys_rfs);
        let mut phys_zone_filters = phys_filters.clone();
        for rf in &phys_rfs {
            phys_zone_filters.push(rf.to_zone_map_expr_for_schema(&self.physical_schema));
        }
        let requested =
            requested_columns(&self.physical_schema, &phys_proj, filters, runtime_filters);
        let missing_rejects =
            collect_table_early_predicates(&self.physical_schema, &phys_rfs, &phys_filters);
        let enable_prefetch = self.object_store.is_some()
            && self.object_store_opts.mode == ObjectStoreScanMode::AsyncPrefetchCoalesced;

        let mut rg_plans = Vec::new();
        let mut rg_sparse_pages: HashMap<
            usize,
            HashMap<usize, crate::parquet_reader::prefetch::SparsePrefetchColumn>,
        > = HashMap::new();
        let mut pending = Vec::new();
        let mut surviving_indices = Vec::with_capacity(num_files);

        for file_idx in (0..num_files).filter(|&idx| owned.is_none_or(|owned| owned[idx])) {
            if has_empty_rf
                || self
                    .hive
                    .can_prune_file(file_idx, &self.schema, phys_len, &zone_filters)
            {
                stats.pruned_files += 1;
                continue;
            }
            surviving_indices.push(file_idx);
        }

        if self.files.is_lazy() {
            self.prefetch_lazy_files_with_opts(
                &surviving_indices,
                &scan_opts,
                &crate::parquet_reader::uninterrupted,
            )?;
        }

        let shared_bloom_state = BloomProbeState::for_columns(phys_len);
        let mut shared_page_state = PageIndexProbeState::default();
        let shared_feedback = (!phys_filters.is_empty() || !phys_rfs.is_empty())
            .then(|| AdaptiveFilterFeedback::new(self.physical_schema.len()));
        for file_idx in surviving_indices {
            let cf = match &self.files {
                crate::parquet_reader::ParquetFiles::Lazy(_) => self.ensure_lazy_file(file_idx)?,
                crate::parquet_reader::ParquetFiles::Eager(files) => &files[file_idx],
            };
            cf.validate_selected(&self.physical_schema, &requested)?;
            let missing_hive = self.physical_hive_values.get(file_idx);
            let missing_hive_prunes = missing_hive.is_some_and(|map| {
                if map.is_empty() || phys_zone_filters.is_empty() {
                    return false;
                }
                let mut stats: Vec<Option<goose_function::stats::ColumnStats>> =
                    vec![None; self.physical_schema.len()];
                for (&col, sv) in map {
                    if col < stats.len() {
                        stats[col] = Some(if sv.is_null() {
                            goose_function::stats::ColumnStats {
                                min: None,
                                max: None,
                                null_count: Some(1),
                                nan_count: None,
                            }
                        } else {
                            goose_function::stats::ColumnStats::exact(sv.clone())
                        });
                    }
                }
                goose_function::stats::can_prune_with_filters(
                    &phys_zone_filters,
                    &self.physical_schema,
                    &stats,
                )
            });
            if missing_hive_prunes
                || missing_rejects.iter().any(|(col, predicates)| {
                    if cf.col_map[*col].is_some() {
                        return false;
                    }
                    if let Some(sv) = missing_hive.and_then(|map| map.get(col)) {
                        if sv.is_null() {
                            predicates.iter().any(|pred| {
                                !matches!(pred, crate::parquet_decoder::EarlyPredicate::IsNull)
                            })
                        } else {
                            let vec = goose_vector::Vector::Constant(
                                goose_vector::ConstantVector::new(sv.clone(), 1),
                            );
                            crate::parquet_decoder::eval_early_predicates(predicates, &vec, None)
                                .is_ok_and(|sel| sel.active_count() == 0)
                        }
                    } else {
                        predicates.iter().any(|pred| {
                            !matches!(pred, crate::parquet_decoder::EarlyPredicate::IsNull)
                        })
                    }
                })
            {
                stats.pruned_files += 1;
                continue;
            }
            let mut file_projection = Vec::new();
            let mut physical_to_inner = HashMap::new();
            let promoted = |col: usize| {
                cf.col_map[col].is_some_and(|i| {
                    cf.file_schema.field(i).data_type != self.physical_schema.field(col).data_type
                })
            };
            let promoted_filters = missing_rejects
                .iter()
                .filter(|(i, _)| promoted(*i))
                .cloned()
                .collect::<Vec<_>>();
            for index in phys_proj
                .iter()
                .copied()
                .chain(promoted_filters.iter().map(|(i, _)| *i))
            {
                if let Some(file_col) = cf.col_map[index] {
                    physical_to_inner.entry(index).or_insert_with(|| {
                        file_projection.push(file_col);
                        file_projection.len() - 1
                    });
                }
            }
            let file_name = |name: &str| {
                self.physical_schema
                    .index_of(name)
                    .filter(|i| !promoted(*i))
                    .and_then(|i| cf.col_map[i])
                    .map(|i| cf.file_schema.field(i).name.as_str())
            };
            let names_remapped = cf.col_map.iter().enumerate().any(|(i, file_col)| {
                file_col.is_some_and(|file_col| {
                    self.physical_schema.field(i).name != cf.file_schema.field(file_col).name
                })
            });
            let scan_filters: Arc<Vec<_>> = Arc::new(
                phys_filters
                    .iter()
                    .filter(|filter| {
                        let mut columns = HashSet::new();
                        filter.referenced_columns(&mut columns);
                        columns.iter().all(|name| file_name(name).is_some())
                    })
                    .map(|filter| {
                        if !names_remapped {
                            return filter.clone();
                        }
                        goose_ir::transform_expr_up_infallible(filter.clone(), &mut |mut expr| {
                            if let Expr::Column { name, .. } = &mut expr
                                && let Some(mapped) =
                                    file_name(name).filter(|mapped| *mapped != name)
                            {
                                *name = mapped.to_owned();
                                return goose_ir::Transformed::yes(expr);
                            }
                            goose_ir::Transformed::no(expr)
                        })
                        .data
                    })
                    .collect(),
            );
            let runtime_filters: Arc<Vec<_>> = Arc::new(
                phys_rfs
                    .iter()
                    .filter_map(|filter| {
                        let mapped = file_name(&filter.column_name)?;
                        let mut filter = filter.clone();
                        if filter.column_name != mapped {
                            filter.column_name = mapped.to_owned();
                        }
                        Some(filter)
                    })
                    .collect(),
            );
            let page_predicates =
                collect_table_early_predicates(&cf.file_schema, &runtime_filters, &scan_filters);
            let planned_columns = scan_chunk_columns(&file_projection, &page_predicates);
            let is_identity = cf.is_identity(&self.physical_schema);
            let feedback = if !scan_filters.is_empty() || !runtime_filters.is_empty() {
                if is_identity {
                    shared_feedback
                        .clone()
                        .or_else(|| Some(AdaptiveFilterFeedback::new(cf.file_schema.len())))
                } else {
                    Some(AdaptiveFilterFeedback::new(cf.file_schema.len()))
                }
            } else {
                None
            };
            let missing_physical_values = missing_hive.cloned().unwrap_or_default();
            let aligned =
                full_proj != file_projection || !is_identity || !missing_physical_values.is_empty();
            let alignment = aligned.then(|| {
                Arc::new(ParquetAlignment {
                    full_schema: self.schema.clone(),
                    full_projection: full_proj.clone(),
                    promoted_filters,
                    phys_col_to_inner_pos: physical_to_inner,
                    physical_col_count: phys_len,
                    hive_values: self
                        .hive
                        .per_file_values
                        .get(file_idx)
                        .cloned()
                        .unwrap_or_default(),
                    missing_physical_values,
                })
            });
            let local_bloom_state = BloomProbeState::for_columns(cf.file_schema.len());
            let mut local_page_state = PageIndexProbeState::default();
            let (bloom_state, page_state) = if is_identity {
                (&shared_bloom_state, &mut shared_page_state)
            } else {
                (&local_bloom_state, &mut local_page_state)
            };
            let excludes = |rg_idx: usize| {
                sparse.excludes_by(|col| cf.rg_col_stats(rg_idx, col))
                    || can_prune_with_stats(&phys_zone_filters, &self.physical_schema, |col| {
                        cf.rg_col_stats(rg_idx, col)
                    })
            };
            // Sending only some footers makes every file lazy. An owned file can still
            // use the eager reader's bounded stride if it alone supplies enough groups
            // after pruning. Never let a worker-local filter change a shared split list.
            let threshold = parallel_row_group_threshold(drivers);
            let whole_groups = owned.is_some()
                && is_identity
                && cf.metadata.num_row_groups() >= threshold
                && (0..cf.metadata.num_row_groups())
                    .filter(|&rg_idx| !excludes(rg_idx))
                    .take(threshold)
                    .count()
                    == threshold;
            let file_schema_arc = Arc::new(cf.file_schema.clone());
            let file_proj_arc: Arc<[usize]> = Arc::from(file_projection.as_slice());
            self.plan_cached_file_row_groups(
                cf,
                &FileRowGroupPlan {
                    file_schema: &cf.file_schema,
                    full_schema: &file_schema_arc,
                    projection: &file_projection,
                    morsel_projection: Some(&file_proj_arc),
                    page_predicates: &page_predicates,
                    planned_columns: &planned_columns,
                    runtime_filters: &runtime_filters,
                    scan_filters: &scan_filters,
                    filter_feedback: feedback.as_ref(),
                    alignment: alignment.as_ref(),
                    scan_opts: &scan_opts,
                    m_size,
                    whole_groups,
                    file_prefetch: enable_prefetch
                        && cf.resident_object().is_none()
                        && !crate::parquet_variant::has_nested_parquet_fields(&cf.metadata)
                        && (!file_projection.is_empty()
                            || !scan_filters.is_empty()
                            || !runtime_filters.is_empty()),
                },
                excludes,
                &mut RowGroupPlanAcc {
                    bloom_state,
                    page_state,
                    stats: &mut stats,
                    rg_plans: &mut rg_plans,
                    rg_sparse_pages: &mut rg_sparse_pages,
                    pending: &mut pending,
                },
            )?;
        }

        Ok((
            self.finish_morsels(pending, rg_plans, rg_sparse_pages, &scan_opts),
            stats,
        ))
    }

    fn plan_cached_file_row_groups(
        &self,
        cf: &CachedParquetFile,
        plan: &FileRowGroupPlan<'_>,
        skip_rg: impl Fn(usize) -> bool,
        acc: &mut RowGroupPlanAcc<'_>,
    ) -> exn::Result<(), IoError> {
        let bloom_state = acc.bloom_state;
        let page_state = &mut *acc.page_state;
        let stats = &mut *acc.stats;
        let rg_plans = &mut *acc.rg_plans;
        let rg_sparse_pages = &mut *acc.rg_sparse_pages;
        let pending = &mut *acc.pending;
        let meta = cf.metadata.as_ref();
        let file_key: Arc<str> = Arc::from(cf.key.as_str());
        let mut file_row_offset = 0u64;
        let mut file_had_surviving_rg = false;
        let mut index = IndexFile::from(cf);
        let scalar_only_page_index = plan
            .planned_columns
            .iter()
            .all(|&c| cf.is_flat_scalar_root(c))
            && plan
                .page_predicates
                .iter()
                .all(|&(c, _)| cf.is_flat_scalar_root(c));
        let planned_leaves: Vec<usize> = if scalar_only_page_index {
            plan.planned_columns
                .iter()
                .map(|&c| cf.root_leaf_ranges[c].start)
                .collect()
        } else {
            Vec::new()
        };
        let remote = self.object_store.as_ref().filter(|_| {
            self.object_store_opts.mode == ObjectStoreScanMode::AsyncPrefetchCoalesced
                && scalar_only_page_index
                && !plan.page_predicates.is_empty()
                && meta.num_row_groups() > 1
        });
        let memory = goose_vector::ContainerMemory::current();
        let prefetch_budget = plan
            .scan_opts
            .effective_max_prefetch_bytes(memory.as_ref())
            .min(16 << 20);
        let mut probe_surviving_remaining =
            goose_parquet::pruning::page_index::ADAPTIVE_BAILOUT_PROBES;
        let mut wave_end = 0usize;
        let mut skipped = if remote.is_some() {
            vec![false; meta.num_row_groups()]
        } else {
            Vec::new()
        };

        for rg_idx in 0..meta.num_row_groups() {
            stats.total_row_groups += 1;
            let rg_meta = meta.row_group(rg_idx);
            let (rg_offset, rg_rows) =
                crate::parquet_reader::row_group_span(rg_meta, &mut file_row_offset)?;

            if let Some(store) = remote
                && rg_idx == wave_end
            {
                let max_surviving = if probe_surviving_remaining > 0 {
                    probe_surviving_remaining
                } else {
                    usize::MAX
                };
                let mut wave_groups: Vec<(usize, Vec<crate::ByteRange>)> = Vec::new();
                let mut surviving = 0usize;
                let mut scan_end = rg_idx;
                while scan_end < meta.num_row_groups() && surviving < max_surviving {
                    let is_skipped = skip_rg(scan_end);
                    skipped[scan_end] = is_skipped;
                    if !is_skipped {
                        surviving += 1;
                        let predicates = cf.page_predicates_for_group(
                            scan_end,
                            plan.file_schema,
                            plan.page_predicates,
                        );
                        let leaf_predicates: Vec<_> = predicates
                            .iter()
                            .map(|(col, preds)| (cf.root_leaf_ranges[*col].start, preds.clone()))
                            .collect();
                        let ranges = collect_index_ranges(
                            &cf.index_cache,
                            &index,
                            scan_end,
                            &leaf_predicates,
                            &planned_leaves,
                            bloom_state,
                            page_state,
                        );
                        if !ranges.is_empty() {
                            wave_groups.push((scan_end, ranges));
                        }
                    }
                    scan_end += 1;
                }
                wave_end = index.prefetch_wave(
                    &self.host,
                    store,
                    rg_idx..scan_end,
                    &wave_groups,
                    self.object_store_opts.coalesce,
                    prefetch_budget,
                )?;
            }
            let skip = if remote.is_some() {
                skipped[rg_idx]
            } else {
                skip_rg(rg_idx)
            };
            if skip
                || bloom_excludes_leaves(
                    &index,
                    &cf.root_leaf_ranges,
                    rg_idx,
                    plan.page_predicates,
                    self.object_store.as_ref(),
                    self.object_store_opts.coalesce,
                    bloom_state,
                )?
            {
                stats.pruned_row_groups += 1;
                continue;
            }
            probe_surviving_remaining = probe_surviving_remaining.saturating_sub(1);
            // Page-index reads from object storage are synchronous round trips, so a
            // column whose index stops rejecting pages is no longer probed. Local reads
            // cost a `pread` and always probe. Skip page-index planning altogether when
            // no predicate column carries a Parquet ColumnIndex in this row group.
            let has_page_index = scalar_only_page_index
                && !plan.page_predicates.is_empty()
                && plan.page_predicates.iter().any(|&(col, _)| {
                    let leaf = cf.root_leaf_ranges[col].start;
                    leaf < rg_meta.num_columns()
                        && rg_meta.column(leaf).column_index_range().is_some()
                });
            let pages = if has_page_index {
                let predicates =
                    cf.page_predicates_for_group(rg_idx, plan.file_schema, plan.page_predicates);
                let leaf_predicates: Vec<_> = predicates
                    .iter()
                    .map(|(col, preds)| (cf.root_leaf_ranges[*col].start, preds.clone()))
                    .collect();
                cf.index_cache.plan_probed(
                    &index,
                    &PagePlanRequest {
                        rg_idx,
                        projection: &planned_leaves,
                        predicates: Some(&leaf_predicates),
                        store: self.object_store.as_ref(),
                        coalesce: self.object_store_opts.coalesce,
                    },
                    self.object_store.is_some().then_some(&mut *page_state),
                )?
            } else {
                None
            };
            if pages.as_ref().is_some_and(|p| p.rows.is_empty()) {
                stats.pruned_row_groups += 1;
                continue;
            }
            file_had_surviving_rg = true;
            let rg_planned_bytes = cf.projected_bytes(rg_meta, plan.planned_columns);
            stats.bytes_scanned += rg_planned_bytes;

            let stride = row_group_stride(rg_rows, plan.m_size, plan.whole_groups);
            let all = 0..rg_rows;
            let ranges = pages
                .as_ref()
                .map_or(std::slice::from_ref(&all), |p| p.rows.as_slice());
            let num_morsels_in_rg: usize = ranges
                .iter()
                .map(|r| {
                    if r.is_empty() {
                        0
                    } else {
                        r.len().div_ceil(stride)
                    }
                })
                .sum();
            let slot_id_opt = if plan.file_prefetch && num_morsels_in_rg > 0 {
                let (rg_plan, sparse) = IndexFile::from(cf).build_rg_prefetch_plan_with_pages(
                    rg_meta,
                    rg_rows,
                    num_morsels_in_rg,
                    &RgPrefetchSpec {
                        proj_indices: plan.projection,
                        runtime_filters: plan.runtime_filters,
                        scan_filters: plan.scan_filters,
                        filter_feedback: plan.filter_feedback,
                        coalesce: self.object_store_opts.coalesce,
                    },
                    pages.as_deref(),
                )?;
                let sid = rg_plans.len();
                rg_plans.push(rg_plan);
                if !sparse.is_empty() {
                    rg_sparse_pages.insert(sid, sparse);
                }
                Some(sid)
            } else {
                None
            };

            let mut emitted_morsels = 0usize;
            for range in ranges {
                for (split_idx, start) in range.clone().step_by(stride).enumerate() {
                    if split_idx & 1023 == 0
                        && goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
                    {
                        exn::bail!(IoError::new(
                            goose_ir::ErrorCode::Cancelled,
                            "Query deadline expired while planning Parquet row group"
                        ));
                    }
                    let count = (range.end - start).min(stride);
                    let morsel = ParquetMorsel {
                        file_key: Arc::clone(&file_key),
                        row_group_idx: rg_idx,
                        start_row_in_rg: start,
                        num_rows: count,
                        rg_file_row_offset: rg_offset,
                        rg_planned_bytes,
                        rg_rows,
                        projection: plan.morsel_projection.map(Arc::clone),
                        struct_leaf_paths: None,
                        full_schema: Arc::clone(plan.full_schema),
                        delete_positions: None,
                        cached_metadata: Some(Arc::clone(&cf.metadata)),
                        exactness: cf.exactness.clone(),
                        pread_file: cf.pread.clone(),
                        runtime_filters: Arc::clone(plan.runtime_filters),
                        scan_filters: Arc::clone(plan.scan_filters),
                        filter_feedback: plan.filter_feedback.map(Arc::clone),
                        object_store: make_os_morsel_ctx(
                            cf,
                            self.object_store.as_ref(),
                            plan.scan_opts,
                        ),
                        plan: ParquetMorselPlan {
                            alignment: plan.alignment.cloned(),
                            pages: pages.clone(),
                            arrow_cache: cf.arrow_cache.clone(),
                            filters: None,
                        }
                        .into_opt(),
                    };
                    pending.push((morsel, slot_id_opt));
                    emitted_morsels += 1;
                }
            }
            debug_assert_eq!(emitted_morsels, num_morsels_in_rg);
        }
        if !file_had_surviving_rg && meta.num_row_groups() > 0 {
            stats.pruned_files += 1;
        }
        Ok(())
    }

    fn finish_morsels(
        &self,
        pending: Vec<(ParquetMorsel, Option<usize>)>,
        rg_plans: Vec<RgPrefetchPlan>,
        rg_sparse_pages: HashMap<
            usize,
            HashMap<usize, crate::parquet_reader::prefetch::SparsePrefetchColumn>,
        >,
        scan_opts: &ObjectStoreScanOptions,
    ) -> Vec<IoMorsel> {
        let hub = (!rg_plans.is_empty()).then(|| {
            let store = self
                .object_store
                .as_ref()
                .expect("prefetch requires a store");
            MorselPrefetchHub::new_deferred_with_sparse_in(
                &self.host,
                Arc::clone(&self.io),
                Arc::clone(store),
                scan_opts.clone(),
                rg_plans,
                rg_sparse_pages,
            )
        });
        pending
            .into_iter()
            .map(|(mut morsel, slot)| {
                if let (Some(ctx), Some(hub), Some(slot)) = (&mut morsel.object_store, &hub, slot) {
                    ctx.prefetch_ticket = Some(hub.new_ticket(slot));
                }
                IoMorsel::custom(morsel)
            })
            .collect()
    }
}

struct RowGroupPlanAcc<'a> {
    bloom_state: &'a BloomProbeState,
    page_state: &'a mut PageIndexProbeState,
    stats: &'a mut ScanPlanStats,
    rg_plans: &'a mut Vec<RgPrefetchPlan>,
    rg_sparse_pages: &'a mut HashMap<
        usize,
        HashMap<usize, crate::parquet_reader::prefetch::SparsePrefetchColumn>,
    >,
    pending: &'a mut Vec<(ParquetMorsel, Option<usize>)>,
}

pub(crate) struct RgPrefetchSpec<'a> {
    pub(crate) proj_indices: &'a [usize],
    pub(crate) runtime_filters: &'a [RuntimeFilter],
    pub(crate) scan_filters: &'a [Expr],
    pub(crate) filter_feedback: Option<&'a Arc<AdaptiveFilterFeedback>>,
    pub(crate) coalesce: crate::object_store::CoalesceOptions,
}

// Charge each planned chunk once, including a column used solely inside an exact filter.
fn scan_chunk_columns(
    projection: &[usize],
    predicates: &[(usize, Vec<crate::parquet_decoder::EarlyPredicate>)],
) -> Vec<usize> {
    let mut columns = projection.to_vec();
    columns.extend(predicates.iter().map(|(col, _)| *col));
    columns.sort_unstable();
    columns.dedup();
    columns
}

impl IndexFile<'_> {
    pub(crate) fn build_rg_prefetch_plan(
        &self,
        rg_meta: &RowGroupMetaData,
        rg_rows: usize,
        num_morsels_in_rg: usize,
        spec: &RgPrefetchSpec<'_>,
    ) -> exn::Result<RgPrefetchPlan, IoError> {
        Ok(self
            .build_rg_prefetch_plan_with_pages(rg_meta, rg_rows, num_morsels_in_rg, spec, None)?
            .0)
    }

    pub(crate) fn build_rg_prefetch_plan_with_pages(
        &self,
        rg_meta: &RowGroupMetaData,
        rg_rows: usize,
        num_morsels_in_rg: usize,
        spec: &RgPrefetchSpec<'_>,
        pages: Option<&crate::parquet_reader::page_index::PageScanPlan>,
    ) -> exn::Result<
        (
            RgPrefetchPlan,
            HashMap<usize, crate::parquet_reader::prefetch::SparsePrefetchColumn>,
        ),
        IoError,
    > {
        let proj_indices = spec.proj_indices;
        let stages = collect_early_stages(
            proj_indices,
            self.file_schema,
            rg_meta,
            Some(self.metadata.file_metadata()),
            spec.runtime_filters,
            spec.scan_filters,
        );
        let prefetch_col_idxs = select_prefetch_columns(proj_indices, &stages, rg_rows);
        // A filter column whose dictionary is probed first is read only after that probe.
        let dict_first = |column: usize| {
            stages.iter().any(|stage| stage.col_idx == column)
                && morsel::dictionary_first_range(
                    rg_meta.column(column),
                    &self.file_schema.field(column).data_type,
                    self.file_size,
                    spec.coalesce,
                )
                .is_some()
        };
        let mut all_cols = Vec::with_capacity(stages.len() + proj_indices.len());
        for column in stages
            .iter()
            .map(|stage| stage.col_idx)
            .chain(proj_indices.iter().copied())
        {
            if !all_cols.contains(&column) {
                all_cols.push(column);
            }
        }
        let mut sparse_pages = HashMap::new();
        if let Some(pages) = pages
            && morsel::can_use_native_morsel(&stages, rg_meta, proj_indices, self.file_schema)
        {
            for &col in &all_cols {
                let dt = &self.file_schema.field(col).data_type;
                let col_meta = rg_meta.column(col);
                if !crate::parquet_decoder::supports_native_col(rg_meta, col, dt) {
                    continue;
                }
                let Some((ranges, rows)) =
                    pages.plan_sparse_row_group(col, col_meta, self.file_size)
                else {
                    continue;
                };
                let (_, col_len) = col_meta.byte_range();
                let Ok(col_len) = usize::try_from(col_len) else {
                    continue;
                };
                let (spans, _, _) =
                    crate::object_store::plan_coalesced_spans(&ranges, spec.coalesce)?;
                let coalesced_bytes: usize = spans
                    .iter()
                    .filter_map(|s| usize::try_from(s.end.saturating_sub(s.start)).ok())
                    .fold(0usize, usize::saturating_add);
                // Use sparse page prefetch inside `MorselPrefetchHub` only when coalesced
                // surviving pages save at least 25% of the column chunk's wire bytes;
                // otherwise prefetch the whole chunk cleanly in one contiguous span.
                if crate::parquet_reader::filter::sparse_meets_savings_threshold(
                    col_len as u64,
                    coalesced_bytes as u64,
                ) {
                    sparse_pages.insert(
                        col,
                        crate::parquet_reader::prefetch::SparsePrefetchColumn { ranges, rows },
                    );
                }
            }
        }
        let map_col_ranges =
            |col_indices: Vec<usize>| -> exn::Result<Vec<(usize, u64, usize)>, IoError> {
                col_indices
                    .into_iter()
                    .map(|ci| {
                        let (start, full_len) = rg_meta.column(ci).byte_range();
                        let len = if let Some(sparse) = sparse_pages.get(&ci) {
                            sparse
                                .ranges
                                .iter()
                                .fold(0usize, |acc, r| acc.saturating_add(r.len))
                        } else {
                            usize::try_from(full_len).map_err(|_| {
                                IoError::data_corruption(
                                    "Parquet column chunk exceeds addressable size",
                                )
                            })?
                        };
                        Ok((ci, start, len))
                    })
                    .collect()
            };
        let (dict_first_cols, rest): (Vec<_>, Vec<_>) =
            all_cols.into_iter().partition(|&c| dict_first(c));
        // The compact offset index of a single data page is typically under
        // 32 bytes. Tiny indexes rarely save a GET, so keep normal feedback
        // promotion for them without reading the index during planning.
        let sparse = stages
            .iter()
            .map(|stage| stage.est_selectivity)
            .product::<f64>()
            < crate::parquet_reader::prefetch::SPARSE_PASS_RATE;
        let (sparse_deferred_cols, rest): (Vec<_>, Vec<_>) = rest.into_iter().partition(|&col| {
            sparse
                && !stages.iter().any(|stage| stage.col_idx == col)
                && rg_meta
                    .column(col)
                    .offset_index_length()
                    .is_some_and(|len| len >= 32)
        });
        let (cols, deferred_cols): (Vec<_>, Vec<_>) = rest
            .into_iter()
            .partition(|col| prefetch_col_idxs.contains(col));
        let mut plan = RgPrefetchPlan {
            file_key: self.key.to_owned(),
            file_len: self.file_size,
            cols: map_col_ranges(cols)?,
            morsel_count: num_morsels_in_rg,
            ..RgPrefetchPlan::default()
        };
        if let Some(feedback) = spec.filter_feedback {
            plan.sparse_deferred_cols = map_col_ranges(sparse_deferred_cols)?;
            plan.deferred_cols = map_col_ranges(deferred_cols)?;
            plan.dict_first_cols = map_col_ranges(dict_first_cols)?;
            plan.stage_static_sels = stages
                .iter()
                .map(|stage| (stage.col_idx, stage.est_selectivity))
                .collect();
            plan.rg_rows = rg_rows;
            plan.filter_feedback = Some(Arc::clone(feedback));
        }
        Ok((plan, sparse_pages))
    }
}

fn make_os_morsel_ctx(
    cf: &CachedParquetFile,
    store: Option<&Arc<dyn ObjectStore>>,
    opts: &ObjectStoreScanOptions,
) -> Option<Box<ObjectStoreMorselContext>> {
    store.map(|store| {
        Box::new(ObjectStoreMorselContext {
            file_metadata: Arc::clone(&cf.metadata),
            file_len: cf.file_size,
            // The footer range can contain the complete object. Reuse that
            // exact snapshot for data pages without a second remote GET.
            store: cf.resident_object().map_or_else(
                || Arc::clone(store),
                |data| {
                    Arc::new(MemoryBytesStore {
                        key: cf.key.clone(),
                        data: data.clone(),
                        local_replay: store.supports_local_replay(),
                    })
                },
            ),
            opts: opts.clone(),
            prefetch_ticket: None,
        })
    })
}

fn collect_index_ranges(
    index_cache: &crate::parquet_reader::page_index::PageIndexCache,
    file: &IndexFile<'_>,
    rg_idx: usize,
    predicates: &[(usize, Vec<crate::parquet_decoder::EarlyPredicate>)],
    projection: &[usize],
    bloom: &BloomProbeState,
    pages: &PageIndexProbeState,
) -> Vec<crate::ByteRange> {
    let mut ranges = Vec::new();
    let group = file.metadata.row_group(rg_idx);
    for (col, tests) in predicates {
        let column = group.column(*col);
        if (bloom.probes(*col) < ADAPTIVE_BAILOUT_PROBES || bloom.pruned(*col) > 0)
            && tests.iter().any(|pred| {
                matches!(
                    pred,
                    EarlyPredicate::Cmp {
                        op: goose_ir::BinaryOp::Eq,
                        ..
                    } | EarlyPredicate::InSet(_)
                )
            })
            && let (Some(start), Some(len)) =
                (column.bloom_filter_offset(), column.bloom_filter_length())
            && start >= 0
            && (1..=4 << 20).contains(&len)
        {
            ranges.push(crate::ByteRange::new(start as u64, len as usize));
        }
    }
    index_cache.collect_missing_ranges(file, rg_idx, predicates, projection, pages, &mut ranges);
    ranges
}
