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

//! Scans of `.goose` data files listed in Apache Iceberg manifests.
//!
//! A file that stores the scanned columns at their positions with their types, under the
//! table's names or renamed ones, and that has no equality deletes is scanned by its own
//! [`GooseTableSource`] morsels, keeping stripe and page pruning, remote prefetch, filter
//! evaluation and pushed aggregates. Its position deletes and deletion vectors skip deleted
//! pages and mask deleted rows inside the morsel cursor. Any other file adapts each batch:
//! position deletes and deletion vectors, evolved, promoted, partition, default and row
//! lineage columns, then filters and equality deletes. When no adapted value depends on a
//! row's file position, filters on unchanged columns are evaluated by the stored file and
//! its stripes may split across drivers; otherwise its stripes are read whole in row order.
//! Stripes whose rows are all deleted or whose bounds exclude the filters are skipped before
//! they are read.
//!
//! The `.goose` files of one scan join one remote prefetch hub, so the scan holds one byte
//! budget, and files that keep the table's column positions share one filter feedback.

use std::any::Any;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use goose_function::stats::ColumnStats;
use goose_function::stats::can_prune_with_filters;
use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::ConstantVector;
use goose_vector::CustomMorsel;
use goose_vector::MorselBatchCursor;
use goose_vector::MorselPoll;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::runtime_filter::RuntimeFilter;
use goose_vector::runtime_filter::RuntimeFilterKind;
use roaring::RoaringTreemap;

use crate::IoError;
use crate::goose_db::GooseFile;
use crate::goose_db::GooseTableSource;
use crate::goose_db::read_goose_morsel_streaming_with_driver;
use crate::iceberg::reader::IcebergTableSource;
use crate::iceberg::reader::TrackedFile;
use crate::iceberg::reader::cache::BoundedWeakCache;
use crate::iceberg::reader::deletes::BoundEqualityDelete;
use crate::iceberg::reader::deletes::EqualityDeleteSet;
use crate::iceberg::reader::evolution::ColumnMappingContext;
use crate::iceberg::reader::evolution::FileColumnSource;
use crate::iceberg::reader::evolution::build_goose_column_mapping;
use crate::iceberg::reader::evolution::planned_leaves;
use crate::iceberg::reader::evolution::promote_vector;
use crate::iceberg::reader::evolution::widen_scalar_stat;
use crate::iceberg::reader::morsel::RowFilterMode;
use crate::iceberg::reader::morsel::eval_lineage_column;
use crate::local_scan::LocalUringDriver;
use crate::object_store::ObjectStore;
use crate::parquet_decoder::EarlyPredicate;
use crate::parquet_decoder::eval_early_predicates;
use crate::parquet_reader::collect_table_early_predicates;
use crate::parquet_reader::prefetch::MorselPrefetchHub;
use crate::parquet_reader::prefetch::ObjectStoreScanOptions;
use crate::parquet_reader::prefetch::RgPrefetchPlan;
use crate::table_source::AdaptiveFilterFeedback;
use crate::table_source::IoMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;

/// An opened `.goose` data file and the row layout of its stripes.
pub struct GooseDataFile {
    pub source: Arc<GooseTableSource>,
    /// Iceberg field IDs of the stored columns, when the writer assigned them.
    field_ids: Option<Vec<u32>>,
    /// `stripe_id -> (first_row, num_rows, stripe_idx)`, positions counted in row order.
    pub(crate) stripes: HashMap<u64, (u64, u64, usize)>,
}

impl GooseDataFile {
    pub(crate) fn open(
        file: &GooseFile,
        opts: &ObjectStoreScanOptions,
    ) -> exn::Result<Self, IoError> {
        let source = file
            .open_table("iceberg_goose_data_file")
            .with_scan_options(opts.clone());
        let field_ids = if source.has_assigned_field_ids()? {
            Some(source.field_ids()?)
        } else {
            None
        };
        let mut stripes = HashMap::new();
        let mut first_row = 0_u64;
        for (stripe_idx, (stripe_id, rows)) in source.stripe_rows()?.into_iter().enumerate() {
            stripes.insert(stripe_id, (first_row, rows, stripe_idx));
            first_row = first_row
                .checked_add(rows)
                .ok_or_else(|| IoError::overflow("Goose data file row count overflow"))?;
        }
        Ok(Self {
            source: Arc::new(source),
            field_ids,
            stripes,
        })
    }
}

/// Number of most recently opened `.goose` data files a table source keeps resident.
/// Older files stay reachable while a planned scan still holds them.
const RESIDENT_GOOSE_FILES: usize = 256;

/// The opened `.goose` data files of one table source, bounded to
/// [`RESIDENT_GOOSE_FILES`] resident files.
pub(crate) struct GooseFileCache(BoundedWeakCache<String, GooseDataFile>);

impl Default for GooseFileCache {
    fn default() -> Self {
        Self(BoundedWeakCache::new(RESIDENT_GOOSE_FILES, usize::MAX))
    }
}

impl GooseFileCache {
    pub(crate) fn get(&self, key: &str) -> Option<Arc<GooseDataFile>> {
        self.0.get(key)
    }

    /// Every file still reachable, with its key.
    pub(crate) fn live(&self) -> impl Iterator<Item = (&String, Arc<GooseDataFile>)> {
        self.0.live()
    }

    /// Caches `file` unless `key` is already open. Returns the cached file and whether
    /// `file` was inserted.
    fn insert(&mut self, key: String, file: Arc<GooseDataFile>) -> (Arc<GooseDataFile>, bool) {
        self.0.insert(key, file, 0)
    }
}

/// Per-file work that turns stored `.goose` batches into rows of the scanned schema.
pub struct GooseAdaptPlan {
    full_schema: Schema,
    projection: Vec<usize>,
    output_schema: Arc<Schema>,
    column_sources: Vec<FileColumnSource>,
    /// Stored column read into position `i` of each batch.
    file_columns: Vec<usize>,
    row_filter: RowFilterMode,
    eq_deletes: Vec<BoundEqualityDelete>,
    predicates: Vec<(usize, Vec<EarlyPredicate>)>,
    runtime_filters: Arc<Vec<RuntimeFilter>>,
    /// Whether an adapted value depends on a row's file position. Such files are read whole
    /// and unfiltered in row order.
    positional: bool,
}

/// A scan split over one `.goose` data file of an Iceberg table. `inner` is a split of the
/// file's own source; `adapt` is absent when its batches already have the scanned schema.
#[derive(Clone)]
pub struct IcebergGooseMorsel {
    pub file: Arc<GooseDataFile>,
    pub inner: IoMorsel,
    pub adapt: Option<Arc<GooseAdaptPlan>>,
    /// Position in the file of the first row `inner` reads.
    pub(crate) first_row: u64,
}

impl fmt::Debug for IcebergGooseMorsel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergGooseMorsel")
            .field("inner", &self.inner)
            .field("adapted", &self.adapt.is_some())
            .field("first_row", &self.first_row)
            .finish()
    }
}

impl IcebergGooseMorsel {
    fn inner(&self) -> Option<&dyn CustomMorsel> {
        match &self.inner {
            IoMorsel::Custom(inner) => Some(inner.as_ref()),
            IoMorsel::Memory(_) => None,
        }
    }
}

impl CustomMorsel for IcebergGooseMorsel {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn io_state(&self) -> goose_vector::MorselIoState {
        self.inner()
            .map_or(goose_vector::MorselIoState::Ready, CustomMorsel::io_state)
    }

    fn estimated_rows(&self) -> usize {
        self.inner.estimated_rows()
    }

    fn planned_scan_bytes(&self) -> Option<u64> {
        self.inner()?.planned_scan_bytes()
    }

    fn estimated_storage_bytes(&self) -> Option<u64> {
        self.inner()?.estimated_storage_bytes()
    }

    fn locality_key(&self) -> Option<&str> {
        self.inner()?.locality_key()
    }

    fn locality_offset(&self) -> u64 {
        self.inner().map_or(0, CustomMorsel::locality_offset)
    }

    fn locality_sub_id(&self) -> u64 {
        self.inner().map_or(0, CustomMorsel::locality_sub_id)
    }

    fn with_narrow_decimal_outputs(&self, output_slots: &[usize]) -> Option<Arc<dyn CustomMorsel>> {
        if self.adapt.is_some() {
            return None;
        }
        let inner = self.inner.with_narrow_decimal_outputs(output_slots)?;
        Some(Arc::new(Self {
            inner,
            ..self.clone()
        }))
    }

    /// The stored file computes the aggregates of an unadapted split. Its morsel cursor
    /// subtracts deleted rows from metadata counts and masks them in page aggregates.
    fn with_pushed_aggregates(
        &self,
        aggs: &[goose_vector::ScanAggSpec],
        partial_schema: Arc<Schema>,
    ) -> Option<Arc<dyn CustomMorsel>> {
        if self.adapt.is_some() {
            return None;
        }
        let inner = self.inner.with_pushed_aggregates(aggs, partial_schema)?;
        Some(Arc::new(Self {
            inner,
            ..self.clone()
        }))
    }
}

/// Smallest gap between remote `.goose` column ranges that one prefetch request spans.
/// Paged columns of a stripe are adjacent, so a wider gap merges more of them per request.
const GOOSE_REMOTE_COALESCE_GAP_BYTES: usize = 1 << 20;

/// A planned `.goose` split awaiting its prefetch ticket.
struct PendingGooseSplit {
    file: Arc<GooseDataFile>,
    inner: IoMorsel,
    slot: Option<usize>,
    /// Position deletes the stored file's cursor applies to an unadapted split.
    delete_positions: Option<Arc<RoaringTreemap>>,
    adapt: Option<Arc<GooseAdaptPlan>>,
    first_row: u64,
}

/// The `.goose` splits of one scan. Their remote prefetch plans are served by one hub, and
/// files that keep the table's column positions share the scan's filter feedback.
pub(crate) struct GooseScanPlanner {
    filter_feedback: Option<Arc<AdaptiveFilterFeedback>>,
    prefetch_plans: Vec<RgPrefetchPlan>,
    pending: Vec<PendingGooseSplit>,
}

impl GooseScanPlanner {
    pub(crate) fn new(filter_feedback: Option<Arc<AdaptiveFilterFeedback>>) -> Self {
        Self {
            filter_feedback,
            prefetch_plans: Vec::new(),
            pending: Vec::new(),
        }
    }

    /// Number of splits planned so far.
    pub(crate) fn len(&self) -> usize {
        self.pending.len()
    }

    /// Starts one prefetch hub over every planned split and returns the splits in planning
    /// order.
    pub(crate) fn finish(
        self,
        store: Option<&Arc<dyn ObjectStore>>,
        opts: &ObjectStoreScanOptions,
    ) -> exn::Result<Vec<IoMorsel>, IoError> {
        let hub = store
            .filter(|_| !self.prefetch_plans.is_empty())
            .map(|store| {
                let mut opts = opts.clone();
                opts.coalesce.max_gap_bytes = opts
                    .coalesce
                    .max_gap_bytes
                    .max(GOOSE_REMOTE_COALESCE_GAP_BYTES);
                MorselPrefetchHub::new_deferred(Arc::clone(store), opts, self.prefetch_plans)
            });
        self.pending
            .into_iter()
            .map(|split| {
                let ticket = hub
                    .as_ref()
                    .zip(split.slot)
                    .map(|(hub, slot)| hub.new_ticket(slot));
                let inner = GooseTableSource::finish_planned_morsel(
                    &split.inner,
                    ticket,
                    split.delete_positions.as_ref(),
                )?;
                Ok(IoMorsel::custom(IcebergGooseMorsel {
                    file: split.file,
                    inner,
                    adapt: split.adapt,
                    first_row: split.first_row,
                }))
            })
            .collect()
    }
}

/// The scan inputs shared by every data file of one plan.
pub(crate) struct GooseScanRequest<'a> {
    pub(crate) projection: Option<&'a [usize]>,
    pub(crate) proj_indices: &'a [usize],
    pub(crate) filters: &'a [Expr],
    pub(crate) runtime_filters: &'a [RuntimeFilter],
    pub(crate) zone_filters: &'a [Expr],
    pub(crate) rf_arc: &'a Arc<Vec<RuntimeFilter>>,
    pub(crate) drivers: usize,
    pub(crate) prefetch_limit: Option<usize>,
}

/// Per-file inputs for planning one `.goose` data file in a table scan.
pub(crate) struct GooseFilePlanInput<'a> {
    pub(crate) resolved_key: &'a str,
    pub(crate) tracked: &'a TrackedFile,
    pub(crate) lineage: (Option<i64>, i64),
    pub(crate) delete_positions: Option<Arc<RoaringTreemap>>,
    pub(crate) raw_eq_deletes: Option<&'a Arc<Vec<Arc<EqualityDeleteSet>>>>,
}

/// Shared scan inputs for planning `.goose` data files in an incremental diff scan.
pub(crate) struct GooseDiffScanRequest<'a> {
    pub(crate) diff_schema: &'a Schema,
    pub(crate) proj_indices: &'a [usize],
    pub(crate) filters: &'a [Expr],
    pub(crate) runtime_filters: &'a [RuntimeFilter],
    pub(crate) rf_arc: &'a Arc<Vec<RuntimeFilter>>,
    pub(crate) prefetch_limit: Option<usize>,
}

/// Per-file inputs for planning one `.goose` data file in an incremental diff scan.
pub(crate) struct GooseDiffFileInput<'a> {
    pub(crate) resolved_key: &'a str,
    pub(crate) tracked: &'a TrackedFile,
    pub(crate) lineage: (Option<i64>, i64),
    pub(crate) weight: i64,
    pub(crate) row_filter: RowFilterMode,
}

/// Number of positions in `[start, start + len)` that `deleted` holds.
pub(crate) fn deleted_in_range(deleted: &RoaringTreemap, start: u64, len: u64) -> u64 {
    if len == 0 {
        return 0;
    }
    let below = |end: u64| end.checked_sub(1).map_or(0, |last| deleted.rank(last));
    below(start.saturating_add(len)) - below(start)
}

/// Stripe bounds of the scanned columns, derived through the file's column mapping.
fn adapted_stripe_stats(
    sources: &[FileColumnSource],
    schema: &Schema,
    stored: &[Option<ColumnStats>],
    rows: u64,
) -> Vec<Option<ColumnStats>> {
    sources
        .iter()
        .take(schema.len())
        .enumerate()
        .map(|(table_idx, source)| match source {
            FileColumnSource::Direct { file_col_idx } => stored.get(*file_col_idx)?.clone(),
            FileColumnSource::Promoted { file_col_idx, .. } => {
                let target = &schema.field(table_idx).data_type;
                let stats = stored.get(*file_col_idx)?.clone()?;
                Some(ColumnStats {
                    min: stats.min.and_then(|v| widen_scalar_stat(v, target)),
                    max: stats.max.and_then(|v| widen_scalar_stat(v, target)),
                    null_count: stats.null_count,
                    nan_count: stats.nan_count,
                })
            }
            FileColumnSource::Constant(value) if value.is_null() => Some(ColumnStats {
                min: None,
                max: None,
                null_count: Some(rows),
                nan_count: None,
            }),
            FileColumnSource::Constant(value) => Some(ColumnStats::exact(value.clone())),
            FileColumnSource::Lineage { .. } | FileColumnSource::Nested { .. } => None,
        })
        .collect()
}

impl IcebergTableSource {
    pub(crate) fn store_goose_file(
        &self,
        resolved_key: String,
        file: Arc<GooseDataFile>,
    ) -> Arc<GooseDataFile> {
        let (file, inserted) = self.goose_cache.write().insert(resolved_key, file);
        if inserted {
            self.footer_reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        file
    }

    /// Opens a `.goose` data file once per source. A manifest length opens a remote file
    /// with a single tail read and no length request.
    pub(crate) fn load_goose_cached(
        &self,
        resolved_key: &str,
        known_len: Option<u64>,
    ) -> exn::Result<Arc<GooseDataFile>, IoError> {
        if let Some(file) = self.goose_cache.read().get(resolved_key) {
            return Ok(file);
        }
        let opened = match (&self.store, known_len) {
            (Some(store), Some(len)) => {
                GooseFile::open_remote_with_len(resolved_key, Arc::clone(store), len, None)?
            }
            (Some(store), None) => GooseFile::open_with_store(resolved_key, Arc::clone(store))?,
            (None, _) => GooseFile::open_location(resolved_key, self.storage_credentials.clone())?,
        };
        let file = Arc::new(GooseDataFile::open(&opened, &self.object_store_opts)?);
        Ok(self.store_goose_file(resolved_key.to_owned(), file))
    }

    /// Plans the splits of one surviving `.goose` data file into `planner`.
    pub(crate) fn plan_goose_data_file(
        &self,
        request: &GooseScanRequest<'_>,
        input: GooseFilePlanInput<'_>,
        planner: &mut GooseScanPlanner,
        stats: &mut ScanPlanStats,
    ) -> exn::Result<(), IoError> {
        let GooseFilePlanInput {
            resolved_key,
            tracked,
            lineage,
            delete_positions,
            raw_eq_deletes,
        } = input;
        let df = &tracked.file;
        let known_len = (df.file_size_in_bytes > 0).then_some(df.file_size_in_bytes as u64);
        let file = self.load_goose_cached(resolved_key, known_len)?;
        let file_schema = file.source.schema();
        let (target_schema, target_fields, eq_deletes) =
            crate::iceberg::reader::deletes::bind_equality_deletes(self, raw_eq_deletes)?;
        let (column_sources, is_identity) = build_goose_column_mapping(
            file_schema,
            file.field_ids.as_deref(),
            &ColumnMappingContext {
                table_schema: &target_schema,
                ice_fields: &target_fields,
                name_mapping: self.name_mapping.as_deref(),
                df,
                part_spec: self.partition_specs.get(&tracked.spec_id),
                lineage,
            },
        )?;
        let delete_positions = delete_positions.filter(|d| !d.is_empty());

        let mut add_stats = |inner: &ScanPlanStats| {
            stats.total_row_groups += inner.total_row_groups;
            stats.pruned_row_groups += inner.pruned_row_groups;
            stats.bytes_scanned = stats.bytes_scanned.saturating_add(inner.bytes_scanned);
        };

        if is_identity && eq_deletes.is_empty() {
            // Renamed columns are read through a view named like the table, so filters and
            // output batches use the table's names.
            let renamed = file_schema
                .fields
                .iter()
                .zip(&target_schema.fields)
                .any(|(stored, table)| stored.name != table.name);
            let view = if renamed {
                let names: Vec<&str> = target_schema
                    .fields
                    .iter()
                    .map(|f| f.name.as_str())
                    .collect();
                Some(file.source.with_field_names(&names)?)
            } else {
                None
            };
            let source = view.as_ref().unwrap_or(&file.source);
            let deleted = delete_positions.as_deref();
            let (inner, inner_stats) = source.plan_morsels_with_shared_state(
                crate::goose_db::scan::GooseScanPlanInput {
                    projection: request.projection,
                    scan_fields: None,
                    filter_scan_fields: None,
                    filters: request.filters,
                    runtime_filters: request.runtime_filters,
                    drivers: request.drivers,
                    prefetch_limit: request.prefetch_limit,
                },
                crate::goose_db::scan::StripePlanContext {
                    filter_feedback: planner.filter_feedback.as_ref(),
                    prefetch_plans: &mut planner.prefetch_plans,
                    skip_stripe: &mut |_, first_row, rows| {
                        Ok(deleted.is_some_and(|d| deleted_in_range(d, first_row, rows) >= rows))
                    },
                },
            )?;
            add_stats(&inner_stats);
            planner
                .pending
                .extend(inner.into_iter().map(|(inner, slot)| PendingGooseSplit {
                    file: Arc::clone(&file),
                    inner,
                    slot,
                    delete_positions: delete_positions.clone(),
                    adapt: None,
                    first_row: 0,
                }));
            return Ok(());
        }

        let predicates = collect_table_early_predicates(
            &target_schema,
            request.runtime_filters,
            request.filters,
        );
        let mut file_columns = planned_leaves(
            &column_sources,
            request
                .proj_indices
                .iter()
                .copied()
                .chain(predicates.iter().map(|(column, _)| *column))
                .chain(
                    eq_deletes
                        .iter()
                        .flat_map(|delete| delete.table_col_indices.iter().copied()),
                ),
        );
        if file_columns.is_empty() {
            // Row positions come from the stored rows, so read the narrowest stored column.
            if file_schema.fields.is_empty() {
                exn::bail!(IoError::data_corruption(format!(
                    "Goose data file '{}' stores no columns",
                    df.file_path
                )));
            }
            file_columns.push(0);
        }
        let output_schema = Arc::new(
            target_schema
                .project(request.proj_indices)
                .map_err(IoError::from)?,
        );
        let positional = delete_positions.is_some()
            || column_sources.iter().any(|source| {
                matches!(
                    source,
                    FileColumnSource::Lineage {
                        add_position: true,
                        ..
                    }
                )
            });
        // Filters on columns stored unchanged also run inside the file, under its names,
        // when rows need no file position.
        let (file_filters, file_runtime_filters) = if positional {
            (Vec::new(), Vec::new())
        } else {
            file_column_filters(
                &target_schema,
                &column_sources,
                file_schema,
                request.filters,
                request.runtime_filters,
            )
        };
        let plan = Arc::new(GooseAdaptPlan {
            full_schema: target_schema,
            projection: request.proj_indices.to_vec(),
            output_schema,
            column_sources,
            file_columns,
            row_filter: RowFilterMode::Exclude(delete_positions),
            eq_deletes,
            predicates,
            runtime_filters: Arc::clone(request.rf_arc),
            positional,
        });

        // A positional plan reads one split per stripe, in row order, without predicates, so
        // every stored row's file position is known.
        let mut skip =
            |stripe_idx: usize, first_row: u64, rows: u64| -> exn::Result<bool, IoError> {
                if plan.row_filter.skips_range(first_row, rows) {
                    return Ok(true);
                }
                if request.zone_filters.is_empty() {
                    return Ok(false);
                }
                let stored = file.source.stripe_column_stats(stripe_idx)?;
                let bounds =
                    adapted_stripe_stats(&plan.column_sources, &self.schema, &stored, rows);
                Ok(can_prune_with_filters(
                    request.zone_filters,
                    &self.schema,
                    &bounds,
                ))
            };
        let (inner, inner_stats) = file.source.plan_morsels_with_shared_state(
            crate::goose_db::scan::GooseScanPlanInput {
                projection: Some(&plan.file_columns),
                scan_fields: None,
                filter_scan_fields: None,
                filters: &file_filters,
                runtime_filters: &file_runtime_filters,
                drivers: if positional { 1 } else { request.drivers },
                prefetch_limit: request.prefetch_limit,
            },
            crate::goose_db::scan::StripePlanContext {
                filter_feedback: None,
                prefetch_plans: &mut planner.prefetch_plans,
                skip_stripe: &mut skip,
            },
        )?;
        add_stats(&inner_stats);
        planner.pending.reserve(inner.len());
        for (inner, slot) in inner {
            let first_row = if positional {
                let (_, stripe_id) = inner
                    .locality_key()
                    .ok_or_else(|| IoError::internal("Goose split has no stripe identity"))?;
                file.stripes
                    .get(&stripe_id)
                    .ok_or_else(|| {
                        IoError::data_corruption(format!("Unknown Goose stripe {stripe_id}"))
                    })?
                    .0
            } else {
                0
            };
            planner.pending.push(PendingGooseSplit {
                file: Arc::clone(&file),
                inner,
                slot,
                delete_positions: None,
                adapt: Some(Arc::clone(&plan)),
                first_row,
            });
        }
        Ok(())
    }

    /// Plans an adapted `.goose` split for an incremental diff scan (always positional so `_pos`,
    /// `delete_positions`, and `keep_positions` resolve against exact 0-based file row positions).
    pub(crate) fn plan_goose_diff_file(
        &self,
        scan: &GooseDiffScanRequest<'_>,
        input: GooseDiffFileInput<'_>,
        planner: &mut GooseScanPlanner,
        stats: &mut ScanPlanStats,
    ) -> exn::Result<(), IoError> {
        let GooseDiffScanRequest {
            diff_schema,
            proj_indices,
            filters,
            runtime_filters,
            rf_arc,
            prefetch_limit,
        } = *scan;
        let GooseDiffFileInput {
            resolved_key,
            tracked,
            lineage,
            weight,
            row_filter,
        } = input;
        let df = &tracked.file;
        let known_len = (df.file_size_in_bytes > 0).then_some(df.file_size_in_bytes as u64);
        let file = self.load_goose_cached(resolved_key, known_len)?;
        let file_schema = file.source.schema();
        let (mut column_sources, _) = build_goose_column_mapping(
            file_schema,
            file.field_ids.as_deref(),
            &ColumnMappingContext {
                table_schema: &self.schema,
                ice_fields: &self.ice_fields,
                name_mapping: self.name_mapping.as_deref(),
                df,
                part_spec: self.partition_specs.get(&tracked.spec_id),
                lineage,
            },
        )?;
        column_sources.push(FileColumnSource::Constant(goose_ir::ScalarValue::Utf8(
            df.file_path.clone(),
        )));
        column_sources.push(FileColumnSource::Lineage {
            file_col_idx: None,
            fallback: Some(0),
            add_position: true,
        });
        column_sources.push(FileColumnSource::Constant(goose_ir::ScalarValue::Int64(
            weight,
        )));

        let row_filter = match row_filter {
            RowFilterMode::Exclude(d) => RowFilterMode::Exclude(d.filter(|b| !b.is_empty())),
            inc => inc,
        };
        let predicates = collect_table_early_predicates(diff_schema, runtime_filters, filters);
        let mut file_columns = planned_leaves(
            &column_sources,
            proj_indices
                .iter()
                .copied()
                .chain(predicates.iter().map(|(column, _)| *column)),
        );
        if file_columns.is_empty() {
            if file_schema.fields.is_empty() {
                exn::bail!(IoError::data_corruption(format!(
                    "Goose data file '{}' stores no columns",
                    df.file_path
                )));
            }
            file_columns.push(0);
        }
        let output_schema = Arc::new(diff_schema.project(proj_indices).map_err(IoError::from)?);
        let plan = Arc::new(GooseAdaptPlan {
            full_schema: diff_schema.clone(),
            projection: proj_indices.to_vec(),
            output_schema,
            column_sources,
            file_columns,
            row_filter,
            eq_deletes: Vec::new(),
            predicates,
            runtime_filters: Arc::clone(rf_arc),
            positional: true,
        });

        let mut skip =
            |_stripe_idx: usize, first_row: u64, rows: u64| -> exn::Result<bool, IoError> {
                Ok(plan.row_filter.skips_range(first_row, rows))
            };
        let (inner, inner_stats) = file.source.plan_morsels_with_shared_state(
            crate::goose_db::scan::GooseScanPlanInput {
                projection: Some(&plan.file_columns),
                scan_fields: None,
                filter_scan_fields: None,
                filters: &[],
                runtime_filters: &[],
                drivers: 1,
                prefetch_limit,
            },
            crate::goose_db::scan::StripePlanContext {
                filter_feedback: None,
                prefetch_plans: &mut planner.prefetch_plans,
                skip_stripe: &mut skip,
            },
        )?;
        stats.total_row_groups += inner_stats.total_row_groups;
        stats.pruned_row_groups += inner_stats.pruned_row_groups;
        stats.bytes_scanned = stats
            .bytes_scanned
            .saturating_add(inner_stats.bytes_scanned);

        planner.pending.reserve(inner.len());
        for (inner, slot) in inner {
            let (_, stripe_id) = inner
                .locality_key()
                .ok_or_else(|| IoError::internal("Goose split has no stripe identity"))?;
            let first_row = file
                .stripes
                .get(&stripe_id)
                .ok_or_else(|| {
                    IoError::data_corruption(format!("Unknown Goose stripe {stripe_id}"))
                })?
                .0;
            planner.pending.push(PendingGooseSplit {
                file: Arc::clone(&file),
                inner,
                slot,
                delete_positions: None,
                adapt: Some(Arc::clone(&plan)),
                first_row,
            });
        }
        Ok(())
    }
}

/// The scan filters and runtime filters whose columns are all stored unchanged in the file,
/// renamed to the file's column names.
fn file_column_filters(
    table_schema: &Schema,
    sources: &[FileColumnSource],
    file_schema: &Schema,
    filters: &[Expr],
    runtime_filters: &[RuntimeFilter],
) -> (Vec<Expr>, Vec<RuntimeFilter>) {
    let file_name = |name: &str| -> Option<&str> {
        match sources.get(table_schema.index_of(name)?)? {
            FileColumnSource::Direct { file_col_idx } => {
                Some(file_schema.field(*file_col_idx).name.as_str())
            }
            _ => None,
        }
    };
    let filters = filters
        .iter()
        .filter(|filter| {
            let mut columns = std::collections::HashSet::new();
            filter.referenced_columns(&mut columns);
            columns.iter().all(|name| file_name(name).is_some())
        })
        .map(|filter| {
            goose_ir::transform_expr_up_infallible(filter.clone(), &mut |mut expr| {
                if let Expr::Column { name, .. } = &mut expr
                    && let Some(mapped) = file_name(name).filter(|mapped| *mapped != name)
                {
                    *name = mapped.to_owned();
                    return goose_ir::Transformed::yes(expr);
                }
                goose_ir::Transformed::no(expr)
            })
            .data
        })
        .collect();
    let runtime_filters = runtime_filters
        .iter()
        .filter_map(|filter| {
            let mapped = file_name(&filter.column_name)?;
            let mut filter = filter.clone();
            mapped.clone_into(&mut filter.column_name);
            Some(filter)
        })
        .collect();
    (filters, runtime_filters)
}

struct AdaptedGooseCursor {
    inner: Box<dyn MorselBatchCursor>,
    plan: Arc<GooseAdaptPlan>,
    position: u64,
    empty: bool,
}

impl MorselBatchCursor for AdaptedGooseCursor {
    fn poll_next_batch(&mut self) -> exn::Result<MorselPoll, IoError> {
        if self.empty {
            return Ok(MorselPoll::Done);
        }
        loop {
            match self.inner.poll_next_batch()? {
                MorselPoll::Done => return Ok(MorselPoll::Done),
                MorselPoll::PendingIo { signal, observed } => {
                    return Ok(MorselPoll::PendingIo { signal, observed });
                }
                MorselPoll::Batch(batch) => {
                    let batch = if batch.active_rows() == batch.num_rows {
                        batch
                    } else if self.plan.positional {
                        exn::bail!(IoError::internal(
                            "Unfiltered Goose split returned a filtered batch"
                        ));
                    } else {
                        batch.compact()
                    };
                    let start = self.position;
                    self.position = self.position.saturating_add(batch.num_rows as u64);
                    if let Some(rows) = adapt_goose_batch(&self.plan, &batch, start)? {
                        return Ok(MorselPoll::Batch(rows));
                    }
                }
            }
        }
    }
}

pub(crate) fn wrap_adapted_goose_cursor(
    morsel: &IcebergGooseMorsel,
    inner: Option<Box<dyn MorselBatchCursor>>,
) -> Option<Box<dyn MorselBatchCursor>> {
    let inner = inner?;
    let Some(plan) = &morsel.adapt else {
        return Some(inner);
    };
    let empty = plan
        .runtime_filters
        .iter()
        .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty));
    Some(Box::new(AdaptedGooseCursor {
        inner,
        plan: Arc::clone(plan),
        position: morsel.first_row,
        empty,
    }))
}

/// Streams the rows of a `.goose` split in the scanned schema. Adapted splits read at most
/// `max_window_bytes` per stored batch and filter each batch before emitting it.
pub(crate) fn stream_goose_morsel(
    morsel: &IcebergGooseMorsel,
    batch_size: usize,
    max_window_bytes: usize,
    emit: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    let source = &morsel.file.source;
    adapt_goose_stream(morsel, emit, &mut |inner, emit| {
        source.read_morsel_streaming(inner, batch_size, max_window_bytes, emit)
    })
}

/// Streams the rows of a `.goose` split in the scanned schema, reading its stored split through
/// a scan driver's `io_uring` ring. Takes `handle` once the stored split is read; a split that
/// reads nothing, such as one an empty runtime filter excludes, leaves it in place.
pub(crate) fn stream_goose_morsel_with_driver(
    driver: &LocalUringDriver,
    morsel: &IcebergGooseMorsel,
    handle: &mut Option<Box<dyn Any + Send>>,
    batch_size: usize,
    max_window_bytes: usize,
    emit: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError> {
    let source = morsel.file.source.as_ref();
    adapt_goose_stream(morsel, emit, &mut |inner, emit| {
        read_goose_morsel_streaming_with_driver(
            driver,
            source,
            inner,
            handle.take(),
            batch_size,
            max_window_bytes,
            emit,
        )
    })
}

/// Streams the stored batches `read` returns for `morsel.inner` as rows of the scanned schema.
fn adapt_goose_stream(
    morsel: &IcebergGooseMorsel,
    emit: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    read: StoredBatchReader<'_>,
) -> exn::Result<(), IoError> {
    let Some(plan) = &morsel.adapt else {
        return read(&morsel.inner, emit);
    };
    if plan
        .runtime_filters
        .iter()
        .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty))
    {
        return Ok(());
    }
    let mut position = morsel.first_row;
    read(&morsel.inner, &mut |batch| {
        let batch = if batch.active_rows() == batch.num_rows {
            batch
        } else if plan.positional {
            exn::bail!(IoError::internal(
                "Unfiltered Goose split returned a filtered batch"
            ));
        } else {
            batch.compact()
        };
        let start = position;
        position = position.saturating_add(batch.num_rows as u64);
        match adapt_goose_batch(plan, &batch, start)? {
            Some(rows) => emit(rows),
            None => Ok(true),
        }
    })
}

/// Reads the stored batches of a `.goose` split into a callback.
type StoredBatchReader<'a> = &'a mut dyn FnMut(
    &IoMorsel,
    &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
) -> exn::Result<(), IoError>;

/// Adapts one stored batch whose first row has file position `start`. Returns `None` when
/// no row survives the deletes and filters.
fn adapt_goose_batch(
    plan: &GooseAdaptPlan,
    batch: &RowVector,
    start: u64,
) -> exn::Result<Option<RowVector>, IoError> {
    let rows = batch.num_rows;
    if rows == 0 {
        return Ok(None);
    }
    // 1. Position deletes / deletion vectors or diff keep-set.
    let mut sel = plan.row_filter.build_selectivity(rows, start);
    if sel.as_ref().is_some_and(|s| s.active_count() == 0) {
        return Ok(None);
    }
    let mut columns: HashMap<usize, Vector> = HashMap::new();

    // 2. Scan and runtime filters on adapted columns.
    for (column, preds) in &plan.predicates {
        let vector = table_column(plan, batch, start, *column, &mut columns)?;
        let next = eval_early_predicates(preds, &vector, sel.as_ref())?;
        if next.active_count() == 0 {
            return Ok(None);
        }
        sel = Some(next);
    }

    // 3. Equality deletes.
    for delete in &plan.eq_deletes {
        let keys = delete
            .table_col_indices
            .iter()
            .map(|&column| table_column(plan, batch, start, column, &mut columns))
            .collect::<exn::Result<Vec<_>, IoError>>()?;
        if !delete.filter(&keys, rows, &mut sel)? {
            return Ok(None);
        }
    }

    // 4. Projected output rows.
    let selected = sel.filter(|s| !s.is_all_selected()).map(|s| s.to_indices());
    let mut out = Vec::with_capacity(plan.projection.len());
    for &column in &plan.projection {
        let vector = table_column(plan, batch, start, column, &mut columns)?;
        out.push(match &selected {
            Some(indices) => vector.take(indices),
            None => vector,
        });
    }
    RowVector::new_with_rows(
        Arc::clone(&plan.output_schema),
        out,
        selected.as_ref().map_or(rows, Vec::len),
    )
    .map(Some)
    .map_err(IoError::from_vector)
}

/// Column `column` of the scanned schema for every row of `batch`.
fn table_column(
    plan: &GooseAdaptPlan,
    batch: &RowVector,
    start: u64,
    column: usize,
    cache: &mut HashMap<usize, Vector>,
) -> exn::Result<Vector, IoError> {
    if let Some(vector) = cache.get(&column) {
        return Ok(vector.clone());
    }
    let stored = |file_col_idx: usize| -> exn::Result<&Vector, IoError> {
        plan.file_columns
            .iter()
            .position(|&c| c == file_col_idx)
            .map(|i| &batch.columns[i])
            .ok_or_else(|| IoError::internal("Goose split omitted a planned column").into())
    };
    let rows = batch.num_rows;
    let target = &plan.full_schema.field(column).data_type;
    let vector = match &plan.column_sources[column] {
        FileColumnSource::Direct { file_col_idx } => stored(*file_col_idx)?.clone(),
        FileColumnSource::Promoted { file_col_idx, .. } => {
            promote_vector(stored(*file_col_idx)?, target)?
        }
        FileColumnSource::Constant(value) => {
            Vector::Constant(ConstantVector::new(value.clone(), rows))
        }
        FileColumnSource::Lineage {
            file_col_idx,
            fallback,
            add_position,
        } => {
            let stored = file_col_idx.map(stored).transpose()?;
            eval_lineage_column(start, rows, stored, *fallback, *add_position, None)?
        }
        FileColumnSource::Nested { .. } => {
            exn::bail!(IoError::internal(
                "Goose data files have no nested Parquet roots"
            ))
        }
    };
    cache.insert(column, vector.clone());
    Ok(vector)
}
