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

//! Stateless Apache Iceberg dual-snapshot incremental diff scan (`from_snapshot_id`,
//! `to_snapshot_id`).
//!
//! Emits each changed row in the target (`to`) snapshot schema plus three trailing virtual
//! columns:
//! - `_file: Utf8` — Iceberg data file path from the manifest entry
//! - `_pos: Int64` — 0-based row position within that data file
//! - `_weight: Int64` — `+1` for added rows, `-1` for deleted rows
//!
//! Invariants:
//! - Strict fail-closed lineage check: `from_snapshot_id` must be a direct ancestor of
//!   `to_snapshot_id` along an unbroken `parent_snapshot_id` chain.
//! - Pure `replace` operations along `(from, to]` short-circuit with zero rows and zero
//!   manifest/data-file I/O. Mixed chains (e.g. `append` followed by `replace`) fall back to full
//!   file-level diff so `rows(from) + diff(from, to) == rows(to)`.
//! - Equality delete files (`content == 2`) fail closed.
//! - Surviving data files whose position deletes / v3 Puffin deletion vectors grew emit only rows
//!   in `del_to \ del_from` with `_weight = -1`, skipping disjoint row groups and stripes without
//!   reading them; non-monotonic deletes (`!(del_from ⊆ del_to)`) fail closed.
//! - Cross-snapshot schema evolution resolves deleted `from` files against `to`'s schema by Iceberg
//!   `field_id` / `name_mapping`, failing closed on incompatible type changes.

use std::any::Any;
use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use roaring::RoaringTreemap;

use super::IcebergAdaptedMorsel;
use super::IcebergTableSource;
use super::TrackedFile;
use super::evolution::FileColumnSource;
use super::evolution::build_file_column_mapping;
use super::goose_file;
use super::goose_file::GooseScanPlanner;
use super::goose_file::IcebergGooseMorsel;
use super::goose_file::deleted_in_range;
use super::morsel;
use super::morsel::PhysicalColumns;
use super::morsel::stream_adapted_iceberg_morsel;
use super::normalize_data_file_key;
use crate::credentials::StorageCredentials;
use crate::error::IoError;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergSnapshot;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::parquet_reader::parquet_supports_exact_filter;
use crate::parquet_reader::parquet_supports_exact_runtime_filter;
use crate::prefetch::ObjectStoreScanOptions;
use crate::runtime_filter::RuntimeFilter;
use crate::runtime_filter::RuntimeFilterKind;
use crate::stats::ColumnStats;
use crate::stats::can_prune_with_filters;
use crate::table_source::IoMorsel;
use crate::table_source::ObjectStoreMorselContext;
use crate::table_source::ParquetMorsel;
use crate::table_source::ScanPlanStats;
use crate::table_source::TableSource;

/// Trailing virtual column carrying the Iceberg data file path.
pub const DIFF_COL_FILE: &str = "_file";
/// Trailing virtual column carrying the 0-based row position within `_file`.
pub const DIFF_COL_POS: &str = "_pos";
/// Trailing virtual column carrying `+1` (inserted) or `-1` (deleted).
pub const DIFF_COL_WEIGHT: &str = "_weight";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiffTaskKind {
    Added,
    Deleted,
    SurvivingDeltaDeleted,
}

#[derive(Clone)]
enum RowFilterMode {
    /// Emit rows NOT in `delete_positions`.
    Exclude(Option<Arc<RoaringTreemap>>),
    /// Emit ONLY rows in `keep_positions` (e.g. `del_to \ del_from` for a surviving file).
    Include(Arc<RoaringTreemap>),
}

struct DiffFileTask {
    kind: DiffTaskKind,
    tracked: TrackedFile,
    lineage: (Option<i64>, i64),
    weight: i64,
    row_filter: RowFilterMode,
}

struct SnapshotLiveState {
    order: Vec<String>,
    files: HashMap<String, (TrackedFile, (Option<i64>, i64))>,
    pos_deletes: HashMap<String, Arc<RoaringTreemap>>,
}

/// Stateless [`TableSource`] scanning row-level changes between two Apache Iceberg snapshots.
pub struct IcebergDiffTableSource {
    name: String,
    to_source: IcebergTableSource,
    schema: Schema,
    from_snapshot_id: Option<i64>,
    to_snapshot_id: Option<i64>,
    operations: Vec<String>,
    is_pure_replace: bool,
    tasks: Vec<DiffFileTask>,
}

impl IcebergDiffTableSource {
    /// Opens an incremental diff scan over a local path or remote object-storage Iceberg table.
    ///
    /// - `from_snapshot_id = None`: initial full load of `to_snapshot_id` (`_weight = +1`).
    /// - `to_snapshot_id = None`: resolves to the table's `current_snapshot_id`.
    pub fn open_location(
        name: impl Into<String>,
        location: &str,
        from_snapshot_id: Option<i64>,
        to_snapshot_id: Option<i64>,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let name = name.into();
        let to_source =
            IcebergTableSource::open_location(name.clone(), location, to_snapshot_id, credentials)?;
        Self::from_to_source(name, to_source, from_snapshot_id, to_snapshot_id)
    }

    /// Convenience wrapper for opening a local Iceberg directory diff scan.
    pub fn open_local(
        name: impl Into<String>,
        table_dir: &Path,
        from_snapshot_id: Option<i64>,
        to_snapshot_id: Option<i64>,
    ) -> exn::Result<Self, IoError> {
        Self::open_location(
            name,
            &table_dir.to_string_lossy(),
            from_snapshot_id,
            to_snapshot_id,
            StorageCredentials::default(),
        )
    }

    fn from_to_source(
        name: String,
        to_source: IcebergTableSource,
        from_snapshot_id: Option<i64>,
        requested_to_snapshot_id: Option<i64>,
    ) -> exn::Result<Self, IoError> {
        // 1. Validate no user column collides with the reserved virtual diff columns.
        for field in &to_source.schema.fields {
            if field.name.eq_ignore_ascii_case(DIFF_COL_FILE)
                || field.name.eq_ignore_ascii_case(DIFF_COL_POS)
                || field.name.eq_ignore_ascii_case(DIFF_COL_WEIGHT)
            {
                exn::bail!(IoError::invalid_sql(format!(
                    "Iceberg table column '{}' conflicts with reserved diff column",
                    field.name
                )));
            }
        }
        let mut diff_fields = to_source.schema.fields.clone();
        diff_fields.push(Field::new(DIFF_COL_FILE, DataType::Utf8, false));
        diff_fields.push(Field::new(DIFF_COL_POS, DataType::Int64, false));
        diff_fields.push(Field::new(DIFF_COL_WEIGHT, DataType::Int64, false));
        let schema = Schema::new(diff_fields);

        // `IcebergTableSource::current_snapshot_id` reflects the table metadata's current
        // snapshot; when the caller pinned an explicit `to_snapshot_id`, `open_location` has
        // already validated that snapshot and loaded its schema/manifests.
        let resolved_to = requested_to_snapshot_id.or(to_source.current_snapshot_id);
        let Some(to_id) = resolved_to else {
            if let Some(from_id) = from_snapshot_id {
                exn::bail!(IoError::invalid_sql(format!(
                    "Iceberg snapshot {from_id} is not an ancestor of empty table"
                )));
            }
            return Ok(Self {
                name,
                to_source,
                schema,
                from_snapshot_id,
                to_snapshot_id: None,
                operations: Vec::new(),
                is_pure_replace: false,
                tasks: Vec::new(),
            });
        };

        // 2. Validate snapshot ancestry and check for identical snapshot or pure replace.
        if from_snapshot_id == Some(to_id) {
            return Ok(Self {
                name,
                to_source,
                schema,
                from_snapshot_id,
                to_snapshot_id: Some(to_id),
                operations: Vec::new(),
                is_pure_replace: false,
                tasks: Vec::new(),
            });
        }

        let (operations, is_pure_replace) = if let Some(from_id) = from_snapshot_id {
            let ops = collect_ancestor_operations(&to_source.snapshots, from_id, to_id)?;
            let pure_replace = !ops.is_empty() && ops.iter().all(|op| op == "replace");
            (ops, pure_replace)
        } else {
            (Vec::new(), false)
        };

        if is_pure_replace {
            return Ok(Self {
                name,
                to_source,
                schema,
                from_snapshot_id,
                to_snapshot_id: Some(to_id),
                operations,
                is_pure_replace: true,
                tasks: Vec::new(),
            });
        }

        // 3. Collect live files & resolved position deletes for `to` (and `from`, if set).
        let to_live = collect_snapshot_live_state(&to_source)?;
        let tasks = if let Some(from_id) = from_snapshot_id {
            let from_source = to_source.at_snapshot(&format!("{name}#from"), from_id)?;
            let from_live = collect_snapshot_live_state(&from_source)?;
            build_dual_snapshot_tasks(from_live, to_live)?
        } else {
            to_live
                .order
                .into_iter()
                .map(|key| {
                    let (tracked, lineage) = to_live.files.get(&key).expect("ordered key").clone();
                    let del = to_live.pos_deletes.get(&key).cloned();
                    DiffFileTask {
                        kind: DiffTaskKind::Added,
                        tracked,
                        lineage,
                        weight: 1,
                        row_filter: RowFilterMode::Exclude(del),
                    }
                })
                .collect()
        };

        Ok(Self {
            name,
            to_source,
            schema,
            from_snapshot_id,
            to_snapshot_id: Some(to_id),
            operations,
            is_pure_replace: false,
            tasks,
        })
    }

    /// Configures remote object-store scan options on the underlying Iceberg reader.
    pub fn with_object_store_options(mut self, opts: ObjectStoreScanOptions) -> Self {
        self.to_source.object_store_opts = opts;
        self
    }

    pub fn from_snapshot_id(&self) -> Option<i64> {
        self.from_snapshot_id
    }

    pub fn to_snapshot_id(&self) -> Option<i64> {
        self.to_snapshot_id
    }

    pub fn is_pure_replace(&self) -> bool {
        self.is_pure_replace
    }

    pub fn operations(&self) -> &[String] {
        &self.operations
    }

    pub fn added_file_count(&self) -> usize {
        self.tasks
            .iter()
            .filter(|t| t.kind == DiffTaskKind::Added)
            .count()
    }

    pub fn deleted_file_count(&self) -> usize {
        self.tasks
            .iter()
            .filter(|t| t.kind == DiffTaskKind::Deleted)
            .count()
    }

    pub fn surviving_delta_delete_file_count(&self) -> usize {
        self.tasks
            .iter()
            .filter(|t| t.kind == DiffTaskKind::SurvivingDeltaDeleted)
            .count()
    }

    /// Number of Parquet / `.goose` file footers read by this source so far.
    pub fn footer_reads(&self) -> usize {
        self.to_source
            .footer_reads
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn plan_diff_scan(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        let mut stats = ScanPlanStats::default();
        if self.tasks.is_empty()
            || runtime_filters
                .iter()
                .any(|rf| matches!(rf.kind, RuntimeFilterKind::Empty))
        {
            return Ok((Vec::new(), stats));
        }

        let proj_indices: Vec<usize> = projection
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..self.schema.len()).collect());
        let proj_opt = projection.map(<[usize]>::to_vec);
        let rf_arc = Arc::new(runtime_filters.to_vec());
        let sf_arc = Arc::new(filters.to_vec());
        let table_col_count = self.to_source.schema.len();
        let stride = morsel_size.max(1);

        let mut parquet_morsels: Vec<IoMorsel> = Vec::new();
        let mut goose_planner = GooseScanPlanner::new(None);

        for task in &self.tasks {
            // Prune files using exact virtual column stats (`_file`, `_weight`) before opening
            // any file footer.
            if !filters.is_empty() {
                let mut virtual_stats = vec![None; self.schema.len()];
                virtual_stats[table_col_count] = Some(ColumnStats::exact(ScalarValue::Utf8(
                    task.tracked.file.file_path.clone(),
                )));
                virtual_stats[table_col_count + 2] =
                    Some(ColumnStats::exact(ScalarValue::Int64(task.weight)));
                if can_prune_with_filters(filters, &self.schema, &virtual_stats) {
                    continue;
                }
            }

            let df = &task.tracked.file;
            let resolved_key = resolve_iceberg_location(
                &self.to_source.table_dir,
                Some(&self.to_source.table_location),
                &df.file_path,
            );
            let (delete_positions, keep_positions) = match &task.row_filter {
                RowFilterMode::Exclude(del) => (del.clone(), None),
                RowFilterMode::Include(keep) => (None, Some(Arc::clone(keep))),
            };

            if IcebergDataFormat::of_manifest(&df.file_format) == Some(IcebergDataFormat::Goose) {
                self.to_source.plan_goose_diff_file(
                    &resolved_key,
                    &task.tracked,
                    task.lineage,
                    &self.schema,
                    &proj_indices,
                    filters,
                    runtime_filters,
                    &rf_arc,
                    task.weight,
                    delete_positions,
                    keep_positions,
                    &mut goose_planner,
                    &mut stats,
                )?;
                continue;
            }

            let known_len = (df.file_size_in_bytes > 0).then_some(df.file_size_in_bytes as u64);
            let footer = self
                .to_source
                .load_footer_cached(&resolved_key, known_len)?;
            let meta = footer.metadata.as_ref();
            let part_spec = self.to_source.partition_specs.get(&task.tracked.spec_id);

            let (mut column_sources, _) = build_file_column_mapping(
                meta,
                &self.to_source.schema,
                &self.to_source.ice_fields,
                self.to_source.name_mapping.as_deref(),
                df,
                part_spec,
                task.lineage,
            )?;
            let mut cache = crate::parquet_variant::ArrowScanCache::default();
            for (source, field) in column_sources.iter_mut().zip(&self.to_source.ice_fields) {
                if let FileColumnSource::Nested { root, leaves } = source
                    && field.field_type.is_object()
                {
                    let first = leaves.first().copied().ok_or_else(|| {
                        IoError::data_corruption("Iceberg nested root has no leaves")
                    })?;
                    *leaves = cache.select_iceberg_children(
                        meta,
                        *root,
                        first,
                        field,
                        self.to_source.name_mapping.as_ref(),
                    )?;
                }
            }
            column_sources.push(FileColumnSource::Constant(ScalarValue::Utf8(
                df.file_path.clone(),
            )));
            column_sources.push(FileColumnSource::Lineage {
                file_col_idx: None,
                fallback: Some(0),
                add_position: true,
            });
            column_sources.push(FileColumnSource::Constant(ScalarValue::Int64(task.weight)));

            let (file_schema, _) = crate::parquet_variant::top_level_parquet_schema_lenient(meta)?;
            let resolved_key_arc: Arc<str> = Arc::from(resolved_key.as_str());
            let template = ParquetMorsel {
                file_key: resolved_key_arc,
                row_group_idx: 0,
                start_row_in_rg: 0,
                num_rows: 0,
                rg_file_row_offset: 0,
                rg_planned_bytes: 0,
                rg_rows: 0,
                projection: None,
                struct_leaf_paths: None,
                full_schema: Arc::new(file_schema),
                delete_positions: None,
                cached_reader: None,
                cached_metadata: Some(Arc::clone(&footer.metadata)),
                exactness: footer.exactness.clone(),
                pread_file: footer.local.clone(),
                runtime_filters: Arc::default(),
                scan_filters: Arc::default(),
                filter_feedback: None,
                object_store: self.to_source.store.as_ref().map(|store| {
                    Box::new(ObjectStoreMorselContext {
                        file_metadata: Arc::clone(&footer.metadata),
                        file_len: footer.file_len,
                        store: Arc::clone(store),
                        opts: self.to_source.object_store_opts.clone(),
                        prefetch_ticket: None,
                    })
                }),
            };
            let physical = Arc::new(PhysicalColumns {
                projected: Default::default(),
                template,
                metadata: Arc::clone(&footer.metadata),
                cache,
            });
            let col_sources_arc = Arc::new(column_sources);

            let mut rg_offset = 0u64;
            for rg_idx in 0..meta.num_row_groups() {
                let rg = meta.row_group(rg_idx);
                let rg_rows = usize::try_from(rg.num_rows().max(0)).unwrap_or(0);
                let cur_offset = rg_offset;
                rg_offset = rg_offset.saturating_add(rg_rows as u64);
                stats.total_row_groups += 1;
                if rg_rows == 0 {
                    stats.pruned_row_groups += 1;
                    continue;
                }
                if let Some(keep) = keep_positions.as_deref() {
                    if deleted_in_range(keep, cur_offset, rg_rows as u64) == 0 {
                        stats.pruned_row_groups += 1;
                        continue;
                    }
                } else if let Some(del) = delete_positions.as_deref()
                    && deleted_in_range(del, cur_offset, rg_rows as u64) >= rg_rows as u64
                {
                    stats.pruned_row_groups += 1;
                    continue;
                }

                let rg_planned_bytes = rg.compressed_size().max(0) as u64;
                stats.bytes_scanned = stats.bytes_scanned.saturating_add(rg_planned_bytes);
                for start in (0..rg_rows).step_by(stride) {
                    let count = (rg_rows - start).min(stride);
                    parquet_morsels.push(IoMorsel::custom(IcebergAdaptedMorsel {
                        pages: None,
                        projected: None,
                        file_key: resolved_key.clone(),
                        row_group_idx: rg_idx,
                        start_row_in_rg: start,
                        num_rows: count,
                        rg_file_row_offset: cur_offset,
                        rg_rows,
                        rg_planned_bytes,
                        projection: proj_opt.clone(),
                        full_schema: self.schema.clone(),
                        physical: Arc::clone(&physical),
                        column_sources: Arc::clone(&col_sources_arc),
                        delete_positions: delete_positions.clone(),
                        keep_positions: keep_positions.clone(),
                        eq_deletes: Arc::default(),
                        runtime_filters: Arc::clone(&rf_arc),
                        scan_filters: Arc::clone(&sf_arc),
                    }));
                }
            }
        }

        let goose_morsels = goose_planner.finish(
            self.to_source.store.as_ref(),
            &self.to_source.object_store_opts,
        )?;
        parquet_morsels.extend(goose_morsels);
        Ok((parquet_morsels, stats))
    }
}

/// Walks backwards from `to_id` along `parent_snapshot_id` to `from_id`, returning the
/// chronological list of snapshot operations in `(from_id, to_id]`.
///
/// Fails closed if `from_id` is missing, expired, on another branch, or if any intermediate
/// ancestor is missing or cyclic.
fn collect_ancestor_operations(
    snapshots: &[IcebergSnapshot],
    from_id: i64,
    to_id: i64,
) -> exn::Result<Vec<String>, IoError> {
    let by_id: HashMap<i64, &IcebergSnapshot> =
        snapshots.iter().map(|s| (s.snapshot_id, s)).collect();
    if !by_id.contains_key(&from_id) {
        exn::bail!(IoError::invalid_sql(format!(
            "Iceberg snapshot {from_id} not found in table metadata (expired or unknown)"
        )));
    }
    let mut visited = HashSet::new();
    let mut ops_rev = Vec::new();
    let mut cur = to_id;
    loop {
        if !visited.insert(cur) {
            exn::bail!(IoError::data_corruption(format!(
                "Cycle detected in Iceberg snapshot parent chain at snapshot {cur}"
            )));
        }
        let Some(snap) = by_id.get(&cur) else {
            exn::bail!(IoError::invalid_sql(format!(
                "Iceberg snapshot {from_id} is not a direct ancestor of snapshot {to_id} (missing intermediate snapshot {cur})"
            )));
        };
        let op = snap
            .summary
            .get("operation")
            .map(String::as_str)
            .unwrap_or("unknown");
        ops_rev.push(op.to_owned());
        match snap.parent_snapshot_id {
            Some(parent) if parent == from_id => {
                ops_rev.reverse();
                return Ok(ops_rev);
            }
            Some(parent) => cur = parent,
            None => {
                exn::bail!(IoError::invalid_sql(format!(
                    "Iceberg snapshot {from_id} is not a direct ancestor of snapshot {to_id}"
                )));
            }
        }
    }
}

fn collect_snapshot_live_state(
    source: &IcebergTableSource,
) -> exn::Result<SnapshotLiveState, IoError> {
    let mut order = Vec::new();
    let mut files: HashMap<String, (TrackedFile, (Option<i64>, i64))> = HashMap::new();
    let mut legacy_pos = Vec::new();
    let mut legacy_eq = Vec::new();

    for &m_idx in &source.data_manifest_indices {
        let parsed = source.load_manifest_cached(m_idx)?;
        legacy_pos.extend(parsed.pos_deletes.iter().cloned());
        legacy_eq.extend(parsed.eq_deletes.iter().cloned());
        for (tracked, origin) in &parsed.data {
            let key = normalize_data_file_key(
                &source.table_dir,
                Some(&source.table_location),
                &tracked.file.file_path,
            );
            if let std::collections::hash_map::Entry::Vacant(slot) = files.entry(key.clone()) {
                order.push(key);
                slot.insert((tracked.clone(), origin.lineage));
            }
        }
    }

    let (_, candidate_eq) = source.collect_candidate_deletes(&legacy_pos, &legacy_eq, &[])?;
    if !candidate_eq.is_empty() {
        exn::bail!(IoError::invalid_sql(
            "Iceberg incremental diff scan does not support equality delete files"
        ));
    }

    let surviving_refs: Vec<(String, &TrackedFile)> =
        order.iter().map(|k| (k.clone(), &files[k].0)).collect();
    let resolved =
        source.resolve_deletes_for_surviving_files(&surviving_refs, &legacy_pos, &[], &[])?;
    if !resolved.eq.is_empty() {
        exn::bail!(IoError::invalid_sql(
            "Iceberg incremental diff scan does not support equality delete files"
        ));
    }

    Ok(SnapshotLiveState {
        order,
        files,
        pos_deletes: resolved.pos,
    })
}

fn build_dual_snapshot_tasks(
    from_live: SnapshotLiveState,
    to_live: SnapshotLiveState,
) -> exn::Result<Vec<DiffFileTask>, IoError> {
    let empty_bitmap = RoaringTreemap::new();
    let mut tasks = Vec::new();

    // 1. Deleted files (present in `from`, absent in `to`) -> emit `-1` minus `from` deletes.
    for key in &from_live.order {
        if !to_live.files.contains_key(key) {
            let (tracked, lineage) = from_live.files[key].clone();
            let del = from_live.pos_deletes.get(key).cloned();
            tasks.push(DiffFileTask {
                kind: DiffTaskKind::Deleted,
                tracked,
                lineage,
                weight: -1,
                row_filter: RowFilterMode::Exclude(del),
            });
        }
    }

    // 2. Added files & surviving files with newly added position deletes / Puffin DVs.
    for key in &to_live.order {
        let (tracked, lineage) = to_live.files[key].clone();
        if !from_live.files.contains_key(key) {
            let del = to_live.pos_deletes.get(key).cloned();
            tasks.push(DiffFileTask {
                kind: DiffTaskKind::Added,
                tracked,
                lineage,
                weight: 1,
                row_filter: RowFilterMode::Exclude(del),
            });
        } else {
            let del_from = from_live
                .pos_deletes
                .get(key)
                .map_or(&empty_bitmap, Arc::as_ref);
            let del_to = to_live
                .pos_deletes
                .get(key)
                .map_or(&empty_bitmap, Arc::as_ref);
            if del_from == del_to {
                continue;
            }
            if !del_from.is_subset(del_to) {
                exn::bail!(IoError::data_corruption(format!(
                    "Non-monotonic position deletes on surviving Iceberg data file '{}'",
                    tracked.file.file_path
                )));
            }
            let del_delta = del_to - del_from;
            if !del_delta.is_empty() {
                tasks.push(DiffFileTask {
                    kind: DiffTaskKind::SurvivingDeltaDeleted,
                    tracked,
                    lineage,
                    weight: -1,
                    row_filter: RowFilterMode::Include(Arc::new(del_delta)),
                });
            }
        }
    }

    Ok(tasks)
}

impl TableSource for IcebergDiffTableSource {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> &Schema {
        &self.schema
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(
            self.tasks
                .iter()
                .map(|t| u64::try_from(t.tracked.file.file_size_in_bytes).unwrap_or(0))
                .sum(),
        )
    }

    fn supports_exact_filter(&self, expr: &Expr) -> bool {
        parquet_supports_exact_filter(&self.schema, expr)
    }

    fn supports_exact_runtime_filter(&self, rf: &RuntimeFilter) -> bool {
        parquet_supports_exact_runtime_filter(&self.schema, rf)
    }

    fn supports_unprojected_filters(&self) -> bool {
        true
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_diff_scan(projection, filters, &[], morsel_size)
    }

    fn plan_morsels_with_runtime_filters(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_diff_scan(projection, filters, runtime_filters, morsel_size)
    }

    fn plan_morsels_for_drivers(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        runtime_filters: &[RuntimeFilter],
        morsel_size: usize,
        _drivers: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.plan_diff_scan(projection, filters, runtime_filters, morsel_size)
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
    ) -> exn::Result<Option<Box<dyn goose_vector::MorselBatchCursor>>, IoError> {
        if let Some(goose) = morsel.downcast_custom::<IcebergGooseMorsel>() {
            let inner =
                goose
                    .file
                    .source
                    .open_morsel_cursor(&goose.inner, batch_size, max_window_bytes)?;
            return Ok(goose_file::wrap_adapted_goose_cursor(goose, inner));
        }
        if let Some(adapted) = morsel.downcast_custom::<IcebergAdaptedMorsel>() {
            return Ok(Some(Box::new(morsel::AdaptedIcebergCursor::new(
                adapted,
                batch_size,
                max_window_bytes,
            ))));
        }
        Err(IoError::internal("Unexpected morsel type in IcebergDiffTableSource").into())
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
        max_window_bytes: usize,
        on_batch: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        if let Some(adapted) = morsel.downcast_custom::<IcebergAdaptedMorsel>() {
            return stream_adapted_iceberg_morsel(adapted, batch_size, max_window_bytes, on_batch);
        }
        if let Some(goose) = morsel.downcast_custom::<IcebergGooseMorsel>() {
            return goose_file::stream_goose_morsel(goose, batch_size, max_window_bytes, on_batch);
        }
        Err(IoError::internal("Unexpected morsel type in IcebergDiffTableSource").into())
    }
}
