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

//! Pipeline sources: table scans with pushed projections and runtime filters, unions,
//! and materialized children.

use std::collections::HashSet;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_vector::BloomFilter;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::MorselCursor;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;
use goose_vector::ScanMorsels;
use goose_vector::TableSource;
use goose_vector::Vector;
use parking_lot::Mutex;

use crate::ProfileOperatorKind as Kind;
use crate::ProfileRuntimeFilterMeta as RfMeta;
use crate::config::ExecutionConfig;
use crate::engine::ExecutionContext;
use crate::engine::buffer_batches;
use crate::engine::execute_node_stream;
use crate::engine::grouping::GroupingRequest;
use crate::engine::grouping::compute_step_needed_cols;
use crate::engine::grouping::execute_grouping_filtered;
use crate::engine::pipeline::Rank;
use crate::engine::pipeline::scan_bloom::BloomFilteredTableSource;
use crate::engine::pipeline::scan_bloom::CompiledScanBloom;
pub use crate::engine::pipeline::scan_bloom::runtime_filter_from_scan_key_set;
pub use crate::engine::pipeline::scan_bloom::utf8_runtime_filter_from_scan_bloom;
pub(crate) use crate::engine::pipeline::scan_topn::ScanTopN;
use crate::engine::pipeline::sorted_join_source::build_asof_source;
use crate::engine::pipeline::union::execute_filtered_union;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::sort::TopNCutoff;
use crate::planner::PhysicalPlan;
use crate::stage::StageScanBloom;
use crate::stage::StageWorkLease;
use crate::stage::StaticWorkLease;
use crate::stage::WorkLeaseUnitKind;

/// Push join-key-only drops through the initial chain of probes to the scan.
fn fold_elided_join_projections(
    spec: &TableScanSpec,
    steps: &mut [StreamStep],
) -> exn::Result<Option<Vec<usize>>, ExecError> {
    let mut has_drop = false;
    let prefix = steps
        .iter()
        .take_while(|step| match step {
            StreamStep::ElidedJoinProject { left_indices, .. } => {
                has_drop |= left_indices.is_some();
                true
            }
            StreamStep::HashJoinProbe {
                table,
                residual_filter: None,
                ..
            } => !crate::operators::hash_join::emits_build_after_probe(table.join_type),
            _ => false,
        })
        .count();
    if !has_drop {
        return Ok(spec.projection.clone());
    }
    let scan = spec.try_projected_schema().map_err(ExecError::from)?;
    let schema_at = |after: usize| -> &Schema {
        if after == 0 {
            return &scan;
        }
        match &steps[after - 1] {
            StreamStep::ElidedJoinProject { output_schema, .. }
            | StreamStep::HashJoinProbe { output_schema, .. } => output_schema,
            _ => unreachable!(),
        }
    };
    let mut needed: Vec<usize> = (0..schema_at(prefix).len()).collect();
    let mut rewrites = Vec::with_capacity(prefix);
    for i in (0..prefix).rev() {
        let input = schema_at(i);
        let mut left_out = Vec::new();
        let mut right_out = Vec::new();
        let (keys, full_right) = match &steps[i] {
            StreamStep::ElidedJoinProject { left_indices, .. } => {
                left_out.extend(
                    needed
                        .iter()
                        .map(|&slot| left_indices.as_ref().map_or(slot, |l| l[slot])),
                );
                (&[][..], Some(0))
            }
            StreamStep::HashJoinProbe {
                table,
                probe_keys,
                probe_schema,
                output_projection,
                ..
            } => {
                for &slot in &needed {
                    let (left, right) = crate::planner::properties::join_input_slots(
                        slot,
                        probe_schema.len(),
                        output_projection.as_ref(),
                    );
                    left_out.extend(left);
                    right_out.extend(right);
                }
                let full_right =
                    if matches!(table.join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
                        Some(0)
                    } else {
                        table
                            .right_col_map
                            .is_none()
                            .then_some(table.build_batch.columns.len())
                    };
                (probe_keys.as_slice(), full_right)
            }
            _ => unreachable!(),
        };
        let output = Arc::new(schema_at(i + 1).project(&needed).map_err(ExecError::from)?);
        needed.clone_from(&left_out);
        let mut refs = HashSet::new();
        for key in keys {
            key.referenced_column_ids(&mut refs);
        }
        for key in refs {
            let Some(slot) = input.index_of_id(key) else {
                return Ok(spec.projection.clone());
            };
            needed.push(slot);
        }
        needed.sort_unstable();
        needed.dedup();
        let mut positions = vec![0; input.len()];
        for (position, &slot) in needed.iter().enumerate() {
            positions[slot] = position;
        }
        for slot in &mut left_out {
            *slot = positions[*slot];
        }
        let identity = left_out.iter().copied().eq(0..needed.len())
            && full_right.is_some_and(|n| right_out.iter().copied().eq(0..n));
        let projection = (!identity).then_some((left_out, right_out));
        rewrites.push((
            input.project(&needed).map_err(ExecError::from)?,
            output,
            projection,
        ));
    }
    // Commit only after every probe key resolved, so a refused fold keeps the original chain.
    for (step, (input, output, projection)) in steps.iter_mut().zip(rewrites.into_iter().rev()) {
        match step {
            StreamStep::ElidedJoinProject {
                left_indices,
                output_schema,
                ..
            } => {
                *left_indices = projection.map(|(left, _)| left);
                *output_schema = output;
            }
            StreamStep::HashJoinProbe {
                probe_schema,
                output_schema,
                output_projection,
                ..
            } => {
                *probe_schema = input;
                *output_schema = output;
                *output_projection = projection;
            }
            _ => unreachable!(),
        }
    }
    if let Some(original) = &spec.projection {
        for slot in &mut needed {
            *slot = original[*slot];
        }
    }
    Ok((!needed.iter().copied().eq(0..spec.schema.len())).then_some(needed))
}

/// A whole file holds at most this multiple of one worker's average bytes. Placement fills
/// owners to 125% of the average before any overflows, so an owner exceeds that by at most
/// one such file, while every worker opens only its own files instead of every footer.
const MAX_WHOLE_FILE_SKEW: u128 = 2;

/// Which of `files` this worker owns, placed with the stage's range placement as ranges
/// that are never subdivided. Every worker computes the same owners from the same listing,
/// so the owners partition the files. Declines a listing with fewer files than workers,
/// which would leave a worker idle, or with a file larger than `MAX_WHOLE_FILE_SKEW`
/// workers' average share.
pub(crate) fn owned_whole_files(
    files: &[(&str, u64)],
    ring: &[u64],
    shard: usize,
    shared_cache: bool,
    pool: Option<Arc<crate::memory_pool::MemoryPool>>,
) -> exn::Result<Option<Vec<bool>>, ExecError> {
    let bytes = |size: u64| u128::from(size.max(1));
    let total: u128 = files.iter().map(|&(_, size)| bytes(size)).sum();
    let largest = files.iter().map(|&(_, size)| bytes(size)).max();
    if files.len() < ring.len()
        || largest.is_none_or(|largest| largest * ring.len() as u128 > total * MAX_WHOLE_FILE_SKEW)
    {
        return Ok(None);
    }
    crate::engine::affinity::Placements::owned_files(files, ring, shard, shared_cache, pool)
        .map(Some)
}

/// The scan column carrying a global TopN's primary key, with the cutoff its drivers share.
struct LeasedMorselCursor {
    source: Arc<dyn TableSource>,
    slots: Vec<Mutex<Vec<IoMorsel>>>,
    client: Arc<dyn StageWorkLease>,
    buffered: Mutex<VecDeque<IoMorsel>>,
    estimated: usize,
}

impl MorselCursor for LeasedMorselCursor {
    fn estimated_splits(&self) -> usize {
        self.estimated.max(1)
    }

    fn next(
        &self,
        _driver: usize,
        _max_window_bytes: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> exn::Result<Option<(IoMorsel, usize)>, IoError> {
        loop {
            if cancelled() {
                return Err(exn::Exn::new(IoError::new(
                    goose_ir::ErrorCode::Cancelled,
                    "Dynamic scan cancelled",
                )));
            }
            if let Some(morsel) = self.buffered.lock().pop_front() {
                return Ok(Some((morsel, 0)));
            }
            let Some(unit_id) = self
                .client
                .next_unit()
                .map_err(|e| exn::Exn::new(IoError::new(e.code, e.message.clone())))?
            else {
                return Ok(None);
            };
            let Some(slot) = self.slots.get(unit_id as usize) else {
                continue;
            };
            let mut unit_morsels = std::mem::take(&mut *slot.lock());
            if !unit_morsels.is_empty() {
                self.source.arm_morsels(&unit_morsels);
                let mut iter = unit_morsels.drain(..);
                if let Some(first) = iter.next() {
                    let mut buf = self.buffered.lock();
                    for rest in iter {
                        buf.push_back(rest);
                    }
                    return Ok(Some((first, 0)));
                }
            }
        }
    }
}

struct LeasedFileCursor {
    source: Arc<dyn TableSource>,
    projection: Option<Vec<usize>>,
    scan_fields: Option<Vec<goose_ir::ScanField>>,
    filter_scan_fields: Option<Vec<goose_ir::ScanField>>,
    filters: Vec<Expr>,
    runtime_filters: Vec<RuntimeFilter>,
    shared_count: usize,
    morsel_size: usize,
    target_drivers: usize,
    total_files: usize,
    prefetch_limit: Option<usize>,
    client: Arc<dyn StageWorkLease>,
    buffered: Mutex<VecDeque<IoMorsel>>,
    estimated: usize,
}

impl MorselCursor for LeasedFileCursor {
    fn estimated_splits(&self) -> usize {
        self.estimated.max(1)
    }

    fn next(
        &self,
        _driver: usize,
        max_window_bytes: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> exn::Result<Option<(IoMorsel, usize)>, IoError> {
        let effective_limit = Some(
            self.prefetch_limit
                .map_or(max_window_bytes, |limit| limit.min(max_window_bytes)),
        );
        loop {
            if cancelled() {
                return Err(exn::Exn::new(IoError::new(
                    goose_ir::ErrorCode::Cancelled,
                    "Dynamic scan cancelled",
                )));
            }
            if let Some(morsel) = self.buffered.lock().pop_front() {
                return Ok(Some((morsel, 0)));
            }
            let leased = self
                .client
                .next_batch(16)
                .map_err(|e| exn::Exn::new(IoError::new(e.code, e.message.clone())))?;
            if leased.is_empty() {
                return Ok(None);
            }
            let mut mask = vec![false; self.total_files];
            let mut any = false;
            for idx in leased {
                if let Some(slot) = mask.get_mut(idx as usize) {
                    *slot = true;
                    any = true;
                }
            }
            if !any {
                continue;
            }
            let opened = self.source.plan_worker_files(
                goose_vector::ScanPlanRequest::new(
                    self.projection.as_deref(),
                    &self.filters,
                    self.morsel_size,
                )
                .with_scan_fields(self.scan_fields.as_deref())
                .with_filter_scan_fields(self.filter_scan_fields.as_deref())
                .with_runtime_filters(&self.runtime_filters)
                .with_drivers(self.target_drivers)
                .with_prefetch_limit(effective_limit),
                self.shared_count,
                &mut |files| (files.len() == mask.len()).then(|| mask.clone()),
            )?;
            let Some((morsels, _)) = opened else {
                continue;
            };
            if morsels.is_empty() {
                continue;
            }
            self.source.arm_morsels(&morsels);
            let mut buf = self.buffered.lock();
            let mut iter = morsels.into_iter();
            let first = iter.next();
            buf.extend(iter);
            if let Some(morsel) = first {
                return Ok(Some((morsel, 0)));
            }
        }
    }
}

pub(crate) fn build_scan_source(
    spec: &TableScanSpec,
    steps: &mut Vec<StreamStep>,
    mut runtime_filters: Vec<RuntimeFilter>,
    cutoff: Option<&Arc<TopNCutoff>>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'static>, ExecError> {
    let prefetch_limit = ctx
        .memory_pool
        .as_ref()
        .filter(|p| p.is_bounded())
        .map(|p| p.limit_bytes() / 8);
    for set in &spec.key_sets {
        if let Some(filter) = runtime_filter_from_scan_key_set(spec.schema.field(set.slot), set) {
            // Local join IDs start at one. Zero marks a completed exchange in scan feedback.
            runtime_filters.push(filter.with_producer_join_id(0).advisory());
        }
    }
    let mut deferred_blooms: Vec<&StageScanBloom> = Vec::new();
    if let Some(policy) = &ctx.stage_split_policy {
        for bloom in &policy.extended_scan_blooms {
            if bloom.table_name != spec.table_name {
                continue;
            }
            if bloom.col_slots.len() == 1
                && let Some(field) = spec.schema.fields.get(bloom.col_slots[0] as usize)
                && let Some(rf) = utf8_runtime_filter_from_scan_bloom(field, bloom)
            {
                runtime_filters.push(rf.with_producer_join_id(0).advisory());
            } else {
                deferred_blooms.push(bloom);
            }
        }
    }
    let _deadline = ctx.config.query_deadline.enter();
    let metrics = OperatorMetrics::new_arc();
    ctx.register_operator(&metrics);
    let ctx = &ctx.for_operator(&metrics);
    let _flow_op = crate::flow::enter_op(&metrics);
    let raw_ts = ctx.catalog.get(&spec.table_name).ok_or_else(|| {
        ExecError::table_not_found(format!("Table '{}' not found in catalog", spec.table_name))
    })?;
    // Only the committed exchange domain and static predicates are shared
    // across shards. Keep them together for scan sizing and ownership.
    runtime_filters.sort_by_key(|rf| rf.producer_join_id != Some(0));
    let shared_count = runtime_filters.partition_point(|rf| rf.producer_join_id == Some(0));
    let active_work_lease = ctx
        .stage_split_policy
        .as_ref()
        .and_then(|p| p.work_lease.as_ref())
        .filter(|l| !l.is_static)
        .filter(|_| ctx.worker_shard.is_some_and(|(_, width)| width > 1));
    // Dynamic Morsels work-leasing with worker-local runtime filters may replan
    // boundary-shifted subdivisions under shared filters and apply local RFs in
    // `StreamStep::RuntimeFilter`. Keep elided-join key columns in the scan
    // output so stream-level exact RFs can resolve them before `ElidedJoinProject`.
    let preserve_elided_rf_cols = active_work_lease
        .is_some_and(|l| l.unit_kind == WorkLeaseUnitKind::Morsels)
        && runtime_filters.len() > shared_count;
    let effective_proj = if spec.has_scan_fields() {
        None
    } else if raw_ts.supports_unprojected_filters() && !preserve_elided_rf_cols {
        fold_elided_join_projections(spec, steps)?
    } else {
        spec.projection.clone()
    };
    // Sources may expose extra columns only when a projection is explicit.
    let visible = (!spec.has_scan_fields() && raw_ts.schema().len() != spec.schema.len())
        .then(|| (0..spec.schema.len()).collect::<Vec<_>>());
    let shared_projection = if spec.has_scan_fields() {
        None
    } else {
        spec.projection.as_deref().or(visible.as_deref())
    };

    let has_filters = !spec.filters.is_empty() || !runtime_filters.is_empty();
    let projection = effective_proj.as_deref().or(visible.as_deref());
    // Map extended scalar and composite Bloom column slots onto the scan's projected output.
    let compiled_blooms: Vec<CompiledScanBloom> = deferred_blooms
        .into_iter()
        .filter_map(|b| {
            if b.is_empty {
                return Some(CompiledScanBloom {
                    projected_slots: Vec::new(),
                    bloom: Arc::new(BloomFilter::with_expected_keys(1)),
                    is_empty: true,
                });
            }
            if b.words.is_empty() {
                return None;
            }
            let projected_slots: Option<Vec<usize>> = b
                .col_slots
                .iter()
                .map(|&s| {
                    let s = s as usize;
                    if spec.has_scan_fields() {
                        spec.scan_fields.iter().position(|sf| {
                            sf.col == s && sf.projection == goose_ir::ColumnProjection::Full
                        })
                    } else {
                        match projection {
                            Some(proj) => proj.iter().position(|&p| p == s),
                            None => (s < spec.schema.len()).then_some(s),
                        }
                    }
                })
                .collect();
            Some(CompiledScanBloom {
                projected_slots: projected_slots?,
                bloom: Arc::new(BloomFilter::from_blocks(Arc::clone(&b.words))),
                is_empty: false,
            })
        })
        .collect();
    let scan_output_schema = if spec.has_scan_fields() {
        Arc::new(spec.try_projected_schema().map_err(ExecError::from)?)
    } else {
        match projection {
            Some(indices) => Arc::new(spec.schema.project(indices).map_err(ExecError::from)?),
            None => Arc::new(spec.schema.clone()),
        }
    };
    let shared_filters = &runtime_filters[..shared_count];
    let (morsel_size, target_drivers) = match &ctx.stage_split_policy {
        Some(policy) => (
            if spec.has_scan_fields() {
                ExecutionConfig::morsel_size_for_policy(
                    policy,
                    &scan_output_schema,
                    None,
                    !spec.filters.is_empty() || !shared_filters.is_empty(),
                )
            } else {
                ExecutionConfig::morsel_size_for_policy(
                    policy,
                    &spec.schema,
                    shared_projection,
                    !spec.filters.is_empty() || !shared_filters.is_empty(),
                )
            },
            policy.target_drivers.max(1),
        ),
        None => (
            if spec.has_scan_fields() {
                ctx.config
                    .effective_morsel_size(&scan_output_schema, None, has_filters)
            } else {
                ctx.config
                    .effective_morsel_size(&spec.schema, projection, has_filters)
            },
            ctx.config.num_drivers.max(1),
        ),
    };

    let mut name = format!("MorselScanExec ({})", spec.table_name);
    if !runtime_filters.is_empty() {
        let routed = runtime_filters
            .iter()
            .map(|rf| {
                let kind = match &rf.kind {
                    RuntimeFilterKind::Empty => "empty",
                    RuntimeFilterKind::Int {
                        membership: goose_vector::IntMembership::Exact(_),
                        ..
                    } => "exact",
                    RuntimeFilterKind::Int {
                        membership: goose_vector::IntMembership::Bloom(_),
                        ..
                    }
                    | RuntimeFilterKind::Utf8 { .. } => "bloom",
                    _ => "range",
                };
                format!("{} {kind}", rf.column_name)
            })
            .collect::<Vec<_>>()
            .join(", ");
        name.push_str(&format!(" [runtime filters: {routed}]"));
    }
    let mut rf_meta = RfMeta::applied(&runtime_filters);
    // Morsel-level Blooms also originate from a committed exchange.
    if !compiled_blooms.is_empty() && shared_count == 0 {
        rf_meta.applied_producer_join_ids.insert(0, 0);
    }
    let filter_schema = spec.filter_schema().map_err(ExecError::from)?;
    let infallible_filters = spec
        .filters
        .iter()
        .all(|e| goose_function::expr_is_infallible(e, Some(&filter_schema)));

    let (ts_owned, active_scan_fields): (Arc<dyn TableSource>, Option<&[goose_ir::ScanField]>) =
        if spec.has_scan_fields() {
            if raw_ts.supports_native_sub_column_scan() {
                (Arc::clone(raw_ts), Some(spec.scan_fields.as_slice()))
            } else {
                let wrapped = goose_vector::SubColumnFallbackTableSource::new(
                    Arc::clone(raw_ts),
                    &spec.scan_fields,
                    Arc::clone(&scan_output_schema),
                )
                .map_err(ExecError::from_io)?;
                (Arc::new(wrapped), None)
            }
        } else {
            (Arc::clone(raw_ts), None)
        };
    let active_filter_scan_fields: Option<&[goose_ir::ScanField]> =
        (!spec.filter_scan_fields.is_empty() && raw_ts.supports_native_sub_column_scan())
            .then_some(spec.filter_scan_fields.as_slice());
    let ts: &Arc<dyn TableSource> = &ts_owned;

    let effective_source: Arc<dyn TableSource> = if compiled_blooms.is_empty() {
        Arc::clone(ts)
    } else {
        Arc::new(BloomFilteredTableSource {
            inner: Arc::clone(ts),
            blooms: compiled_blooms.into(),
        })
    };

    if let Some(lease) = active_work_lease {
        let (shard, _) = ctx.worker_shard.expect("checked worker_shard");
        let cancelled = ctx
            .shared_cancelled()
            .unwrap_or_else(|| Arc::new(AtomicBool::new(false)));
        let client: Arc<dyn StageWorkLease> = if let Some(opener) = &ctx.work_lease_opener {
            opener.open_work_lease(lease, shard as u32, cancelled)
        } else if lease.is_static {
            Arc::new(StaticWorkLease::new(lease.initial_units.clone()))
        } else {
            exn::bail!(ExecError::internal(
                "Dynamic work lease requires ExecutionContext::work_lease_opener"
            ));
        };
        let is_memory_source = matches!(ts.storage(), goose_vector::source::TableStorage::Memory);
        let mut needs_stream_rf =
            !runtime_filters.is_empty() && (!ts.supports_unprojected_filters() || is_memory_source);
        let (morsels, scan_stats) = match lease.unit_kind {
            WorkLeaseUnitKind::Files => {
                let cursor = LeasedFileCursor {
                    source: Arc::clone(ts),
                    projection: projection.map(|p| p.to_vec()),
                    scan_fields: active_scan_fields.map(|sf| sf.to_vec()),
                    filter_scan_fields: active_filter_scan_fields.map(|sf| sf.to_vec()),
                    filters: spec.filters.clone(),
                    runtime_filters: runtime_filters.clone(),
                    shared_count,
                    morsel_size,
                    target_drivers,
                    total_files: lease.total_units as usize,
                    prefetch_limit,
                    client: Arc::clone(&client),
                    buffered: Mutex::new(VecDeque::new()),
                    estimated: lease.initial_units.len().max(1),
                };
                (
                    ScanMorsels::Deferred(Box::new(cursor)),
                    goose_vector::ScanPlanStats::default(),
                )
            }
            WorkLeaseUnitKind::Morsels => {
                let total = lease.total_units as usize;
                let has_local_change =
                    runtime_filters.len() > shared_count || projection != shared_projection;
                let (slots, mut stats): (Vec<Mutex<Vec<IoMorsel>>>, goose_vector::ScanPlanStats) =
                    if !has_local_change {
                        let (planned, stats) = ts
                            .plan_morsels(
                                goose_vector::ScanPlanRequest::new(
                                    projection,
                                    &spec.filters,
                                    morsel_size,
                                )
                                .with_scan_fields(active_scan_fields)
                                .with_filter_scan_fields(active_filter_scan_fields)
                                .with_runtime_filters(&runtime_filters)
                                .with_drivers(target_drivers)
                                .with_prefetch_limit(prefetch_limit),
                            )
                            .map_err(ExecError::from_io)?;
                        let mut grouped: Vec<Vec<IoMorsel>> =
                            (0..total).map(|_| Vec::new()).collect();
                        for (idx, m) in planned.into_iter().enumerate() {
                            grouped[idx % total].push(m);
                        }
                        (grouped.into_iter().map(Mutex::new).collect(), stats)
                    } else {
                        let (shared_inv, _) = ts
                            .plan_morsels(
                                goose_vector::ScanPlanRequest::new(
                                    shared_projection,
                                    &spec.filters,
                                    morsel_size,
                                )
                                .with_scan_fields(active_scan_fields)
                                .with_filter_scan_fields(active_filter_scan_fields)
                                .with_runtime_filters(shared_filters)
                                .with_drivers(target_drivers)
                                .with_prefetch_limit(prefetch_limit),
                            )
                            .map_err(ExecError::from_io)?;
                        let (pruned, pruned_stats) = ts
                            .plan_morsels(
                                goose_vector::ScanPlanRequest::new(
                                    projection,
                                    &spec.filters,
                                    morsel_size,
                                )
                                .with_scan_fields(active_scan_fields)
                                .with_filter_scan_fields(active_filter_scan_fields)
                                .with_runtime_filters(&runtime_filters)
                                .with_drivers(target_drivers)
                                .with_prefetch_limit(prefetch_limit),
                            )
                            .map_err(ExecError::from_io)?;
                        // Keep lease-slot ownership 100% consistent across workers whether or not
                        // a worker applies local runtime filters (e.g. when a peer spilled or
                        // skipped its local RF):
                        // - For an un-subdivided storage group (1 lease slot), all surviving pruned
                        //   sub-morsels of that group belong exclusively to that slot.
                        // - For a subdivided storage group (K > 1 lease slots), never collapse all
                        //   subdivisions onto the group's first lease slot:
                        //     * If RF pruned the entire group, every slot gets empty.
                        //     * If RF preserved exact 1-to-1 `(locality_offset, estimated_rows)`
                        //       subdivisions, map each slot to its own matching subdivision.
                        //     * If RF changed subdivision count/boundaries, fall back for those
                        //       slots to the shared-filter plan (identical spans across workers)
                        //       and apply worker-local RFs in `StreamStep::RuntimeFilter`.
                        let subdivision_span = |m: &IoMorsel| -> (u64, usize) {
                            let offset = match m {
                                IoMorsel::Custom(c) => c.locality_offset(),
                                IoMorsel::Memory(mem) => mem.offset as u64,
                            };
                            (offset, m.estimated_rows())
                        };
                        let can_group_map = shared_inv.len() == total
                            && shared_inv
                                .iter()
                                .all(|m| crate::engine::affinity::key(m, false).is_some())
                            && pruned
                                .iter()
                                .all(|m| crate::engine::affinity::key(m, false).is_some());
                        let mapped = if can_group_map {
                            let mut shared_group_slots: std::collections::HashMap<u64, Vec<usize>> =
                                std::collections::HashMap::new();
                            for (idx, sm) in shared_inv.iter().enumerate() {
                                let k = crate::engine::affinity::key(sm, false)
                                    .expect("checked is_some");
                                shared_group_slots.entry(k).or_default().push(idx);
                            }
                            let mut by_group: std::collections::HashMap<u64, Vec<IoMorsel>> =
                                std::collections::HashMap::new();
                            for m in pruned {
                                let k = crate::engine::affinity::key(&m, false)
                                    .expect("checked is_some");
                                by_group.entry(k).or_default().push(m);
                            }
                            let mut grouped: Vec<Vec<IoMorsel>> =
                                (0..total).map(|_| Vec::new()).collect();
                            let mut replan_slots: Vec<usize> = Vec::new();
                            for (k, slot_indices) in &shared_group_slots {
                                let pruned_group = by_group.remove(k).unwrap_or_default();
                                if slot_indices.len() == 1 {
                                    grouped[slot_indices[0]] = pruned_group;
                                } else if pruned_group.is_empty() {
                                    // Whole subdivided row group pruned by RF: all K slots stay
                                    // empty.
                                } else if pruned_group.len() == slot_indices.len() {
                                    let mut by_span: std::collections::HashMap<
                                        (u64, usize),
                                        IoMorsel,
                                    > = std::collections::HashMap::with_capacity(
                                        pruned_group.len(),
                                    );
                                    let mut unique_spans = true;
                                    for m in pruned_group {
                                        if by_span.insert(subdivision_span(&m), m).is_some() {
                                            unique_spans = false;
                                            break;
                                        }
                                    }
                                    let exact_subdivisions = unique_spans
                                        && slot_indices.iter().all(|&slot_idx| {
                                            by_span.contains_key(&subdivision_span(
                                                &shared_inv[slot_idx],
                                            ))
                                        });
                                    if exact_subdivisions {
                                        for &slot_idx in slot_indices {
                                            let span = subdivision_span(&shared_inv[slot_idx]);
                                            grouped[slot_idx].push(
                                                by_span
                                                    .remove(&span)
                                                    .expect("checked contains_key"),
                                            );
                                        }
                                    } else {
                                        replan_slots.extend_from_slice(slot_indices);
                                    }
                                } else {
                                    replan_slots.extend_from_slice(slot_indices);
                                }
                            }
                            if !by_group.is_empty() {
                                None
                            } else if replan_slots.is_empty() {
                                Some(grouped)
                            } else {
                                let (fallback, _) = ts
                                    .plan_morsels(
                                        goose_vector::ScanPlanRequest::new(
                                            projection,
                                            &spec.filters,
                                            morsel_size,
                                        )
                                        .with_scan_fields(active_scan_fields)
                                        .with_filter_scan_fields(active_filter_scan_fields)
                                        .with_runtime_filters(shared_filters)
                                        .with_drivers(target_drivers)
                                        .with_prefetch_limit(prefetch_limit),
                                    )
                                    .map_err(ExecError::from_io)?;
                                let fallback_matches = fallback.len() == total
                                    && replan_slots.iter().all(|&slot_idx| {
                                        crate::engine::affinity::key(&fallback[slot_idx], false)
                                            == crate::engine::affinity::key(
                                                &shared_inv[slot_idx],
                                                false,
                                            )
                                            && subdivision_span(&fallback[slot_idx])
                                                == subdivision_span(&shared_inv[slot_idx])
                                    });
                                if fallback_matches {
                                    let mut fallback_opts: Vec<Option<IoMorsel>> =
                                        fallback.into_iter().map(Some).collect();
                                    for slot_idx in replan_slots {
                                        if let Some(m) = fallback_opts[slot_idx].take() {
                                            grouped[slot_idx].push(m);
                                        }
                                    }
                                    if runtime_filters.len() > shared_count {
                                        needs_stream_rf = true;
                                    }
                                    Some(grouped)
                                } else {
                                    None
                                }
                            }
                        } else {
                            None
                        };
                        if let Some(grouped) = mapped {
                            (grouped.into_iter().map(Mutex::new).collect(), pruned_stats)
                        } else {
                            // Safe fallback: plan under coordinator-shared filters so 0..total
                            // maps deterministically without dropping re-split morsels, and
                            // evaluate worker-local runtime filters in `StreamStep::RuntimeFilter`.
                            let (fallback, fallback_stats) = ts
                                .plan_morsels(
                                    goose_vector::ScanPlanRequest::new(
                                        projection,
                                        &spec.filters,
                                        morsel_size,
                                    )
                                    .with_scan_fields(active_scan_fields)
                                    .with_filter_scan_fields(active_filter_scan_fields)
                                    .with_runtime_filters(shared_filters)
                                    .with_drivers(target_drivers)
                                    .with_prefetch_limit(prefetch_limit),
                                )
                                .map_err(ExecError::from_io)?;
                            if runtime_filters.len() > shared_count {
                                needs_stream_rf = true;
                            }
                            let mut grouped: Vec<Vec<IoMorsel>> =
                                (0..total).map(|_| Vec::new()).collect();
                            for (idx, m) in fallback.into_iter().enumerate() {
                                grouped[idx % total].push(m);
                            }
                            (
                                grouped.into_iter().map(Mutex::new).collect(),
                                fallback_stats,
                            )
                        }
                    };
                if shard != 0 {
                    stats = Default::default();
                }
                let cursor = LeasedMorselCursor {
                    source: Arc::clone(ts),
                    slots,
                    client,
                    buffered: Mutex::new(VecDeque::new()),
                    estimated: lease.initial_units.len().max(1),
                };
                (ScanMorsels::Deferred(Box::new(cursor)), stats)
            }
        };
        if needs_stream_rf {
            let rf_names: Vec<String> = runtime_filters
                .iter()
                .map(|r| r.column_name.clone())
                .collect();
            let col_slots = runtime_filters
                .iter()
                .map(|r| scan_output_schema.index_of(&r.column_name))
                .collect();
            steps.insert(
                0,
                StreamStep::RuntimeFilter {
                    filters: Arc::new(runtime_filters),
                    col_slots,
                    metrics: OperatorMetrics::new_arc(),
                    name: format!("RuntimeFilterExec ([{}])", rf_names.join(", ")),
                },
            );
        }
        let scan_pass = ctx.scan_occurrences.as_ref().map(|scans| {
            scans.open(
                std::ptr::from_ref(spec) as usize,
                &ctx.config.scan_byte_budget,
                || None,
            )
        });
        metrics.add_scan_stats(&scan_stats);
        return Ok(PipelineSource::Table {
            scan_table: spec.table_name.clone(),
            scan_pass,
            rf_meta,
            source: effective_source,
            morsels,
            output_schema: scan_output_schema,
            infallible_filters,
            metrics,
            name,
            topn: None,
        });
    }

    // A distributed worker places storage ranges on the stage's worker ring. With file
    // owners chosen before any file opens, it plans only its own files and nothing remains
    // to place.
    let ring = ctx
        .stage_split_policy
        .as_ref()
        .map(|p| p.worker_ring.as_ref())
        .unwrap_or_default();
    // On one host, native file owners share the kernel page cache. Scan-only
    // stages have identical split lists and can stripe their morsels directly.
    let shared_cache = ctx
        .stage_split_policy
        .as_ref()
        .is_some_and(|p| p.all_loopback)
        && ts.host_page_cache();
    let places_ranges = (!shared_cache || !ctx.stage_can_subdivide_scan_ranges)
        && !ring.is_empty()
        && ts.prefers_cache_affinity();
    let mut placement_error = None;
    let owned_files = match ctx.worker_shard {
        Some((shard, width)) if places_ranges && width > 1 && ring.len() == width => ts
            .plan_worker_files(
                goose_vector::ScanPlanRequest::new(projection, &spec.filters, morsel_size)
                    .with_scan_fields(active_scan_fields)
                    .with_filter_scan_fields(active_filter_scan_fields)
                    .with_runtime_filters(&runtime_filters)
                    .with_drivers(target_drivers)
                    .with_prefetch_limit(prefetch_limit),
                shared_count,
                &mut |files| {
                    owned_whole_files(files, ring, shard, shared_cache, ctx.memory_pool.clone())
                        .unwrap_or_else(|error| {
                            placement_error = Some(error);
                            None
                        })
                },
            )
            .map_err(ExecError::from_io)?,
        _ => None,
    };
    if let Some(error) = placement_error {
        return Err(error);
    }
    let placed_files = owned_files.is_some();
    let (mut morsels, mut scan_stats) = match owned_files {
        Some((morsels, stats)) => (ScanMorsels::Fixed(morsels), stats),
        None if ctx.worker_shard.is_none() && ctx.stage_split_policy.is_none() => ts
            .plan_local_morsels(
                goose_vector::ScanPlanRequest::new(projection, &spec.filters, morsel_size)
                    .with_scan_fields(active_scan_fields)
                    .with_filter_scan_fields(active_filter_scan_fields)
                    .with_runtime_filters(&runtime_filters)
                    .with_drivers(target_drivers)
                    .with_prefetch_limit(prefetch_limit),
            )
            .map_err(ExecError::from_io)?,
        None => ts
            .plan_morsels(
                goose_vector::ScanPlanRequest::new(projection, &spec.filters, morsel_size)
                    .with_scan_fields(active_scan_fields)
                    .with_filter_scan_fields(active_filter_scan_fields)
                    .with_runtime_filters(&runtime_filters)
                    .with_drivers(target_drivers)
                    .with_prefetch_limit(prefetch_limit),
            )
            .map(|(morsels, stats)| (ScanMorsels::Fixed(morsels), stats))
            .map_err(ExecError::from_io)?,
    };
    let split_shard = ctx
        .worker_shard
        .filter(|&(_, width)| !placed_files && width > 1);
    // Attribute bytes per retained range consistently across local, single-worker,
    // whole-file, and split scans for columnar sources whose ranges all carry weights
    // (preserving source-reported totals for incomplete weights and overhead-bearing sources).
    let mut use_range_bytes = ts.split_scan_bytes_from_ranges();
    if let Some((shard, width)) = split_shard {
        let ScanMorsels::Fixed(fixed) = &mut morsels else {
            unreachable!("Distributed scans plan indexed morsels");
        };
        let mut placements = None;
        let shared_inventory;
        let splits = if places_ranges {
            if ring.len() != width {
                return Err(exn::Exn::new(ExecError::internal(
                    "Scan affinity ring does not match the stage width",
                )));
            }
            // Even a shard with no surviving splits needs the shared inventory.
            // A local rejection of a shared file only skips this shard's row groups.
            if shared_count < runtime_filters.len() || projection != shared_projection {
                (shared_inventory, scan_stats) = ts
                    .plan_morsels(
                        goose_vector::ScanPlanRequest::new(
                            shared_projection,
                            &spec.filters,
                            morsel_size,
                        )
                        .with_scan_fields(active_scan_fields)
                        .with_filter_scan_fields(active_filter_scan_fields)
                        .with_runtime_filters(shared_filters)
                        .with_drivers(target_drivers)
                        .with_prefetch_limit(prefetch_limit),
                    )
                    .map_err(ExecError::from_io)?;
                &shared_inventory
            } else {
                &*fixed
            }
        } else {
            &*fixed
        };
        // Decide byte accounting consistently across all workers from the shared split
        // inventory so every shard agrees when any range lacks a weight.
        use_range_bytes = use_range_bytes
            && splits
                .iter()
                .all(|range| range.planned_scan_bytes().is_some());
        if places_ranges && !splits.is_empty() {
            placements = crate::engine::affinity::Placements::inventory(
                splits,
                spec.schema.nominal_row_bytes().max(1),
                width,
                ctx.stage_can_subdivide_scan_ranges,
                ctx.memory_pool.clone(),
            )?;
        }
        // Shard zero reports exclusions from shared predicates once. Each owner
        // adds the groups that disappeared under its local filters.
        if shard != 0 {
            scan_stats = Default::default();
        }
        if let Some(placements) = placements {
            scan_stats.pruned_row_groups += placements.retain(fixed, ring, shard, shared_cache)?;
        } else {
            let mut index = 0;
            fixed.retain(|_| {
                let keep = index % width == shard;
                index += 1;
                keep
            });
        }
    }
    let needs_stream_rf = !runtime_filters.is_empty()
        && (!ts.supports_unprojected_filters()
            || matches!(&morsels, ScanMorsels::Fixed(fixed) if matches!(fixed.first(), Some(IoMorsel::Memory(_)))));
    if needs_stream_rf {
        let rf_names: Vec<String> = runtime_filters
            .iter()
            .map(|r| r.column_name.clone())
            .collect();
        let col_slots = runtime_filters
            .iter()
            .map(|r| scan_output_schema.index_of(&r.column_name))
            .collect();
        steps.insert(
            0,
            StreamStep::RuntimeFilter {
                filters: Arc::new(runtime_filters),
                col_slots,
                metrics: OperatorMetrics::new_arc(),
                name: format!("RuntimeFilterExec ([{}])", rf_names.join(", ")),
            },
        );
    }
    let topn = cutoff
        .and_then(|cutoff| ScanTopN::new(cutoff, steps, &scan_output_schema, infallible_filters));
    let mut skip = Vec::new();
    if let (Some(topn), ScanMorsels::Fixed(fixed)) = (&topn, &mut morsels) {
        skip = topn.schedule(ts.as_ref(), fixed, ctx.memory_pool.clone(), &|| {
            ctx.check_cancelled()
        })?;
    }
    if let ScanMorsels::Fixed(fixed) = &morsels {
        if skip.is_empty() {
            ts.arm_morsels(fixed);
        } else {
            ts.arm_morsels_ranked(fixed, &skip, &|| ctx.check_cancelled().is_err());
        }
    }
    // Progress and split owners use the same projected bytes after all pruning and placement.
    let range_bytes = std::cell::LazyCell::new(|| match &morsels {
        ScanMorsels::Fixed(fixed) => fixed.iter().try_fold(0_u64, |sum, range| {
            sum.checked_add(range.planned_scan_bytes()?)
        }),
        ScanMorsels::Deferred(_) => None,
    });
    if use_range_bytes && let Some(bytes) = *range_bytes {
        scan_stats.bytes_scanned = bytes;
    }
    let scan_pass = ctx.scan_occurrences.as_ref().map(|scans| {
        scans.open(
            std::ptr::from_ref(spec) as usize,
            &ctx.config.scan_byte_budget,
            || *range_bytes,
        )
    });
    metrics.add_scan_stats(&scan_stats);
    Ok(PipelineSource::Table {
        scan_table: spec.table_name.clone(),
        scan_pass,
        rf_meta,
        source: effective_source,
        morsels,
        output_schema: scan_output_schema,
        infallible_filters,
        metrics,
        name,
        topn,
    })
}

pub(crate) fn build_pipeline_source<'plan>(
    plan: &'plan PhysicalPlan,
    steps: &mut Vec<StreamStep>,
    runtime_filters: Vec<RuntimeFilter>,
    grouped: Option<&std::collections::HashMap<String, String>>,
    rank: Option<Rank<'_>>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<PipelineSource<'plan>, ExecError> {
    match plan {
        PhysicalPlan::Scan { spec } => build_scan_source(
            spec,
            steps,
            runtime_filters,
            rank.and_then(|rank| rank.cutoff),
            ctx,
        ),
        PhysicalPlan::Values { schema, rows } => {
            let (worker, workers) = ctx.worker_shard.unwrap_or((0, 1));
            let rows: Vec<_> = rows.iter().skip(worker).step_by(workers.max(1)).collect();
            let mut batches = Vec::new();
            if !rows.is_empty() {
                let mut cols = Vec::with_capacity(schema.len());
                for (ci, f) in schema.fields.iter().enumerate() {
                    let scalars: Vec<_> = rows.iter().map(|r| r[ci].clone()).collect();
                    cols.push(
                        Vector::from_scalars(&f.data_type, &scalars)
                            .map_err(ExecError::from_vector)?,
                    );
                }
                batches.push(
                    RowVector::new_with_rows(Arc::new(schema.clone()), cols, rows.len())
                        .map_err(ExecError::from_vector)?,
                );
            }
            let metrics = OperatorMetrics::new_arc();
            ctx.register_operator(&metrics);
            Ok(PipelineSource::Materialized {
                batches: buffer_batches(batches, ctx, &metrics, "Values")?,
                schema: schema.clone(),
                metrics,
                preserved_metrics: None,
                profile_kind: Kind::Values,
                rf_meta: Default::default(),
                name: "ValuesExec".to_string(),
                children_profiles: vec![],
            })
        }
        PhysicalPlan::EmptyRelation {
            produce_one_row,
            schema,
        } => {
            let batches = if *produce_one_row && ctx.worker_shard.is_none_or(|(id, _)| id == 0) {
                vec![
                    RowVector::new_with_rows(Arc::new(schema.clone()), vec![], 1)
                        .map_err(ExecError::from_vector)?,
                ]
            } else {
                vec![]
            };
            let metrics = OperatorMetrics::new_arc();
            ctx.register_operator(&metrics);
            Ok(PipelineSource::Materialized {
                batches: buffer_batches(batches, ctx, &metrics, "EmptyRelation")?,
                schema: schema.clone(),
                metrics,
                preserved_metrics: None,
                profile_kind: Kind::EmptyRelation,
                rf_meta: Default::default(),
                name: "EmptyRelationExec".to_string(),
                children_profiles: vec![],
            })
        }
        PhysicalPlan::ExchangeSource {
            exchange_id,
            schema,
            ..
        } => {
            let metrics = OperatorMetrics::new_arc();
            ctx.register_operator(&metrics);
            let stream = ctx
                .exchange_stream_override
                .as_ref()
                .map(|open| open(plan))
                .transpose()?
                .flatten();
            if let Some(stream) = stream {
                Ok(PipelineSource::ExchangeStream {
                    exchange_id: *exchange_id,
                    stream,
                    output_schema: Arc::new(schema.clone()),
                    metrics,
                    name: format!("ExchangeSourceExec ({exchange_id})"),
                })
            } else {
                Ok(PipelineSource::Materialized {
                    batches: crate::spill_buffer::BatchStream::default(),
                    schema: schema.clone(),
                    metrics,
                    preserved_metrics: None,
                    profile_kind: Kind::ExchangeSource {
                        exchange_id: *exchange_id,
                    },
                    rf_meta: Default::default(),
                    name: format!("ExchangeSourceExec ({exchange_id})"),
                    children_profiles: vec![],
                })
            }
        }
        PhysicalPlan::Union { inputs, schema } if crate::engine::union_streams(plan) => {
            Ok(PipelineSource::Union(
                inputs,
                Arc::new(schema.clone()),
                runtime_filters,
                ctx.position.as_ref().map(|p| p.id),
            ))
        }
        PhysicalPlan::Union { inputs, schema } => {
            let (batches, profile) =
                execute_filtered_union(inputs, schema, &runtime_filters, ctx, &mut None)?;
            Ok(PipelineSource::replay(batches, schema.clone(), profile))
        }
        PhysicalPlan::AsofJoin { .. } => build_asof_source(plan, ctx),
        other => {
            let (batches, child_prof) = match other {
                PhysicalPlan::HashAgg {
                    grouping_plan,
                    default_key_positions,
                    default_groups,
                    input,
                    group_exprs,
                    aggr_exprs,
                    mode,
                    schema,
                } if default_groups.is_empty()
                    && (*mode == HashAggMode::Single
                        || (*mode == HashAggMode::Final && runtime_filters.is_empty())) =>
                {
                    let needed = compute_step_needed_cols(steps, schema);
                    let filters = runtime_filters
                        .into_iter()
                        .filter_map(|mut rf| {
                            if !rf.is_advisory() {
                                return None;
                            }
                            rf.column_name = grouped?.get(&rf.column_name)?.clone();
                            Some(rf)
                        })
                        .collect();
                    match execute_grouping_filtered(
                        GroupingRequest {
                            plan: Some(other),
                            input,
                            grouping_plan: Some(grouping_plan),
                            group_exprs: group_exprs.clone(),
                            aggr_exprs,
                            mode: mode.clone(),
                            schema,
                            default_groups,
                            default_key_positions,
                            operator: format!("HashAggExec ({mode:?})"),
                            needed_output_cols: needed.as_deref(),
                            positional_input: None,
                        },
                        ctx,
                        filters,
                        steps,
                        rank.map(|rank| (rank.fetch, rank.order)),
                    )? {
                        crate::engine::grouping::GroupingOutput::Complete(rows, profile) => {
                            (rows, *profile)
                        }
                        crate::engine::grouping::GroupingOutput::Pipeline(source, mut prefix) => {
                            prefix.append(steps);
                            *steps = prefix;
                            return Ok(source);
                        }
                    }
                }
                PhysicalPlan::Window {
                    input,
                    window_exprs,
                    partition_limit,
                    schema,
                    ..
                } if !crate::engine::steps::streams_row_numbers(other) => {
                    let post_filter = match steps.first() {
                        Some(StreamStep::Filter { op, .. })
                            if op.can_filter_final_groups(schema) =>
                        {
                            match steps.remove(0) {
                                StreamStep::Filter { op, name } => Some((op, name)),
                                _ => unreachable!(),
                            }
                        }
                        _ => None,
                    };
                    crate::engine::execute_window(
                        other,
                        input,
                        window_exprs,
                        *partition_limit,
                        schema,
                        post_filter,
                        ctx,
                    )?
                }
                _ => execute_node_stream(other, ctx, &mut None)?,
            };
            Ok(PipelineSource::replay(batches, other.schema(), child_prof))
        }
    }
}
