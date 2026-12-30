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

//! Per-driver fused aggregate sink lifecycle and generic multi-driver table merge / emission.

use std::sync::Arc;

use goose_ir::ErrorCode;
#[cfg(feature = "test-utils")]
use goose_ir::Schema;
use goose_vector::RowVector;
use parking_lot::Mutex;

use crate::engine::ExecutionContext;
use crate::engine::grouping::standard::finalize_standard_grouping_states;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::spill::AggSpillCoordinator;
use crate::pool::MorselThreadPool;
use crate::primitives::key_pack::KeyPackLayout;
use crate::primitives::key_pack::PackedKey;
use crate::primitives::key_pack::PackedKeyWidth;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::open_addr::OpenAddrTable;
use crate::primitives::open_addr::max_groups_for_slots;
use crate::primitives::pipeline::DriverStateKind;
use crate::primitives::pipeline::FusedAggDriver;
use crate::primitives::pipeline::FusedAggPlan;
use crate::primitives::pipeline::PrimitiveDriverInner;
use crate::primitives::pipeline::PrimitiveMode;
use crate::primitives::pipeline::emit_grouped_partial_chunks;
use crate::primitives::scatter_agg::PrimitiveAccTable;
use crate::spill_arbiter::SpillRegistration;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

/// Per-driver sink variant wired into `DriverSink::FusedPrimitives`.
pub enum FusedAggSink {
    // Pipeline sink construction is infallible. Report admission failure even on empty input.
    Failed(ExecError),
    Local(Box<FusedAggDriver>),
    Spillable(Arc<Mutex<FusedAggDriver>>, SpillRegistration),
}

/// Finished per-driver outcome passed from pipeline execution to finalization.
pub enum FusedDriverOutcome {
    Primitive(Box<PrimitiveDriverInner>, MemoryReservation),
    Fallback(Box<DriverAggState>, MemoryReservation),
}

#[cfg(feature = "test-utils")]
impl HashAggExec {
    pub fn fused_sink(
        self: &Arc<Self>,
        input: &Schema,
        pool: Arc<MemoryPool>,
    ) -> Option<FusedAggSink> {
        self.fused_sink_with_spill(input, None, pool)
    }

    pub fn fused_sink_with_spill(
        self: &Arc<Self>,
        input: &Schema,
        spill: Option<Arc<AggSpillCoordinator>>,
        pool: Arc<MemoryPool>,
    ) -> Option<FusedAggSink> {
        let host = MemoryPool::resolve_host(Some(&pool));
        let plan = FusedAggPlan::try_compile(self, input, &mut Vec::new(), 0, 1, host)?;
        Some(FusedAggSink::new(plan, spill, Some(pool)))
    }

    /// Aggregates each element of `inputs` in a driver of its own and merges the drivers.
    pub fn fused_merge(
        self: &Arc<Self>,
        inputs: Vec<RowVector>,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let drivers = inputs.len();
        let host = MemoryPool::resolve_host(ctx.memory_pool.as_ref());
        let plan =
            FusedAggPlan::try_compile(self, &inputs[0].schema, &mut Vec::new(), 0, drivers, host)
                .expect("fusible aggregate");
        let spill = ctx.spill_runtime.as_ref().map(|runtime| {
            Arc::new(AggSpillCoordinator::new(
                Arc::clone(self),
                Arc::clone(runtime),
                ctx.config.batch_size,
                ctx.memory_pool.as_deref(),
                drivers,
            ))
        });
        let mut sinks = Vec::with_capacity(drivers);
        for input in inputs {
            let mut sink =
                FusedAggSink::new(Arc::clone(&plan), spill.clone(), ctx.memory_pool.clone());
            sink.ingest(input, None)?;
            sinks.push(sink);
        }
        let outcomes = sinks
            .into_iter()
            .map(FusedAggSink::finish)
            .collect::<Result<_, _>>()?;
        let merged = finalize_fused_primitives(&plan, spill.as_ref(), outcomes, false, ctx)?;
        std::iter::from_fn(|| merged.next_batch().transpose()).collect()
    }
}

impl FusedAggSink {
    pub fn new(
        plan: Arc<FusedAggPlan>,
        spill: Option<Arc<AggSpillCoordinator>>,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        let arbiter = spill.as_ref().and(pool.as_ref()).map(|p| &p.spill_arbiter);
        let driver = match FusedAggDriver::new(plan, spill, pool.clone()) {
            Ok(driver) => driver,
            Err(err) => return Self::Failed((*err).clone()),
        };
        match arbiter {
            Some(arbiter) => {
                let state = Arc::new(Mutex::new(driver));
                let registration = arbiter.register(&state);
                Self::Spillable(state, registration)
            }
            None => Self::Local(Box::new(driver)),
        }
    }

    pub fn ingest(
        &mut self,
        batch: RowVector,
        flow_bytes: Option<u64>,
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Failed(err) => Err(err.clone().into()),
            Self::Local(d) => d.ingest(batch, flow_bytes),
            Self::Spillable(d, _) => d.lock().ingest(batch, flow_bytes),
        }
    }

    pub fn flush_memory(&mut self) -> exn::Result<(), ExecError> {
        match self {
            Self::Failed(err) => Err(err.clone().into()),
            Self::Local(d) => d.check_poison(),
            Self::Spillable(d, _) => {
                let mut driver = d.lock();
                driver.check_poison()?;
                if matches!(&driver.state, DriverStateKind::Primitive(inner) if inner.mode.has_groups())
                {
                    driver.transition_to_fallback()?;
                }
                if let DriverStateKind::Fallback(agg_sink) = &mut driver.state {
                    agg_sink.flush_memory()?;
                }
                Ok(())
            }
        }
    }

    pub fn finish(self) -> exn::Result<FusedDriverOutcome, ExecError> {
        let driver = match self {
            Self::Failed(err) => return Err(err.into()),
            Self::Local(d) => *d,
            Self::Spillable(d, registration) => {
                drop(registration);
                Arc::into_inner(d)
                    .ok_or_else(|| {
                        ExecError::internal("Fused aggregate driver still referenced after detach")
                    })?
                    .into_inner()
            }
        };
        driver.check_poison()?;
        match driver.state {
            DriverStateKind::Primitive(inner) => {
                Ok(FusedDriverOutcome::Primitive(inner, driver.reservation))
            }
            DriverStateKind::Fallback(agg_sink) => {
                let (state, res) = agg_sink.finish()?;
                Ok(FusedDriverOutcome::Fallback(Box::new(state), res))
            }
        }
    }
}

fn ingest_partial_chunk_with_spill(
    agg_exec: &Arc<HashAggExec>,
    spill_coord: Option<&Arc<AggSpillCoordinator>>,
    st: &mut DriverAggState,
    res: &mut MemoryReservation,
    chunk: RowVector,
) -> exn::Result<(), ExecError> {
    match agg_exec.ingest_partial_batch(st, &chunk, Some(res)) {
        Ok(()) => match st.charge_to(res) {
            Err(err)
                if err.code == ErrorCode::MemoryLimitExceeded
                    && let Some(spill) = spill_coord
                    && st.has_groups() =>
            {
                let prev = std::mem::replace(st, agg_exec.new_driver_state());
                spill.spill_driver_state(prev, res, None)?;
                res.clear();
                Ok(())
            }
            other => other,
        },
        Err(err) if err.code == ErrorCode::MemoryLimitExceeded && spill_coord.is_some() => {
            let spill = spill_coord.unwrap();
            if st.has_groups() {
                let prev = std::mem::replace(st, agg_exec.new_driver_state());
                spill.spill_driver_state(prev, res, None)?;
                res.clear();
            }
            let mut hash_buf = Vec::new();
            spill.spill_partial_batch(chunk, &mut hash_buf, None)?;
            spill.flush_staged()?;
            Ok(())
        }
        Err(err) => Err(err),
    }
}

fn finalize_tables_via_fallback<K: PackedKey>(
    plan: &Arc<FusedAggPlan>,
    spill_coord: Option<&Arc<AggSpillCoordinator>>,
    tables: Vec<(OpenAddrTable<K>, PrimitiveAccTable)>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let partial_schema = plan.agg_exec.partial_state_schema();
    let mut pairs = Vec::with_capacity(tables.len());
    let mut hash_buf = Vec::new();
    for (table, accs) in tables {
        let mut st = plan.agg_exec.new_driver_state();
        let mut res = MemoryReservation::new(ctx.memory_pool.clone(), "FusedPrimitivesFallback");
        emit_grouped_partial_chunks(&table, &accs, plan, &partial_schema, &mut |chunk| {
            if let Some(spill) = spill_coord {
                spill.spill_partial_batch(chunk, &mut hash_buf, None)
            } else {
                ingest_partial_chunk_with_spill(
                    &plan.agg_exec,
                    spill_coord,
                    &mut st,
                    &mut res,
                    chunk,
                )
            }
        })?;
        drop(table);
        drop(accs);
        st.finish_ingest(&mut res)?;
        pairs.push((st, res));
    }
    if let Some(spill) = spill_coord {
        spill.flush_staged()?;
    }
    finalize_standard_grouping_states(&plan.agg_exec, spill_coord, pairs, nonowner_global, ctx)
}

fn merge_bucket_batched<K: PackedKey>(
    merged_t: &mut OpenAddrTable<K>,
    merged_a: &mut PrimitiveAccTable,
    est_acc_bytes: usize,
    merge_res: &mut MemoryReservation,
    src_t: &OpenAddrTable<K>,
    src_a: &PrimitiveAccTable,
    src_gids: &[u32],
) -> exn::Result<(), ExecError> {
    let mut keys = [K::default(); TILE_LANES];
    let mut hashes = [0u64; TILE_LANES];
    let mut dst_gids = [0u32; TILE_LANES];
    for chunk in src_gids.chunks(TILE_LANES) {
        let cnt = chunk.len();
        let mut valid_mask = u64::MAX;
        for (i, &gid_u32) in chunk.iter().enumerate() {
            let gid = gid_u32 as usize;
            keys[i] = src_t.keys[gid];
            hashes[i] = src_t.hashes[gid];
            if src_t.null_group == Some(gid_u32) {
                valid_mask &= !(1u64 << i);
            }
        }
        let vmask_opt = (valid_mask != u64::MAX).then_some(valid_mask);
        let mut off = 0usize;
        while off < cnt {
            let sub_vmask = vmask_opt.map(|m| m >> off);
            let out = merged_t.probe_bounded(
                &keys[off..cnt],
                &hashes[off..cnt],
                sub_vmask,
                &mut dst_gids[off..cnt],
            );
            off += out.processed;
            if out.needs_grow {
                let delta = merged_t
                    .next_grow_delta_bytes()
                    .saturating_add((merged_t.max_groups as usize).saturating_mul(est_acc_bytes));
                let target = merged_t
                    .approx_memory_bytes()
                    .saturating_add(merged_a.approx_memory_bytes())
                    .saturating_add(delta);
                merge_res.try_resize(target)?;
                merged_t.grow();
            }
        }
        if merged_t.num_groups() > merged_a.num_groups {
            merged_a.resize_groups(merged_t.num_groups());
        }
        for (i, &gid_u32) in chunk.iter().enumerate() {
            merged_a.merge_group_from(dst_gids[i] as usize, src_a, gid_u32 as usize);
        }
    }
    Ok(())
}

enum GroupedMergeResult {
    Batches(Vec<RowVector>),
    FallbackStream(BatchStream),
}

fn finalize_grouped_tables<K: PackedKey>(
    mut tables: Vec<(OpenAddrTable<K>, PrimitiveAccTable, MemoryReservation)>,
    layout: &KeyPackLayout,
    plan: &Arc<FusedAggPlan>,
    spill_coord: Option<&Arc<AggSpillCoordinator>>,
    nonowner_global: bool,
    batch_size: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<GroupedMergeResult, ExecError> {
    let total_groups: usize = tables.iter().map(|(t, _, _)| t.num_groups()).sum();
    let num_drivers = ctx.config.num_drivers.max(1);
    let key_entry_bytes = size_of::<K>() + size_of::<u64>();

    if tables.len() > 1 && num_drivers > 1 && total_groups > 8_192 {
        // Single-pass `O(D * G)` bucketing per source table, followed by parallel
        // per-partition merge under explicit `MemoryPool` reservations.
        let num_parts = num_drivers.next_power_of_two().min(32);
        let pmask = num_parts - 1;
        let bucket_bytes = total_groups.saturating_mul(size_of::<u32>());
        let mut bucket_res =
            MemoryReservation::new(ctx.memory_pool.clone(), "FusedPrimitivesBuckets");
        if let Err(err) = bucket_res.try_resize(bucket_bytes) {
            if err.code == ErrorCode::MemoryLimitExceeded && spill_coord.is_some() {
                let bare: Vec<_> = tables.into_iter().map(|(t, a, _)| (t, a)).collect();
                return Ok(GroupedMergeResult::FallbackStream(
                    finalize_tables_via_fallback(plan, spill_coord, bare, nonowner_global, ctx)?,
                ));
            }
            return Err(err);
        }
        let tables_ref = &tables;
        let per_src_buckets: Vec<Vec<Vec<u32>>> =
            MorselThreadPool::global().map(tables_ref.len(), num_drivers, |src_idx| {
                let (src_t, _, _) = &tables_ref[src_idx];
                let ng = src_t.num_groups();
                let est = (ng / num_parts).saturating_add(16);
                let mut buckets: Vec<Vec<u32>> =
                    (0..num_parts).map(|_| Vec::with_capacity(est)).collect();
                for gid in 0..ng {
                    let is_null = src_t.null_group == Some(gid as u32);
                    let part = if is_null {
                        0
                    } else {
                        ((src_t.hashes[gid] >> 48) as usize) & pmask
                    };
                    buckets[part].push(gid as u32);
                }
                buckets
            });
        let part_batches = MorselThreadPool::global().map(
            num_parts,
            num_drivers,
            |p| -> exn::Result<Vec<RowVector>, ExecError> {
                let part_total: usize = per_src_buckets.iter().map(|b| b[p].len()).sum();
                if part_total == 0 {
                    return Ok(Vec::new());
                }
                let est_groups = part_total.clamp(64, 1 << 20);
                let init_slots = (est_groups.saturating_mul(2)).next_power_of_two();
                let init_bytes = init_slots.saturating_mul(size_of::<u32>()).saturating_add(
                    est_groups.saturating_mul(key_entry_bytes + plan.est_acc_bytes_per_group),
                );
                let mut merge_res =
                    MemoryReservation::new(ctx.memory_pool.clone(), "FusedPrimitivesMerge");
                merge_res.try_resize(init_bytes)?;
                let mut merged_t = OpenAddrTable::<K>::with_slot_capacity(init_slots);
                let mut merged_a = PrimitiveAccTable::new(&plan.agg_specs, est_groups);
                for (src_idx, (src_t, src_a, _)) in tables_ref.iter().enumerate() {
                    merge_bucket_batched(
                        &mut merged_t,
                        &mut merged_a,
                        plan.est_acc_bytes_per_group,
                        &mut merge_res,
                        src_t,
                        src_a,
                        &per_src_buckets[src_idx][p],
                    )?;
                }
                merge_res.try_resize(
                    merged_t
                        .approx_memory_bytes()
                        .saturating_add(merged_a.approx_memory_bytes()),
                )?;
                emit_grouped_batches(&merged_t, &merged_a, layout, plan, batch_size, ctx)
            },
        );
        drop(per_src_buckets);
        drop(bucket_res);
        let mut out_batches = Vec::new();
        for pb in part_batches {
            match pb {
                Ok(batches) => out_batches.extend(batches),
                Err(err) if err.code == ErrorCode::MemoryLimitExceeded && spill_coord.is_some() => {
                    drop(out_batches);
                    let bare: Vec<_> = tables.into_iter().map(|(t, a, _)| (t, a)).collect();
                    return Ok(GroupedMergeResult::FallbackStream(
                        finalize_tables_via_fallback(
                            plan,
                            spill_coord,
                            bare,
                            nonowner_global,
                            ctx,
                        )?,
                    ));
                }
                Err(err) => return Err(err),
            }
        }
        return Ok(GroupedMergeResult::Batches(out_batches));
    }

    if tables.is_empty() {
        return Ok(GroupedMergeResult::Batches(Vec::new()));
    }

    // Reuse the largest driver's table AND its existing `MemoryReservation`
    // so `dst_t + dst_a` is never double-charged during sequential merge.
    let max_idx = tables
        .iter()
        .enumerate()
        .max_by_key(|(_, (t, _, _))| t.num_groups())
        .map_or(0, |(i, _)| i);
    let (mut dst_t, mut dst_a, mut dst_res) = tables.swap_remove(max_idx);
    let mut remaining = tables.into_iter();
    while let Some((src_t, src_a, src_res)) = remaining.next() {
        let ng = src_t.num_groups();
        let needed_groups = dst_t.num_groups().saturating_add(ng);
        let mut target_slots = dst_t.slots.len();
        while (max_groups_for_slots(target_slots) as usize) < needed_groups {
            target_slots = target_slots.saturating_mul(2);
        }
        let target_max = max_groups_for_slots(target_slots) as usize;
        let target_bytes = target_slots
            .saturating_mul(size_of::<u32>())
            .saturating_add(target_max.saturating_mul(key_entry_bytes))
            .saturating_add(needed_groups.saturating_mul(plan.est_acc_bytes_per_group));
        if let Err(err) = dst_res.try_resize(target_bytes) {
            if err.code == ErrorCode::MemoryLimitExceeded && spill_coord.is_some() {
                drop(dst_res);
                drop(src_res);
                let mut all = Vec::with_capacity(2 + remaining.len());
                all.push((dst_t, dst_a));
                all.push((src_t, src_a));
                all.extend(remaining.map(|(t, a, _)| (t, a)));
                return Ok(GroupedMergeResult::FallbackStream(
                    finalize_tables_via_fallback(plan, spill_coord, all, nonowner_global, ctx)?,
                ));
            }
            return Err(err);
        }
        while (dst_t.max_groups as usize) < needed_groups {
            dst_t.grow();
        }
        let mut dst_gids = [0u32; TILE_LANES];
        let mut base = 0usize;
        while base < ng {
            let cnt = (ng - base).min(TILE_LANES);
            let vmask_opt = src_t.null_group.and_then(|ng_id| {
                let idx = ng_id as usize;
                (idx >= base && idx < base + cnt).then(|| !(1u64 << (idx - base)))
            });
            let out = dst_t.probe_bounded(
                &src_t.keys[base..base + cnt],
                &src_t.hashes[base..base + cnt],
                vmask_opt,
                &mut dst_gids[..cnt],
            );
            debug_assert!(!out.needs_grow && out.processed == cnt);
            if dst_t.num_groups() > dst_a.num_groups {
                dst_a.resize_groups(dst_t.num_groups());
            }
            for (i, &dst_gid) in dst_gids[..cnt].iter().enumerate() {
                dst_a.merge_group_from(dst_gid as usize, &src_a, base + i);
            }
            base += cnt;
        }
        drop(src_t);
        drop(src_a);
        drop(src_res);
        // Accumulator capacity can outgrow the estimate reserved above.
        let merged_bytes = dst_t
            .approx_memory_bytes()
            .saturating_add(dst_a.approx_memory_bytes());
        if let Err(err) = dst_res.try_resize(merged_bytes) {
            if err.code == ErrorCode::MemoryLimitExceeded && spill_coord.is_some() {
                drop(dst_res);
                let mut all = Vec::with_capacity(1 + remaining.len());
                all.push((dst_t, dst_a));
                all.extend(remaining.map(|(t, a, _)| (t, a)));
                return Ok(GroupedMergeResult::FallbackStream(
                    finalize_tables_via_fallback(plan, spill_coord, all, nonowner_global, ctx)?,
                ));
            }
            return Err(err);
        }
    }
    Ok(GroupedMergeResult::Batches(emit_grouped_batches(
        &dst_t, &dst_a, layout, plan, batch_size, ctx,
    )?))
}

/// Finalizes all driver outcomes from a `FusedPrimitives` pipeline run into a `BatchStream`.
pub(crate) fn finalize_fused_primitives(
    plan: &Arc<FusedAggPlan>,
    spill_coord: Option<&Arc<AggSpillCoordinator>>,
    outcomes: Vec<FusedDriverOutcome>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let any_fallback = outcomes
        .iter()
        .any(|o| matches!(o, FusedDriverOutcome::Fallback(..)));
    if any_fallback {
        let mut pairs = Vec::with_capacity(outcomes.len());
        for outcome in outcomes {
            match outcome {
                FusedDriverOutcome::Fallback(st, res) => pairs.push((*st, res)),
                FusedDriverOutcome::Primitive(inner, mut res) => {
                    res.clear();
                    let mut st = plan.agg_exec.new_driver_state();
                    inner.mode.for_each_partial_chunk(plan, |chunk| {
                        ingest_partial_chunk_with_spill(
                            &plan.agg_exec,
                            spill_coord,
                            &mut st,
                            &mut res,
                            chunk,
                        )
                    })?;
                    drop(inner);
                    st.finish_ingest(&mut res)?;
                    pairs.push((st, res));
                }
            }
        }
        return finalize_standard_grouping_states(
            &plan.agg_exec,
            spill_coord,
            pairs,
            nonowner_global,
            ctx,
        );
    }

    let t0_ns = plan.host.monotonic_ns();
    let mut drivers = Vec::with_capacity(outcomes.len());
    let mut reservations = Vec::with_capacity(outcomes.len());
    for outcome in outcomes {
        if let FusedDriverOutcome::Primitive(inner, res) = outcome {
            drivers.push(inner);
            reservations.push(res);
        }
    }

    let batch_size = ctx.config.batch_size.max(1);
    let output_schema = Arc::clone(&plan.agg_exec.output_schema);
    let mut out_batches: Vec<RowVector> = Vec::new();

    if let Some(layout) = &plan.key_layout {
        let merged = match layout.width() {
            PackedKeyWidth::U64 => {
                let tables = drivers
                    .into_iter()
                    .zip(reservations)
                    .filter_map(|(d, res)| match d.mode {
                        PrimitiveMode::Grouped64 { table, accs } if table.num_groups() > 0 => {
                            Some((table, accs, res))
                        }
                        _ => None,
                    })
                    .collect();
                finalize_grouped_tables(
                    tables,
                    layout,
                    plan,
                    spill_coord,
                    nonowner_global,
                    batch_size,
                    ctx,
                )?
            }
            PackedKeyWidth::W128 => {
                let tables = drivers
                    .into_iter()
                    .zip(reservations)
                    .filter_map(|(d, res)| match d.mode {
                        PrimitiveMode::Grouped128 { table, accs } if table.num_groups() > 0 => {
                            Some((table, accs, res))
                        }
                        _ => None,
                    })
                    .collect();
                finalize_grouped_tables(
                    tables,
                    layout,
                    plan,
                    spill_coord,
                    nonowner_global,
                    batch_size,
                    ctx,
                )?
            }
        };
        match merged {
            GroupedMergeResult::Batches(batches) => out_batches = batches,
            GroupedMergeResult::FallbackStream(stream) => return Ok(stream),
        }
    } else {
        // Global aggregation finalization.
        let mut merged_accs: Option<PrimitiveAccTable> = None;
        for d in drivers {
            if let PrimitiveMode::Global { accs, has_rows } = d.mode
                && has_rows
            {
                match &mut merged_accs {
                    None => merged_accs = Some(accs),
                    Some(dst) => dst.merge_group_from(0, &accs, 0),
                }
            }
        }
        drop(reservations);
        if let Some(accs) = merged_accs {
            let mut cols = Vec::with_capacity(output_schema.len());
            for (col, spec) in accs.cols.iter().zip(plan.agg_exec.agg_specs.iter()) {
                cols.extend(col.emit_slice(0, 1, spec, plan.agg_exec.mode.clone())?);
            }
            let batch = RowVector::new_with_rows(Arc::clone(&output_schema), cols, 1)
                .map_err(ExecError::from_vector)?;
            push_output(batch, &plan.agg_exec.metrics, &mut out_batches, ctx)?;
        } else if !nonowner_global {
            let mut empty_accs = PrimitiveAccTable::new(&plan.agg_specs, 1);
            empty_accs.resize_groups(1);
            let mut cols = Vec::with_capacity(output_schema.len());
            for (col, spec) in empty_accs.cols.iter().zip(plan.agg_exec.agg_specs.iter()) {
                cols.extend(col.emit_slice(0, 1, spec, plan.agg_exec.mode.clone())?);
            }
            let batch = RowVector::new_with_rows(Arc::clone(&output_schema), cols, 1)
                .map_err(ExecError::from_vector)?;
            push_output(batch, &plan.agg_exec.metrics, &mut out_batches, ctx)?;
        }
    }

    plan.agg_exec
        .metrics
        .add_wall_ns(plan.host.monotonic_ns().saturating_sub(t0_ns));

    let mut buffer = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        Arc::clone(&plan.agg_exec.metrics),
        "FusedPrimitivesOutput",
    );
    buffer.extend(out_batches)?;
    buffer.finish()
}

fn push_output(
    batch: RowVector,
    metrics: &Arc<OperatorMetrics>,
    out_batches: &mut Vec<RowVector>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(), ExecError> {
    ctx.check_cancelled()?;
    metrics.add_rows_out(batch.num_rows as u64);
    metrics.add_batches_out(1);
    if crate::flow::is_active() {
        metrics.add_output_bytes(batch.decoded_bytes() as u64);
    }
    if batch.num_rows > 0 {
        out_batches.push(batch);
    }
    Ok(())
}

fn emit_grouped_batches<K: PackedKey>(
    table: &OpenAddrTable<K>,
    accs: &PrimitiveAccTable,
    layout: &KeyPackLayout,
    plan: &FusedAggPlan,
    batch_size: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let ng = table.num_groups();
    let mut out = Vec::new();
    let mut start = 0usize;
    while start < ng {
        let len = (ng - start).min(batch_size);
        let slice_null = table
            .null_group
            .filter(|&g| (start..start + len).contains(&(g as usize)))
            .map(|g| g - start as u32);
        let mut cols = K::unpack_keys(layout, &table.keys[start..start + len], slice_null);
        for (col, spec) in accs.cols.iter().zip(plan.agg_exec.agg_specs.iter()) {
            cols.extend(col.emit_slice(start, len, spec, plan.agg_exec.mode.clone())?);
        }
        let batch = RowVector::new_with_rows(Arc::clone(&plan.agg_exec.output_schema), cols, len)
            .map_err(ExecError::from_vector)?;
        push_output(batch, &plan.agg_exec.metrics, &mut out, ctx)?;
        start += len;
    }
    Ok(out)
}
