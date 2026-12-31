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

//! Finalize aggregate drivers through ordinary states, packed tables, or spill replay.

use std::sync::Arc;

use goose_ir::ErrorCode;
#[cfg(feature = "test-utils")]
use goose_ir::Schema;
use goose_vector::RowVector;

use super::FusedAggPlan;
use super::GroupedOutput;
use super::PackedReplay;
use super::PartialChunks;
use super::PrimitiveMode;
use super::emit_grouped_chunks;
use crate::engine::ExecutionContext;
use crate::engine::grouping::sink::AggregateDriver;
use crate::engine::grouping::sink::AggregateOutcome;
#[cfg(feature = "test-utils")]
use crate::engine::grouping::sink::AggregateSink;
use crate::engine::grouping::standard::finalize_standard_grouping_states;
use crate::error::ExecError;
#[cfg(feature = "test-utils")]
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::adaptive::take_largest;
use crate::operators::hash_agg::spill::AggSpillCoordinator;
use crate::pool::MorselThreadPool;
use crate::primitives::key_pack::PackedKey;
use crate::primitives::key_pack::PackedKeyWidth;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::open_addr::MIN_TABLE_SLOTS;
use crate::primitives::open_addr::OpenAddrTable;
use crate::primitives::open_addr::ProbeInput;
use crate::primitives::open_addr::max_groups_for_slots;
use crate::primitives::open_addr::next_capacity;
use crate::primitives::radix_scatter::LEVEL1_FANOUT;
use crate::primitives::radix_scatter::group_partition;
use crate::primitives::scatter_agg::PrimitiveAccTable;
use crate::primitives::scatter_agg::probe_groups;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::SpillableBatchBuffer;

#[cfg(feature = "test-utils")]
impl HashAggExec {
    pub fn fused_sink(
        self: &Arc<Self>,
        input: &Schema,
        pool: Arc<MemoryPool>,
    ) -> Option<AggregateSink> {
        self.fused_sink_with_spill(input, None, pool)
    }

    pub fn fused_sink_with_spill(
        self: &Arc<Self>,
        input: &Schema,
        spill: Option<Arc<AggSpillCoordinator>>,
        pool: Arc<MemoryPool>,
    ) -> Option<AggregateSink> {
        self.fused_sink_with_input_filter(input, spill, pool, None)
    }

    pub fn fused_sink_with_input_filter(
        self: &Arc<Self>,
        input: &Schema,
        spill: Option<Arc<AggSpillCoordinator>>,
        pool: Arc<MemoryPool>,
        predicate: Option<goose_ir::Expr>,
    ) -> Option<AggregateSink> {
        use crate::engine::steps::StreamStep;
        use crate::metrics::OperatorMetrics;
        use crate::operators::filter::FilterOp;

        let mut steps = Vec::new();
        if let Some(predicate) = predicate {
            steps.push(StreamStep::Filter {
                op: FilterOp::new_compiled(predicate, input, 0.0, OperatorMetrics::new_arc()),
                name: "FilterExec".into(),
            });
        }
        let host = MemoryPool::resolve_host(Some(&pool));
        let plan = FusedAggPlan::try_compile(self, input, &mut steps, 0, host)?;
        Some(AggregateSink::new(
            Arc::clone(self),
            spill,
            Some(plan),
            Some(pool),
            &|| crate::operators::hash_agg::spill::check_cancelled(None, None),
        ))
    }

    /// Aggregates each element of `inputs` in a driver of its own and merges the drivers.
    pub fn fused_merge(
        self: &Arc<Self>,
        inputs: Vec<RowVector>,
        ctx: &ExecutionContext<'_>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let drivers = inputs.len();
        let host = MemoryPool::resolve_host(ctx.memory_pool.as_ref());
        let plan = FusedAggPlan::try_compile(self, &inputs[0].schema, &mut Vec::new(), 0, host)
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
            let mut sink = AggregateSink::new(
                Arc::clone(self),
                spill.clone(),
                Some(Arc::clone(&plan)),
                ctx.memory_pool.clone(),
                &|| ctx.check_cancelled(),
            );
            sink.ingest_with_cancel(input, None, &|| ctx.check_cancelled())?;
            sinks.push(sink);
        }
        let outcomes = sinks
            .into_iter()
            .map(AggregateSink::finish)
            .collect::<Result<_, _>>()?;
        let merged = finalize_aggregate(self, Some(&plan), spill.as_ref(), outcomes, false, ctx)?;
        std::iter::from_fn(|| merged.next_batch().transpose()).collect()
    }
}

type ChargedTable<K> = (OpenAddrTable<K>, PrimitiveAccTable, MemoryReservation);

// Only packed producers have proved that every key fits this layout.
// Mixed producers may have untagged NULLs or wider keys.
fn finalize_packed_spill(
    plan: &FusedAggPlan,
    spill: &AggSpillCoordinator,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let packed = PackedReplay::try_new(plan, &spill.exec);
    spill.finalize_spilled(
        Vec::new(),
        None,
        ctx.memory_pool.clone(),
        ctx.effective_cancelled(),
        ctx.parent_cancelled,
        packed.as_ref(),
    )
}

fn spill_grouped_tables<K: PackedKey>(
    plan: &FusedAggPlan,
    spill: &AggSpillCoordinator,
    tables: impl IntoIterator<Item = ChargedTable<K>>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<GroupedMergeResult, ExecError> {
    for (mut table, accs, mut charge) in tables {
        table.release_index(&mut charge);
        let chunks = PartialChunks::new(&spill.exec, &charge, table.num_groups())?;
        let mut hash_buf = Vec::new();
        emit_grouped_chunks(
            &table,
            &accs,
            plan,
            GroupedOutput::Partial(&chunks),
            &|| ctx.check_cancelled(),
            &mut |chunk| spill.spill_partial_batch(chunk, &mut hash_buf, None),
        )?;
        drop((table, accs, charge));
    }
    spill.flush_staged()?;
    let stream = finalize_packed_spill(plan, spill, ctx)?;
    Ok(GroupedMergeResult::Spilled(stream))
}

fn merge_bucket_batched<K: PackedKey>(
    merged_t: &mut OpenAddrTable<K>,
    merged_a: &mut PrimitiveAccTable,
    plan: &FusedAggPlan,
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
        probe_groups(
            merged_t,
            merged_a,
            ProbeInput {
                keys: &keys[..cnt],
                hashes: &hashes[..cnt],
                valid_mask: (valid_mask != u64::MAX).then_some(valid_mask),
            },
            &mut dst_gids[..cnt],
            |bytes, groups| merge_res.try_resize(plan.grouped_bytes(bytes, groups)),
        )?;
        for (i, &gid_u32) in chunk.iter().enumerate() {
            merged_a.merge_group_from(dst_gids[i] as usize, src_a, gid_u32 as usize);
        }
    }
    Ok(())
}

enum GroupedMergeResult {
    Batches(Vec<RowVector>),
    Spilled(BatchStream),
}

fn merge_slots(mut slots: usize, groups: usize) -> exn::Result<usize, ExecError> {
    while (max_groups_for_slots(slots) as usize) < groups {
        slots = next_capacity::<u32>(slots, MIN_TABLE_SLOTS)
            .ok_or_else(|| ExecError::memory_limit("Fused aggregate group capacity exceeded"))?;
    }
    Ok(slots)
}

/// Borrow the inputs until all partitions succeed. Scratch tables are live only
/// for the workers currently merging a partition.
fn merge_grouped_partitions<K: PackedKey>(
    tables: &[ChargedTable<K>],
    total_groups: usize,
    plan: &FusedAggPlan,
    exec: &HashAggExec,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let num_drivers = ctx.config.num_drivers;
    // Aim for a local L2-sized table without subdividing below an output batch.
    let target = exec.local_spill_threshold.max(ctx.config.batch_size.max(1));
    let num_parts = (total_groups / target)
        .max(num_drivers)
        .min(LEVEL1_FANOUT)
        .next_power_of_two();
    // Size buckets exactly, even under skew. The reservation covers one gid per group.
    let mut bucket_res = MemoryReservation::new(ctx.memory_pool.clone(), "FusedPrimitivesBuckets");
    bucket_res.try_resize(total_groups.saturating_mul(size_of::<u32>()))?;
    let per_src_buckets: Vec<Vec<Vec<u32>>> =
        MorselThreadPool::global().map(tables.len(), num_drivers, |src_idx| {
            let (src_t, _, _) = &tables[src_idx];
            let ng = src_t.num_groups();
            let partition = |gid: usize| {
                if src_t.null_group == Some(gid as u32) {
                    0
                } else {
                    group_partition(src_t.hashes[gid], num_parts)
                }
            };
            let mut counts = [0usize; LEVEL1_FANOUT];
            for gid in 0..ng {
                counts[partition(gid)] += 1;
            }
            let mut buckets: Vec<Vec<u32>> = counts[..num_parts]
                .iter()
                .map(|&n| Vec::with_capacity(n))
                .collect();
            for gid in 0..ng {
                buckets[partition(gid)].push(gid as u32);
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
            let est_groups = part_total.min(1 << 20);
            let init_slots = merge_slots(MIN_TABLE_SLOTS, est_groups)?;
            let init_bytes =
                plan.grouped_bytes(OpenAddrTable::<K>::bytes_for_slots(init_slots), est_groups);
            let mut merge_res =
                MemoryReservation::new(ctx.memory_pool.clone(), "FusedPrimitivesMerge");
            merge_res.try_resize(init_bytes)?;
            let mut merged_t = OpenAddrTable::<K>::with_slot_capacity(init_slots);
            let mut merged_a = PrimitiveAccTable::new(&plan.agg_specs, est_groups);
            for (src_idx, (src_t, src_a, _)) in tables.iter().enumerate() {
                merge_bucket_batched(
                    &mut merged_t,
                    &mut merged_a,
                    plan,
                    &mut merge_res,
                    src_t,
                    src_a,
                    &per_src_buckets[src_idx][p],
                )?;
            }
            debug_assert_eq!(
                merge_res.bytes(),
                merged_t.approx_memory_bytes() + merged_a.approx_memory_bytes(),
            );
            emit_grouped_batches(&merged_t, &merged_a, plan, exec, ctx)
        },
    );
    // A denial in one partition must not hide a SQL error in another.
    let mut out = Vec::new();
    let mut denied = None;
    for part in part_batches {
        match part {
            Ok(batches) => out.extend(batches),
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded => denied = Some(err),
            Err(err) => return Err(err),
        }
    }
    denied.map_or(Ok(out), Err)
}

fn finalize_grouped_tables<K: PackedKey>(
    mut tables: Vec<ChargedTable<K>>,
    plan: &FusedAggPlan,
    exec: &HashAggExec,
    spill_coord: Option<&Arc<AggSpillCoordinator>>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<GroupedMergeResult, ExecError> {
    let total_groups: usize = tables.iter().map(|(t, _, _)| t.num_groups()).sum();
    let num_drivers = ctx.config.num_drivers.max(1);

    if tables.len() > 1 && num_drivers > 1 && total_groups > 8_192 {
        match merge_grouped_partitions(&tables, total_groups, plan, exec, ctx) {
            Ok(batches) => return Ok(GroupedMergeResult::Batches(batches)),
            Err(err) if err.code != ErrorCode::MemoryLimitExceeded => return Err(err),
            Err(_) => {
                ctx.check_cancelled()?;
                if let Some(spill) = spill_coord {
                    return spill_grouped_tables(plan, spill, tables, ctx);
                }
                // The scratch tables and all speculative output have been dropped.
                // Without disk, try reusing the largest input table below.
            }
        }
    }

    // Keep the largest table and its existing charge through the merge.
    let Some((mut dst_t, mut dst_a, mut dst_res)) =
        take_largest(&mut tables, |(table, _, _)| table.num_groups())
    else {
        return Ok(GroupedMergeResult::Batches(Vec::new()));
    };
    let mut remaining = tables.into_iter();
    while let Some((src_t, src_a, src_res)) = remaining.next() {
        let ng = src_t.num_groups();
        // Admit both arrays before mutating either table. A failed merge can
        // then spill the two original inputs without tracking a partial prefix.
        let mut admit = |groups: usize| -> exn::Result<(), ExecError> {
            let slots = merge_slots(dst_t.slots.len(), groups)?;
            dst_res.try_resize(plan.grouped_bytes(
                OpenAddrTable::<K>::bytes_for_slots(slots),
                dst_a.capacity_after(groups),
            ))
        };
        let mut needed_groups = dst_t.num_groups().saturating_add(ng);
        let mut admission = admit(needed_groups);
        if let Err(err) = &admission
            && err.code == ErrorCode::MemoryLimitExceeded
        {
            // Only pay for a second lookup when the upper bound does not fit.
            needed_groups = dst_t
                .num_groups()
                .saturating_add(dst_t.missing_groups(&src_t));
            admission = admit(needed_groups);
        }
        if let Err(err) = admission {
            if err.code == ErrorCode::MemoryLimitExceeded
                && let Some(spill) = spill_coord
            {
                let all = [(dst_t, dst_a, dst_res), (src_t, src_a, src_res)]
                    .into_iter()
                    .chain(remaining);
                return spill_grouped_tables(plan, spill, all, ctx);
            }
            return Err(err);
        }
        while dst_t.keys.len() < needed_groups {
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
        // Duplicate keys may have avoided accumulator growth.
        let used = dst_t.approx_memory_bytes() + dst_a.approx_memory_bytes();
        debug_assert!(used <= dst_res.bytes());
        dst_res.try_resize(used)?;
        dst_res.flush_slack();
    }
    Ok(GroupedMergeResult::Batches(emit_grouped_batches(
        &dst_t, &dst_a, plan, exec, ctx,
    )?))
}

/// Use packed finalization only for drivers that share a compiled key and state layout.
pub(crate) fn finalize_aggregate(
    exec: &Arc<HashAggExec>,
    lanes: Option<&FusedAggPlan>,
    spill_coord: Option<&Arc<AggSpillCoordinator>>,
    outcomes: Vec<AggregateOutcome>,
    nonowner_global: bool,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<BatchStream, ExecError> {
    let Some(plan) = lanes else {
        return finalize_standard_grouping_states(
            exec,
            spill_coord,
            outcomes
                .into_iter()
                .map(AggregateOutcome::into_ordinary)
                .collect(),
            nonowner_global,
            ctx,
        );
    };
    let any_ordinary = outcomes
        .iter()
        .any(|o| matches!(o, AggregateOutcome::Ordinary(..)));
    // An evicted driver may have resumed and finished in packed state.
    // Finalize its committed prefix even when no table remains in memory.
    let spilled = || spill_coord.filter(|spill| spill.has_spilled());
    if any_ordinary || spilled().is_some() {
        let mut pairs = Vec::with_capacity(outcomes.len());
        let mut grouped = None;
        let check = || ctx.check_cancelled();
        for outcome in outcomes {
            match outcome {
                AggregateOutcome::Evicted => debug_assert!(spilled().is_some()),
                AggregateOutcome::Ordinary(st, res) => pairs.push((*st, res)),
                AggregateOutcome::Primitive(mut mode, mut source) => {
                    check()?;
                    if !mode.has_groups() {
                        continue;
                    }
                    let chunks = mode.drain_chunks(exec, &mut source)?;
                    // A previous migration can start spilling during this loop.
                    if let Some(spill) = spilled() {
                        let mut hashes = Vec::new();
                        mode.for_each_partial_chunk(plan, &chunks, &check, |chunk| {
                            spill.spill_partial_batch(chunk, &mut hashes, None)
                        })?;
                        drop((chunks, mode, source));
                        check()?;
                        continue;
                    }
                    // Finished ordinary states may already own sealed radix buffers.
                    // Fold the packed siblings into one writable group table.
                    let mut driver = grouped.take().unwrap_or_else(|| {
                        AggregateDriver::ordinary(
                            Arc::clone(exec),
                            spill_coord.cloned(),
                            source.pool().cloned(),
                        )
                    });
                    driver.migrate_packed(plan, &mode, &chunks, &check)?;
                    drop((chunks, mode, source));
                    if plan.key_layout().is_some() {
                        grouped = Some(driver);
                    } else {
                        // Preserve driver order for global floating-point sums.
                        pairs.push(driver.finish()?.into_ordinary());
                    }
                }
            }
        }
        if let Some(driver) = grouped {
            pairs.push(driver.finish()?.into_ordinary());
        }
        if !any_ordinary && let Some(spill) = spilled() {
            return finalize_packed_spill(plan, spill, ctx);
        }
        return finalize_standard_grouping_states(exec, spill_coord, pairs, nonowner_global, ctx);
    }

    let t0_ns = plan.host.monotonic_ns();
    let driver_count = outcomes.len();
    let drivers = outcomes.into_iter().filter_map(|outcome| match outcome {
        AggregateOutcome::Primitive(mode, charge) => Some((*mode, charge)),
        AggregateOutcome::Evicted | AggregateOutcome::Ordinary(..) => None,
    });
    let mut out_batches: Vec<RowVector> = Vec::new();

    if let Some(layout) = plan.key_layout() {
        let merged = match layout.width() {
            PackedKeyWidth::U64 => {
                let tables = drivers
                    .filter_map(|(mode, res)| match mode {
                        PrimitiveMode::Grouped64 { table, accs } if table.num_groups() > 0 => {
                            Some((table, accs, res))
                        }
                        _ => None,
                    })
                    .collect();
                finalize_grouped_tables(tables, plan, exec, spill_coord, ctx)?
            }
            PackedKeyWidth::W128 => {
                let tables = drivers
                    .filter_map(|(mode, res)| match mode {
                        PrimitiveMode::Grouped128 { table, accs } if table.num_groups() > 0 => {
                            Some((table, accs, res))
                        }
                        _ => None,
                    })
                    .collect();
                finalize_grouped_tables(tables, plan, exec, spill_coord, ctx)?
            }
        };
        match merged {
            GroupedMergeResult::Batches(batches) => out_batches = batches,
            GroupedMergeResult::Spilled(stream) => return Ok(stream),
        }
    } else {
        // Global output still owns the merged accumulators until emission.
        let mut reservations = Vec::with_capacity(driver_count);
        let mut merged_accs: Option<PrimitiveAccTable> = None;
        for (mode, charge) in drivers {
            reservations.push(charge);
            if let PrimitiveMode::Global { accs, has_rows } = mode
                && has_rows
            {
                match &mut merged_accs {
                    None => merged_accs = Some(accs),
                    Some(dst) => dst.merge_group_from(0, &accs, 0),
                }
            }
        }
        ctx.check_cancelled()?;
        if merged_accs.is_none() && !nonowner_global {
            let mut empty_accs = PrimitiveAccTable::new(&plan.agg_specs, 1);
            empty_accs.resize_groups(1);
            merged_accs = Some(empty_accs);
        }
        if let Some(accs) = merged_accs {
            let cols = accs.columns.emit_columns(0, 1, exec.mode.clone())?;
            let batch = RowVector::new_with_rows(Arc::clone(&exec.output_schema), cols, 1)
                .map_err(ExecError::from_vector)?;
            out_batches.push(batch);
        }
        drop(reservations);
    }

    exec.metrics
        .add_wall_ns(plan.host.monotonic_ns().saturating_sub(t0_ns));

    // All driver tables are gone. Charge the single completed stream as
    // a blocking boundary with headroom for downstream operators.
    let mut buffer = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        Arc::clone(&exec.metrics),
        "FusedPrimitivesOutput",
    )
    .boundary();
    // A failed partition can discard earlier batches and replay all the original tables.
    // Publish only the output that actually survived the merge.
    let output_bytes = crate::flow::is_active()
        .then(|| out_batches.iter().map(|b| b.decoded_bytes() as u64).sum());
    buffer.extend(out_batches)?;
    let stream = buffer.finish()?;
    let metrics = &exec.metrics;
    metrics.add_rows_out(stream.num_rows() as u64);
    metrics.add_batches_out(stream.num_batches() as u64);
    if let Some(bytes) = output_bytes {
        metrics.add_output_bytes(bytes);
    }
    Ok(stream)
}

fn emit_grouped_batches<K: PackedKey>(
    table: &OpenAddrTable<K>,
    accs: &PrimitiveAccTable,
    plan: &FusedAggPlan,
    exec: &HashAggExec,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let mut out = Vec::new();
    emit_grouped_chunks(
        table,
        accs,
        plan,
        GroupedOutput::Final(exec, ctx.config.batch_size.max(1)),
        &|| ctx.check_cancelled(),
        &mut |batch| {
            out.push(batch);
            Ok(())
        },
    )?;
    Ok(out)
}
