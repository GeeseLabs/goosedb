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
#[cfg(feature = "test-utils")]
use goose_vector::RowVector;

use super::FusedAggPlan;
use super::GroupChunk;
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
use crate::primitives::open_addr::MERGE_CHECK_GROUPS;
use crate::primitives::open_addr::MIN_TABLE_SLOTS;
use crate::primitives::open_addr::OpenAddrTable;
use crate::primitives::open_addr::ProbeInput;
use crate::primitives::open_addr::max_groups_for_slots;
use crate::primitives::open_addr::next_capacity;
use crate::primitives::radix_scatter::LEVEL1_FANOUT;
use crate::primitives::radix_scatter::group_partition;
use crate::spill_buffer::BatchStream;
use crate::spill_buffer::PrechargedBatch;
use crate::spill_buffer::SpillableBatchBuffer;
use crate::spill_buffer::try_precharge_batch;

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

type ChargedTable<K> = (OpenAddrTable<K>, MemoryReservation);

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
    for (mut table, mut charge) in tables {
        ctx.check_cancelled()?;
        table.release_index(&mut charge);
        let chunks = PartialChunks::new(&spill.exec, &charge, table.num_groups())?;
        let mut hash_buf = Vec::new();
        emit_grouped_chunks(
            &table,
            plan,
            GroupedOutput::Partial(&chunks),
            &|| ctx.check_cancelled(),
            &mut |chunk| spill.spill_partial_batch(chunk, &mut hash_buf, None),
        )?;
        drop((table, charge));
    }
    ctx.check_cancelled()?;
    spill.flush_staged()?;
    let stream = finalize_packed_spill(plan, spill, ctx)?;
    Ok(GroupedMergeResult::Spilled(stream))
}

/// Sequential merges borrow the donor arrays directly. A partition gathers
/// only its selected groups into the same bounded probe and merge loop.
fn merge_groups<K: PackedKey>(
    dst: &mut OpenAddrTable<K>,
    src: &OpenAddrTable<K>,
    selected: Option<&[u32]>,
    ctx: &ExecutionContext<'_>,
    mut admit: impl FnMut(usize, usize) -> exn::Result<(), ExecError>,
) -> exn::Result<(), ExecError> {
    let mut tile_keys = [K::default(); TILE_LANES];
    let mut tile_hashes = [0u64; TILE_LANES];
    let mut dst_gids = [0u32; TILE_LANES];
    let groups = selected.map_or(src.num_groups(), |gids| gids.len());
    for base in (0..groups).step_by(TILE_LANES) {
        if base.is_multiple_of(MERGE_CHECK_GROUPS) {
            ctx.check_cancelled()?;
        }
        let end = base.saturating_add(TILE_LANES).min(groups);
        let len = end - base;
        let gids = selected.map(|ids| &ids[base..end]);
        let (keys, hashes, null_lane) = if let Some(ids) = gids {
            let mut null = None;
            for (i, &gid) in ids.iter().enumerate() {
                tile_keys[i] = src.keys.values[gid as usize];
                tile_hashes[i] = src.hashes[gid as usize];
                if src.keys.null_group == Some(gid) {
                    null = Some(i);
                }
            }
            (&tile_keys[..len], &tile_hashes[..len], null)
        } else {
            let null = src.keys.null_group.and_then(|gid| {
                let idx = gid as usize;
                (base..end).contains(&idx).then(|| idx - base)
            });
            (&src.keys.values[base..end], &src.hashes[base..end], null)
        };
        let input = ProbeInput {
            keys,
            hashes,
            valid_mask: null_lane.map(|lane| !(1u64 << lane)),
        };
        dst.probe_groups(input, &mut dst_gids[..len], &mut admit)?;
        for (i, &dst_gid) in dst_gids[..len].iter().enumerate() {
            let src_gid = gids.map_or(base + i, |ids| ids[i] as usize);
            dst.accs
                .merge_group_from(dst_gid as usize, &src.accs, src_gid);
        }
    }
    Ok(())
}

#[derive(Default)]
struct GroupedBatches {
    pending: Vec<PrechargedBatch>,
    flow_bytes: u64,
}

enum GroupedMergeResult {
    Batches(GroupedBatches),
    Spilled(BatchStream),
}

fn merge_slots(mut slots: usize, groups: usize) -> exn::Result<usize, ExecError> {
    while (max_groups_for_slots(slots) as usize) < groups {
        slots = next_capacity::<u32>(slots, MIN_TABLE_SLOTS)
            .ok_or_else(|| ExecError::memory_limit("Fused aggregate group capacity exceeded"))?;
    }
    Ok(slots)
}

fn group_buckets<K: PackedKey>(
    src: &OpenAddrTable<K>,
    num_parts: usize,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<Vec<Vec<u32>>, ExecError> {
    let hashes = &src.hashes[..src.num_groups()];
    // The table stores a zero hash for its dedicated NULL group.
    debug_assert!(src.keys.null_group.is_none_or(|g| hashes[g as usize] == 0));
    let partition = |hash| group_partition(hash, num_parts);
    let mut counts = [0usize; LEVEL1_FANOUT];
    for chunk in hashes.chunks(MERGE_CHECK_GROUPS) {
        ctx.check_cancelled()?;
        for &hash in chunk {
            counts[partition(hash)] += 1;
        }
    }
    ctx.check_cancelled()?;
    let mut buckets: Vec<Vec<u32>> = counts[..num_parts]
        .iter()
        .map(|&n| Vec::with_capacity(n))
        .collect();
    for (block, chunk) in hashes.chunks(MERGE_CHECK_GROUPS).enumerate() {
        ctx.check_cancelled()?;
        for (i, &hash) in chunk.iter().enumerate() {
            buckets[partition(hash)].push((block * MERGE_CHECK_GROUPS + i) as u32);
        }
    }
    Ok(buckets)
}

/// Borrow the inputs until all partitions succeed. Scratch tables are live only
/// for the workers currently merging a partition.
fn merge_grouped_partitions<K: PackedKey>(
    tables: &[ChargedTable<K>],
    total_groups: usize,
    plan: &FusedAggPlan,
    exec: &HashAggExec,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<GroupedBatches, ExecError> {
    let num_drivers = ctx.config.num_drivers;
    // Aim for a local L2-sized table without subdividing below an output batch.
    let target = exec.local_spill_threshold.max(ctx.config.batch_size.max(1));
    let num_parts = (total_groups / target)
        .max(num_drivers)
        .min(LEVEL1_FANOUT)
        .next_power_of_two();
    ctx.check_cancelled()?;
    // Size buckets exactly, even under skew. The reservation covers one gid per group.
    let mut bucket_res = MemoryReservation::new(ctx.memory_pool.clone(), "FusedPrimitivesBuckets");
    bucket_res.try_resize(total_groups.saturating_mul(size_of::<u32>()))?;
    let per_src_buckets = MorselThreadPool::global()
        .map(tables.len(), num_drivers, |i| {
            group_buckets(&tables[i].0, num_parts, ctx)
        })
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    let merge = |p: usize| -> exn::Result<GroupedBatches, ExecError> {
        ctx.check_cancelled()?;
        let part_total: usize = per_src_buckets.iter().map(|b| b[p].len()).sum();
        if part_total == 0 {
            return Ok(GroupedBatches::default());
        }
        let est_groups = part_total.min(1 << 20);
        let init_slots = merge_slots(MIN_TABLE_SLOTS, est_groups)?;
        let init_bytes =
            plan.grouped_bytes(OpenAddrTable::<K>::bytes_for_slots(init_slots), est_groups);
        let mut merge_res = MemoryReservation::new(ctx.memory_pool.clone(), "FusedPrimitivesMerge");
        merge_res.try_resize(init_bytes)?;
        let mut merged =
            OpenAddrTable::<K>::with_accumulators(init_slots, &plan.agg_specs, est_groups);
        for ((src, _), buckets) in tables.iter().zip(&per_src_buckets) {
            merge_groups(
                &mut merged,
                src,
                Some(&buckets[p]),
                ctx,
                |bytes, capacity| merge_res.try_resize(plan.grouped_bytes(bytes, capacity)),
            )?;
        }
        debug_assert_eq!(merge_res.bytes(), merged.approx_memory_bytes());
        emit_grouped_batches(&mut merged, &mut merge_res, plan, exec, ctx, false)
    };
    let part_batches = MorselThreadPool::global().map(num_parts, num_drivers, merge);
    // A denial in one partition must not hide a SQL error in another.
    let mut out = GroupedBatches::default();
    let mut denied = None;
    let mut retry = Vec::new();
    for (p, part) in part_batches.into_iter().enumerate() {
        match part {
            Ok(batches) => {
                out.pending.extend(batches.pending);
                out.flow_bytes += batches.flow_bytes;
            }
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                denied = Some(err);
                retry.push(p);
            }
            Err(err) => return Err(err),
        }
    }
    let Some(denial) = denied else {
        return Ok(out);
    };
    // A sibling's provisional output can prevent a partition from even
    // building its table. Check denied partitions in isolation before the
    // caller tries a larger in-place merge or spills the original inputs.
    drop(out);
    for p in retry {
        if let Err(err) = merge(p)
            && err.code != ErrorCode::MemoryLimitExceeded
        {
            return Err(err);
        }
    }
    Err(denial)
}

/// Admission is atomic for a whole donor. Once the first tile is merged,
/// only cancellation can interrupt the transfer, and no prefix is retried.
fn admit_donor<K: PackedKey>(
    dst: &OpenAddrTable<K>,
    charge: &mut MemoryReservation,
    src: &OpenAddrTable<K>,
    plan: &FusedAggPlan,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<(), ExecError> {
    let mut admit = |additional: usize| -> exn::Result<(), ExecError> {
        let groups = dst.num_groups().saturating_add(additional);
        let slots = merge_slots(dst.slots.len(), groups)?;
        charge.try_resize(plan.grouped_bytes(
            OpenAddrTable::<K>::bytes_for_slots(slots),
            dst.acc_capacity_after(groups),
        ))
    };
    match admit(src.num_groups()) {
        Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
            // Only pay for a second lookup when the upper bound does not fit.
            admit(dst.missing_groups(src, &|| ctx.check_cancelled())?)
        }
        result => result,
    }
}

fn finalize_grouped_tables<K: PackedKey>(
    mut tables: Vec<ChargedTable<K>>,
    plan: &FusedAggPlan,
    exec: &HashAggExec,
    spill_coord: Option<&Arc<AggSpillCoordinator>>,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<GroupedMergeResult, ExecError> {
    let total_groups: usize = tables.iter().map(|(t, _)| t.num_groups()).sum();
    let num_drivers = ctx.config.num_drivers.max(1);

    // Repartitioning probes every input and holds all sources until output
    // admission succeeds. Reuse a dominant table when its donors together
    // have less than one batch of work. Keep the driver order for floating
    // results since starting with the largest table can change their sum.
    if num_drivers > 1
        && total_groups > 8_192
        && tables.len() > 1
        && (tables
            .iter()
            .all(|(t, _)| total_groups - t.num_groups() >= ctx.config.batch_size.max(1))
            || exec
                .agg_specs
                .iter()
                .any(|spec| spec.output_type.is_float()))
    {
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

    // Keep the largest table and its charge through the merge.
    let Some((mut dst, mut charge)) = take_largest(&mut tables, |(table, _)| table.num_groups())
    else {
        return Ok(GroupedMergeResult::Batches(GroupedBatches::default()));
    };
    let mut remaining = tables.into_iter();
    while let Some((src, src_charge)) = remaining.next() {
        ctx.check_cancelled()?;
        if let Err(err) = admit_donor(&dst, &mut charge, &src, plan, ctx) {
            if err.code == ErrorCode::MemoryLimitExceeded
                && let Some(spill) = spill_coord
            {
                let all = [(dst, charge), (src, src_charge)]
                    .into_iter()
                    .chain(remaining);
                return spill_grouped_tables(plan, spill, all, ctx);
            }
            return Err(err);
        }
        merge_groups(&mut dst, &src, None, ctx, |bytes, capacity| {
            debug_assert!(plan.grouped_bytes(bytes, capacity) <= charge.bytes());
            Ok(())
        })?;
        drop((src, src_charge));
        // Duplicate keys may have avoided growth of either array.
        let used = dst.approx_memory_bytes();
        debug_assert!(used <= charge.bytes());
        charge.try_resize(used)?;
        charge.flush_slack();
    }
    match emit_grouped_batches(
        &mut dst,
        &mut charge,
        plan,
        exec,
        ctx,
        spill_coord.is_some(),
    ) {
        Ok(batches) => Ok(GroupedMergeResult::Batches(batches)),
        Err(err) => {
            if err.code == ErrorCode::MemoryLimitExceeded
                && !dst.keys.values.is_empty()
                && let Some(spill) = spill_coord
            {
                ctx.check_cancelled()?;
                return spill_grouped_tables(plan, spill, [(dst, charge)], ctx);
            }
            Err(err)
        }
    }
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
    let spilled = || spill_coord.filter(|spill| spill.has_spilled());
    // A global lane driver already owns the same single row of typed columns
    // as an ordinary driver. Keep their order, including floating-point sums.
    let Some((plan, width)) = lanes.and_then(|plan| Some((plan, plan.key_layout()?.width())))
    else {
        ctx.check_cancelled()?;
        let pairs = outcomes
            .into_iter()
            .filter_map(|outcome| match outcome {
                AggregateOutcome::Evicted => {
                    debug_assert!(spilled().is_some());
                    None
                }
                resident => Some(resident.into_ordinary()),
            })
            .collect();
        return finalize_standard_grouping_states(exec, spill_coord, pairs, nonowner_global, ctx);
    };
    let any_ordinary = outcomes
        .iter()
        .any(|o| matches!(o, AggregateOutcome::Ordinary(..)));
    // An evicted driver may have resumed and finished in packed state.
    // Finalize its committed prefix even when no table remains in memory.
    if any_ordinary || spilled().is_some() {
        let mut pairs = Vec::with_capacity(outcomes.len());
        let combine = !plan.needs_driver_order();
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
                    if spilled().is_none()
                        && let Some(key_type) = plan.direct_integral_key()
                    {
                        let state = mode.into_integral(key_type, &mut source, &check)?;
                        pairs.push((state, source));
                        continue;
                    }
                    mode.release_index(&mut source);
                    // A previous migration can start spilling during this loop.
                    if let Some(spill) = spilled() {
                        let chunks = PartialChunks::new(exec, &source, mode.num_groups())?;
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
                    driver.migrate_packed(plan, &mode, &source, &check)?;
                    drop((mode, source));
                    if combine {
                        grouped = Some(driver);
                    } else {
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
    let drivers = outcomes.into_iter().filter_map(|outcome| match outcome {
        AggregateOutcome::Primitive(mode, charge) => Some((mode, charge)),
        AggregateOutcome::Evicted | AggregateOutcome::Ordinary(..) => None,
    });
    let merged = match width {
        PackedKeyWidth::U64 => {
            let tables = drivers
                .filter_map(|(mode, res)| match mode {
                    PrimitiveMode::Grouped64(table) if table.num_groups() > 0 => Some((table, res)),
                    _ => None,
                })
                .collect();
            finalize_grouped_tables(tables, plan, exec, spill_coord, ctx)?
        }
        PackedKeyWidth::W128 => {
            let tables = drivers
                .filter_map(|(mode, res)| match mode {
                    PrimitiveMode::Grouped128(table) if table.num_groups() > 0 => {
                        Some((table, res))
                    }
                    _ => None,
                })
                .collect();
            finalize_grouped_tables(tables, plan, exec, spill_coord, ctx)?
        }
    };
    let out_batches = match merged {
        GroupedMergeResult::Batches(batches) => batches,
        GroupedMergeResult::Spilled(stream) => return Ok(stream),
    };

    exec.metrics
        .add_wall_ns(plan.host.monotonic_ns().saturating_sub(t0_ns));

    // Only the completed stream must leave headroom for downstream operators.
    // Speculative output stays charged until this handoff or a failed merge.
    let mut buffer = SpillableBatchBuffer::new(
        ctx.memory_pool.clone(),
        ctx.spill_runtime.clone(),
        Arc::clone(&exec.metrics),
        "FusedPrimitivesOutput",
    )
    .boundary();
    // A failed partition can discard earlier batches and replay all the original tables.
    // Publish only the output that actually survived the merge.
    for batch in out_batches.pending {
        ctx.check_cancelled()?;
        buffer.push_precharged(batch)?;
    }
    let stream = buffer.finish()?;
    // Sealing a spill writer can block after the last push.
    ctx.check_cancelled()?;
    let metrics = &exec.metrics;
    metrics.add_rows_out(stream.num_rows() as u64);
    metrics.add_batches_out(stream.num_batches() as u64);
    if crate::flow::is_active() {
        metrics.add_output_bytes(out_batches.flow_bytes);
    }
    Ok(stream)
}

fn emit_grouped_batches<K: PackedKey>(
    table: &mut OpenAddrTable<K>,
    charge: &mut MemoryReservation,
    plan: &FusedAggPlan,
    exec: &HashAggExec,
    ctx: &ExecutionContext<'_>,
    allow_output_spill: bool,
) -> exn::Result<GroupedBatches, ExecError> {
    table.release_index(charge);
    let layout = plan.key_layout().expect("grouped layout");
    let size = ctx.config.batch_size.max(1);
    let groups = table.num_groups();
    let mut out = GroupedBatches::default();
    // Emit the short tail first. The last full batch can reuse the packed key
    // allocation once all keys have been decoded. Keep the columns charged.
    for first in (0..groups).step_by(size).rev() {
        ctx.check_cancelled()?;
        let len = (groups - first).min(size);
        let chunk = GroupChunk::read(&table.keys, &table.accs, layout, first, len);
        if first == 0 {
            table.keys.values = Vec::new();
            charge.shrink(charge.bytes() - table.accs.approx_memory_bytes());
            charge.flush_slack();
        }
        let batch = chunk.emit(&exec.output_schema, exec.mode.clone())?;
        if crate::flow::is_active() {
            out.flow_bytes += batch.decoded_bytes() as u64;
        }
        // Only the last batch of a sequential merge can go straight to the
        // spillable boundary. Every other batch must retain its own lease.
        match try_precharge_batch(
            batch,
            ctx.memory_pool.clone(),
            "FusedPrimitivesOutput",
            allow_output_spill && first == 0,
            None,
        ) {
            Ok(batch) => out.pending.push(batch),
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded => {
                // The result is still provisional. Check the remaining columns
                // for SQL errors before retrying or reporting memory pressure.
                drop(out);
                for start in (0..first).step_by(size) {
                    ctx.check_cancelled()?;
                    table.accs.emit_columns(start, size, exec.mode.clone())?;
                }
                return Err(err);
            }
            Err(err) => return Err(err),
        }
    }
    out.pending.reverse();
    Ok(out)
}
