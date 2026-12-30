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

mod agg_skew;
mod skew_join;

use std::cmp::Reverse;
use std::collections::HashMap;

#[cfg(feature = "test-utils")]
pub use agg_skew::AggSkewSplitPlan;
pub use agg_skew::try_plan_agg_skew_split;
use goose_exec::planner::PhysicalPlan;
#[cfg(feature = "test-utils")]
pub use skew_join::SkewSplitCandidate;
#[cfg(feature = "test-utils")]
pub use skew_join::find_skew_split_candidate;
pub use skew_join::try_plan_bucket_coalescing;
pub use skew_join::try_plan_skew_split;

use crate::DistributedError;
use crate::cluster::FragmentSources;
use crate::cluster::SHARED_EXCHANGE;
use crate::cluster::StageInputPlan;
use crate::cluster::TcpExecEnv;
use crate::cluster::exchange_stream::CompletedExchange;
use crate::partition_store::PreSerializedDirectory;
use crate::protocol::IncomingExchangeSpec;
use crate::protocol::SkewChunkSlice;

/// The exchange that supplies every row of a join input, through row-preserving or
/// row-removing operators only.
pub(crate) fn only_source(mut plan: &PhysicalPlan) -> Option<u64> {
    loop {
        match plan {
            PhysicalPlan::ExchangeSource { exchange_id, .. } => return Some(*exchange_id),
            PhysicalPlan::Project { input, .. } | PhysicalPlan::Filter { input, .. } => {
                plan = input
            }
            _ => return None,
        }
    }
}

/// The exchange that supplies every row of a join input without post-exchange filtering.
fn unfiltered_only_source(mut plan: &PhysicalPlan) -> Option<u64> {
    loop {
        match plan {
            PhysicalPlan::ExchangeSource { exchange_id, .. } => return Some(*exchange_id),
            PhysicalPlan::Project { input, .. } => plan = input,
            _ => return None,
        }
    }
}

/// Whether a hash join reads two committed, co-partitioned hash exchanges whose observed
/// right (build) bytes reach the configured multiple of the left (probe) bytes.
pub fn build_swap_wanted(
    join: &PhysicalPlan,
    completed: &HashMap<u64, CompletedExchange>,
    config: &goose_exec::ExecutionConfig,
) -> bool {
    let PhysicalPlan::HashJoin { left, right, .. } = join else {
        return false;
    };
    let (Some(probe_eid), Some(build_eid)) = (only_source(left), unfiltered_only_source(right))
    else {
        return false;
    };
    if probe_eid == build_eid {
        return false;
    }
    let (Some(probe), Some(build)) = (completed.get(&probe_eid), completed.get(&build_eid)) else {
        return false;
    };
    probe.is_hash()
        && build.is_hash()
        && probe.num_buckets == build.num_buckets
        && build.total_bytes >= config.aqe_swap_build_min_bytes
        && build.total_bytes
            >= probe
                .total_bytes
                .saturating_mul(config.aqe_swap_build_ratio)
}

#[stacksafe::stacksafe]
pub fn swap_build_sides(
    node: &mut PhysicalPlan,
    completed: &HashMap<u64, CompletedExchange>,
    config: &goose_exec::ExecutionConfig,
) -> u64 {
    if build_swap_wanted(node, completed, config)
        && let Some(swapped) = goose_exec::planner::swap_build_side(node)
    {
        *node = swapped;
        return 1;
    }
    let mut swaps = 0;
    node.for_each_child_mut(|child| swaps += swap_build_sides(child, completed, config));
    swaps
}

/// Returns whether an `Inner` join has a broadcast left input and a non-broadcast right input
/// (e.g. after symmetric left-side AQE broadcast promotion), so flipping makes the small broadcast
/// input the hash-table build side while streaming the sharded right probe.
fn left_broadcast_inner_align_wanted(
    join: &PhysicalPlan,
    completed: &HashMap<u64, CompletedExchange>,
) -> bool {
    let PhysicalPlan::HashJoin {
        left,
        right,
        join_type: goose_ir::JoinType::Inner,
        build_side: goose_exec::planner::BuildSide::Right,
        ..
    } = join
    else {
        return false;
    };
    let Some(l_eid) = unfiltered_only_source(left) else {
        return false;
    };
    if !completed.get(&l_eid).is_some_and(|ce| ce.is_broadcast()) {
        return false;
    }
    !only_source(right)
        .is_some_and(|r_eid| completed.get(&r_eid).is_some_and(|ce| ce.is_broadcast()))
}

#[stacksafe::stacksafe]
fn align_left_broadcast_inners(
    node: &mut PhysicalPlan,
    completed: &HashMap<u64, CompletedExchange>,
) -> bool {
    let mut changed = false;
    node.for_each_child_mut(|child| changed |= align_left_broadcast_inners(child, completed));
    if left_broadcast_inner_align_wanted(node, completed)
        && let Some(swapped) = goose_exec::planner::swap_build_side(node)
    {
        *node = swapped;
        return true;
    }
    changed
}

/// Reverses each hash join of a stage whose inputs were both committed by earlier stages
/// and whose observed build is much larger than its probe, and aligns left-broadcast `Inner`
/// joins so the replicated small side builds the hash table. The decision reads only existing
/// exchange statistics, so it never adds or delays a stage boundary.
pub fn swap_committed_build_sides(
    stage_plan: &PhysicalPlan,
    env: &TcpExecEnv<'_>,
) -> Option<PhysicalPlan> {
    if !env.config.aqe_enabled {
        return None;
    }
    let completed = env.stages.completed_exchanges.lock();
    let allow_hash_swap = env.config.aqe_swap_build_ratio > 0;
    let mut wanted_swap = false;
    let mut wanted_bcast_align = false;
    stage_plan.visit(&mut |node| {
        if allow_hash_swap {
            wanted_swap |= build_swap_wanted(node, &completed, env.config);
        }
        wanted_bcast_align |= left_broadcast_inner_align_wanted(node, &completed);
    });
    if !wanted_swap && !wanted_bcast_align {
        return None;
    }
    let mut plan = stage_plan.clone();
    let swaps = if wanted_swap {
        swap_build_sides(&mut plan, &completed, env.config)
    } else {
        0
    };
    let aligned = if wanted_bcast_align {
        align_left_broadcast_inners(&mut plan, &completed)
    } else {
        false
    };
    drop(completed);
    if swaps == 0 && !aligned {
        return None;
    }
    if swaps > 0 {
        env.stages.aqe.lock().build_swaps += swaps;
    }
    Some(plan)
}

impl IncomingExchangeSpec {
    /// Bucket ownership is set by the stage planner. Fragment replay attaches
    /// committed runs and producer addresses at the dispatch boundary.
    pub(crate) fn assigned(
        exchange_id: u64,
        total_buckets: u16,
        is_broadcast: bool,
        assigned_buckets: Vec<u16>,
    ) -> Self {
        Self {
            exchange_id,
            total_buckets,
            is_broadcast,
            assigned_buckets,
            skew_slices: Vec::new(),
            committed: Vec::new(),
            producer_addrs: Vec::new(),
            pull_directory: None,
            pipelined: false,
            membership_facts: None,
        }
    }
}

pub fn build_default_stage_inputs(
    source_eids: &[u64],
    active_workers: usize,
    completed: &HashMap<u64, CompletedExchange>,
) -> StageInputPlan {
    let mut per_worker_specs = vec![Vec::new(); active_workers];
    for &eid in source_eids {
        let Some(ce) = completed.get(&eid) else {
            continue;
        };
        for (w, worker_specs) in per_worker_specs.iter_mut().enumerate() {
            let (total, buckets) = if ce.is_broadcast() {
                (1, ce.broadcast_buckets.clone())
            } else if ce.is_single() {
                (1, if w == 0 { vec![0] } else { Vec::new() })
            } else {
                (
                    ce.num_buckets,
                    (0..ce.num_buckets)
                        .filter(|b| usize::from(*b) % active_workers == w)
                        .collect(),
                )
            };
            worker_specs.push(IncomingExchangeSpec::assigned(
                eid,
                total,
                ce.is_broadcast(),
                buckets,
            ));
        }
    }
    StageInputPlan {
        reserved_stage: None,
        preallocated_attempts: None,
        active_workers,
        per_worker_specs,
    }
}

pub(crate) fn plan_stage_inputs(
    stage_plan: &PhysicalPlan,
    keep_worker_ring: bool,
    force_single_sink: bool,
    broadcast_output: bool,
    env: &TcpExecEnv<'_>,
) -> Result<StageInputPlan, DistributedError> {
    let mut plan = assign_stage_inputs(
        stage_plan,
        keep_worker_ring,
        force_single_sink,
        broadcast_output,
        env,
    )?;
    attach_committed_runs(
        &mut plan.per_worker_specs,
        &env.stages.completed_exchanges.lock(),
        env.worker_addrs,
    );
    Ok(plan)
}

/// Gives each spec of a replayable exchange the committed runs of its assigned
/// and skew-split buckets, in commit order. A dense bucket mask makes this
/// linear in specs times runs, including broadcast specs that own every bucket.
pub fn attach_committed_runs(
    per_worker_specs: &mut [Vec<IncomingExchangeSpec>],
    completed: &HashMap<u64, CompletedExchange>,
    producer_addrs: &[String],
) {
    let mut wanted = Vec::new();
    for spec in per_worker_specs.iter_mut().flatten() {
        let Some(exchange) = completed.get(&spec.exchange_id) else {
            continue;
        };
        spec.membership_facts = exchange.membership_facts;
        if !exchange.replayable {
            continue;
        }
        spec.producer_addrs = producer_addrs.to_vec();
        spec.pull_directory = exchange
            .pull_directory
            .as_ref()
            .map(PreSerializedDirectory::wire_arc);
        wanted.clear();
        let buckets = spec.assigned_buckets.iter().copied();
        for bucket in buckets.chain(spec.skew_slices.iter().map(|s| s.bucket_id)) {
            let bucket = usize::from(bucket);
            if bucket >= wanted.len() {
                wanted.resize(bucket + 1, false);
            }
            wanted[bucket] = true;
        }
        spec.committed.extend(
            exchange
                .committed
                .iter()
                .filter(|run| wanted.get(usize::from(run.bucket)) == Some(&true)),
        );
    }
}

/// Upper bound on total estimated resident scan input bytes for collapsing a leaf stage
/// onto a single worker instead of fanning out to the full cluster.
const SMALL_LEAF_STAGE_MAX_BYTES: u64 = 16 * 1024 * 1024;
/// Upper bound on total resident row-count upper bound for single-worker leaf collapse.
pub const SMALL_LEAF_STAGE_MAX_ROWS: u64 = 256_000;

fn scan_leaf_input_bytes(
    spec: &goose_ir::TableScanSpec,
    source: &dyn goose_vector::TableSource,
) -> Option<u64> {
    let effective_proj = spec.projection.as_ref().map(|cols| {
        if spec.filters.is_empty() {
            return cols.clone();
        }
        let mut refs = std::collections::HashSet::new();
        for f in &spec.filters {
            f.referenced_columns(&mut refs);
        }
        let mut combined = cols.clone();
        combined.extend(refs.iter().filter_map(|name| spec.schema.index_of(name)));
        combined.sort_unstable();
        combined.dedup();
        combined
    });
    source
        .estimated_scan_input_bytes(effective_proj.as_deref(), &spec.filters)
        .or_else(|| source.estimated_size_bytes())
}

/// Returns `true` when a leaf stage only scans small resident-known inputs (e.g., dimension
/// tables, `VALUES`, `EmptyRelation`) and has no sharded exchange inputs or row-multiplying
/// operators, so fanning out across all workers would only waste RPCs and broadcast edges.
pub fn should_collapse_small_leaf_stage(
    stage_plan: &PhysicalPlan,
    source_eids: &[u64],
    worker_count: usize,
    byte_cap: u64,
    catalog: &HashMap<String, std::sync::Arc<dyn goose_vector::TableSource>>,
    completed: &HashMap<u64, CompletedExchange>,
) -> bool {
    if worker_count <= 1 || byte_cap == 0 || source_eids.iter().any(|id| id & SHARED_EXCHANGE != 0)
    {
        return false;
    }
    let byte_cap = SMALL_LEAF_STAGE_MAX_BYTES.min(byte_cap);
    let mut total_bytes = 0u64;
    let mut total_rows = 0u64;
    for &eid in source_eids {
        let Some(ce) = completed.get(&eid) else {
            return false;
        };
        if !ce.is_broadcast() && !ce.is_single() {
            return false;
        }
        total_bytes = total_bytes.saturating_add(ce.total_bytes);
        total_rows = total_rows.saturating_add(ce.total_rows);
    }
    if total_bytes > byte_cap || total_rows > SMALL_LEAF_STAGE_MAX_ROWS {
        return false;
    }
    let mut eligible = true;
    stage_plan.visit(&mut |node| {
        if !eligible {
            return;
        }
        match node {
            PhysicalPlan::Sink { .. }
            | PhysicalPlan::Unnest { .. }
            | PhysicalPlan::Expand { .. } => {
                eligible = false;
            }
            PhysicalPlan::HashJoin { join_type, on, .. }
                if matches!(join_type, goose_ir::JoinType::Cross) || on.is_empty() =>
            {
                eligible = false;
            }
            PhysicalPlan::Scan { spec } => {
                let Some(source) = catalog.get(&spec.table_name) else {
                    eligible = false;
                    return;
                };
                let Some(rows) = source.row_count_upper_bound() else {
                    eligible = false;
                    return;
                };
                let Some(bytes) = scan_leaf_input_bytes(spec, source.as_ref()) else {
                    eligible = false;
                    return;
                };
                total_bytes = total_bytes.saturating_add(bytes);
                total_rows = total_rows.saturating_add(rows);
            }
            PhysicalPlan::Values { schema, rows } => {
                let n = rows.len() as u64;
                total_rows = total_rows.saturating_add(n);
                total_bytes =
                    total_bytes.saturating_add(n.saturating_mul(schema.nominal_row_bytes() as u64));
            }
            _ => {}
        }
    });
    eligible && total_bytes <= byte_cap && total_rows <= SMALL_LEAF_STAGE_MAX_ROWS
}

pub fn assign_stage_inputs(
    stage_plan: &PhysicalPlan,
    keep_worker_ring: bool,
    force_single_sink: bool,
    broadcast_output: bool,
    env: &TcpExecEnv<'_>,
) -> Result<StageInputPlan, DistributedError> {
    let sources = FragmentSources::inspect(stage_plan, env.stages);
    let source_eids = sources.exchanges;
    if force_single_sink || sources.single {
        let guard = env.stages.completed_exchanges.lock();
        return Ok(build_default_stage_inputs(&source_eids, 1, &guard));
    }
    if env.config.aqe_enabled
        && broadcast_output
        && sources.has_leaf
        && !keep_worker_ring
        && env.worker_addrs.len() > 1
    {
        let guard = env.stages.completed_exchanges.lock();
        if should_collapse_small_leaf_stage(
            stage_plan,
            &source_eids,
            env.worker_addrs.len(),
            env.config.aqe_target_stage_bytes_per_worker,
            env.stages.catalog,
            &guard,
        ) {
            env.stages.aqe.lock().small_leaf_collapses += 1;
            return Ok(build_default_stage_inputs(&source_eids, 1, &guard));
        }
    }
    if env.config.aqe_enabled
        && !sources.has_leaf
        && !keep_worker_ring
        && !source_eids.is_empty()
        && !source_eids.iter().any(|id| id & SHARED_EXCHANGE != 0)
    {
        {
            let guard = env.stages.completed_exchanges.lock();
            if let Some(skew) = try_plan_skew_split(stage_plan, &source_eids, env, &guard) {
                return Ok(skew);
            }
        }
        if let Some(coalesced) = try_plan_bucket_coalescing(&source_eids, env)? {
            return Ok(coalesced);
        }
    }

    let guard = env.stages.completed_exchanges.lock();
    Ok(build_default_stage_inputs(
        &source_eids,
        env.worker_addrs.len(),
        &guard,
    ))
}

pub(crate) fn promote_exchange_to_broadcast(
    eid: u64,
    env: &TcpExecEnv<'_>,
) -> Result<(), DistributedError> {
    let mut guard = env.stages.completed_exchanges.lock();
    if let Some(ce) = guard.get_mut(&eid) {
        ce.kind = crate::cluster::exchange_stream::ExchangeKind::Broadcast;
        ce.broadcast_buckets = (0..ce.num_buckets)
            .filter(|&b| {
                let idx = usize::from(b);
                ce.per_bucket_rows.get(idx).copied().unwrap_or(0) > 0
                    || ce.per_bucket_bytes.get(idx).copied().unwrap_or(0) > 0
            })
            .collect();
    }
    Ok(())
}

/// Assigns `bucket_work.len()` virtual buckets across `w_eff` workers.
///
/// For object-store shuffles (`prefer_contiguous = true`), keeps contiguous bucket ranges
/// aligned with `OutgoingExchange::for_targets` so each consumer's frames stay adjacent inside
/// packed segments for range coalescing, falling back to LPT bin-packing whenever contiguous
/// blocks would exceed 1.15x the LPT max worker load.
pub fn assign_buckets_to_workers(
    bucket_work: &[u128],
    w_eff: usize,
    prefer_contiguous: bool,
) -> (Vec<Vec<u16>>, Vec<u16>) {
    let m = bucket_work.len();
    let mut order: Vec<usize> = (0..m).collect();
    order.sort_by_key(|&b| (Reverse(bucket_work[b]), b));
    let mut lpt_loads = vec![0u128; w_eff];
    let mut lpt_buckets = vec![Vec::<u16>::new(); w_eff];
    let mut lpt_owners = vec![0u16; m];
    for b in order {
        let w = (0..w_eff)
            .min_by_key(|&idx| (lpt_loads[idx], idx))
            .unwrap_or(0);
        lpt_loads[w] = lpt_loads[w].saturating_add(bucket_work[b]);
        lpt_buckets[w].push(b as u16);
        lpt_owners[b] = w as u16;
    }
    for list in &mut lpt_buckets {
        list.sort_unstable();
    }
    if prefer_contiguous && w_eff > 1 && m > w_eff {
        let lpt_max = lpt_loads.into_iter().max().unwrap_or(0);
        let mut contig_loads = vec![0u128; w_eff];
        let mut contig_buckets = vec![Vec::<u16>::new(); w_eff];
        let mut contig_owners = vec![0u16; m];
        for (b, &work) in bucket_work.iter().enumerate() {
            let w = (b * w_eff) / m;
            contig_loads[w] = contig_loads[w].saturating_add(work);
            contig_buckets[w].push(b as u16);
            contig_owners[b] = w as u16;
        }
        let contig_max = contig_loads.into_iter().max().unwrap_or(0);
        if contig_max.saturating_mul(100) <= lpt_max.saturating_mul(115) {
            return (contig_buckets, contig_owners);
        }
    }
    (lpt_buckets, lpt_owners)
}

pub(crate) struct SkewBucketPacking {
    pub(crate) assigned: Vec<Vec<u16>>,
    pub(crate) slices: Vec<Vec<SkewChunkSlice>>,
    /// Every bucket assigned to each worker (both replicated hot buckets and owned non-hot
    /// buckets), used by join skew splits for replicated build-side exchanges.
    pub(crate) replicated_for_all_peers: Vec<Vec<u16>>,
    pub(crate) hot_count: u64,
}

/// Slices candidate hot buckets across the `k` least-loaded workers and LPT-packs all remaining
/// non-hot buckets across `num_workers`. When `replication` is `Some((budget, extra_bytes))`,
/// hot-bucket slicing also accounts for replicating build-side buckets across the `k` replicas.
pub(crate) fn pack_skew_buckets(
    primary_bytes: &[u64],
    hot_buckets: &[u16],
    num_workers: usize,
    target_bytes: u64,
    replication: Option<(u64, &dyn Fn(usize) -> u64)>,
) -> Option<SkewBucketPacking> {
    let m = primary_bytes.len();
    let mut is_hot = vec![false; m];
    let mut worker_load = vec![0u64; num_workers];
    let mut assigned = vec![Vec::<u16>::new(); num_workers];
    let mut slices = vec![Vec::<SkewChunkSlice>::new(); num_workers];
    let mut replicated_for_all_peers = vec![Vec::<u16>::new(); num_workers];
    let mut replicated = 0u64;

    for &b in hot_buckets {
        let idx = usize::from(b);
        let bytes = primary_bytes[idx];
        let k = bytes.div_ceil(target_bytes).clamp(2, num_workers as u64) as usize;
        let build_bytes = if let Some((budget, extra_fn)) = replication {
            let build_bytes = extra_fn(idx);
            // Both transports read the entire build bucket on every additional worker.
            let extra = build_bytes.saturating_mul(k.saturating_sub(1) as u64);
            if k < 2 || extra > budget.saturating_sub(replicated) || extra >= bytes {
                continue;
            }
            replicated += extra;
            build_bytes
        } else {
            0
        };
        is_hot[idx] = true;
        let mut order: Vec<usize> = (0..num_workers).collect();
        order.sort_by_key(|&w| (worker_load[w], w));
        let share = bytes.div_ceil(k as u64);
        for (j, &w) in order.iter().take(k).enumerate() {
            slices[w].push(SkewChunkSlice {
                bucket_id: b,
                chunk_offset: j as u16,
                chunk_stride: k as u16,
            });
            if replication.is_some() {
                replicated_for_all_peers[w].push(b);
            }
            worker_load[w] = worker_load[w]
                .saturating_add(share)
                .saturating_add(build_bytes);
        }
    }

    let hot_count = is_hot.iter().filter(|hot| **hot).count() as u64;
    if hot_count == 0 {
        return None;
    }

    let bucket_load = |b: usize| -> u64 {
        let extra = replication.map_or(0, |(_, extra_fn)| extra_fn(b));
        primary_bytes[b].saturating_add(extra)
    };
    let mut non_hot: Vec<usize> = (0..m).filter(|&b| !is_hot[b]).collect();
    non_hot.sort_by_key(|&b| (Reverse(bucket_load(b)), b));
    for b in non_hot {
        let w = (0..num_workers)
            .min_by_key(|&idx| (worker_load[idx], idx))
            .unwrap_or(0);
        worker_load[w] = worker_load[w].saturating_add(bucket_load(b));
        assigned[w].push(b as u16);
        if replication.is_some() {
            replicated_for_all_peers[w].push(b as u16);
        }
    }

    Some(SkewBucketPacking {
        assigned,
        slices,
        replicated_for_all_peers,
        hot_count,
    })
}
