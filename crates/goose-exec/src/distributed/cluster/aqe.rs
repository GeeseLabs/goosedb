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

use std::cmp::Reverse;
use std::collections::HashMap;

use super::FragmentSources;
use super::SHARED_EXCHANGE;
use super::StageInputPlan;
use super::TcpExecEnv;
use super::exchange_stream::CompletedExchange;
use crate::distributed::DistributedError;
use crate::distributed::partition_store::PreSerializedDirectory;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::SkewChunkSlice;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;

pub struct SkewSplitCandidate {
    pub probe_eid: u64,
    pub build_eids: Vec<u64>,
    pub bcast_eids: Vec<u64>,
}

/// Two-stage salted adaptive skew-split plan for a skewed `HashAgg(Final | Single)` or
/// global `Distinct` stage consuming a single committed, replayable hash exchange.
pub struct AggSkewSplitPlan {
    pub stage1_plan: PhysicalPlan,
    pub stage1_inputs: StageInputPlan,
    pub mid_eid: u64,
    pub mid_partitioning: goose_ir::Partitioning,
    pub stage2_plan: PhysicalPlan,
    pub hot_buckets: u64,
}

fn push_unique(dst: &mut Vec<u64>, eid: u64) {
    if !dst.contains(&eid) {
        dst.push(eid);
    }
}

fn is_left_distributive_join(join_type: goose_ir::JoinType, allow_cross: bool) -> bool {
    matches!(
        join_type,
        goose_ir::JoinType::Inner
            | goose_ir::JoinType::Left
            | goose_ir::JoinType::LeftSemi
            | goose_ir::JoinType::LeftAnti
            | goose_ir::JoinType::LeftMarkIn
    ) || (allow_cross && join_type == goose_ir::JoinType::Cross)
}

fn is_right_distributive_broadcast_join(join_type: goose_ir::JoinType) -> bool {
    matches!(
        join_type,
        goose_ir::JoinType::Inner
            | goose_ir::JoinType::Right
            | goose_ir::JoinType::RightSemi
            | goose_ir::JoinType::Cross
    )
}

/// Returns every broadcast exchange backing `plan` when the entire subtree depends solely on
/// replicated broadcast exchanges (so every worker evaluates the exact same full relation).
fn try_collect_broadcast_subtree(
    plan: &PhysicalPlan,
    completed: &HashMap<u64, CompletedExchange>,
) -> Option<Vec<u64>> {
    #[stacksafe::stacksafe]
    fn collect(
        plan: &PhysicalPlan,
        completed: &HashMap<u64, CompletedExchange>,
        out: &mut Vec<u64>,
    ) -> bool {
        match plan {
            PhysicalPlan::ExchangeSource { exchange_id, .. } => {
                let Some(ce) = completed.get(exchange_id) else {
                    return false;
                };
                if !ce.is_broadcast() {
                    return false;
                }
                push_unique(out, *exchange_id);
                true
            }
            PhysicalPlan::Filter { input, .. }
            | PhysicalPlan::Project { input, .. }
            | PhysicalPlan::Unnest { input, .. }
            | PhysicalPlan::Expand { input, .. }
            | PhysicalPlan::Sort { input, .. }
            | PhysicalPlan::TopN { input, .. }
            | PhysicalPlan::Limit { input, .. }
            | PhysicalPlan::HashAgg { input, .. }
            | PhysicalPlan::Distinct { input, .. }
            | PhysicalPlan::Window { input, .. } => collect(input, completed, out),
            PhysicalPlan::HashJoin { left, right, .. }
            | PhysicalPlan::AsofJoin { left, right, .. } => {
                collect(left, completed, out) && collect(right, completed, out)
            }
            PhysicalPlan::Union { inputs, .. } => {
                !inputs.is_empty() && inputs.iter().all(|c| collect(c, completed, out))
            }
            _ => false,
        }
    }

    let mut out = Vec::new();
    collect(plan, completed, &mut out).then_some(out)
}

/// Collects a co-partitioned build subtree whose hash buckets will be replicated identically to
/// every worker participating in a hot probe bucket.
#[stacksafe::stacksafe]
fn collect_replicated_build_subtree(
    plan: &PhysicalPlan,
    completed: &HashMap<u64, CompletedExchange>,
    build_eids: &mut Vec<u64>,
    bcast_eids: &mut Vec<u64>,
) -> bool {
    match plan {
        PhysicalPlan::ExchangeSource { exchange_id, .. } => {
            let Some(ce) = completed.get(exchange_id) else {
                return false;
            };
            if ce.is_broadcast() {
                push_unique(bcast_eids, *exchange_id);
                true
            } else if ce.is_hash() {
                push_unique(build_eids, *exchange_id);
                true
            } else {
                false
            }
        }
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Unnest { input, .. }
        | PhysicalPlan::Expand { input, .. } => {
            collect_replicated_build_subtree(input, completed, build_eids, bcast_eids)
        }
        PhysicalPlan::HashAgg {
            input,
            mode: HashAggMode::Partial | HashAggMode::RollupPartial(_),
            ..
        }
        | PhysicalPlan::Distinct {
            input,
            partial: true,
        }
        | PhysicalPlan::Window {
            input,
            partial: true,
            ..
        } => collect_replicated_build_subtree(input, completed, build_eids, bcast_eids),
        PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            on,
            ..
        } => {
            if let Some(r_bcasts) = try_collect_broadcast_subtree(right, completed) {
                if !is_left_distributive_join(*join_type, true) {
                    return false;
                }
                for eid in r_bcasts {
                    push_unique(bcast_eids, eid);
                }
                return collect_replicated_build_subtree(left, completed, build_eids, bcast_eids);
            }
            if let Some(l_bcasts) = try_collect_broadcast_subtree(left, completed) {
                if !is_right_distributive_broadcast_join(*join_type) {
                    return false;
                }
                for eid in l_bcasts {
                    push_unique(bcast_eids, eid);
                }
                return collect_replicated_build_subtree(right, completed, build_eids, bcast_eids);
            }
            !on.is_empty()
                && is_left_distributive_join(*join_type, false)
                && collect_replicated_build_subtree(left, completed, build_eids, bcast_eids)
                && collect_replicated_build_subtree(right, completed, build_eids, bcast_eids)
        }
        _ => false,
    }
}

/// Locates a skew-splittable probe exchange along a partition-independent spine through one or
/// more joins, collecting all co-partitioned hash build exchanges and replicated broadcast
/// exchanges needed to keep every worker's slice semantically exact.
///
/// Operators requiring complete partition ownership (`HashAgg` in `Final`/`Single`/`Rollup`/
/// `RollupPrunedPartial`, global `Distinct`, global `Window`, non-zero `Limit` skip, and
/// `Right`/`Full`/`RightSemi` hash joins) strictly block skew splitting.
pub fn find_skew_split_candidate(
    plan: &PhysicalPlan,
    completed: &HashMap<u64, CompletedExchange>,
) -> Option<SkewSplitCandidate> {
    #[stacksafe::stacksafe]
    fn walk(
        plan: &PhysicalPlan,
        completed: &HashMap<u64, CompletedExchange>,
        saw_join: bool,
        build_eids: &mut Vec<u64>,
        bcast_eids: &mut Vec<u64>,
    ) -> Option<u64> {
        match plan {
            PhysicalPlan::Filter { input, .. }
            | PhysicalPlan::Project { input, .. }
            | PhysicalPlan::Unnest { input, .. }
            | PhysicalPlan::Expand { input, .. } => {
                walk(input, completed, saw_join, build_eids, bcast_eids)
            }
            PhysicalPlan::Sort { input, .. }
            | PhysicalPlan::TopN { input, .. }
            | PhysicalPlan::Sink { input, .. }
            | PhysicalPlan::Limit { input, skip: 0, .. }
            | PhysicalPlan::HashAgg {
                input,
                mode: HashAggMode::Partial | HashAggMode::RollupPartial(_),
                ..
            }
            | PhysicalPlan::Distinct {
                input,
                partial: true,
            }
            | PhysicalPlan::Window {
                input,
                partial: true,
                ..
            } if !saw_join => walk(input, completed, saw_join, build_eids, bcast_eids),
            PhysicalPlan::HashJoin {
                left,
                right,
                join_type,
                on,
                ..
            } => {
                if let Some(r_bcasts) = try_collect_broadcast_subtree(right, completed) {
                    if !is_left_distributive_join(*join_type, true) {
                        return None;
                    }
                    for eid in r_bcasts {
                        push_unique(bcast_eids, eid);
                    }
                    return walk(left, completed, true, build_eids, bcast_eids);
                }
                if let Some(l_bcasts) = try_collect_broadcast_subtree(left, completed) {
                    if !is_right_distributive_broadcast_join(*join_type) {
                        return None;
                    }
                    for eid in l_bcasts {
                        push_unique(bcast_eids, eid);
                    }
                    return walk(right, completed, true, build_eids, bcast_eids);
                }
                if on.is_empty() || !is_left_distributive_join(*join_type, false) {
                    return None;
                }
                let mut r_builds = Vec::new();
                let mut r_bcasts = Vec::new();
                if !collect_replicated_build_subtree(right, completed, &mut r_builds, &mut r_bcasts)
                    || r_builds.is_empty()
                {
                    return None;
                }
                for eid in r_builds {
                    push_unique(build_eids, eid);
                }
                for eid in r_bcasts {
                    push_unique(bcast_eids, eid);
                }
                walk(left, completed, true, build_eids, bcast_eids)
            }
            PhysicalPlan::ExchangeSource { exchange_id, .. } if saw_join => {
                let ce = completed.get(exchange_id)?;
                ce.is_hash().then_some(*exchange_id)
            }
            _ => None,
        }
    }

    let mut build_eids = Vec::new();
    let mut bcast_eids = Vec::new();
    let probe_eid = walk(plan, completed, false, &mut build_eids, &mut bcast_eids)?;
    if build_eids.contains(&probe_eid) || bcast_eids.contains(&probe_eid) {
        return None;
    }
    let mut probe_refs = 0usize;
    plan.visit(&mut |node| {
        if let PhysicalPlan::ExchangeSource { exchange_id, .. } = node
            && *exchange_id == probe_eid
        {
            probe_refs += 1;
        }
    });
    if probe_refs != 1 {
        return None;
    }
    Some(SkewSplitCandidate {
        probe_eid,
        build_eids,
        bcast_eids,
    })
}

/// The exchange that supplies every row of a join input, through row-preserving or
/// row-removing operators only.
fn only_source(mut plan: &PhysicalPlan) -> Option<u64> {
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
    config: &crate::ExecutionConfig,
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
    config: &crate::ExecutionConfig,
) -> u64 {
    if build_swap_wanted(node, completed, config)
        && let Some(swapped) = crate::planner::swap_build_side(node)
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
        build_side: crate::planner::BuildSide::Right,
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
        && let Some(swapped) = crate::planner::swap_build_side(node)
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

pub fn try_plan_skew_split(
    stage_plan: &PhysicalPlan,
    source_eids: &[u64],
    env: &TcpExecEnv<'_>,
    completed: &HashMap<u64, CompletedExchange>,
) -> Option<StageInputPlan> {
    if source_eids.is_empty() {
        return None;
    }
    let candidate = find_skew_split_candidate(stage_plan, completed)?;
    let probe_eid = candidate.probe_eid;
    for &eid in source_eids {
        if eid != probe_eid
            && !candidate.build_eids.contains(&eid)
            && !candidate.bcast_eids.contains(&eid)
        {
            return None;
        }
    }
    let ce_probe = completed.get(&probe_eid)?;
    if !ce_probe.is_hash() || !ce_probe.replayable {
        return None;
    }
    let m = usize::from(ce_probe.num_buckets);
    let n = env.worker_addrs.len();
    if m == 0 || n <= 1 || ce_probe.per_bucket_bytes.len() != m {
        return None;
    }
    let mut build_exchanges = Vec::with_capacity(candidate.build_eids.len());
    for &eid in &candidate.build_eids {
        let ce = completed.get(&eid)?;
        if !ce.is_hash()
            || !ce.replayable
            || ce.num_buckets != ce_probe.num_buckets
            || ce.per_bucket_bytes.len() != m
        {
            return None;
        }
        build_exchanges.push((eid, ce));
    }
    let mut bcast_exchanges = Vec::with_capacity(candidate.bcast_eids.len());
    for &eid in &candidate.bcast_eids {
        let ce = completed.get(&eid)?;
        if !ce.is_broadcast() {
            return None;
        }
        bcast_exchanges.push((eid, ce));
    }

    let mut nonzero: Vec<u64> = ce_probe
        .per_bucket_bytes
        .iter()
        .copied()
        .filter(|&b| b > 0)
        .collect();
    if nonzero.is_empty() {
        return None;
    }
    nonzero.sort_unstable();
    let median = nonzero[nonzero.len() / 2];
    let replica_budget = env.replication_budget();
    let minimum = env.config.aqe_skew_bucket_min_bytes.min(replica_budget);
    let factor_limit = env.config.aqe_skew_factor.saturating_mul(median.max(1));
    let mut hot_buckets: Vec<u16> = (0..m)
        .filter(|&b| {
            let bytes = ce_probe.per_bucket_bytes[b];
            bytes >= minimum && bytes > factor_limit
        })
        .map(|b| b as u16)
        .collect();
    if hot_buckets.is_empty() {
        return None;
    }
    hot_buckets.sort_by_key(|&b| Reverse(ce_probe.per_bucket_bytes[usize::from(b)]));

    let target = replica_budget.max(1);
    let extra_bytes = |b: usize| -> u64 {
        build_exchanges.iter().fold(0u64, |acc, (_, ce)| {
            acc.saturating_add(ce.per_bucket_bytes[b])
        })
    };
    let packed = pack_skew_buckets(
        &ce_probe.per_bucket_bytes,
        &hot_buckets,
        n,
        target,
        Some((replica_budget, &extra_bytes)),
    )?;
    let mut counters = env.stages.aqe.lock();
    counters.skew_splits += 1;
    counters.skew_hot_buckets += packed.hot_count;
    drop(counters);

    let mut probe_assigned = packed.assigned;
    let mut probe_slices = packed.slices;
    let mut build_assigned: Vec<Vec<Vec<u16>>> = (0..build_exchanges.len())
        .map(|_| packed.replicated_for_all_peers.clone())
        .collect();

    let bcast_specs: Vec<IncomingExchangeSpec> = bcast_exchanges
        .iter()
        .map(|&(eid, ce)| {
            IncomingExchangeSpec::assigned(eid, 1, true, ce.broadcast_buckets.clone())
        })
        .collect();
    let mut per_worker_specs = Vec::with_capacity(n);
    for w in 0..n {
        probe_assigned[w].sort_unstable();
        let mut probe = IncomingExchangeSpec::assigned(
            probe_eid,
            ce_probe.num_buckets,
            false,
            std::mem::take(&mut probe_assigned[w]),
        );
        probe.skew_slices = std::mem::take(&mut probe_slices[w]);
        let mut worker_specs = Vec::with_capacity(1 + build_exchanges.len() + bcast_specs.len());
        worker_specs.push(probe);
        for (bi, &(build_eid, ce_build)) in build_exchanges.iter().enumerate() {
            build_assigned[bi][w].sort_unstable();
            worker_specs.push(IncomingExchangeSpec::assigned(
                build_eid,
                ce_build.num_buckets,
                false,
                std::mem::take(&mut build_assigned[bi][w]),
            ));
        }
        worker_specs.extend(bcast_specs.iter().cloned());
        per_worker_specs.push(worker_specs);
    }
    Some(StageInputPlan {
        reserved_stage: None,
        preallocated_attempts: None,
        active_workers: n,
        per_worker_specs,
    })
}

pub fn try_plan_bucket_coalescing(
    source_eids: &[u64],
    env: &TcpExecEnv<'_>,
) -> Result<Option<StageInputPlan>, DistributedError> {
    let mut hash_eids = Vec::new();
    let mut bcast_eids = Vec::new();
    let mut num_buckets: Option<u16> = None;
    {
        let guard = env.stages.completed_exchanges.lock();
        for &eid in source_eids {
            let Some(ce) = guard.get(&eid) else {
                return Ok(None);
            };
            if ce.is_broadcast() {
                bcast_eids.push(eid);
            } else if ce.is_hash() {
                match num_buckets {
                    None => num_buckets = Some(ce.num_buckets),
                    Some(prev) if prev != ce.num_buckets => return Ok(None),
                    Some(_) => {}
                }
                hash_eids.push(eid);
            } else {
                return Ok(None);
            }
        }
    }
    let Some(m_u16) = num_buckets else {
        return Ok(None);
    };
    let m = usize::from(m_u16);
    if m == 0 || env.worker_addrs.len() <= 1 {
        return Ok(None);
    }

    // Keep room for the operator's build state, output and spill/codec buffers.
    let byte_target = env
        .config
        .aqe_target_stage_bytes_per_worker
        .min(
            env.effective_worker_memory_limit_bytes()
                .map_or(u64::MAX, |n| n / 4),
        )
        .max(1);
    let row_target = env.config.morsel_size.max(1) as u64;
    let any_object_store = env.shuffle_spec.is_some()
        || hash_eids
            .iter()
            .any(|&eid| env.stages.is_object_store_exchange(eid));
    let mut buckets = vec![(0u64, 0u64); m];
    {
        let guard = env.stages.completed_exchanges.lock();
        for &eid in &hash_eids {
            let ce = &guard[&eid];
            for ((bytes, rows), (&b, &r)) in buckets
                .iter_mut()
                .zip(ce.per_bucket_bytes.iter().zip(&ce.per_bucket_rows))
            {
                *bytes = bytes.saturating_add(b);
                *rows = rows.saturating_add(r);
            }
        }
    }
    // A narrow or dictionary-encoded bucket can still have many rows to hash.
    // Normalize row work to the byte target so both dimensions guide placement.
    let bucket_work: Vec<u128> = buckets
        .into_iter()
        .map(|(bytes, rows)| {
            u128::from(bytes)
                .max(u128::from(rows) * u128::from(byte_target) / u128::from(row_target))
        })
        .collect();
    let total_work = bucket_work
        .iter()
        .copied()
        .fold(0u128, u128::saturating_add);
    let w_eff = total_work
        .div_ceil(u128::from(byte_target))
        .clamp(1, env.worker_addrs.len() as u128) as usize;
    if !any_object_store && w_eff == env.worker_addrs.len() {
        return Ok(None);
    }

    let (buckets_for_worker, _new_owners) =
        assign_buckets_to_workers(&bucket_work, w_eff, any_object_store);
    if w_eff < env.worker_addrs.len() {
        let mut counters = env.stages.aqe.lock();
        counters.bucket_coalesces += 1;
        counters.coalesced_workers_released += (env.worker_addrs.len() - w_eff) as u64;
    }

    let mut per_worker_specs = vec![Vec::new(); w_eff];
    let bcast_specs: Vec<IncomingExchangeSpec> = {
        let guard = env.stages.completed_exchanges.lock();
        bcast_eids
            .iter()
            .map(|&eid| {
                IncomingExchangeSpec::assigned(eid, 1, true, guard[&eid].broadcast_buckets.clone())
            })
            .collect()
    };
    for (w, worker_specs) in per_worker_specs.iter_mut().enumerate() {
        for &eid in &hash_eids {
            worker_specs.push(IncomingExchangeSpec::assigned(
                eid,
                m_u16,
                false,
                buckets_for_worker[w].clone(),
            ));
        }
        worker_specs.extend(bcast_specs.iter().cloned());
    }
    Ok(Some(StageInputPlan {
        reserved_stage: None,
        preallocated_attempts: None,
        active_workers: w_eff,
        per_worker_specs,
    }))
}

pub(super) fn plan_stage_inputs(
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
        .estimated_scan_input_bytes_with_lengths(
            effective_proj.as_deref(),
            &spec.length_projections,
            &spec.filters,
        )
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

pub(super) fn promote_exchange_to_broadcast(
    eid: u64,
    env: &TcpExecEnv<'_>,
) -> Result<(), DistributedError> {
    let mut guard = env.stages.completed_exchanges.lock();
    if let Some(ce) = guard.get_mut(&eid) {
        ce.kind = super::exchange_stream::ExchangeKind::Broadcast;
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

fn is_agg_skew_decomposable_single(expr: &goose_ir::Expr, in_schema: &goose_ir::Schema) -> bool {
    let Ok(spec) = crate::operators::hash_agg::slot::AggSpec::from_expr(expr, in_schema) else {
        return false;
    };
    !spec.distinct
        && spec.order_by.is_empty()
        && spec.limit.is_none()
        && !spec.func.is_holistic()
        && matches!(
            spec.func,
            goose_ir::AggFunc::Count
                | goose_ir::AggFunc::Sum
                | goose_ir::AggFunc::Avg
                | goose_ir::AggFunc::Min
                | goose_ir::AggFunc::Max
                | goose_ir::AggFunc::AnyValue
                | goose_ir::AggFunc::BitAndAgg
                | goose_ir::AggFunc::BitOrAgg
                | goose_ir::AggFunc::BitXorAgg
                | goose_ir::AggFunc::BoolAnd
                | goose_ir::AggFunc::BoolOr
        )
}

fn is_agg_skew_mergeable_final(
    expr: &goose_ir::Expr,
    in_schema: &goose_ir::Schema,
    col: usize,
    out_dt: &goose_ir::DataType,
) -> bool {
    let Ok(spec) = crate::operators::hash_agg::slot::AggSpec::from_final_expr(
        expr,
        in_schema,
        col,
        out_dt.clone(),
    ) else {
        return false;
    };
    !spec.distinct
        && spec.order_by.is_empty()
        && spec.limit.is_none()
        && spec.filter_expr.is_none()
        && spec.partial_col_count() == 1
        && !(spec.func == goose_ir::AggFunc::Sum && out_dt.is_signed_integer())
        && !spec.wide_decimal_sum
        && !spec.func.uses_moments()
        && !spec.func.is_holistic()
        && &spec.input_type == out_dt
        && matches!(
            spec.func,
            goose_ir::AggFunc::Count
                | goose_ir::AggFunc::Sum
                | goose_ir::AggFunc::Min
                | goose_ir::AggFunc::Max
                | goose_ir::AggFunc::AnyValue
                | goose_ir::AggFunc::BitAndAgg
                | goose_ir::AggFunc::BitOrAgg
                | goose_ir::AggFunc::BitXorAgg
                | goose_ir::AggFunc::BoolAnd
                | goose_ir::AggFunc::BoolOr
        )
}

struct AggSkewRewrite {
    stage1_plan: PhysicalPlan,
    mid_eid: u64,
    mid_partitioning: goose_ir::Partitioning,
}

#[stacksafe::stacksafe]
fn try_rewrite_agg_or_distinct(
    node: &mut PhysicalPlan,
    eid: u64,
    workers: usize,
) -> Option<AggSkewRewrite> {
    match node {
        PhysicalPlan::Distinct {
            input,
            partial: false,
        } => {
            if only_source(input) != Some(eid) {
                return None;
            }
            let in_schema = input.schema();
            if in_schema.fields.is_empty() {
                return None;
            }
            let all_cols: Vec<goose_ir::Expr> =
                in_schema.fields.iter().map(goose_ir::col_ref).collect();
            let mid_eid = super::next_distributed_job_id();
            let stage1_plan = PhysicalPlan::Distinct {
                input: Box::new((**input).clone()),
                partial: true,
            };
            **input = PhysicalPlan::ExchangeSource {
                exchange_id: mid_eid,
                schema: in_schema,
                estimated_base_rows: None,
                has_filter_or_reduction: false,
            };
            Some(AggSkewRewrite {
                stage1_plan,
                mid_eid,
                mid_partitioning: goose_ir::Partitioning::Hash(all_cols, workers),
            })
        }
        PhysicalPlan::HashAgg {
            input,
            group_exprs,
            aggr_exprs,
            default_groups,
            default_key_positions,
            mode,
            schema,
        } => {
            if group_exprs.is_empty()
                || !default_groups.is_empty()
                || !default_key_positions.is_empty()
                || only_source(input) != Some(eid)
            {
                return None;
            }
            let in_schema = input.schema();
            match mode {
                HashAggMode::Single => {
                    if !aggr_exprs
                        .iter()
                        .all(|expr| is_agg_skew_decomposable_single(expr, &in_schema))
                    {
                        return None;
                    }
                    let (partial_plan, _) = crate::planner::aggregate::partial(
                        (**input).clone(),
                        group_exprs.clone(),
                        aggr_exprs,
                        None,
                    )
                    .ok()?;
                    let partial_schema = partial_plan.schema();
                    let group_refs: Vec<goose_ir::Expr> = partial_schema.fields
                        [..group_exprs.len()]
                        .iter()
                        .map(goose_ir::col_ref)
                        .collect();
                    let mid_eid = super::next_distributed_job_id();
                    **input = PhysicalPlan::ExchangeSource {
                        exchange_id: mid_eid,
                        schema: partial_schema,
                        estimated_base_rows: None,
                        has_filter_or_reduction: false,
                    };
                    *group_exprs = group_refs.clone();
                    *mode = HashAggMode::Final;
                    Some(AggSkewRewrite {
                        stage1_plan: partial_plan,
                        mid_eid,
                        mid_partitioning: goose_ir::Partitioning::Hash(group_refs, workers),
                    })
                }
                HashAggMode::Final => {
                    if in_schema.len() != schema.len()
                        || group_exprs.len() + aggr_exprs.len() != schema.len()
                    {
                        return None;
                    }
                    for (j, g) in group_exprs.iter().enumerate() {
                        if g.data_type(&in_schema).ok().as_ref() != Some(&schema.field(j).data_type)
                        {
                            return None;
                        }
                    }
                    for (i, expr) in aggr_exprs.iter().enumerate() {
                        let col = group_exprs.len() + i;
                        if !is_agg_skew_mergeable_final(
                            expr,
                            &in_schema,
                            col,
                            &schema.field(col).data_type,
                        ) {
                            return None;
                        }
                    }
                    let mid_eid = super::next_distributed_job_id();
                    let group_refs: Vec<goose_ir::Expr> = schema.fields[..group_exprs.len()]
                        .iter()
                        .map(goose_ir::col_ref)
                        .collect();
                    let stage1_plan = PhysicalPlan::HashAgg {
                        input: Box::new((**input).clone()),
                        group_exprs: group_exprs.clone(),
                        aggr_exprs: aggr_exprs.clone(),
                        default_groups: Vec::new(),
                        default_key_positions: Vec::new(),
                        mode: HashAggMode::Final,
                        schema: schema.clone(),
                    };
                    **input = PhysicalPlan::ExchangeSource {
                        exchange_id: mid_eid,
                        schema: schema.clone(),
                        estimated_base_rows: None,
                        has_filter_or_reduction: false,
                    };
                    *group_exprs = group_refs.clone();
                    Some(AggSkewRewrite {
                        stage1_plan,
                        mid_eid,
                        mid_partitioning: goose_ir::Partitioning::Hash(group_refs, workers),
                    })
                }
                _ => None,
            }
        }
        PhysicalPlan::Filter { input, .. }
        | PhysicalPlan::Project { input, .. }
        | PhysicalPlan::Sort { input, .. }
        | PhysicalPlan::TopN { input, .. }
        | PhysicalPlan::Limit { input, .. }
        | PhysicalPlan::Sink { input, .. }
        | PhysicalPlan::Unnest { input, .. }
        | PhysicalPlan::Expand { input, .. } => try_rewrite_agg_or_distinct(input, eid, workers),
        _ => None,
    }
}

/// Detects severe hash-bucket skew feeding a `HashAgg(Final | Single)` or global `Distinct`
/// stage and plans a two-stage salted pre-aggregation/pre-deduplication split across `k` workers
/// followed by lightweight final consolidation on the natural partition owner.
pub fn try_plan_agg_skew_split(
    stage_plan: &PhysicalPlan,
    env: &TcpExecEnv<'_>,
) -> Option<AggSkewSplitPlan> {
    if !env.config.aqe_enabled || env.config.aqe_skew_factor == 0 || env.worker_addrs.len() <= 1 {
        return None;
    }
    let sources = FragmentSources::inspect(stage_plan, env.stages);
    if sources.has_leaf || sources.single || sources.exchanges.len() != 1 {
        return None;
    }
    let eid = sources.exchanges[0];
    if eid & SHARED_EXCHANGE != 0 {
        return None;
    }
    let mut refs = 0usize;
    stage_plan.visit(&mut |n| {
        if let PhysicalPlan::ExchangeSource { exchange_id, .. } = n
            && *exchange_id == eid
        {
            refs += 1;
        }
    });
    if refs != 1 {
        return None;
    }

    let n = env.worker_addrs.len();
    let (num_buckets, per_bucket_bytes, total_bytes) = {
        let guard = env.stages.completed_exchanges.lock();
        let ce = guard.get(&eid)?;
        if !ce.is_hash()
            || !ce.replayable
            || ce.num_buckets < 2
            || ce.per_bucket_bytes.len() != usize::from(ce.num_buckets)
        {
            return None;
        }
        (ce.num_buckets, ce.per_bucket_bytes.clone(), ce.total_bytes)
    };
    let m = usize::from(num_buckets);
    let mut nonzero: Vec<u64> = per_bucket_bytes
        .iter()
        .copied()
        .filter(|&b| b > 0)
        .collect();
    if nonzero.is_empty() {
        return None;
    }
    nonzero.sort_unstable();
    let median = if nonzero.len() >= 3 {
        nonzero[nonzero.len() / 2]
    } else {
        0
    };
    let replica_budget = env.replication_budget();
    let minimum = env.config.aqe_skew_bucket_min_bytes.min(replica_budget);
    let factor_limit = env.config.aqe_skew_factor.saturating_mul(median.max(1));
    let mut hot_buckets: Vec<u16> = (0..m)
        .filter(|&b| {
            let bytes = per_bucket_bytes[b];
            bytes >= minimum
                && ((nonzero.len() >= 3 && bytes > factor_limit)
                    || (total_bytes > 0 && bytes.saturating_mul(2) >= total_bytes))
        })
        .map(|b| b as u16)
        .collect();
    if hot_buckets.is_empty() {
        return None;
    }
    hot_buckets.sort_by_key(|&b| Reverse(per_bucket_bytes[usize::from(b)]));

    let mut stage2_plan = stage_plan.clone();
    let rewrite = try_rewrite_agg_or_distinct(&mut stage2_plan, eid, n)?;

    let target = (total_bytes / n as u64).max(minimum / 2).max(1);
    let mut packed = pack_skew_buckets(&per_bucket_bytes, &hot_buckets, n, target, None)?;
    let hot = packed.hot_count;

    let mut per_worker_specs = Vec::with_capacity(n);
    for w in 0..n {
        packed.assigned[w].sort_unstable();
        let mut spec = IncomingExchangeSpec::assigned(
            eid,
            num_buckets,
            false,
            std::mem::take(&mut packed.assigned[w]),
        );
        spec.skew_slices = std::mem::take(&mut packed.slices[w]);
        per_worker_specs.push(vec![spec]);
    }
    attach_committed_runs(
        &mut per_worker_specs,
        &env.stages.completed_exchanges.lock(),
        env.worker_addrs,
    );
    Some(AggSkewSplitPlan {
        stage1_plan: rewrite.stage1_plan,
        stage1_inputs: StageInputPlan {
            reserved_stage: None,
            preallocated_attempts: None,
            active_workers: n,
            per_worker_specs,
        },
        mid_eid: rewrite.mid_eid,
        mid_partitioning: rewrite.mid_partitioning,
        stage2_plan,
        hot_buckets: hot,
    })
}

struct SkewBucketPacking {
    assigned: Vec<Vec<u16>>,
    slices: Vec<Vec<SkewChunkSlice>>,
    /// Every bucket assigned to each worker (both replicated hot buckets and owned non-hot
    /// buckets), used by join skew splits for replicated build-side exchanges.
    replicated_for_all_peers: Vec<Vec<u16>>,
    hot_count: u64,
}

/// Slices candidate hot buckets across the `k` least-loaded workers and LPT-packs all remaining
/// non-hot buckets across `num_workers`. When `replication` is `Some((budget, extra_bytes))`,
/// hot-bucket slicing also accounts for replicating build-side buckets across the `k` replicas.
fn pack_skew_buckets(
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
