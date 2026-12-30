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

use goose_exec::operators::hash_agg::HashAggMode;
use goose_exec::planner::PhysicalPlan;

use crate::DistributedError;
use crate::cluster::StageInputPlan;
use crate::cluster::TcpExecEnv;
use crate::cluster::aqe::assign_buckets_to_workers;
use crate::cluster::aqe::pack_skew_buckets;
use crate::cluster::exchange_stream::CompletedExchange;
use crate::protocol::IncomingExchangeSpec;

pub struct SkewSplitCandidate {
    pub probe_eid: u64,
    pub build_eids: Vec<u64>,
    pub bcast_eids: Vec<u64>,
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
