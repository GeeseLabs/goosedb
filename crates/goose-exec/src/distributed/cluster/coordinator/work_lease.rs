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

//! Dynamic Guided Self-Scheduling work-lease setup for distributed scan stages.

use std::sync::Arc;

use super::super::TcpExecEnv;
use crate::Coordinator;
use crate::config::ExecutionConfig;
use crate::distributed::DistributedError;
use crate::distributed::dispatch::WorkLeaseUnitKind;
use crate::distributed::transport::is_tunnel_addr;
use crate::distributed::work_lease::LeaseConfig;
use crate::distributed::work_lease::WorkLeaseGuard;
use crate::distributed::work_lease::WorkLeaseQueue;
use crate::distributed::work_lease::WorkLeaseServer;
use crate::planner::PhysicalPlan;

pub(super) struct ActiveStageWorkLease {
    pub(super) _guard: WorkLeaseGuard,
    pub(super) server_addr: String,
    pub(super) unit_kind: WorkLeaseUnitKind,
    pub(super) total_units: u32,
    pub(super) initial_grants: Vec<Vec<u32>>,
    pub(super) is_static: bool,
}

#[stacksafe::stacksafe]
pub(super) fn replace_exchange_source(node: &mut PhysicalPlan, from_eid: u64, to_eid: u64) {
    match node {
        PhysicalPlan::ExchangeSource { exchange_id, .. } if *exchange_id == from_eid => {
            *exchange_id = to_eid;
        }
        other => other.for_each_child_mut(|c| replace_exchange_source(c, from_eid, to_eid)),
    }
}

pub(super) fn maybe_build_stage_work_lease(
    stage_plan: &PhysicalPlan,
    stage_id: u64,
    active_workers: usize,
    split_policy: &crate::distributed::dispatch::StageSplitPolicy,
    env: &TcpExecEnv<'_>,
) -> Option<ActiveStageWorkLease> {
    let server = env.lease_server?;
    let threshold = env.config.dynamic_work_lease_threshold;
    if active_workers <= 1 || threshold == usize::MAX {
        return None;
    }
    let mut scan_count = 0usize;
    let mut single_scan: Option<&goose_ir::TableScanSpec> = None;
    let mut disallowed = false;
    stage_plan.visit(&mut |node| match node {
        PhysicalPlan::Scan { spec } => {
            scan_count += 1;
            single_scan = Some(spec);
        }
        PhysicalPlan::OrderedProducer { .. } | PhysicalPlan::TopN { .. } => {
            disallowed = true;
        }
        _ => {}
    });
    if disallowed || scan_count != 1 {
        return None;
    }
    let spec = single_scan?;
    if spec.limit.is_some() {
        return None;
    }
    let ts = env.stages.catalog.get(&spec.table_name)?;
    let visible = (ts.schema().len() != spec.schema.len())
        .then(|| (0..spec.schema.len()).collect::<Vec<_>>());
    let shared_projection = spec.projection.as_deref().or(visible.as_deref());

    let mut shared_filters: Vec<goose_vector::RuntimeFilter> = spec
        .key_sets
        .iter()
        .filter_map(|set| {
            crate::engine::pipeline::source::runtime_filter_from_scan_key_set(
                spec.schema.field(set.slot),
                set,
            )
            .map(|rf| rf.with_producer_join_id(0).advisory())
        })
        .collect();
    for bloom in &split_policy.extended_scan_blooms {
        if bloom.table_name == spec.table_name
            && bloom.col_slots.len() == 1
            && let Some(field) = spec.schema.fields.get(bloom.col_slots[0] as usize)
            && let Some(rf) =
                crate::engine::pipeline::source::utf8_runtime_filter_from_scan_bloom(field, bloom)
        {
            shared_filters.push(rf.with_producer_join_id(0).advisory());
        }
    }
    let morsel_size = ExecutionConfig::morsel_size_for_policy(
        split_policy,
        &spec.schema,
        shared_projection,
        !spec.filters.is_empty() || !shared_filters.is_empty(),
    );
    let target_drivers = split_policy.target_drivers.max(1);
    let ring = split_policy.worker_ring.as_ref();
    let shared_cache = split_policy.all_loopback && ts.host_page_cache();
    let lease_cfg = LeaseConfig {
        static_threshold: threshold,
        ..LeaseConfig::default()
    };

    // Mode A: zero-footer-IO file/stripe dynamic work leasing when `plan_worker_files` lists
    // more than `threshold` files/stripes.
    let mut mode_a_listed = false;
    let mut mode_a_stripe_level = false;
    let mut listed_files: Vec<(u64, u128)> = Vec::new();
    let _ = ts.plan_worker_files(
        goose_vector::ScanPlanRequest::new(shared_projection, &spec.filters, morsel_size)
            .with_runtime_filters(&shared_filters)
            .with_length_projections(&spec.length_projections)
            .with_drivers(target_drivers),
        shared_filters.len(),
        &mut |files| {
            mode_a_listed = true;
            mode_a_stripe_level =
                !files.is_empty() && files.iter().all(|(name, _)| name.contains("#stripe="));
            listed_files.clear();
            listed_files.extend(files.iter().map(|&(name, bytes)| {
                (
                    crate::engine::affinity::path_hash(name),
                    u128::from(bytes.max(1)),
                )
            }));
            None
        },
    );
    if mode_a_listed && mode_a_stripe_level && listed_files.len() <= threshold {
        // When Mode A already enumerated fine-grained stripes, conservatively bound the worst-case
        // morsel count Mode B could produce even if Bloom pruning reduces surviving stripes below
        // `target_morsels = 2 * target_drivers` and triggers sub-stripe page splitting. Skip Mode B
        // only when that worst-case bound cannot exceed `threshold`, while keeping local multi-file
        // Parquet/Iceberg scans on Mode B so multi-row-group files can still lease row groups.
        let listed = listed_files.len();
        let target_morsels = target_drivers.saturating_mul(2);
        let max_stripe_morsels = listed.max(
            listed
                .min(target_morsels.saturating_sub(1))
                .saturating_add(target_morsels),
        );
        if max_stripe_morsels <= threshold {
            return None;
        }
    }
    let register_lease_units = |units: Vec<(usize, u32)>,
                                total_units: u32,
                                unit_kind: WorkLeaseUnitKind|
     -> Option<ActiveStageWorkLease> {
        let queue = WorkLeaseQueue::new(units, active_workers, lease_cfg);
        if queue.should_assign_statically() {
            return None;
        }
        let (initial_grants, is_static) = queue.take_initial_assignments();
        let guard = server.registry().register(env.job_id, stage_id, queue);
        Some(ActiveStageWorkLease {
            _guard: guard,
            server_addr: server.addr().to_owned(),
            unit_kind,
            total_units,
            initial_grants,
            is_static,
        })
    };

    if listed_files.len() > threshold
        && let Ok(total_units) = u32::try_from(listed_files.len())
    {
        let units: Vec<(usize, u32)> = if ring.len() == active_workers {
            let mut ranked: Vec<(u64, u128)> = listed_files.clone();
            crate::engine::affinity::assign(&mut ranked, ring, shared_cache);
            ranked.sort_unstable_by_key(|&(k, _)| k);
            listed_files
                .iter()
                .enumerate()
                .map(|(idx, &(key, _))| {
                    let owner = ranked
                        .binary_search_by_key(&key, |&(k, _)| k)
                        .map_or(idx % active_workers, |pos| ranked[pos].1 as usize);
                    (owner % active_workers, idx as u32)
                })
                .collect()
        } else {
            (0..listed_files.len())
                .map(|idx| (idx % active_workers, idx as u32))
                .collect()
        };
        if let Some(lease) = register_lease_units(units, total_units, WorkLeaseUnitKind::Files) {
            return Some(lease);
        }
    }

    // Mode B: morsel-level dynamic work leasing for in-memory or local-disk tables without
    // triggering remote object-store footer reads on the coordinator.
    let can_plan_morsels_locally =
        ts.as_any().is::<goose_vector::MemoryTableSource>() || ts.host_page_cache();
    if !can_plan_morsels_locally {
        return None;
    }
    let Ok((morsels, _)) = ts.plan_morsels(
        goose_vector::ScanPlanRequest::new(shared_projection, &spec.filters, morsel_size)
            .with_runtime_filters(&shared_filters)
            .with_length_projections(&spec.length_projections)
            .with_drivers(target_drivers),
    ) else {
        return None;
    };
    if morsels.len() <= threshold {
        return None;
    }
    let total_units = u32::try_from(morsels.len()).ok()?;
    let units: Vec<(usize, u32)> = if ring.len() == active_workers && ts.prefers_cache_affinity() {
        let mut ranges: Vec<(u64, u128)> = morsels
            .iter()
            .enumerate()
            .map(|(idx, m)| {
                let key = crate::engine::affinity::key(m, false).unwrap_or(idx as u64);
                let bytes = m
                    .planned_scan_bytes()
                    .unwrap_or_else(|| m.estimated_rows().max(1) as u64);
                (key, u128::from(bytes.max(1)))
            })
            .collect();
        let original_keys: Vec<u64> = ranges.iter().map(|&(k, _)| k).collect();
        ranges.sort_unstable_by_key(|&(k, _)| k);
        ranges.dedup_by(|next, first| {
            if next.0 != first.0 {
                return false;
            }
            first.1 += next.1;
            true
        });
        crate::engine::affinity::assign(&mut ranges, ring, shared_cache);
        ranges.sort_unstable_by_key(|&(k, _)| k);
        original_keys
            .into_iter()
            .enumerate()
            .map(|(idx, key)| {
                let owner = ranges
                    .binary_search_by_key(&key, |&(k, _)| k)
                    .map_or(idx % active_workers, |pos| ranges[pos].1 as usize);
                (owner % active_workers, idx as u32)
            })
            .collect()
    } else {
        (0..morsels.len())
            .map(|idx| (idx % active_workers, idx as u32))
            .collect()
    };
    register_lease_units(units, total_units, WorkLeaseUnitKind::Morsels)
}

impl Coordinator {
    pub(super) fn lease_server(
        &self,
        worker_addrs: &[String],
    ) -> exn::Result<Option<Arc<WorkLeaseServer>>, DistributedError> {
        if worker_addrs.len() <= 1 || worker_addrs.iter().any(|a| is_tunnel_addr(a)) {
            return Ok(None);
        }
        let Some((bind, host)) = crate::distributed::transport::resolve_callback_bind(
            worker_addrs,
            self.advertise_host.as_deref(),
        ) else {
            return Ok(None);
        };
        let auth = self.auth.lock().clone();
        let mut servers = self.lease_servers.lock();
        let key = format!("{bind}|{host}");
        let server = match servers.entry(key) {
            std::collections::hash_map::Entry::Occupied(e) => Arc::clone(e.get()),
            std::collections::hash_map::Entry::Vacant(e) => {
                let created = WorkLeaseServer::start_advertised(bind, host, auth)?;
                Arc::clone(e.insert(Arc::new(created)))
            }
        };
        Ok(Some(server))
    }
}
