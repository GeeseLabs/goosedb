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

use goose_ir::display::ExplainNode;

use super::*;
use crate::execution::FinalizePlanRequest;
use crate::execution::render_physical_plan;
use crate::planning::PlanCapture;
use crate::planning::PreparedSql;
use crate::planning::PreparedStatement;

/// Logical plan, optional sink, and scan-byte estimate routed together.
#[derive(Clone, Copy)]
pub(crate) struct RouteTarget<'a> {
    pub(crate) plan: &'a LogicalPlan,
    pub(crate) sink: Option<&'a goose_ir::SinkSpec>,
    pub(crate) bytes: u64,
}

/// Compare parallel work saved against the scheduling/exchange overhead of each barrier.
/// Both sides of the inequality are expressed in equivalent local scan bytes.
pub fn pays_for_exchange(
    bytes: u64,
    threshold: u64,
    local_drivers: usize,
    remote_cores: usize,
    barriers: usize,
) -> bool {
    if threshold <= 1 {
        return threshold == 0 || bytes > threshold;
    }
    let remote = remote_cores as u128;
    let saved = remote.saturating_sub(local_drivers.max(1) as u128) * u128::from(bytes);
    let overhead = u128::from(threshold)
        .saturating_mul(remote)
        .saturating_mul(barriers as u128 + 1);
    saved > overhead
}

fn exchange_barriers(plan: &LogicalPlan) -> usize {
    let mut pending = vec![plan];
    let mut count = 0;
    while let Some(node) = pending.pop() {
        if matches!(
            node,
            LogicalPlan::Join { .. }
                | LogicalPlan::Aggregate { .. }
                | LogicalPlan::Window { .. }
                | LogicalPlan::Sort { .. }
        ) {
            count += 1;
        }
        pending.extend(node.children());
    }
    count
}

/// Scan bytes used to choose between the coordinator and the workers.
///
/// `bytes` is the quota estimate: everything the scans may read. A route only has to pay for what
/// joins with small build sides leave to read. A threshold of at most one byte forces remote
/// execution, and a scan already below the threshold runs locally either way.
fn routed_scan_bytes(
    plan: &LogicalPlan,
    bytes: u64,
    threshold: u64,
    catalog: &std::collections::HashMap<String, Arc<dyn goose_io::TableSource>>,
    session: &SessionContext,
) -> u64 {
    if threshold <= 1 || bytes < threshold {
        return bytes;
    }
    bytes.min(goose_exec::planner::estimate_joined_scan_work(
        plan,
        catalog,
        Some(session),
    ))
}

/// Estimates total working-set memory required across workers for distributed admission.
/// Pure streaming scans/filters/projections reserve 0 bytes so they never block behind
/// materializing joins, hash aggregates, sorts, or windows.
pub fn estimate_distributed_query_memory_bytes(plan: &LogicalPlan, scan_bytes: u64) -> u64 {
    if scan_bytes == 0 || !crate::local_admission::materializes(plan) {
        return 0;
    }
    scan_bytes
}

/// Extracts canonical, order-independent table affinity keys for consistent subcluster selection.
pub(crate) fn plan_affinity_keys(plan: &LogicalPlan, state: &catalog::CatalogState) -> Vec<String> {
    let mut keys: Vec<String> = plan
        .referenced_tables()
        .into_iter()
        .map(|name| {
            state
                .table_record(&name)
                .map(|rec| rec.location)
                .filter(|loc| !loc.is_empty() && loc != "memory://")
                .unwrap_or(name)
        })
        .collect();
    keys.sort();
    keys.dedup();
    keys
}

/// The baseline worker target is stable while the execution width depends on idle
/// capacity at admission. Unknown split counts never justify borrowing workers.
#[derive(Clone, Default)]
pub struct WorkerDemand {
    pub cold: usize,
    warm_limit: usize,
    pub fanout: goose_exec::planner::FanoutEstimate,
    pub affinity_keys: Vec<String>,
    pub estimated_memory_bytes: u64,
    bytes: u64,
    local_drivers: usize,
    barriers: usize,
}

impl WorkerDemand {
    pub fn new(
        cold: usize,
        bytes: u64,
        splits: Option<usize>,
        local_drivers: usize,
        barriers: usize,
    ) -> Self {
        Self {
            cold,
            bytes,
            local_drivers: local_drivers.max(1),
            barriers,
            fanout: Default::default(),
            affinity_keys: Vec::new(),
            estimated_memory_bytes: 0,
            warm_limit: usize::try_from(bytes / (8 << 20))
                .unwrap_or(usize::MAX)
                .min(splits.unwrap_or(0)),
        }
    }

    /// Scan bytes the route was priced with.
    pub fn scan_bytes(&self) -> u64 {
        self.bytes
    }

    pub fn with_affinity_keys(mut self, mut keys: Vec<String>) -> Self {
        keys.sort();
        keys.dedup();
        self.affinity_keys = keys;
        self
    }

    pub fn with_estimated_memory_bytes(mut self, bytes: u64) -> Self {
        self.estimated_memory_bytes = bytes;
        self
    }

    pub fn warm_width(
        &self,
        cfg: &PoolConfig,
        workers: &[WorkerEntry],
        idle: usize,
        required: usize,
    ) -> usize {
        let base = required.min(workers.len());
        let limit = base.max(self.warm_limit.min(idle));
        let base_cores = workers[..base]
            .iter()
            .map(|w| w.cpu_cores.max(1))
            .fold(0usize, usize::saturating_add);
        let mut width = base;
        let mut capacity = base_cores;
        let mut cores = base_cores;
        // Scans scale with available cores. The fanout estimate separately prices
        // network volume and parallel codec work, including on a forced remote route.
        let cost = |n, cpus: usize| {
            (u128::from(self.bytes) * base_cores as u128 / cpus.max(1) as u128)
                .saturating_add(self.fanout.transfer_cost(n, base_cores, cpus))
        };
        let mut best = cost(base, base_cores);
        for (i, worker) in workers[base..limit].iter().enumerate() {
            cores = cores.saturating_add(worker.cpu_cores.max(1));
            let n = base + i + 1;
            let candidate = cost(n, cores);
            if candidate < best {
                best = candidate;
                width = n;
                capacity = cores;
            }
        }
        // Already-idle workers can take work off the coordinator at equal
        // capacity. Require a threshold of work per exchange barrier before
        // paying that transfer cost.
        let threshold = cfg.scale_out_threshold_bytes;
        let warm_offload = self.bytes >= threshold.saturating_mul(self.barriers.max(1) as u64);
        if cfg.requires_workers(self.bytes)
            || threshold <= 1
            || (warm_offload && capacity >= self.local_drivers)
            || pays_for_exchange(
                self.bytes,
                threshold,
                self.local_drivers,
                capacity,
                self.barriers,
            )
        {
            return width;
        }
        if required > self.cold || base < required {
            base
        } else {
            0
        }
    }
}

impl ControlPlane {
    pub(super) fn scan_credit_available(&self, workers: &[String]) -> bool {
        goose_vector::ScanByteBudget::current()
            .remaining()
            .is_none()
            || self.coordinator.supports_scan_credit(workers)
    }

    pub(super) fn choose_routing(
        &self,
        target: RouteTarget<'_>,
        state: &catalog::CatalogState,
        roster: Option<&[WorkerEntry]>,
    ) -> (RoutingMode, Vec<String>) {
        let session = &state.session;
        if state.can_distribute(target.plan, target.sink) {
            let workers = roster.map_or_else(
                || self.cluster.healthy_workers(),
                |entries| {
                    entries
                        .iter()
                        .filter(|w| w.state == crate::cluster::WorkerLifecycleState::Healthy)
                        .cloned()
                        .collect()
                },
            );
            let cfg = session.config();
            let threshold = self.cluster.scale_out_threshold_bytes();
            if !workers.is_empty()
                && pays_for_exchange(
                    routed_scan_bytes(
                        target.plan,
                        target.bytes,
                        threshold,
                        &session.effective_catalog(),
                        session,
                    ),
                    threshold,
                    cfg.num_drivers,
                    workers
                        .iter()
                        .map(|w| w.cpu_cores.max(1))
                        .fold(0usize, usize::saturating_add),
                    exchange_barriers(target.plan),
                )
            {
                let addrs: Vec<_> = workers.into_iter().map(|w| w.rpc_addr).collect();
                if self.scan_credit_available(&addrs) {
                    return (RoutingMode::DistributedCluster, addrs);
                }
            }
        }
        (RoutingMode::LocalScaleUp, Vec::new())
    }

    pub(super) fn worker_demand(
        &self,
        target: RouteTarget<'_>,
        cfg: &PoolConfig,
        state: &catalog::CatalogState,
        trace: Option<&std::cell::RefCell<goose_optimizer::JoinTrace>>,
    ) -> WorkerDemand {
        let session = &state.session;
        let effective = session.effective_catalog();
        let splits = pool::split_count(target.plan, &effective, session.config().morsel_size);
        // The local scan limit is a hard cap on what a query may read, not a cost.
        let routed_bytes = if cfg.requires_workers(target.bytes) {
            target.bytes
        } else {
            let threshold = cfg.scale_out_threshold_bytes;
            routed_scan_bytes(target.plan, target.bytes, threshold, &effective, session)
        };
        let workers = self.cluster.healthy_workers();
        // Without remote workers, EXPLAIN, admission and the worker plan agree
        // that a local-eligible query needs no remote nodes.
        let cold_local = workers.is_empty() && cfg.runs_locally_when_cold(target.bytes);
        let need = cfg.needed(
            !cold_local
                && state.can_distribute(target.plan, target.sink)
                && (goose_vector::ScanByteBudget::current()
                    .remaining()
                    .is_none()
                    || self.scan_credit_available(
                        &workers
                            .iter()
                            .map(|w| w.rpc_addr.clone())
                            .collect::<Vec<_>>(),
                    )),
            routed_bytes,
            splits,
        );
        let mut demand = WorkerDemand::new(
            need,
            routed_bytes,
            splits,
            session.config().num_drivers,
            exchange_barriers(target.plan),
        )
        .with_affinity_keys(plan_affinity_keys(target.plan, state))
        .with_estimated_memory_bytes(estimate_distributed_query_memory_bytes(
            target.plan,
            target.bytes,
        ));
        if need > 0 && demand.warm_limit.min(workers.len()) > need {
            let shaped = goose_optimizer::rules::JoinReorder::admission_shape_with_trace(
                target.plan,
                session,
                trace,
            );
            demand.fanout = goose_exec::planner::FanoutEstimate::new(
                shaped.as_ref().unwrap_or(target.plan),
                &effective,
                Some(session),
                session.config(),
            );
        }
        demand
    }

    /// Estimates the worker count the static pool would request for this query.
    pub fn estimate_needed_workers(
        &self,
        sql: &str,
        cfg: &PoolConfig,
    ) -> exn::Result<usize, ControlError> {
        let _context = self.global.enter();
        let _tenant = self.enter_tenant();
        let _limits = self.enter_inspection_limits(None);
        let (control, state) = self.inspection_snapshot()?;
        let PreparedStatement::Plan(p) = control.prepare_sql(sql, &state, PlanCapture::None)?
        else {
            return Ok(0);
        };
        Ok(control
            .worker_demand(
                RouteTarget {
                    plan: &p.optimized.plan,
                    sink: p.sink.as_deref(),
                    bytes: p.bytes,
                },
                cfg,
                &state,
                None,
            )
            .cold)
    }

    pub(super) fn catalog_for_plan(
        &self,
        session: &SessionContext,
        plan: &LogicalPlan,
        schema_only: bool,
    ) -> exn::Result<std::collections::HashMap<String, Arc<dyn goose_io::TableSource>>, ControlError>
    {
        let names = plan.referenced_tables();
        session
            .catalog_for_plan_tables(&names, schema_only)
            .map_err(ControlError::from_dataframe)
    }

    pub(super) fn preview_route(
        &self,
        target: RouteTarget<'_>,
        state: &catalog::CatalogState,
        trace: Option<&std::cell::RefCell<goose_optimizer::JoinTrace>>,
    ) -> (RoutingMode, ExecutionMode) {
        if let Some(pool) = self.cluster.pool.get() {
            let demand = self.worker_demand(target, &pool.cfg, state, trace);
            let n = pool.preview_width(&self.cluster, &demand);
            if n > 0 {
                // Physical planning only needs the partition count.
                return (
                    RoutingMode::DistributedCluster,
                    ExecutionMode::DistributedInProcess { num_workers: n },
                );
            }
            return (RoutingMode::LocalScaleUp, ExecutionMode::Local);
        }
        let (mode, worker_addrs) = self.choose_routing(target, state, None);
        match mode {
            RoutingMode::DistributedCluster => {
                (mode, ExecutionMode::DistributedTcp { worker_addrs })
            }
            RoutingMode::LocalScaleUp => (mode, ExecutionMode::Local),
        }
    }

    /// Dry-run SQL explanation returning logical, optimized, physical plans, RBO trace,
    /// estimated scan bytes, and recommended routing mode.
    pub fn explain_sql(&self, sql: &str) -> exn::Result<ExplainResponse, ControlError> {
        let _context = self.global.enter();
        let _tenant = self.enter_tenant();
        let _limits = self.enter_inspection_limits(None);
        let (control, state) = self.inspection_snapshot()?;
        let (logical_plan, optimized_plan, rbo_trace, est_bytes, routing, phys_plan) = {
            let session = &state.session;
            let PreparedStatement::Plan(PreparedSql {
                logical_tree,
                explain,
                optimized: opt_res,
                sink,
                bytes: est_bytes,
                ..
            }) = control.prepare_sql(sql, &state, PlanCapture::Trace)?
            else {
                exn::bail!(ControlError::invalid_sql(
                    "EXPLAIN is not supported for DDL or metadata introspection statements"
                ));
            };

            let (routing, mode) = control.preview_route(
                RouteTarget {
                    plan: &opt_res.plan,
                    sink: sink.as_deref(),
                    bytes: est_bytes,
                },
                &state,
                None,
            );
            let exec_cfg = session.config().clone().with_execution_mode(mode);
            let finalized = control.finalize_physical_plan(
                opt_res,
                FinalizePlanRequest {
                    session,
                    exec_cfg: &exec_cfg,
                    target_workers: 1,
                    plan_sink: sink.as_deref(),
                    schema_only: true,
                    capture_rbo_trace: true,
                    record_choices: true,
                },
            )?;
            let pruning = finalized
                .phys_plan
                .scan_pruning(&finalized.catalog_snapshot)
                .map_err(ControlError::from_exec)?;
            let format = explain.unwrap_or_default().format;
            let render =
                |node: ExplainNode| node.render_redacted(format, goose_io::redact_uri_in_text);
            let physical =
                render_physical_plan(&finalized.phys_plan, &finalized.choices, &pruning, format);
            let routed_tree = match sink.as_ref() {
                Some(spec) => spec.explain_node(finalized.opt_plan.explain_tree()),
                None => finalized.opt_plan.explain_tree(),
            };
            (
                render(*logical_tree.expect("EXPLAIN captures the bound plan")),
                render(routed_tree),
                finalized.rbo_trace,
                est_bytes,
                routing,
                physical,
            )
        };

        Ok(ExplainResponse {
            logical_plan,
            optimized_plan,
            physical_plan: phys_plan,
            rbo_trace,
            estimated_scan_bytes: est_bytes,
            recommended_routing: routing,
        })
    }
}
