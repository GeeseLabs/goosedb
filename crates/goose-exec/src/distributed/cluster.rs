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

//! Distributed worker/coordinator runtime and adaptive exchange planning.

pub(crate) mod aqe;

pub(crate) mod coordinator;
pub(crate) mod exchange_stream;
pub(crate) mod join_filter;
pub(crate) mod scan_credit;
pub(crate) mod speculation;
mod stacked_witness;
pub(crate) mod stage_dag;
pub(crate) mod stage_join;
pub(crate) mod stage_layout;
pub(crate) mod stage_recovery;

pub(crate) mod worker;

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

pub use coordinator::Coordinator;
pub use coordinator::ExecuteOptions;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use coordinator::PagedQueryResult;
pub use coordinator::StageMembership;
use exchange_stream::StageExchanges;
use goose_ir::ErrorCode;
use goose_ir::Partitioning;
use goose_vector::STAGE_SOURCE_KIND_IO;
use goose_vector::STAGE_SOURCE_KIND_MEMORY;
use goose_vector::TableSource;
use goose_vector::WorkerStorageProvider;
use goose_vector::source::TableStorage;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use stage_layout::verify_plan_layouts;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use stage_recovery::StageRoster;
pub use worker::FragmentObserver;
pub use worker::WorkerNode;
pub use worker::WorkerTunnelDispatcher;

use super::DistributedError;
use super::protocol::EncodedStageScan;
use super::protocol::ObjectStoreShuffleSpec;
use super::protocol::WireMessage;
use super::transport::send_rpc;
use super::transport::spawn_rpc;
use crate::metrics::ExecutionProfileNode;
use crate::metrics::WorkerStageSample;
use crate::planner::PhysicalPlan;

// Shared CTE partitions live until the query finishes. Ordinary exchanges are consumed once.
pub(crate) const SHARED_EXCHANGE: u64 = 1 << 63;

// Marked stages must consume the seat granted by this worker instance at prepare time.
pub(crate) const PREPARED_STAGE: u64 = 1 << 63;

static NEXT_DISTRIBUTED_ID: LazyLock<AtomicU64> =
    LazyLock::new(|| AtomicU64::new(RandomState::new().hash_one(0_u8)));

/// Allocates a unique distributed job identifier for coordinator-driven RPC tasks.
pub fn next_distributed_job_id() -> u64 {
    NEXT_DISTRIBUTED_ID.fetch_add(1, Ordering::Relaxed)
}

struct ActiveTaskGuard<'a>(&'a AtomicUsize);

impl<'a> ActiveTaskGuard<'a> {
    fn new(counter: &'a AtomicUsize) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter)
    }
}

impl Drop for ActiveTaskGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

pub(crate) mod context {
    use crate::ExecutionConfig;
    use crate::distributed::cluster::Arc;
    use crate::distributed::cluster::AtomicBool;
    use crate::distributed::cluster::StageExchanges;
    use crate::distributed::cluster::scan_credit;
    use crate::distributed::cluster::stage_recovery;
    use crate::distributed::protocol::IncomingExchangeSpec;
    use crate::distributed::protocol::ObjectStoreShuffleSpec;
    #[derive(Clone, Copy)]
    pub struct TcpExecEnv<'a> {
        pub output: Option<&'a crate::engine::RootOutput>,
        pub output_started: &'a AtomicBool,
        pub mark_live_query: &'a (dyn Fn() + Sync),
        pub roster: &'a stage_recovery::StageRoster<'a>,
        pub job_id: u64,
        pub worker_addrs: &'a [String],
        pub stages: &'a StageExchanges<'a>,
        pub config: &'a ExecutionConfig,
        pub credit_job: Option<&'a scan_credit::CreditJob>,
        pub lease_server: Option<&'a crate::distributed::work_lease::WorkLeaseServer>,
        pub auth: Option<&'a crate::distributed::transport::RpcAuthToken>,
        pub shuffle_spec: Option<&'a ObjectStoreShuffleSpec>,
        pub shuffle_store: Option<&'a Arc<dyn goose_vector::ShuffleStore>>,
        pub memory_limit_bytes: Option<u64>,
    }

    impl TcpExecEnv<'_> {
        pub fn effective_worker_memory_limit_bytes(&self) -> Option<u64> {
            let worker_ceiling = self
                .config
                .distributed_worker_memory_limit_bytes
                .resolve(self.memory_limit_bytes);
            self.config
                .remote_stage_memory_limit_bytes
                .map(|n| n as u64)
                .into_iter()
                .chain(worker_ceiling)
                .min()
        }

        // Repeated build buckets compete with the consumer hash table and its probe.
        pub fn replication_budget(&self) -> u64 {
            self.config.aqe_target_stage_bytes_per_worker.min(
                self.effective_worker_memory_limit_bytes()
                    .unwrap_or(u64::MAX)
                    / 4,
            )
        }
    }

    pub struct StageInputPlan {
        pub reserved_stage: Option<(u64, Arc<[u64]>)>,
        pub preallocated_attempts: Option<Vec<u64>>,
        pub active_workers: usize,
        pub per_worker_specs: Vec<Vec<IncomingExchangeSpec>>,
    }
}
use context::StageInputPlan;
use context::TcpExecEnv;
/// A successful job drain can refresh admission pressure using the same worker reply.
pub trait WorkerActivityObserver: Send + Sync {
    fn observe(&self, addr: &str, instance: u64, sampled_after: fastant::Instant, active: usize);
}

fn broadcast_job_control(addrs: &[String], msg: &WireMessage) -> bool {
    broadcast_job_control_observed(addrs, msg, None, |_, _, _| {})
}

fn broadcast_job_control_observed(
    addrs: &[String],
    msg: &WireMessage,
    observer: Option<&dyn WorkerActivityObserver>,
    collect: impl Fn(&str, bool, Option<&crate::metrics::shuffle::ShuffleProfile>) + Sync,
) -> bool {
    let collect = &collect;
    let all_acked = AtomicBool::new(true);
    let all_acked_ref = &all_acked;
    std::thread::scope(|scope| {
        for addr in addrs {
            spawn_rpc(scope, move || {
                let started = fastant::Instant::now();
                let reply = send_rpc(addr, msg);
                let mut edges = None;
                let activity = match &reply {
                    Ok(WireMessage::Pong {
                        instance_id,
                        active_tasks,
                        ..
                    }) => Some((*instance_id, *active_tasks)),
                    Ok(WireMessage::ShuffleProfile {
                        instance_id,
                        active_tasks,
                        edges: counters,
                    }) => {
                        edges = Some(counters);
                        Some((*instance_id, *active_tasks))
                    }
                    _ => None,
                };
                if let Some((instance, active)) =
                    activity.filter(|_| matches!(msg, WireMessage::ClearJob { .. }))
                {
                    if let Some(observer) = observer {
                        observer.observe(addr, instance, started, active as usize);
                    }
                } else if !matches!(reply, Ok(WireMessage::Ack)) {
                    all_acked_ref.store(false, Ordering::Relaxed);
                }
                collect(addr, reply.is_ok(), edges);
            });
        }
    });
    all_acked.load(Ordering::Relaxed)
}

fn open_worker_spill_runtime(
    storage: Option<&Arc<dyn WorkerStorageProvider>>,
) -> Result<Option<Arc<dyn goose_vector::SpillRuntime>>, DistributedError> {
    storage
        .map(|s| s.open_spill_runtime())
        .transpose()
        .map_err(|e| DistributedError::from_io_value(&e))
        .map(Option::flatten)
}

fn open_worker_shuffle_store(
    storage: Option<&Arc<dyn WorkerStorageProvider>>,
    spec: &ObjectStoreShuffleSpec,
    cancelled: Arc<AtomicBool>,
) -> Result<Arc<dyn goose_vector::ShuffleStore>, DistributedError> {
    let storage = storage.ok_or_else(|| {
        DistributedError::internal(
            "ObjectStore shuffle requires a WorkerStorageProvider configured on worker",
        )
    })?;
    storage
        .open_shuffle_store(&spec.shuffle_uri, spec.credentials.clone(), Some(cancelled))
        .map_err(|e| DistributedError::from_io_value(&e))?
        .ok_or_else(|| {
            DistributedError::internal("Worker storage provider does not support ShuffleStore")
        })
}

fn encode_stage_scans_for_plan(
    plan: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Result<Vec<EncodedStageScan>, DistributedError> {
    let mut scan_occurrences: HashMap<&str, (usize, &[goose_ir::Expr])> = HashMap::new();
    plan.visit(&mut |node| {
        if let PhysicalPlan::Scan { spec } = node {
            scan_occurrences
                .entry(spec.table_name.as_str())
                .and_modify(|(count, _)| *count += 1)
                .or_insert((1, spec.filters.as_slice()));
        }
    });
    if scan_occurrences.is_empty() {
        return Ok(Vec::new());
    }
    // Sort table names deterministically so every worker in a stage receives byte-identical
    // stage scan descriptors.
    let mut names: Vec<&str> = scan_occurrences.keys().copied().collect();
    names.sort_unstable();
    let mut out = Vec::with_capacity(names.len());
    for table_name in names {
        let (count, single_filters) = scan_occurrences[table_name];
        let source = catalog.get(table_name).ok_or_else(|| {
            DistributedError::new(
                ErrorCode::TableNotFound,
                format!("Table '{table_name}' not found in coordinator catalog"),
            )
        })?;
        // Self-join / multi-scan safety: only pre-prune with a scan's filters when this table
        // appears once in the stage; when scanned multiple times in the same stage, ship the
        // unpruned file list so each scan operator applies its own predicate independently.
        let prune_filters: &[goose_ir::Expr] = if count == 1 { single_filters } else { &[] };
        let payload = source
            .encode_stage_source(prune_filters)
            .map_err(|e| DistributedError::from_io_value(&e))?
            .ok_or_else(|| {
                DistributedError::internal(format!(
                    "Table '{table_name}' cannot be serialized for catalog-free distributed stage execution"
                ))
            })?;
        let kind_tag = if matches!(source.storage(), TableStorage::Memory) {
            STAGE_SOURCE_KIND_MEMORY
        } else {
            STAGE_SOURCE_KIND_IO
        };
        out.push(EncodedStageScan {
            table_name: table_name.to_owned(),
            schema: source.schema().clone(),
            kind_tag,
            payload: payload.into(),
            credentials: source.storage_credentials_wire(),
        });
    }
    Ok(out)
}

/// Sources consumed by one resolved worker fragment, in plan order.
#[derive(Default)]
struct FragmentSources {
    exchanges: Vec<u64>,
    has_leaf: bool,
    single: bool,
}

/// Where a fragment's complete logical input can be read.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Readers {
    Single,
    Replicated,
    Sharded,
}

impl Readers {
    fn partition(part: &Partitioning) -> Self {
        match part {
            Partitioning::Single => Self::Single,
            Partitioning::Broadcast => Self::Replicated,
            _ => Self::Sharded,
        }
    }

    fn combine(self, other: Self) -> Self {
        match (self, other) {
            (Self::Sharded, _) | (_, Self::Sharded) => Self::Sharded,
            (Self::Single, _) | (_, Self::Single) => Self::Single,
            _ => Self::Replicated,
        }
    }

    fn source(id: u64, singles: &HashSet<u64>, replicas: &HashSet<u64>) -> Self {
        if singles.contains(&id) {
            Self::Single
        } else if replicas.contains(&id) {
            Self::Replicated
        } else {
            Self::Sharded
        }
    }
}

impl FragmentSources {
    fn inspect(plan: &PhysicalPlan, state: &StageExchanges<'_>) -> Self {
        let mut sources = Self::default();
        sources.single = sources.collect(plan, &state.single.lock(), &state.replicated.lock())
            == Readers::Single;
        sources
    }

    #[stacksafe::stacksafe]
    fn collect(
        &mut self,
        plan: &PhysicalPlan,
        singles: &HashSet<u64>,
        replicas: &HashSet<u64>,
    ) -> Readers {
        match plan {
            PhysicalPlan::OrderedProducer { .. } | PhysicalPlan::RecursiveUnion { .. } => {
                Readers::Single
            }
            PhysicalPlan::ExchangeSource { exchange_id, .. } => {
                if !self.exchanges.contains(exchange_id) {
                    self.exchanges.push(*exchange_id);
                }
                Readers::source(*exchange_id, singles, replicas)
            }
            PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                ..
            } => Readers::Single,
            PhysicalPlan::Scan { .. }
            | PhysicalPlan::Values { .. }
            | PhysicalPlan::EmptyRelation { .. } => {
                self.has_leaf = true;
                Readers::Sharded
            }
            p => {
                let mut readers = None;
                p.for_each_child(|c| {
                    let next = self.collect(c, singles, replicas);
                    readers = Some(readers.map_or(next, |r: Readers| r.combine(next)));
                });
                if matches!(
                    p,
                    PhysicalPlan::WithCtes { .. } | PhysicalPlan::Exchange { .. }
                ) {
                    Readers::Sharded
                } else {
                    readers.unwrap_or(Readers::Sharded)
                }
            }
        }
    }
}

/// A join with one gathered input needs every row of its other input on worker
/// zero. Insert the gather while exchange boundaries can still become stages.
/// A replicated peer already supplies a complete copy to that worker.
#[stacksafe::stacksafe]
fn align_single_join_inputs(
    plan: &mut PhysicalPlan,
    singles: &HashSet<u64>,
    replicas: &HashSet<u64>,
) -> Readers {
    match plan {
        PhysicalPlan::OrderedProducer { .. } | PhysicalPlan::RecursiveUnion { .. } => {
            Readers::Single
        }
        PhysicalPlan::ExchangeSource { exchange_id, .. } => {
            Readers::source(*exchange_id, singles, replicas)
        }
        PhysicalPlan::CteRef {
            partitioning: Some(part),
            ..
        } => Readers::partition(part),
        PhysicalPlan::Exchange {
            partitioning,
            input,
        } => {
            align_single_join_inputs(input, singles, replicas);
            Readers::partition(partitioning)
        }
        PhysicalPlan::HashJoin { left, right, .. } | PhysicalPlan::AsofJoin { left, right, .. } => {
            let l = align_single_join_inputs(left, singles, replicas);
            let r = align_single_join_inputs(right, singles, replicas);
            let peer = match (l, r) {
                (Readers::Single, Readers::Sharded) => right,
                (Readers::Sharded, Readers::Single) => left,
                _ => return l.combine(r),
            };
            **peer = PhysicalPlan::Exchange {
                input: Box::new(peer.take()),
                partitioning: Partitioning::Single,
            };
            Readers::Single
        }
        PhysicalPlan::WithCtes { ctes, body } => {
            for def in ctes {
                align_single_join_inputs(&mut def.plan, singles, replicas);
            }
            align_single_join_inputs(body, singles, replicas)
        }
        p => {
            let mut result = None;
            p.for_each_child_mut(|child| {
                let child = align_single_join_inputs(child, singles, replicas);
                result = Some(result.map_or(child, |r: Readers| r.combine(child)));
            });
            result.unwrap_or(Readers::Sharded)
        }
    }
}

fn worker_stage_sample(
    worker_addr: String,
    wall_ms: f64,
    profile: &ExecutionProfileNode,
    peak_memory_bytes: u64,
) -> WorkerStageSample {
    WorkerStageSample {
        output_schedule: profile.metrics.output_schedule.clone(),
        remote_memory: None,
        worker_addr,
        wall_ms,
        bytes_scanned: profile.sum_metric(|n| n.metrics.bytes_scanned),
        decoded_scan_bytes: profile.sum_scan_metric(|m| m.output_bytes),
        morsels_processed: profile.sum_metric(|n| n.metrics.morsels_processed),
        rows_out: profile.metrics.rows_out,
        peak_memory_bytes,
        spilled_bytes: profile.sum_metric(|n| n.metrics.spilled_bytes),
        spill_files: profile.sum_metric(|n| n.metrics.spill_files),
    }
}

pub(crate) fn merge_profile_trees(dst: &mut ExecutionProfileNode, src: &ExecutionProfileNode) {
    fn merge(
        dst: &mut ExecutionProfileNode,
        src: &ExecutionProfileNode,
        joins: &mut Vec<(u64, u64)>,
    ) {
        if dst.kind != src.kind {
            return;
        }
        dst.metrics.merge_from(&src.metrics);
        let local = &mut dst.rf_meta;
        let remote = &src.rf_meta;
        local.elided_exact_rf |= remote.elided_exact_rf;
        for producer in &remote.applied_producer_join_ids {
            if let Some((_, id)) = joins.iter().rev().find(|(remote, _)| remote == producer)
                && !local.applied_producer_join_ids.contains(id)
            {
                local.applied_producer_join_ids.push(*id);
            }
        }
        let join = remote.join_id != 0 && local.join_id != 0;
        if join {
            joins.push((remote.join_id, local.join_id));
        }
        for (dc, sc) in dst.children.iter_mut().zip(&src.children) {
            merge(dc, sc, joins);
        }
        if join {
            joins.pop();
        }
    }
    merge(dst, src, &mut Vec::new());
}

fn merge_optional_profile(slot: &mut Option<ExecutionProfileNode>, next: ExecutionProfileNode) {
    match slot {
        None => *slot = Some(next),
        Some(mp) => merge_profile_trees(mp, &next),
    }
}
