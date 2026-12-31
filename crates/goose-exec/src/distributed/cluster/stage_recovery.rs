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

//! Job-local membership and immutable intermediate fragment lineage.
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::GlobalContext;
use goose_ir::Partitioning;
use goose_vector::QueryDeadline;
use parking_lot::Mutex;

use crate::distributed::DistributedError;
use crate::distributed::cluster::StageMembership;
use crate::distributed::cluster::TcpExecEnv;
use crate::distributed::cluster::coordinator::run_workers;
use crate::distributed::cluster::coordinator::send_tracked_stage;
use crate::distributed::cluster::speculation::Completion;
use crate::distributed::cluster::speculation::Entrant;
use crate::distributed::cluster::speculation::StageRace;
use crate::distributed::partition_store::CompactPartitionTable;
use crate::distributed::partition_store::ExchangeDirectory;
use crate::distributed::protocol::BucketStat;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::WireMessage;
use crate::distributed::transport::InterruptScope;
use crate::distributed::transport::probe_worker;
use crate::distributed::transport::send_rpc;
use crate::metrics::SpeculationCounters;
use crate::planner::PhysicalPlan;

// Allow two replacements. Only recovery, never the initial scan, spends this budget.
// `FRAGMENT_RETRY_WINDOW` bounds stalled object-store exchange write replacements without
// truncating worker-loss health probes or multi-second stage recovery.
const MAX_FRAGMENT_ATTEMPTS: usize = 3;
const FRAGMENT_RETRY_WINDOW: Duration = Duration::from_secs(3);
const CANCEL_ATTEMPT_WAIT: Duration = Duration::from_secs(1);

pub struct Members {
    opened: Vec<String>,
    // Stale acknowledgements still need cleanup, but cannot authorize placement.
    cleanup_only: HashSet<String>,
    pub instances: HashMap<String, u64>,
    affinity: HashMap<String, u64>,
    pub lost: HashSet<String>,
}

impl Members {
    fn affinity_id(&self, addr: &str) -> u64 {
        self.affinity
            .get(addr)
            .copied()
            .unwrap_or_else(|| crate::engine::affinity::path_hash(addr))
    }
}

/// Execution mode of a fragment launch attempt (eliminates impossible `replay && !repeat`).
#[derive(Clone, Copy, PartialEq, Eq)]
enum LaunchKind {
    Initial,
    Retry,
    Replay,
}

impl LaunchKind {
    fn is_replay(self) -> bool {
        self == Self::Replay
    }

    fn is_repeat(self) -> bool {
        self != Self::Initial
    }
}

/// How one or more attempts of a fragment are sent.
#[derive(Clone, Copy)]
struct Launch<'a> {
    stage: u64,
    kind: LaunchKind,
    pinned: Option<u64>,
    entrant: Option<&'a Entrant>,
}

impl Launch<'_> {
    fn first(stage: u64) -> Self {
        Self {
            stage,
            kind: LaunchKind::Initial,
            pinned: None,
            entrant: None,
        }
    }
}

fn superseded() -> DistributedError {
    DistributedError::cancelled("Another attempt completed this fragment")
}

/// Releases a losing attempt's CPU, memory and output on its worker. The worker may be the
/// reason that the attempt lost, so waiting for it is bounded; `ClearJob` stops an attempt
/// that this message did not reach.
fn cancel_attempt(env: &TcpExecEnv<'_>, addr: &str, attempt: u64) {
    let _deadline = QueryDeadline::after_ms(Some(CANCEL_ATTEMPT_WAIT.as_millis() as u64)).enter();
    let _ = send_rpc(
        addr,
        &WireMessage::CancelAttempt {
            job_id: env.job_id,
            attempt,
        },
    );
}

#[derive(Default)]
pub struct FragmentFailures {
    write: Option<DistributedError>,
    transport: Option<DistributedError>,
}

fn is_exchange_write_error(error: &DistributedError) -> bool {
    let msg = error.message.as_str();
    msg.contains("OpenDAL write")
        || msg.contains("OpenDAL open shuffle writer")
        || msg.contains("Shuffle upload")
}

impl FragmentFailures {
    pub fn record(&mut self, error: DistributedError, object_write: bool) -> bool {
        let reported = object_write
            && error
                .report
                .as_ref()
                .is_some_and(|r| r.context.worker_id.is_some())
            && is_exchange_write_error(&error);
        if reported {
            self.write = Some(error);
        } else {
            self.transport = Some(error);
        }
        reported
    }

    pub fn take(&mut self) -> Option<DistributedError> {
        self.write.take().or_else(|| self.transport.take())
    }
}

pub struct Fragment {
    stage: u64,
    request: Arc<WireMessage>,
    holder: String,
    instance: u64,
    output: Vec<BucketStat>,
    partition_table: Option<CompactPartitionTable>,
    replayed: bool,
}

impl Fragment {
    /// Whole-bucket row digests cannot validate a replacement for a striped
    /// read, or guarantee that an order-sensitive producer chose the same rows.
    fn permits_local_replay(&self) -> bool {
        let WireMessage::RunStage {
            plan,
            outgoing: Some(out),
            split_policy,
            ..
        } = &*self.request
        else {
            return false;
        };
        if split_policy
            .as_ref()
            .is_some_and(|p| p.work_lease.as_ref().is_some_and(|l| !l.is_static))
        {
            return false;
        }
        let simple = |expr: &Expr| matches!(expr, Expr::Column { .. } | Expr::Literal(_));
        let mut stable = match &out.partitioning {
            Partitioning::RoundRobin(_) => false,
            Partitioning::Hash(keys, _) => keys.iter().all(simple),
            Partitioning::Single | Partitioning::Broadcast => true,
        };
        plan.visit(&mut |node| {
            stable &= match node {
                PhysicalPlan::Values { .. }
                | PhysicalPlan::EmptyRelation { .. }
                | PhysicalPlan::ExchangeSource { .. } => true,
                PhysicalPlan::Scan { spec } => spec.limit.is_none() && spec.filters.is_empty(),
                PhysicalPlan::Project { exprs, .. } => exprs.iter().all(simple),
                _ => false,
            };
        });
        stable
            && self
                .output
                .iter()
                .all(|s| s.output.is_none_or(|run| run.count <= 1))
    }
}

/// A stage request whose reply is outstanding.
struct InFlight {
    addr: String,
    instance: Option<u64>,
    lost: Arc<AtomicBool>,
}

pub struct StageRoster<'a> {
    required_udfs: Arc<[goose_ir::FunctionId]>,
    pub(crate) restart_required: AtomicBool,
    membership: Option<StageMembership<'a>>,
    pub members: Mutex<Members>,
    pub health_check: Mutex<Weak<OnceLock<()>>>,
    fragments: Mutex<HashMap<u64, Arc<Mutex<Fragment>>>>,
    in_flight: Mutex<Vec<InFlight>>,
    /// Set once nobody needs the outstanding replies.
    abandoned: Arc<AtomicBool>,
}

impl<'a> StageRoster<'a> {
    pub fn new(initial: &[String], membership: Option<StageMembership<'a>>) -> Self {
        Self {
            required_udfs: Arc::default(),
            restart_required: AtomicBool::new(false),
            membership,
            members: Mutex::new(Members {
                opened: initial.to_vec(),
                cleanup_only: HashSet::new(),
                instances: HashMap::new(),
                affinity: HashMap::new(),
                lost: HashSet::new(),
            }),
            health_check: Mutex::default(),
            fragments: Mutex::default(),
            in_flight: Mutex::default(),
            abandoned: Arc::default(),
        }
    }

    /// Sends a stage and waits for its reply, but no longer than its worker holds a lease.
    pub(crate) fn send_stage(
        &self,
        env: &TcpExecEnv<'_>,
        addr: &str,
        message: &WireMessage,
        attempt: Option<u64>,
        replay: bool,
    ) -> Result<WireMessage, DistributedError> {
        let lost = Arc::new(AtomicBool::new(false));
        let instance = self.members.lock().instances.get(addr).copied();
        self.in_flight.lock().push(InFlight {
            addr: addr.to_owned(),
            instance,
            lost: lost.clone(),
        });
        let response = {
            let _interrupt = InterruptScope::enter(&[&lost, &self.abandoned]);
            send_tracked_stage(env, addr, message, attempt, replay)
        };
        self.in_flight
            .lock()
            .retain(|request| !Arc::ptr_eq(&request.lost, &lost));
        response.map_err(|error| {
            if error.code == ErrorCode::Cancelled
                && lost.load(Ordering::Acquire)
                && !self.abandoned.load(Ordering::Acquire)
            {
                DistributedError::transport(format!("Worker {addr} lost its lease during a stage"))
            } else {
                error
            }
        })
    }

    /// Stops waiting for the workers that still owe a reply.
    pub(crate) fn abandon_stages(&self) {
        self.abandoned.store(true, Ordering::Release);
    }

    /// Gives up on workers that owe a reply after their lease has expired. A worker can hang or
    /// lose its network without closing the connection, which then stays silent until the stage
    /// timeout. A worker that left the membership but still answers a probe may finish.
    pub(crate) fn expire_stages(&self, membership: StageMembership<'_>) {
        let waiting: HashSet<_> = self
            .in_flight
            .lock()
            .iter()
            .map(|request| (request.addr.clone(), request.instance))
            .collect();
        if waiting.is_empty() {
            return;
        }
        let current = (membership.discover)();
        for (addr, instance) in waiting {
            let registered = |(member, id, _): &(String, u64, String)| {
                *member == addr && instance.is_none_or(|instance| instance == *id)
            };
            if current.iter().any(registered) {
                continue;
            }
            // Only a new process at the same address proves that the old one is gone.
            let replaced = current.iter().any(|(member, ..)| *member == addr);
            let _interrupt = InterruptScope::enter(&[&self.abandoned]);
            if !replaced && probe_worker(&addr).is_ok() {
                continue;
            }
            if self.abandoned.load(Ordering::Acquire) {
                return;
            }
            let mut members = self.members.lock();
            if members.instances.get(&addr).copied() == instance {
                members.lost.insert(addr.clone());
            }
            drop(members);
            for request in self.in_flight.lock().iter() {
                if request.addr == addr && request.instance == instance {
                    request.lost.store(true, Ordering::Release);
                }
            }
        }
    }

    pub fn freeze_identities(
        &self,
        membership: StageMembership<'_>,
    ) -> Result<(), DistributedError> {
        let known = (membership.discover)()
            .into_iter()
            .map(|(addr, instance, id)| (addr, (instance, id)))
            .collect::<HashMap<_, _>>();
        let mut members = self.members.lock();
        for addr in members.opened.clone() {
            let (instance, id) = known.get(&addr).ok_or_else(|| {
                DistributedError::transport("Admitted worker is no longer available")
            })?;
            members.instances.insert(addr.clone(), *instance);
            members
                .affinity
                .insert(addr, crate::engine::affinity::path_hash(id));
        }
        Ok(())
    }

    pub(crate) fn single_worker(&self, width: usize) -> bool {
        width == 1
            && self
                .membership
                .is_none_or(|membership| membership.capacity == 1)
    }

    pub(crate) fn is_single_worker(&self) -> bool {
        self.members.lock().opened.len() <= 1
            && self
                .membership
                .is_none_or(|membership| membership.capacity == 1)
    }

    pub(crate) fn matches_instance(&self, addr: &str, instance: u64) -> bool {
        let members = self.members.lock();
        !members.lost.contains(addr) && members.instances.get(addr).is_none_or(|id| *id == instance)
    }

    pub fn with_required_udfs(mut self, required: Arc<[goose_ir::FunctionId]>) -> Self {
        self.required_udfs = required;
        self
    }

    pub fn discovers_members(&self) -> bool {
        self.membership.is_some()
    }
    pub fn opened(&self) -> Vec<String> {
        let m = self.members.lock();
        m.opened.iter().chain(&m.cleanup_only).cloned().collect()
    }

    /// Partitions all opened workers into `(live, lost)` so `ClearJob` broadcasts skip workers
    /// already known to be dead/unreachable while recording them for deferred cleanup.
    pub fn opened_partitioned(&self) -> (Vec<String>, Vec<String>) {
        let m = self.members.lock();
        let mut live = Vec::new();
        let mut lost = Vec::new();
        for addr in m.opened.iter().chain(&m.cleanup_only) {
            if m.lost.contains(addr) {
                lost.push(addr.clone());
            } else {
                live.push(addr.clone());
            }
        }
        (live, lost)
    }

    pub fn workers(
        &self,
        job: u64,
        credit_job: Option<&crate::distributed::cluster::scan_credit::CreditJob>,
    ) -> Result<Vec<String>, DistributedError> {
        self.workers_for(job, credit_job, false)
    }

    /// Discovers eligible workers for a stage. When `require_direct` is `true` (because an
    /// upstream exchange holds `Local` partitions or the stage has no remote shuffle fallback),
    /// tunnel-only workers (`--transport tunnel`) are strictly excluded from admission.
    pub fn workers_for(
        &self,
        job: u64,
        credit_job: Option<&crate::distributed::cluster::scan_credit::CreditJob>,
        require_direct: bool,
    ) -> Result<Vec<String>, DistributedError> {
        let mut m = self.members.lock();
        let Some(membership) = self.membership else {
            let live: Vec<_> = m
                .opened
                .iter()
                .filter(|addr| {
                    !m.lost.contains(*addr)
                        && (!require_direct || !crate::distributed::transport::is_tunnel_addr(addr))
                })
                .cloned()
                .collect();
            return if live.is_empty() {
                Err(DistributedError::transport(
                    "No eligible worker for the distributed stage",
                ))
            } else {
                Ok(live)
            };
        };
        let candidates = (membership.discover)();
        let capacity = membership.capacity;
        let mut available: Vec<(String, u64)> = Vec::new();
        for (addr, instance, identity) in candidates {
            if available.len() == capacity {
                break;
            }
            if require_direct && crate::distributed::transport::is_tunnel_addr(&addr) {
                continue;
            }
            let replacement = m.instances.get(&addr).is_some_and(|old| *old != instance);
            if !replacement && m.lost.contains(&addr) {
                continue;
            }
            // When the job requires external UDFs, admit any worker whose
            // current instance generation has not yet been verified on this
            // roster (covers a same-address restart before first discovery).
            let unverified_instance =
                !self.required_udfs.is_empty() && !m.instances.contains_key(&addr);
            if replacement || unverified_instance || !m.opened.contains(&addr) {
                let previous = m.instances.get(&addr).copied();
                let open = crate::distributed::cluster::scan_credit::CreditJob::open_message(
                    job,
                    credit_job,
                    &addr,
                    &self.required_udfs,
                )?;
                let reply = parking_lot::MutexGuard::unlocked(&mut m, || send_rpc(&addr, &open));
                match reply {
                    Ok(WireMessage::Ack) => {
                        // Another fragment may have replaced the owner during OpenJob.
                        let current = m.instances.get(&addr).copied();
                        if (current != previous && current != Some(instance))
                            || (current == Some(instance) && m.lost.contains(&addr))
                            || !(membership.discover)()
                                .iter()
                                .any(|(a, id, _)| a == &addr && *id == instance)
                        {
                            if !m.opened.contains(&addr) {
                                m.cleanup_only.insert(addr.clone());
                            }
                            return Err(DistributedError::transport(
                                "Stage worker changed during admission",
                            ));
                        }
                        m.cleanup_only.remove(&addr);
                        if !m.opened.contains(&addr) {
                            m.opened.push(addr.clone());
                        }
                        m.lost.remove(&addr);
                    }
                    Err(e) if e.code == ErrorCode::Transport => continue,
                    Err(e) => return Err((*e).clone()),
                    _ => {
                        return Err(DistributedError::transport(
                            "Unexpected new stage worker response",
                        ));
                    }
                }
            }
            m.affinity
                .insert(addr.clone(), crate::engine::affinity::path_hash(&identity));
            m.instances.insert(addr.clone(), instance);
            available.push((addr, instance));
        }
        // Revalidate every selected worker after any unlocked admission RPCs so a
        // worker marked lost or replaced mid-loop is never returned in a stale roster.
        let available: Vec<String> = available
            .into_iter()
            .filter(|(addr, instance)| {
                m.instances.get(addr) == Some(instance) && !m.lost.contains(addr)
            })
            .map(|(addr, _)| addr)
            .collect();
        if available.is_empty() {
            return Err(DistributedError::transport(
                "No eligible worker for the distributed stage",
            ));
        }
        Ok(available)
    }

    pub fn affinity_ring(&self, addrs: &[String]) -> Arc<[u64]> {
        let members = self.members.lock();
        addrs.iter().map(|addr| members.affinity_id(addr)).collect()
    }

    pub fn check_members(&self) {
        let check = {
            let mut current = self.health_check.lock();
            current.upgrade().unwrap_or_else(|| {
                let check = Arc::new(OnceLock::new());
                *current = Arc::downgrade(&check);
                check
            })
        };
        check.get_or_init(|| {
            let (addresses, instances): (Vec<_>, Vec<_>) = {
                let members = self.members.lock();
                members
                    .opened
                    .iter()
                    .filter(|addr| !members.lost.contains(*addr))
                    .map(|addr| (addr.clone(), members.instances.get(addr).copied()))
                    .unzip()
            };
            for (batch, generations) in addresses.chunks(64).zip(instances.chunks(64)) {
                // Health checks are independent of a job. A failed probe is a membership
                // observation, never an RPC task failure that should cancel a job.
                run_workers(&Mutex::default(), 0, batch, batch.len(), |i, addr| {
                    if probe_worker(addr).is_err() {
                        let mut members = self.members.lock();
                        if members.instances.get(addr).copied() == generations[i] {
                            members.lost.insert(addr.to_owned());
                        }
                    }
                    Ok(())
                })
                .expect("health probes always report their outcome to the roster");
            }
        });
    }

    pub(crate) fn refresh_inputs(
        &self,
        env: &TcpExecEnv<'_>,
        specs: &mut [IncomingExchangeSpec],
    ) -> Result<bool, DistributedError> {
        let mut any_remote_overflow = false;
        for spec in specs {
            if env.stages.exchange_has_remote_overflow(spec.exchange_id) {
                any_remote_overflow = true;
            }
            if env.stages.is_object_store_exchange(spec.exchange_id)
                || !env.stages.exchange_has_local_chunks(spec.exchange_id)
                || spec.pipelined
            {
                continue;
            }
            let mut attempts = std::collections::BTreeMap::<_, BTreeSet<_>>::new();
            for run in &spec.committed {
                attempts.entry(run.attempt).or_default().insert(run.bucket);
            }
            if attempts.is_empty() {
                continue;
            }
            let mut selected = Vec::new();
            let mut updated_tables: Vec<(String, CompactPartitionTable)> = Vec::new();
            for (attempt, buckets) in attempts {
                let entry = self
                    .fragments
                    .lock()
                    .get(&attempt)
                    .cloned()
                    .ok_or_else(|| {
                        DistributedError::data_corruption("Unknown committed fragment lineage")
                    })?;
                let mut source = entry.lock();
                let lost = {
                    let members = self.members.lock();
                    members.lost.contains(&source.holder)
                        || members
                            .instances
                            .get(&source.holder)
                            .is_some_and(|id| *id != source.instance)
                };
                let skew_striped = spec
                    .skew_slices
                    .iter()
                    .any(|slice| buckets.contains(&slice.bucket_id));
                let attempt_replaced = source.replayed
                    || source
                        .output
                        .iter()
                        .filter_map(|s| s.output)
                        .any(|r| buckets.contains(&r.bucket) && r.attempt != attempt)
                    || source
                        .partition_table
                        .as_ref()
                        .is_some_and(|t| t.attempt_id != attempt);
                let producer_all_remote = source
                    .partition_table
                    .as_ref()
                    .is_some_and(|t| !t.has_local_chunks);
                if env.shuffle_spec.is_none()
                    && !producer_all_remote
                    && skew_striped
                    && (lost || attempt_replaced)
                {
                    self.restart_required.store(true, Ordering::Release);
                    return Err(DistributedError::transport(
                        "Lost a committed fragment that requires a fresh execution",
                    ));
                }
                if env.shuffle_spec.is_none() && !producer_all_remote && lost {
                    if !source.permits_local_replay() {
                        self.restart_required.store(true, Ordering::Release);
                        return Err(DistributedError::transport(
                            "Lost a committed fragment that requires a fresh execution",
                        ));
                    }
                    // Acyclic exchange dependencies permit different consumers to share this
                    // repair.
                    let (holder, instance, response) = self.dispatch(
                        env,
                        &source.holder,
                        &source.request,
                        Launch {
                            kind: LaunchKind::Replay,
                            ..Launch::first(source.stage)
                        },
                    )?;
                    let WireMessage::StageResult {
                        bucket_stats,
                        partition_table,
                        ..
                    } = response
                    else {
                        return Err(DistributedError::data_corruption(
                            "Invalid replayed fragment",
                        ));
                    };
                    let bag = |stats: &[BucketStat]| {
                        stats
                            .iter()
                            .map(|s| (s.bucket_id, s.rows, s.digest))
                            .collect::<BTreeSet<_>>()
                    };
                    if bag(&bucket_stats) != bag(&source.output)
                        || bucket_stats
                            .iter()
                            .any(|s| s.output.is_some_and(|r| r.count > 1))
                    {
                        self.restart_required.store(true, Ordering::Release);
                        return Err(DistributedError::new(
                            ErrorCode::CasConflict,
                            format!(
                                "Replayed stage {} fragment {} differs from its committed contents (rows {} -> {}, first differing buckets {:?})",
                                source.stage,
                                attempt,
                                source.output.iter().map(|s| s.rows).sum::<u64>(),
                                bucket_stats.iter().map(|s| s.rows).sum::<u64>(),
                                bag(&source.output)
                                    .symmetric_difference(&bag(&bucket_stats))
                                    .take(2)
                                    .collect::<Vec<_>>()
                            ),
                        ));
                    }
                    // Preflight may refresh this same request again before dispatch.
                    // Its selected runs now refer to the new physical attempt.
                    if let Some(new_attempt) = bucket_stats
                        .iter()
                        .find_map(|stat| stat.output.map(|r| r.attempt))
                        .or_else(|| partition_table.as_ref().map(|t| t.attempt_id))
                    {
                        self.fragments.lock().insert(new_attempt, entry.clone());
                    }
                    source.output = bucket_stats;
                    if let Some(ref table) = partition_table
                        && !table.remote_extents.is_empty()
                    {
                        if let Some(store) = env.shuffle_store {
                            for ext in &table.remote_extents {
                                store.register_attempt(goose_vector::ShuffleSegmentId {
                                    job: env.job_id,
                                    attempt: ext.segment_attempt,
                                    fragment: ext.segment_fragment,
                                });
                            }
                        }
                        env.stages.shuffle_used.store(true, Ordering::Release);
                        any_remote_overflow = true;
                    }
                    source.partition_table = partition_table;
                    source.holder = holder;
                    source.instance = instance;
                    source.replayed = true;
                }
                if let Some(table) = source.partition_table.clone() {
                    if !table.remote_extents.is_empty() {
                        any_remote_overflow = true;
                    }
                    updated_tables.push((source.holder.clone(), table));
                }
                for run in source.output.iter().filter_map(|s| s.output) {
                    if buckets.contains(&run.bucket) {
                        let idx = run.fragment as usize;
                        if idx >= spec.producer_addrs.len() {
                            spec.producer_addrs.resize(idx + 1, String::new());
                        }
                        spec.producer_addrs[idx] = source.holder.clone();
                        selected.push(run);
                    }
                }
            }
            if let Some(dir_bytes) = spec.pull_directory.as_deref()
                && !updated_tables.is_empty()
            {
                let mut dir =
                    ExchangeDirectory::decode_bytes(dir_bytes).map_err(|e| (*e).clone())?;
                let mut changed = false;
                for (holder, table) in updated_tables {
                    let needs_update = dir
                        .entries
                        .iter()
                        .find(|e| e.producer_id == table.producer_id)
                        .is_none_or(|e| {
                            e.attempt_id != table.attempt_id
                                || dir.producer_addrs.get(e.addr_idx as usize) != Some(&holder)
                        });
                    if needs_update {
                        dir.replace_producer(table.producer_id, holder, table);
                        changed = true;
                    }
                }
                if changed {
                    let has_overflow = dir.has_remote_extents();
                    let frozen = dir.freeze();
                    if has_overflow {
                        any_remote_overflow = true;
                        if let Some(ce) = env
                            .stages
                            .completed_exchanges
                            .lock()
                            .get_mut(&spec.exchange_id)
                        {
                            ce.has_remote_overflow = true;
                            ce.pull_directory = Some(frozen.clone());
                        }
                    }
                    spec.pull_directory = Some(frozen.wire_arc());
                }
            }
            selected.sort_by_key(|r| (r.bucket, r.fragment));
            spec.committed = selected;
        }
        Ok(any_remote_overflow)
    }

    /// Sends one attempt of a fragment to `addr` under a new attempt identity.
    fn launch(
        &self,
        env: &TcpExecEnv<'_>,
        addr: &str,
        message: &mut WireMessage,
        launch: Launch<'_>,
    ) -> (u64, Result<WireMessage, DistributedError>) {
        let Launch {
            stage,
            kind,
            pinned,
            entrant,
        } = launch;
        let replay = kind.is_replay();
        let repeat = kind.is_repeat();
        let WireMessage::RunStage {
            outgoing,
            worker_id,
            num_workers,
            split_policy,
            attempt: message_attempt,
            stream_results,
            ..
        } = message
        else {
            return (
                0,
                Err(DistributedError::internal(
                    "Replay requires a fixed logical fragment",
                )),
            );
        };
        let instance = {
            let members = self.members.lock();
            if let Some(policy) = split_policy {
                policy.replay_off_owner = policy
                    .worker_ring
                    .get(*worker_id)
                    .is_some_and(|expected| *expected != members.affinity_id(addr));
            }
            pinned
                .or_else(|| members.instances.get(addr).copied())
                .unwrap_or_default()
        };

        let attempt = crate::distributed::cluster::next_distributed_job_id();
        *message_attempt = Some(attempt);
        let object_write = outgoing
            .as_ref()
            .is_some_and(|out| out.object_store.is_some() || out.overflow_object_store.is_some());
        let overflow_write = outgoing
            .as_ref()
            .is_some_and(|out| out.overflow_object_store.is_some());
        if overflow_write {
            env.stages
                .overflow_dispatched
                .store(true, Ordering::Release);
        }
        if let Some(out) = outgoing {
            if let Some(store) = env.shuffle_store {
                store.register_attempt(goose_vector::ShuffleSegmentId {
                    job: env.job_id,
                    attempt,
                    fragment: *worker_id as u32,
                });
            }
            out.attempt = Some(attempt);
            if replay {
                out.filter_keys.clear();
                out.composite_filter_keys.clear();
            }
            out.local_target_idx = if out.object_store.is_none() {
                out.target_addrs.iter().position(|target| target == addr)
            } else {
                None
            };
        }
        let (shard, width) = (*worker_id, *num_workers);
        let gated = entrant
            .zip(env.output.filter(|_| *stream_results))
            .map(|(entrant, sink)| entrant.gate(sink));
        let gated_env = TcpExecEnv {
            output: gated.as_ref().or(env.output),
            ..*env
        };
        let mut response = {
            let stop = entrant.map(Entrant::stop);
            let _stop = stop.as_ref().map(|flag| InterruptScope::enter(&[flag]));
            if let Some(entrant) = entrant {
                entrant.dispatched(addr);
            }
            self.send_stage(&gated_env, addr, message, Some(attempt), repeat)
        };
        if let Some(entrant) = entrant {
            if response.is_ok() && !entrant.complete() {
                response = Err(superseded());
            }
            if entrant.stopped() {
                if overflow_write {
                    env.stages.shuffle_used.store(true, Ordering::Release);
                }
                cancel_attempt(env, addr, attempt);
            }
        }
        let (committed, scanned_splits, output_chunks) = match &response {
            Ok(WireMessage::StageResult {
                profile,
                bucket_stats,
                ..
            }) => (
                true,
                profile.sum_scan_metric(|m| m.morsels_processed),
                bucket_stats
                    .iter()
                    .filter_map(|s| s.output)
                    .map(|r| r.count)
                    .sum(),
            ),
            _ => (false, 0, 0),
        };
        let failed_at_ms = response.as_mut().err().map(|error| {
            if overflow_write {
                env.stages.shuffle_used.store(true, Ordering::Release);
            }
            let time = GlobalContext::current().now_unix_millis().max(0) as u64;
            if object_write {
                error.message = format!(
                    "{} (attempt {attempt} failed at {time} ms since epoch)",
                    error.message
                );
            }
            time
        });
        goose_vector::ScanByteBudget::current().record_fragment(goose_vector::FragmentAttempt {
            stage,
            shard,
            width,
            attempt,
            worker: addr.to_owned(),
            replay: repeat,
            committed,
            error: response
                .as_ref()
                .err()
                .map(|e| goose_ir::error::truncate_utf8(&e.message, 2048)),
            failed_at_ms,
            scanned_splits,
            output_chunks,
        });
        (instance, response)
    }

    fn dispatch(
        &self,
        env: &TcpExecEnv<'_>,
        preferred: &str,
        template: &WireMessage,
        launch: Launch<'_>,
    ) -> Result<Completion, DistributedError> {
        let Launch { kind, pinned, .. } = launch;
        let replay = kind.is_replay();
        let dynamic_lease = matches!(
            template,
            WireMessage::RunStage {
                split_policy: Some(policy),
                ..
            } if policy.work_lease.as_ref().is_some_and(|l| !l.is_static)
        );
        let live_input = matches!(template, WireMessage::RunStage { incoming_exchanges, .. }
            if incoming_exchanges.iter().any(|input| input.pipelined));
        if replay && live_input {
            return Err(DistributedError::transport(
                "Lost the committed output of a live exchange pair",
            ));
        }
        let object_write = matches!(template, WireMessage::RunStage { outgoing: Some(out), .. }
            if out.object_store.is_some() || out.overflow_object_store.is_some());
        let mut tried = HashSet::new();
        let mut failures = FragmentFailures::default();
        let _query = env.config.query_deadline.enter();
        let mut write_retry_window = None;
        let expired = || QueryDeadline::current().remaining_ms() == Some(0);
        let mut read_views = HashSet::new();
        for number in 1..=MAX_FRAGMENT_ATTEMPTS {
            env.stages.check_aborted()?;
            if launch.entrant.is_some_and(Entrant::stopped) {
                return Err(superseded());
            }
            if number > 1 && expired() {
                break;
            }
            // A prepared stage can only use the generation that owns its live inbox.
            // Rediscovery could reopen the job on a replacement at the same address.
            // Never admit a tunnel-only worker in a multi-worker cluster if this fragment
            // consumes local upstream partitions, is replaying a local fragment, or emits into a
            // direct/hybrid pull-directory exchange (mixing packed object-store fragments with
            // pull-directory fragments in one exchange is invalid; tunnel stages select packed
            // `object_store` uniformly at stage start). A single-worker cluster without remote
            // shuffle runs locally on its sole worker via `fetch_local`.
            let require_direct = !self.is_single_worker()
                && (replay
                    || match template {
                        WireMessage::RunStage {
                            incoming_exchanges,
                            outgoing,
                            ..
                        } => {
                            incoming_exchanges
                                .iter()
                                .any(|s| env.stages.exchange_has_local_chunks(s.exchange_id))
                                || outgoing
                                    .as_ref()
                                    .is_some_and(|out| out.object_store.is_none())
                        }
                        _ => false,
                    });
            let mut workers = if pinned.is_some() {
                vec![preferred.to_owned()]
            } else {
                self.workers_for(env.job_id, env.credit_job, require_direct)
                    .map_err(|e| {
                        if e.code == ErrorCode::Transport {
                            failures.take().unwrap_or(e)
                        } else {
                            e
                        }
                    })?
            };
            workers.sort_by_key(|w| w != preferred);
            let mut message = template.clone();
            let WireMessage::RunStage {
                incoming_exchanges,
                incoming_shuffle,
                deadline,
                ..
            } = &mut message
            else {
                return Err(DistributedError::internal(
                    "Replay requires a fixed logical fragment",
                ));
            };
            if pinned.is_none() {
                let needs_overflow_store = self
                    .refresh_inputs(env, incoming_exchanges)
                    .map_err(|e| failures.write.take().unwrap_or(e))?;
                if needs_overflow_store && incoming_shuffle.is_none() {
                    *incoming_shuffle = env
                        .shuffle_spec
                        .cloned()
                        .or_else(|| env.stages.auto_shuffle_spec.clone());
                }
            }
            if number > 1 {
                if expired() {
                    break;
                }
                *deadline = QueryDeadline::current();
            }
            // A live worker can retry a transient store failure once alternatives run out.
            if object_write && workers.iter().all(|a| tried.contains(a)) {
                tried.clear();
            }
            let Some(addr) = workers.into_iter().find(|a| !tried.contains(a)) else {
                return Err(failures.take().unwrap_or_else(|| {
                    DistributedError::transport("No worker can complete this fragment")
                }));
            };
            let (instance, response) = self.launch(
                env,
                &addr,
                &mut message,
                Launch {
                    kind: if replay {
                        LaunchKind::Replay
                    } else if number > 1 {
                        LaunchKind::Retry
                    } else {
                        LaunchKind::Initial
                    },
                    ..launch
                },
            );
            match response {
                Ok(response) => return Ok((addr, instance, response)),
                Err(e)
                    if e.code == ErrorCode::Cancelled
                        && number > 1
                        && ((object_write && write_retry_window.is_some()) || expired()) =>
                {
                    break;
                }
                Err(e) if e.code == ErrorCode::Transport && !live_input && pinned.is_none() => {
                    if dynamic_lease {
                        self.restart_required.store(true, Ordering::Release);
                        return Err(e);
                    }
                    if matches!(
                        template,
                        WireMessage::RunStage {
                            stream_results: true,
                            ..
                        }
                    ) && env
                        .output_started
                        .load(std::sync::atomic::Ordering::Acquire)
                    {
                        return Err(e);
                    }
                    let reported_write = failures.record(e, object_write);
                    if number == MAX_FRAGMENT_ATTEMPTS {
                        break;
                    }
                    if reported_write {
                        write_retry_window.get_or_insert_with(|| {
                            QueryDeadline::after_ms(Some(FRAGMENT_RETRY_WINDOW.as_millis() as u64))
                                .enter()
                        });
                        tried.insert(addr);
                        continue;
                    }
                    let lost_input = match &message {
                        WireMessage::RunStage {
                            incoming_exchanges, ..
                        } => incoming_exchanges
                            .iter()
                            .flat_map(|s| &s.committed)
                            .map(|r| r.attempt)
                            .collect::<Vec<_>>(),
                        _ => unreachable!(),
                    };
                    self.check_members();
                    let m = self.members.lock();
                    // An upstream holder disappeared. The consumer itself can be retried
                    // after replacing precisely that input in its read view.
                    if m.lost.contains(&addr) || !read_views.insert((addr.clone(), lost_input)) {
                        tried.insert(addr);
                    }
                }
                Err(e) if e.code == ErrorCode::Timeout => return Err(failures.write.unwrap_or(e)),
                Err(e) => return Err(e),
            }
        }
        Err(failures
            .take()
            .expect("only a failed fragment enters recovery"))
    }

    pub(crate) fn run_fragment(
        &self,
        env: &TcpExecEnv<'_>,
        stage: u64,
        preferred: &str,
        request: WireMessage,
        pinned: Option<u64>,
        race: Option<(&Arc<StageRace>, usize)>,
    ) -> Result<(String, WireMessage), DistributedError> {
        let request = Arc::new(request);
        let first = Launch {
            pinned,
            ..Launch::first(stage)
        };
        let (holder, instance, response) = match race {
            Some((race, shard)) => {
                let entrant = race.begin(shard, Arc::clone(&request));
                let result = self.dispatch(
                    env,
                    preferred,
                    &request,
                    Launch {
                        entrant: Some(&entrant),
                        ..first
                    },
                );
                race.finish_primary(shard, result)?
            }
            None => self.dispatch(env, preferred, &request, first)?,
        };
        if let WireMessage::StageResult {
            bucket_stats,
            partition_table,
            ..
        } = &response
            && let Some(attempt) = bucket_stats
                .iter()
                .find_map(|s| s.output.map(|r| r.attempt))
                .or_else(|| partition_table.as_ref().map(|t| t.attempt_id))
        {
            let entry = Fragment {
                stage,
                request,
                holder: holder.clone(),
                instance,
                // Replay uses the bucket manifest and its digest. The consumer
                // plan already owns the admitted membership from the first run.
                output: bucket_stats
                    .iter()
                    .map(|s| BucketStat {
                        key_ranges: Vec::new(),
                        composite_key_blooms: Vec::new(),
                        sort_samples: Vec::new(),
                        ..*s
                    })
                    .collect(),
                partition_table: partition_table.clone(),
                replayed: false,
            };
            self.fragments
                .lock()
                .insert(attempt, Arc::new(Mutex::new(entry)));
        }
        Ok((holder, response))
    }

    /// Runs backups of the stage's stragglers on `addr`, the worker that completed fragment
    /// `shard`, until the stage can start no more.
    pub(crate) fn host_backups(
        &self,
        env: &TcpExecEnv<'_>,
        stage: u64,
        race: &Arc<StageRace>,
        shard: usize,
        addr: &str,
    ) {
        while !self.members.lock().lost.contains(addr)
            && !env.stages.cancelled.load(Ordering::Acquire)
            && let Some(task) = race.next_backup(shard)
        {
            let mut message = (*task.request).clone();
            let refreshed = env
                .stages
                .check_aborted()
                .and_then(|()| match &mut message {
                    WireMessage::RunStage {
                        incoming_exchanges,
                        incoming_shuffle,
                        ..
                    } => {
                        let needs_overflow = self.refresh_inputs(env, incoming_exchanges)?;
                        if needs_overflow && incoming_shuffle.is_none() {
                            *incoming_shuffle = env
                                .shuffle_spec
                                .cloned()
                                .or_else(|| env.stages.auto_shuffle_spec.clone());
                        }
                        Ok(())
                    }
                    _ => Ok(()),
                });
            let result = refreshed.and_then(|()| {
                let context = crate::ExecGlobalContext::current();
                let count = |record: fn(&mut SpeculationCounters)| {
                    record(&mut env.stages.speculation.lock());
                    context.record_speculation(record);
                };
                count(|c| c.speculative_tasks_launched += 1);
                let (instance, response) = self.launch(
                    env,
                    addr,
                    &mut message,
                    Launch {
                        kind: LaunchKind::Retry,
                        entrant: Some(&task.entrant),
                        ..Launch::first(stage)
                    },
                );
                let response = response?;
                count(|c| c.speculative_tasks_won += 1);
                Ok((addr.to_owned(), instance, response))
            });
            task.finish(result);
        }
    }
}
