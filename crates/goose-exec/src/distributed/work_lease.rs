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

//! Guided Self-Scheduling (GSS) dynamic work lease and terminal result paging.
//!
//! Eliminates distributed scan and skewed-shuffle straggler tails without turning the
//! coordinator into a per-split RPC bottleneck:
//! - **Small stages (`<= 100` units or single worker)**: all units are assigned statically in the
//!   initial stage launch with **0 Lease RPCs**.
//! - **Large stages**: the initial grant is piggybacked in stage launch (0 initial RTT), subsequent
//!   grants follow Guided Self-Scheduling (`remaining / (2W)` coarse batches early, decaying
//!   smoothly to `1..=4` units at the last 20% tail, staying `< 1,000` total RPCs even at `100,000`
//!   RowGroups).
//! - **Cache-affinity-first + heaviest-peer tail stealing**: workers pop sequentially from the
//!   front of their home-affinity queue first; once dry, they steal from the back of the peer
//!   holding the largest remaining queue so peers preserve sequential locality.
//! - **30% async prefetch**: [`DynamicWorkLeaseClient`] prefetches the next lease over
//!   `RpcLane::Control` when local units drop to `<= 30%` of the previous grant, hiding RTT.
//! - **Terminal `ShufflePartition` paging**: [`ResultPartitionPager`] streams large `SELECT`
//!   outputs directly from worker `ShufflePartitionStore`s under a bounded memory ceiling so the
//!   coordinator never buffers the full result set.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;
use std::time::Duration;

use goose_ir::ErrorCode;
use goose_vector::QueryDeadline;
use goose_vector::RowVector;
use parking_lot::Condvar;
use parking_lot::Mutex;
use parking_lot::RwLock;

use super::DistributedError;
use super::partition_store::ExchangeDirectory;
use super::partition_store::ShufflePartitionStore;
use super::protocol::WireMessage;
use super::pull_stream::PullShuffleConfig;
use super::pull_stream::PullShuffleStats;
use super::pull_stream::PullShuffleStream;
use super::pull_stream::ShuffleChunkFetcher;
use super::stage_sessions::StageSessions;
use super::transport::RpcAuthScope;
use super::transport::RpcAuthToken;
use super::transport::send_control_rpc;
use super::transport::start_listener_with_auth;
use crate::engine::ExchangeBatchStream;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;

/// Maximum split/slice count assigned statically in the initial stage launch (0 Lease RPCs).
pub const STATIC_LEASE_THRESHOLD: usize = 100;

/// Configuration for Guided Self-Scheduling dynamic work leasing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LeaseConfig {
    /// Stages with at most this many units assign all work statically (0 extra Lease RPCs).
    pub static_threshold: usize,
    /// Minimum batch size before entering the final 20% tail decay region.
    pub min_early_batch: usize,
    /// Numerator / denominator of local queue threshold triggering async prefetch (default 3/10 =
    /// 30%).
    pub prefetch_ratio_num: usize,
    pub prefetch_ratio_den: usize,
}

impl Default for LeaseConfig {
    fn default() -> Self {
        Self {
            static_threshold: STATIC_LEASE_THRESHOLD,
            min_early_batch: 4,
            prefetch_ratio_num: 3,
            prefetch_ratio_den: 10,
        }
    }
}

impl LeaseConfig {
    /// Computes the Guided Self-Scheduling batch size for `remaining` unassigned units out of
    /// `total` across `num_workers` workers.
    ///
    /// - Early/middle (`remaining > total / 5`): coarse `ceil(remaining / (2 * W))` (at least
    ///   `min_early_batch`).
    /// - Final 20% tail (`remaining <= total / 5`): tightens to `ceil(remaining / (3 * W))` for `W
    ///   <= 16` (or `ceil(remaining / (2 * W))` for `W > 16`) so `100,000` units across up to 64
    ///   workers stays strictly `< 1,000` dynamic RPCs while decaying down to `1..=4` units at the
    ///   tail.
    pub fn batch_size(&self, remaining: usize, total: usize, num_workers: usize) -> usize {
        if remaining == 0 {
            return 0;
        }
        let w = num_workers.max(1);
        if w == 1 {
            return remaining;
        }
        let tail_cutoff = total / 5;
        if remaining > tail_cutoff {
            remaining
                .div_ceil(w.saturating_mul(2))
                .max(self.min_early_batch.max(1))
                .min(remaining)
        } else {
            let factor = if w <= 16 { 3 } else { 2 };
            remaining
                .div_ceil(w.saturating_mul(factor))
                .clamp(1, remaining)
        }
    }

    /// Local queue remaining-unit threshold that triggers an asynchronous 30% prefetch.
    pub fn prefetch_trigger(&self, last_grant_len: usize) -> usize {
        if last_grant_len <= 1 || self.prefetch_ratio_den == 0 {
            return 0;
        }
        last_grant_len
            .saturating_mul(self.prefetch_ratio_num)
            .div_ceil(self.prefetch_ratio_den)
            .min(last_grant_len.saturating_sub(1))
    }
}

/// One lease grant returned by [`WorkLeaseQueue`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseGrant<T> {
    pub units: Vec<T>,
    pub exhausted: bool,
}

/// Diagnostic counters for one [`WorkLeaseQueue`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct WorkLeaseStats {
    pub total_units: usize,
    pub remaining_units: usize,
    pub initial_static: bool,
    pub total_grants: u64,
    pub dynamic_rpcs: u64,
    pub local_affinity_units: u64,
    pub stolen_units: u64,
}

struct QueueInner<T> {
    per_worker: Vec<VecDeque<T>>,
    remaining: usize,
    initial_static: bool,
    total_grants: u64,
    dynamic_rpcs: u64,
    local_affinity_units: u64,
    stolen_units: u64,
}

/// Coordinator-side Guided Self-Scheduling work queue with cache-affinity preference and
/// heaviest-peer tail work stealing.
pub struct WorkLeaseQueue<T> {
    total_units: usize,
    num_workers: usize,
    config: LeaseConfig,
    inner: Mutex<QueueInner<T>>,
}

impl<T> WorkLeaseQueue<T> {
    /// Creates a lease queue from `(home_worker_idx, unit)` pairs.
    pub fn new(
        units: impl IntoIterator<Item = (usize, T)>,
        num_workers: usize,
        config: LeaseConfig,
    ) -> Arc<Self> {
        let w = num_workers.max(1);
        let mut per_worker: Vec<VecDeque<T>> = (0..w).map(|_| VecDeque::new()).collect();
        let mut total_units = 0usize;
        for (home, unit) in units {
            per_worker[home % w].push_back(unit);
            total_units += 1;
        }
        Arc::new(Self {
            total_units,
            num_workers: w,
            config,
            inner: Mutex::new(QueueInner {
                per_worker,
                remaining: total_units,
                initial_static: false,
                total_grants: 0,
                dynamic_rpcs: 0,
                local_affinity_units: 0,
                stolen_units: 0,
            }),
        })
    }

    /// Returns whether this stage qualifies for 0-RPC static initial assignment.
    pub fn should_assign_statically(&self) -> bool {
        self.total_units <= self.config.static_threshold || self.num_workers <= 1
    }

    /// Produces the per-worker initial work batches piggybacked in `LaunchStage`/`RunStage`.
    ///
    /// Returns `(per_worker_grants, is_static)`. When `is_static` is `true`, every unit has been
    /// assigned up front and workers issue **0** dynamic Lease RPCs.
    pub fn take_initial_assignments(&self) -> (Vec<Vec<T>>, bool) {
        let mut guard = self.inner.lock();
        let inner = &mut *guard;
        if self.should_assign_statically() {
            inner.initial_static = true;
            let mut grants = Vec::with_capacity(self.num_workers);
            for queue in &mut inner.per_worker {
                let count = queue.len();
                inner.local_affinity_units += count as u64;
                if count > 0 {
                    inner.total_grants += 1;
                }
                grants.push(queue.drain(..).collect());
            }
            inner.remaining = 0;
            return (grants, true);
        }

        let mut grants = Vec::with_capacity(self.num_workers);
        for wid in 0..self.num_workers {
            let grant = self.pop_batch_locked(inner, wid, false);
            grants.push(grant.units);
        }
        (grants, false)
    }

    /// Grants the next Guided Self-Scheduling batch to `worker_id` (dynamic RPC path).
    pub fn lease_for_worker(&self, worker_id: usize) -> LeaseGrant<T> {
        let mut inner = self.inner.lock();
        self.pop_batch_locked(&mut inner, worker_id % self.num_workers, true)
    }

    fn pop_batch_locked(
        &self,
        inner: &mut QueueInner<T>,
        worker_id: usize,
        is_dynamic_rpc: bool,
    ) -> LeaseGrant<T> {
        if is_dynamic_rpc {
            inner.dynamic_rpcs += 1;
        }
        if inner.remaining == 0 {
            return LeaseGrant {
                units: Vec::new(),
                exhausted: true,
            };
        }
        let target = self
            .config
            .batch_size(inner.remaining, self.total_units, self.num_workers);
        let mut units = Vec::with_capacity(target);

        // 1. Pop sequentially from the worker's own home-affinity queue first.
        let own = &mut inner.per_worker[worker_id];
        let local_take = target.min(own.len());
        for _ in 0..local_take {
            units.push(own.pop_front().expect("checked len"));
        }
        inner.local_affinity_units += local_take as u64;

        // 2. If home queue ran dry, steal from the tail of the heaviest remaining peer.
        while units.len() < target {
            let Some((victim, _)) = inner
                .per_worker
                .iter()
                .enumerate()
                .filter(|&(_, q)| !q.is_empty())
                .max_by_key(|&(idx, q)| {
                    // Deterministic tie-break rotated away from requester to avoid hot-spotting
                    // peer 0.
                    let dist = (idx + self.num_workers - worker_id) % self.num_workers;
                    (q.len(), dist)
                })
            else {
                break;
            };
            if let Some(stolen) = inner.per_worker[victim].pop_back() {
                units.push(stolen);
                inner.stolen_units += 1;
            }
        }

        inner.remaining = inner.remaining.saturating_sub(units.len());
        if !units.is_empty() {
            inner.total_grants += 1;
        }
        LeaseGrant {
            units,
            exhausted: inner.remaining == 0,
        }
    }

    /// Returns a point-in-time snapshot of lease statistics.
    pub fn stats(&self) -> WorkLeaseStats {
        let inner = self.inner.lock();
        WorkLeaseStats {
            total_units: self.total_units,
            remaining_units: inner.remaining,
            initial_static: inner.initial_static,
            total_grants: inner.total_grants,
            dynamic_rpcs: inner.dynamic_rpcs,
            local_affinity_units: inner.local_affinity_units,
            stolen_units: inner.stolen_units,
        }
    }
}

type StageLeaseMap = HashMap<(u64, u64), Arc<WorkLeaseQueue<u32>>>;

/// Registry mapping active `(job_id, stage_id)` pairs to coordinator [`WorkLeaseQueue<u32>`]s.
#[derive(Default)]
pub struct WorkLeaseRegistry {
    queues: RwLock<StageLeaseMap>,
}

/// RAII guard unregistering a `(job_id, stage_id)` lease queue on drop.
pub struct WorkLeaseGuard {
    registry: Arc<WorkLeaseRegistry>,
    key: (u64, u64),
}

impl Drop for WorkLeaseGuard {
    fn drop(&mut self) {
        self.registry.queues.write().remove(&self.key);
    }
}

impl WorkLeaseRegistry {
    /// Creates an empty lease registry.
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Registers `queue` for `(job_id, stage_id)` and returns an RAII cleanup guard.
    pub fn register(
        self: &Arc<Self>,
        job_id: u64,
        stage_id: u64,
        queue: Arc<WorkLeaseQueue<u32>>,
    ) -> WorkLeaseGuard {
        self.queues.write().insert((job_id, stage_id), queue);
        WorkLeaseGuard {
            registry: Arc::clone(self),
            key: (job_id, stage_id),
        }
    }

    /// Handles one `WireMessage::LeaseWork` request on `RpcLane::Control`.
    pub fn handle_message(&self, msg: WireMessage) -> WireMessage {
        let WireMessage::LeaseWork {
            job_id,
            stage_id,
            worker_id,
        } = msg
        else {
            return WireMessage::error(ErrorCode::Internal, "Expected LeaseWork request");
        };
        let Some(queue) = self.queues.read().get(&(job_id, stage_id)).cloned() else {
            return WireMessage::WorkLeaseReply {
                unit_ids: Vec::new(),
                exhausted: true,
            };
        };
        let grant = queue.lease_for_worker(worker_id as usize);
        WireMessage::WorkLeaseReply {
            unit_ids: grant.units,
            exhausted: grant.exhausted,
        }
    }
}

/// Lightweight coordinator callback server serving `WireMessage::LeaseWork` on `RpcLane::Control`.
pub struct WorkLeaseServer {
    addr: String,
    registry: Arc<WorkLeaseRegistry>,
    shutdown: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl WorkLeaseServer {
    /// Starts a control-lane work-lease callback listener bound to `bind_addr`.
    pub fn start(
        bind_addr: &str,
        auth: Option<RpcAuthToken>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_inner(bind_addr, None, auth)
    }

    /// Starts a control-lane work-lease callback listener bound to `bind_addr` and advertising
    /// `advertise_host` to remote workers.
    pub fn start_advertised(
        bind_addr: &str,
        advertise_host: &str,
        auth: Option<RpcAuthToken>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_inner(bind_addr, Some(advertise_host), auth)
    }

    fn start_inner(
        bind_addr: &str,
        advertise_host: Option<&str>,
        auth: Option<RpcAuthToken>,
    ) -> exn::Result<Self, DistributedError> {
        let listener = TcpListener::bind(bind_addr).map_err(|e| {
            DistributedError::transport(format!(
                "Failed to bind work lease listener on {bind_addr}: {e}"
            ))
        })?;
        let local = listener.local_addr().map_err(|e| {
            DistributedError::transport(format!("Failed to inspect work lease address: {e}"))
        })?;
        let addr = match advertise_host {
            Some(host) => match host.trim_matches(['[', ']']).parse::<std::net::IpAddr>() {
                Ok(ip) => std::net::SocketAddr::new(ip, local.port()).to_string(),
                Err(_) => format!("{host}:{}", local.port()),
            },
            None => local.to_string(),
        };
        let registry = WorkLeaseRegistry::new();
        let reg_ref = Arc::clone(&registry);
        let shutdown = Arc::new(AtomicBool::new(false));
        let handle =
            start_listener_with_auth(listener, Arc::clone(&shutdown), true, auth, move |msg| {
                reg_ref.handle_message(msg)
            })
            .map_err(|e| {
                DistributedError::transport(format!("Failed to start work lease listener: {e}"))
            })?;
        Ok(Self {
            addr,
            registry,
            shutdown,
            handle: Some(handle),
        })
    }

    /// Address workers connect to on `RpcLane::Control` for dynamic `LeaseWork` calls.
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Returns the shared [`WorkLeaseRegistry`].
    pub fn registry(&self) -> &Arc<WorkLeaseRegistry> {
        &self.registry
    }
}

impl Drop for WorkLeaseServer {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            h.thread().unpark();
            let _ = h.join();
        }
    }
}

/// Backend used by [`DynamicWorkLeaseClient`] to request additional work grants.
pub trait WorkLeaseFetcher<T>: Send + Sync {
    /// Requests the next work batch for `worker_id`.
    fn fetch_lease(&self, worker_id: u32) -> exn::Result<LeaseGrant<T>, ExecError>;
}

/// Production `RpcLane::Control` fetcher sending `WireMessage::LeaseWork` to a [`WorkLeaseServer`].
pub struct ControlLaneWorkLeaseFetcher {
    addr: String,
    job_id: u64,
    stage_id: u64,
    auth: Option<RpcAuthToken>,
}

impl ControlLaneWorkLeaseFetcher {
    /// Creates a control-lane work-lease client targeting `addr`.
    pub fn new(
        addr: impl Into<String>,
        job_id: u64,
        stage_id: u64,
        auth: Option<RpcAuthToken>,
    ) -> Arc<Self> {
        Arc::new(Self {
            addr: addr.into(),
            job_id,
            stage_id,
            auth,
        })
    }
}

impl WorkLeaseFetcher<u32> for ControlLaneWorkLeaseFetcher {
    fn fetch_lease(&self, worker_id: u32) -> exn::Result<LeaseGrant<u32>, ExecError> {
        let _auth = RpcAuthScope::enter(self.auth.as_ref());
        let msg = WireMessage::LeaseWork {
            job_id: self.job_id,
            stage_id: self.stage_id,
            worker_id,
        };
        let reply = send_control_rpc(&self.addr, &msg).map_err(ExecError::from_distributed)?;
        match reply {
            WireMessage::WorkLeaseReply {
                unit_ids,
                exhausted,
            } => Ok(LeaseGrant {
                units: unit_ids,
                exhausted,
            }),
            other => Err(ExecError::internal(format!(
                "Coordinator {}: unexpected work lease reply {other:?}",
                self.addr
            ))
            .into()),
        }
    }
}

/// Diagnostic stats recorded by [`DynamicWorkLeaseClient`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DynamicLeaseClientStats {
    pub units_consumed: u64,
    pub lease_rpcs: u64,
    pub async_prefetches: u64,
    pub empty_wait_stalls: u64,
}

struct ClientState<T> {
    local: VecDeque<T>,
    last_grant_len: usize,
    exhausted: bool,
    prefetch_in_flight: bool,
    fatal_error: Option<ExecError>,
}

struct ClientInner<T> {
    worker_id: u32,
    config: LeaseConfig,
    fetcher: Arc<dyn WorkLeaseFetcher<T>>,
    cancelled: Arc<AtomicBool>,
    stopped: AtomicBool,
    units_consumed: AtomicU64,
    lease_rpcs: AtomicU64,
    async_prefetches: AtomicU64,
    empty_wait_stalls: AtomicU64,
    state: Mutex<ClientState<T>>,
    cv: Condvar,
}

impl<T: Send + 'static> ClientInner<T> {
    fn check_cancelled(&self) -> exn::Result<(), ExecError> {
        if self.cancelled.load(Ordering::Acquire) || self.stopped.load(Ordering::Acquire) {
            exn::bail!(ExecError::cancelled("Dynamic work lease cancelled"));
        }
        if QueryDeadline::current().remaining_ms() == Some(0) {
            exn::bail!(ExecError::cancelled("Query deadline expired"));
        }
        Ok(())
    }

    fn run_fetch(&self) {
        if self.cancelled.load(Ordering::Acquire) || self.stopped.load(Ordering::Acquire) {
            let mut st = self.state.lock();
            st.prefetch_in_flight = false;
            self.cv.notify_all();
            return;
        }
        self.lease_rpcs.fetch_add(1, Ordering::Relaxed);
        let res = self.fetcher.fetch_lease(self.worker_id);
        let mut st = self.state.lock();
        st.prefetch_in_flight = false;
        match res {
            Ok(grant) => {
                if !grant.units.is_empty() {
                    st.last_grant_len = grant.units.len();
                    st.local.extend(grant.units);
                }
                if grant.exhausted {
                    st.exhausted = true;
                }
            }
            Err(err) => {
                st.fatal_error.get_or_insert_with(|| (*err).clone());
            }
        }
        self.cv.notify_all();
    }
}

/// Worker-side dynamic work lease consumer with automatic 30% asynchronous prefetch.
pub struct DynamicWorkLeaseClient<T: Send + 'static> {
    inner: Arc<ClientInner<T>>,
    prefetcher: Option<Arc<StageSessions<()>>>,
}

impl<T: Send + 'static> DynamicWorkLeaseClient<T> {
    /// Creates a new lease client seeded with `initial_grant`.
    ///
    /// When `is_static` is `true`, no background prefetcher is allocated and `0` RPCs are ever
    /// issued.
    pub fn new(
        worker_id: u32,
        initial_grant: Vec<T>,
        is_static: bool,
        config: LeaseConfig,
        fetcher: Arc<dyn WorkLeaseFetcher<T>>,
        cancelled: Arc<AtomicBool>,
    ) -> Self {
        let initial_len = initial_grant.len();
        let inner = Arc::new(ClientInner {
            worker_id,
            config,
            fetcher,
            cancelled,
            stopped: AtomicBool::new(false),
            units_consumed: AtomicU64::new(0),
            lease_rpcs: AtomicU64::new(0),
            async_prefetches: AtomicU64::new(0),
            empty_wait_stalls: AtomicU64::new(0),
            state: Mutex::new(ClientState {
                local: VecDeque::from(initial_grant),
                last_grant_len: initial_len,
                exhausted: is_static,
                prefetch_in_flight: false,
                fatal_error: None,
            }),
            cv: Condvar::new(),
        });
        let prefetcher = (!is_static).then(|| {
            let inner_ref = Arc::clone(&inner);
            StageSessions::new(2, 1, move |()| {
                inner_ref.run_fetch();
            })
        });
        let client = Self { inner, prefetcher };
        client.maybe_trigger_prefetch();
        client
    }

    /// Pops up to `max_units` currently available units (blocking once if local queue is empty
    /// and more units may remain), triggering 30% async prefetch automatically.
    pub fn next_batch(&self, max_units: usize) -> exn::Result<Vec<T>, ExecError> {
        if max_units == 0 {
            return Ok(Vec::new());
        }
        let Some(first) = self.next_unit()? else {
            return Ok(Vec::new());
        };
        let mut out = Vec::with_capacity(max_units.min(64));
        out.push(first);
        if max_units == 1 {
            return Ok(out);
        }
        let should_prefetch = {
            let mut st = self.inner.state.lock();
            while out.len() < max_units {
                let Some(unit) = st.local.pop_front() else {
                    break;
                };
                out.push(unit);
            }
            let extra = (out.len() - 1) as u64;
            if extra > 0 {
                self.inner
                    .units_consumed
                    .fetch_add(extra, Ordering::Relaxed);
            }
            let trigger = self.inner.config.prefetch_trigger(st.last_grant_len);
            let prefetch = !st.exhausted
                && !st.prefetch_in_flight
                && st.local.len() <= trigger
                && self.prefetcher.is_some();
            if prefetch {
                st.prefetch_in_flight = true;
            }
            prefetch
        };
        if should_prefetch {
            self.submit_prefetch();
        }
        Ok(out)
    }

    /// Pops the next work unit, asynchronously prefetching the next lease at `<= 30%` remaining.
    pub fn next_unit(&self) -> exn::Result<Option<T>, ExecError> {
        loop {
            self.inner.check_cancelled()?;
            let mut need_sync_fetch = false;
            {
                let mut st = self.inner.state.lock();
                if let Some(unit) = st.local.pop_front() {
                    let trigger = self.inner.config.prefetch_trigger(st.last_grant_len);
                    let should_prefetch = !st.exhausted
                        && !st.prefetch_in_flight
                        && st.local.len() <= trigger
                        && self.prefetcher.is_some();
                    if should_prefetch {
                        st.prefetch_in_flight = true;
                        drop(st);
                        self.submit_prefetch();
                    }
                    self.inner.units_consumed.fetch_add(1, Ordering::Relaxed);
                    return Ok(Some(unit));
                }
                if let Some(err) = st.fatal_error.clone() {
                    return Err(exn::Exn::new(err));
                }
                if st.exhausted && !st.prefetch_in_flight {
                    return Ok(None);
                }
                if !st.prefetch_in_flight {
                    st.prefetch_in_flight = true;
                    need_sync_fetch = true;
                }
            }

            if need_sync_fetch {
                self.inner.empty_wait_stalls.fetch_add(1, Ordering::Relaxed);
                self.inner.run_fetch();
                continue;
            }

            self.inner.empty_wait_stalls.fetch_add(1, Ordering::Relaxed);
            let wait = QueryDeadline::current().cap(Duration::from_millis(20));
            if wait.is_zero() {
                exn::bail!(ExecError::cancelled("Query deadline expired"));
            }
            let mut st = self.inner.state.lock();
            if st.local.is_empty() && st.fatal_error.is_none() && st.prefetch_in_flight {
                self.inner.cv.wait_for(&mut st, wait);
            }
        }
    }

    fn maybe_trigger_prefetch(&self) {
        let Some(_) = &self.prefetcher else {
            return;
        };
        let mut st = self.inner.state.lock();
        let trigger = self.inner.config.prefetch_trigger(st.last_grant_len);
        if !st.exhausted && !st.prefetch_in_flight && st.local.len() <= trigger {
            st.prefetch_in_flight = true;
            drop(st);
            self.submit_prefetch();
        }
    }

    fn submit_prefetch(&self) {
        let Some(pool) = &self.prefetcher else {
            return;
        };
        self.inner.async_prefetches.fetch_add(1, Ordering::Relaxed);
        if pool.push(()).is_err() {
            let mut st = self.inner.state.lock();
            st.prefetch_in_flight = false;
            self.inner.cv.notify_all();
        }
    }

    /// Returns a snapshot of client consumption, RPC, prefetch, and stall counters.
    pub fn stats(&self) -> DynamicLeaseClientStats {
        DynamicLeaseClientStats {
            units_consumed: self.inner.units_consumed.load(Ordering::Relaxed),
            lease_rpcs: self.inner.lease_rpcs.load(Ordering::Relaxed),
            async_prefetches: self.inner.async_prefetches.load(Ordering::Relaxed),
            empty_wait_stalls: self.inner.empty_wait_stalls.load(Ordering::Relaxed),
        }
    }
}

impl<T: Send + 'static> Drop for DynamicWorkLeaseClient<T> {
    fn drop(&mut self) {
        self.inner.stopped.store(true, Ordering::Release);
        self.inner.cv.notify_all();
        if let Some(pool) = &self.prefetcher {
            pool.close();
        }
    }
}

/// Paged terminal result puller for large `SELECT` outputs stored in worker
/// [`ShufflePartitionStore`]s.
///
/// Streams pages of up to `max_rows` rows on demand while strictly bounding buffered bytes via
/// [`PullShuffleConfig::max_inflight_fetch_bytes`], ensuring the coordinator never materializes
/// or proxies the entire query result set in memory.
pub struct ResultPartitionPager {
    streams: Mutex<std::collections::VecDeque<PullShuffleStream>>,
    completed_stats: Mutex<PullShuffleStats>,
    carry: Mutex<Option<RowVector>>,
    cancelled: Arc<AtomicBool>,
    deadline: QueryDeadline,
}

impl ResultPartitionPager {
    /// Opens a paged reader across all terminal partitions listed in `directory`.
    pub fn open(
        job_id: u64,
        directory: &ExchangeDirectory,
        pool: Arc<MemoryPool>,
        fetcher: Arc<dyn ShuffleChunkFetcher>,
        local: Option<(String, Arc<ShufflePartitionStore>)>,
        cancelled: Arc<AtomicBool>,
        config: PullShuffleConfig,
    ) -> Self {
        let all_parts: Vec<u16> = (0..directory.num_partitions).collect();
        let slices = directory.plan_worker_slices(&all_parts, 0, false);
        let stream = PullShuffleStream::new(
            job_id,
            slices,
            pool,
            fetcher,
            local,
            cancelled.clone(),
            config,
        );
        let mut streams = std::collections::VecDeque::with_capacity(1);
        streams.push_back(stream);
        Self {
            streams: Mutex::new(streams),
            completed_stats: Mutex::new(PullShuffleStats::default()),
            carry: Mutex::new(None),
            cancelled,
            deadline: QueryDeadline::current(),
        }
    }

    /// Opens a paged reader that drains `directory` one producer slice at a time in strict
    /// producer order (`0..W`), preserving global ordering across range-sorted worker outputs.
    pub fn open_ordered(
        job_id: u64,
        directory: &ExchangeDirectory,
        pool: Arc<MemoryPool>,
        fetcher: Arc<dyn ShuffleChunkFetcher>,
        local: Option<(String, Arc<ShufflePartitionStore>)>,
        cancelled: Arc<AtomicBool>,
        config: PullShuffleConfig,
    ) -> Self {
        let all_parts: Vec<u16> = (0..directory.num_partitions).collect();
        let mut slices = directory.plan_worker_slices(&all_parts, 0, false);
        slices.sort_by_key(|s| (s.producer_id, s.partition_id));
        let mut streams = std::collections::VecDeque::with_capacity(slices.len());
        for slice in slices {
            streams.push_back(PullShuffleStream::new(
                job_id,
                vec![slice],
                Arc::clone(&pool),
                Arc::clone(&fetcher),
                local.clone(),
                Arc::clone(&cancelled),
                config,
            ));
        }
        Self {
            streams: Mutex::new(streams),
            completed_stats: Mutex::new(PullShuffleStats::default()),
            carry: Mutex::new(None),
            cancelled,
            deadline: QueryDeadline::current(),
        }
    }

    fn next_stream_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
        loop {
            let next = {
                let mut streams = self.streams.lock();
                let Some(front) = streams.front() else {
                    return Ok(None);
                };
                match front.next_batch()? {
                    Some(batch) => return Ok(Some(batch)),
                    None => {
                        let done = streams.pop_front().expect("front exists");
                        let st = done.stats();
                        let mut acc = self.completed_stats.lock();
                        acc.remote_fetches = acc.remote_fetches.saturating_add(st.remote_fetches);
                        acc.local_fetches = acc.local_fetches.saturating_add(st.local_fetches);
                        acc.wire_bytes_fetched =
                            acc.wire_bytes_fetched.saturating_add(st.wire_bytes_fetched);
                        acc.local_zero_copy_batches = acc
                            .local_zero_copy_batches
                            .saturating_add(st.local_zero_copy_batches);
                        acc.pending_polls = acc.pending_polls.saturating_add(st.pending_polls);
                        acc.peak_inflight_bytes =
                            acc.peak_inflight_bytes.max(st.peak_inflight_bytes);
                        None
                    }
                }
            };
            if next.is_some() {
                return Ok(next);
            }
        }
    }

    /// Reads the next page containing at most `max_rows` rows (`Ok(Vec::new())` at EOF).
    pub fn next_page(&self, max_rows: usize) -> exn::Result<Vec<RowVector>, ExecError> {
        let _deadline = self.deadline.enter();
        let check = || -> exn::Result<(), ExecError> {
            if self.cancelled.load(Ordering::Acquire)
                || QueryDeadline::current().remaining_ms() == Some(0)
            {
                exn::bail!(ExecError::cancelled("Result paging cancelled"));
            }
            Ok(())
        };
        check()?;
        if max_rows == 0 {
            return Ok(Vec::new());
        }
        let mut carry = self.carry.lock();
        let mut out = Vec::new();
        let mut remaining = max_rows;
        while remaining > 0 {
            check()?;
            let batch = if let Some(pending) = carry.take() {
                pending
            } else {
                let Some(next) = self.next_stream_batch()? else {
                    break;
                };
                next
            };
            let active = batch.active_rows();
            if active == 0 {
                continue;
            }
            if active <= remaining {
                remaining -= active;
                out.push(batch);
            } else {
                let compact = batch.into_compact();
                let head = compact.slice(0, remaining);
                let tail = compact.slice(remaining, compact.num_rows - remaining);
                *carry = Some(tail);
                out.push(head);
                break;
            }
        }
        check()?;
        Ok(out)
    }

    /// Returns underlying pull-shuffle diagnostics (including peak in-flight bytes).
    pub fn stats(&self) -> PullShuffleStats {
        let mut acc = *self.completed_stats.lock();
        let streams = self.streams.lock();
        for s in streams.iter() {
            let st = s.stats();
            acc.remote_fetches = acc.remote_fetches.saturating_add(st.remote_fetches);
            acc.local_fetches = acc.local_fetches.saturating_add(st.local_fetches);
            acc.wire_bytes_fetched = acc.wire_bytes_fetched.saturating_add(st.wire_bytes_fetched);
            acc.local_zero_copy_batches = acc
                .local_zero_copy_batches
                .saturating_add(st.local_zero_copy_batches);
            acc.pending_polls = acc.pending_polls.saturating_add(st.pending_polls);
            acc.peak_inflight_bytes = acc.peak_inflight_bytes.max(st.peak_inflight_bytes);
        }
        acc
    }
}
