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

mod dispatch;
mod stage_exec;
mod tunnel_dispatch;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_exec::config::ExecutionConfig;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::planner::PhysicalPlan;
use goose_exec::pool::MorselThreadPool;
use goose_vector::IoError;
use goose_vector::WorkerStorageProvider;
use parking_lot::Mutex;

pub use self::dispatch::handle_stage_request;
pub use self::dispatch::handle_worker_request;
pub(crate) use self::dispatch::transfer_scopes;
pub use self::tunnel_dispatch::FragmentObserver;
pub use self::tunnel_dispatch::WorkerTunnelDispatcher;
use crate::DistributedError;
use crate::job_registry::WorkerJobRegistry;
use crate::partition_store::ShufflePartitionStore;
use crate::protocol::IncomingExchangeSpec;
use crate::protocol::ScanCreditEndpoint;
use crate::protocol::WireMessage;
use crate::result_stream::ResultChannel;
use crate::slots::WorkerSlots;
use crate::slots::worker_capacity_for_host;
use crate::transport::ListenerThread;
use crate::transport::RpcAuthToken;
use crate::transport::TunnelSender;
use crate::transport::data_server::DataFetchServer;
use crate::transport::send_scan_charge_with_auth;
use crate::transport::start_stage_listener_with_data_for_host;
use crate::transport::tunnel::PendingCall;

/// Multi-threaded Worker node executing physical stages over direct TCP and/or an outbound
/// coordinator control tunnel.
pub struct WorkerNode {
    addr: Option<SocketAddr>,
    pub(crate) state: Arc<WorkerState>,
    shutdown: Arc<AtomicBool>,
    listener: Option<ListenerThread>,
}

type TunnelStageCall = (u64, WireMessage, Option<Arc<PendingCall>>);

struct WorkerScanCreditLease {
    remaining: AtomicU64,
    next_chunk: AtomicU64,
    refill_lock: Mutex<()>,
    worker: String,
    endpoint: ScanCreditEndpoint,
    auth: Option<RpcAuthToken>,
    job_id: u64,
}

impl WorkerScanCreditLease {
    fn request(&self, bytes: u64, desired_bytes: u64, refund_bytes: u64) -> Result<u64, IoError> {
        let msg = WireMessage::ChargeScanBytes {
            job_id: self.job_id,
            worker: self.worker.clone(),
            bytes,
            desired_bytes,
            refund_bytes,
        };
        let granted = send_scan_charge_with_auth(&self.endpoint, &msg, self.auth.as_ref())
            .map_err(|e| IoError::new(e.code, e.message.clone()))?;
        if granted < bytes {
            return Err(IoError::transport("Insufficient scan credit grant"));
        }
        Ok(granted)
    }

    fn spend(&self, bytes: u64) -> bool {
        self.remaining
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                n.checked_sub(bytes)
            })
            .is_ok()
    }

    fn charge(&self, bytes: usize) -> Result<(), IoError> {
        let bytes = bytes as u64;
        if bytes == 0 || self.spend(bytes) {
            return Ok(());
        }
        let _guard = self.refill_lock.lock();
        if self.spend(bytes) {
            return Ok(());
        }
        // Reserve the balance so other drivers cannot spend it during the RPC.
        let existing = self.remaining.swap(0, Ordering::AcqRel);
        let shortfall = bytes - existing;
        let chunk = self.next_chunk.load(Ordering::Relaxed);
        match self.request(shortfall, chunk.max(shortfall), 0) {
            Ok(granted) => {
                self.remaining.store(granted - shortfall, Ordering::Release);
                self.next_chunk
                    .store((chunk * 2).min(64 << 20), Ordering::Relaxed);
                Ok(())
            }
            Err(e) => {
                self.remaining.store(existing, Ordering::Release);
                Err(e)
            }
        }
    }

    fn refund_remaining(&self) {
        let _guard = self.refill_lock.lock();
        let unused = self.remaining.swap(0, Ordering::AcqRel);
        if unused > 0 {
            let _ = self.request(0, 0, unused);
        }
    }
}

pub struct WorkerState {
    pub(crate) host: Arc<goose_ir::GlobalContext>,
    tunnel_jobs: Mutex<HashMap<u64, u64>>,
    pub(crate) next_tunnel_generation: AtomicU64,
    scan_credits: Mutex<HashMap<u64, Arc<WorkerScanCreditLease>>>,
    observer: Option<FragmentObserver>,
    local_addr: String,
    pub partition_store: Arc<ShufflePartitionStore>,
    slots: Arc<WorkerSlots>,
    cpu_pool: Arc<MorselThreadPool>,
    instance_id: u64,
    auth: Option<RpcAuthToken>,
    storage: Option<Arc<dyn WorkerStorageProvider>>,
    config: ExecutionConfig,
    pub inbox: Arc<WorkerJobRegistry>,
    pub memory: Arc<MemoryPool>,
    active_tasks: AtomicUsize,
    accepting_stages: Mutex<bool>,
    shutdown: Arc<AtomicBool>,
    active_result_sockets: Mutex<HashMap<u64, std::net::TcpStream>>,
}

pub fn shuffle_overlap(root: usize, stage: usize, headroom: usize, reserved: usize) -> usize {
    reserved
        .saturating_sub(root.saturating_sub(stage))
        .min(stage.saturating_sub(headroom) / 2)
}

// The operator deduction is capped, but the shuffle reservation is not.
// Leave only the part that fits beside the requested working set.
pub fn replay_spill_target(
    root: usize,
    stage: usize,
    reserved: usize,
    capacity: usize,
    required: usize,
) -> usize {
    if required > capacity {
        return 0;
    }
    let slack = root
        .saturating_sub(stage)
        .saturating_add(capacity - required);
    reserved.saturating_sub(slack)
}

// Only cost a plain, sealed exchange. Filtered base counts need not resemble
// the rows that reach this worker. The estimate can trigger eviction but
// never grants capacity on its own.
pub fn join_working_set(plan: &PhysicalPlan, inputs: &[IncomingExchangeSpec]) -> usize {
    let mut peak = 0;
    plan.visit(&mut |node| {
        let PhysicalPlan::HashJoin {
            left,
            right,
            build_side,
            on,
            ..
        } = node
        else {
            return;
        };
        let build = match build_side {
            goose_exec::planner::BuildSide::Right => right,
            goose_exec::planner::BuildSide::Left(_) => left,
        };
        let PhysicalPlan::ExchangeSource {
            exchange_id,
            estimated_base_rows: Some(total),
            has_filter_or_reduction: false,
            schema,
        } = build.as_ref()
        else {
            return;
        };
        let Some(input) = inputs
            .iter()
            .find(|e| e.exchange_id == *exchange_id && !e.committed.is_empty())
        else {
            return;
        };
        if input.total_buckets == 0 || on.is_empty() || !input.skew_slices.is_empty() {
            return;
        }
        let rows = if input.is_broadcast {
            *total
        } else {
            total
                .saturating_mul(input.assigned_buckets.len() as u64)
                .div_ceil(u64::from(input.total_buckets))
        };
        let Ok(rows) = usize::try_from(rows) else {
            return;
        };
        if let Some(bytes) = goose_exec::operators::hash_join::estimated_replay_join_bytes(
            rows,
            schema.nominal_row_bytes(),
        ) {
            peak = peak.max(bytes);
        }
    });
    peak
}

impl WorkerState {
    fn stage_limit(&self, requested: Option<u64>) -> usize {
        let requested = requested
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(usize::MAX);
        self.config
            .memory_limit_bytes
            .unwrap_or(usize::MAX)
            .min(requested)
    }

    pub fn stage_pool(&self, requested: Option<u64>) -> Arc<MemoryPool> {
        self.memory.child(self.stage_limit(requested))
    }

    /// Every pool below a job's stage, including each execution's and the shuffle
    /// decoders', arbitrates through the job's arbiter. A decoder refused memory can then
    /// spill aggregation or join state of any of the job's stages on this worker.
    pub fn job_stage_pool(&self, job_id: u64, requested: Option<u64>) -> Arc<MemoryPool> {
        let limit = self.stage_limit(requested);
        match self.inbox.job_spill_arbiter(job_id, limit) {
            Some(arbiter) => {
                self.partition_store
                    .set_job_arbiter(job_id, arbiter.clone());
                self.memory.child_with_arbiter(limit, arbiter)
            }
            None => self.memory.child(limit),
        }
    }

    fn status_reply(&self, active: usize) -> WireMessage {
        WireMessage::Pong {
            instance_id: self.instance_id,
            cpu_cores: self.cpu_cores() as u32,
            slot_capacity: self.slots.capacity() as u32,
            active_tasks: u32::try_from(active).unwrap_or(u32::MAX),
        }
    }

    pub(crate) fn cpu_cores(&self) -> usize {
        self.cpu_pool.num_workers()
    }

    pub(crate) fn active_tasks(&self) -> usize {
        self.active_tasks.load(Ordering::Relaxed)
    }

    /// Marks the worker shutting down, cancels active jobs, and closes any in-flight
    /// root result sockets so blocked credit waits wake immediately before thread join.
    pub(crate) fn signal_shutdown(&self) {
        *self.accepting_stages.lock() = false;
        self.shutdown.store(true, Ordering::Release);
        self.inbox.cancel_all();
        let sockets: Vec<std::net::TcpStream> = self
            .active_result_sockets
            .lock()
            .drain()
            .map(|(_, s)| s)
            .collect();
        for sock in sockets {
            let _ = sock.shutdown(std::net::Shutdown::Both);
        }
    }
}

impl WorkerNode {
    /// Number of persistent CPU workers available to execute this node's stages.
    pub fn cpu_cores(&self) -> usize {
        self.state.cpu_cores()
    }

    pub fn slot_capacity(&self) -> usize {
        self.state.slots.capacity()
    }

    /// Effective root, shuffle and default stage budgets, in bytes.
    pub fn memory_limits(&self) -> (usize, usize, usize) {
        (
            self.state.memory.limit_bytes(),
            self.state.partition_store.limit_bytes(),
            self.state.stage_pool(None).limit_bytes(),
        )
    }

    pub fn memory_reserved_bytes(&self) -> usize {
        self.state.memory.reserved_bytes()
    }

    pub fn start(bind_addr: &str, config: ExecutionConfig) -> exn::Result<Self, DistributedError> {
        let host = config
            .host
            .clone()
            .or_else(goose_exec::pool::try_active_driver_host)
            .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build());
        Self::start_for_host(host, bind_addr, config)
    }

    pub fn start_for_host(
        host: Arc<goose_ir::GlobalContext>,
        bind_addr: &str,
        config: ExecutionConfig,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_inner(host, Some(bind_addr), config, None, None, None)
    }

    pub fn start_with_storage(
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
    ) -> exn::Result<Self, DistributedError> {
        let host = config
            .host
            .clone()
            .or_else(goose_exec::pool::try_active_driver_host)
            .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build());
        Self::start_with_storage_for_host(host, bind_addr, config, storage)
    }

    pub fn start_with_storage_for_host(
        host: Arc<goose_ir::GlobalContext>,
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_with_storage_and_token_for_host(host, bind_addr, config, storage, None)
    }

    pub fn start_with_storage_and_token(
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
        auth: Option<RpcAuthToken>,
    ) -> exn::Result<Self, DistributedError> {
        let host = config
            .host
            .clone()
            .or_else(goose_exec::pool::try_active_driver_host)
            .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build());
        Self::start_with_storage_and_token_for_host(host, bind_addr, config, storage, auth)
    }

    pub fn start_with_storage_and_token_for_host(
        host: Arc<goose_ir::GlobalContext>,
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
        auth: Option<RpcAuthToken>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_inner(host, Some(bind_addr), config, Some(storage), auth, None)
    }

    pub fn start_with_optional_observer(
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
        auth: Option<RpcAuthToken>,
        observer: Option<FragmentObserver>,
    ) -> exn::Result<Self, DistributedError> {
        let host = config
            .host
            .clone()
            .or_else(goose_exec::pool::try_active_driver_host)
            .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build());
        Self::start_with_optional_observer_for_host(
            host, bind_addr, config, storage, auth, observer,
        )
    }

    pub fn start_with_optional_observer_for_host(
        host: Arc<goose_ir::GlobalContext>,
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
        auth: Option<RpcAuthToken>,
        observer: Option<FragmentObserver>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_inner(host, Some(bind_addr), config, Some(storage), auth, observer)
    }

    /// Starts a worker without binding any inbound TCP listener (control-plane tunnel only).
    pub fn start_tunnel_only(
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
        auth: Option<RpcAuthToken>,
        observer: Option<FragmentObserver>,
    ) -> exn::Result<Self, DistributedError> {
        let host = config
            .host
            .clone()
            .or_else(goose_exec::pool::try_active_driver_host)
            .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build());
        Self::start_tunnel_only_for_host(host, config, storage, auth, observer)
    }

    /// Starts a tunnel-only worker bound to an explicit [`goose_ir::GlobalContext`].
    pub fn start_tunnel_only_for_host(
        host: Arc<goose_ir::GlobalContext>,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
        auth: Option<RpcAuthToken>,
        observer: Option<FragmentObserver>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_inner(host, None, config, Some(storage), auth, observer)
    }

    /// Creates a tunnel dispatcher bound to this worker's execution state.
    pub fn tunnel_dispatcher(&self, send_tx: TunnelSender) -> WorkerTunnelDispatcher {
        WorkerTunnelDispatcher::new(Arc::clone(&self.state), Arc::clone(&self.shutdown), send_tx)
    }

    fn start_inner(
        host: Arc<goose_ir::GlobalContext>,
        bind_addr: Option<&str>,
        config: ExecutionConfig,
        storage: Option<Arc<dyn WorkerStorageProvider>>,
        auth: Option<RpcAuthToken>,
        observer: Option<FragmentObserver>,
    ) -> exn::Result<Self, DistributedError> {
        let memory = MemoryPool::worker_root_for_host(
            crate::slots::worker_memory_budget_for_host(&host, config.memory_limit_bytes)
                .unwrap_or(usize::MAX),
            Arc::clone(&host),
        );
        let stage_shuffle_cap = config
            .memory_limit_bytes
            .map_or(usize::MAX, |limit| (limit / 2).max(1));
        let is_default_inbox = config.worker_inbox_limit_bytes
            == goose_exec::config::default_worker_inbox_limit_bytes_for_host(&host)
            || config.worker_inbox_limit_bytes
                == goose_exec::config::DEFAULT_WORKER_INBOX_LIMIT_BYTES;
        let shuffle_limit = if is_default_inbox {
            if stage_shuffle_cap != usize::MAX {
                stage_shuffle_cap
            } else {
                config.worker_inbox_limit_bytes
            }
        } else {
            config.worker_inbox_limit_bytes.min(stage_shuffle_cap)
        };
        let shuffle_pool = memory.child(shuffle_limit);
        let listener = match bind_addr {
            Some(bind_addr) => {
                let listener = TcpListener::bind(bind_addr).map_err(|e| {
                    DistributedError::transport(format!("Worker bind error on {bind_addr}: {e}"))
                })?;
                let addr = listener
                    .local_addr()
                    .map_err(|e| DistributedError::transport(format!("local_addr error: {e}")))?;
                Some((listener, addr))
            }
            None => None,
        };
        let addr = listener.as_ref().map(|(_, addr)| *addr);
        let shutdown = Arc::new(AtomicBool::new(false));
        let cpu_workers = config.num_drivers.min(host.available_parallelism().max(1));
        let local_addr = addr.map_or_else(String::new, |a| a.to_string());
        let state = Arc::new(WorkerState {
            tunnel_jobs: Mutex::default(),
            next_tunnel_generation: AtomicU64::new(1),
            scan_credits: Mutex::default(),
            observer,
            local_addr,
            partition_store: ShufflePartitionStore::new_for_host(
                Arc::clone(&host),
                shuffle_pool,
                config.shuffle_force_spill,
            ),
            slots: Arc::new(WorkerSlots::for_host(
                Arc::clone(&host),
                worker_capacity_for_host(&host, config.num_drivers, config.memory_limit_bytes),
            )),
            cpu_pool: Arc::new(
                MorselThreadPool::for_worker(cpu_workers).with_host(Arc::clone(&host)),
            ),
            instance_id: crate::cluster::next_distributed_job_id(),
            auth: auth.clone(),
            storage,
            config,
            inbox: Arc::new(WorkerJobRegistry::for_host(Arc::clone(&host))),
            host,
            memory,
            active_tasks: AtomicUsize::new(0),
            accepting_stages: Mutex::new(true),
            shutdown: Arc::clone(&shutdown),
            active_result_sockets: Mutex::default(),
        });

        let listener = match listener {
            Some((listener, _)) => {
                let st = Arc::clone(&state);
                let sh = Arc::clone(&shutdown);
                let listener = start_stage_listener_with_data_for_host(
                    Some(Arc::clone(&state.host)),
                    listener,
                    Arc::clone(&shutdown),
                    false,
                    auth,
                    Some(transfer_scopes(&state.inbox)),
                    Some(DataFetchServer::new(
                        Arc::clone(&state.partition_store),
                        Arc::clone(&state.inbox),
                    )),
                    move |msg, socket| {
                        dispatch::stage_reply(msg, &st, &sh, socket.map(ResultChannel::Tcp))
                    },
                )
                .map_err(|e| DistributedError::transport(format!("Worker listen error: {e}")))?;
                Some(listener)
            }
            None => None,
        };

        Ok(Self {
            addr,
            state,
            shutdown,
            listener,
        })
    }

    /// Returns this worker's host runtime context.
    pub fn host(&self) -> &Arc<goose_ir::GlobalContext> {
        &self.state.host
    }

    /// Returns this worker's unified pull-based shuffle partition store.
    pub fn partition_store(&self) -> Arc<ShufflePartitionStore> {
        Arc::clone(&self.state.partition_store)
    }

    pub fn instance_id(&self) -> u64 {
        self.state.instance_id
    }

    pub fn direct_addr(&self) -> Option<SocketAddr> {
        self.addr
    }

    pub fn addr(&self) -> String {
        self.addr.map_or_else(String::new, |addr| addr.to_string())
    }

    pub fn active_tasks(&self) -> usize {
        self.state.active_tasks.load(Ordering::Relaxed)
    }

    pub fn begin_drain(&self) {
        *self.state.accepting_stages.lock() = false;
    }

    pub fn stop(&mut self) {
        self.state.signal_shutdown();
        self.shutdown.store(true, Ordering::Release);
        if let Some(listener) = self.listener.take() {
            listener.stop();
        }
    }
}

impl Drop for WorkerNode {
    fn drop(&mut self) {
        self.stop();
    }
}
