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

use std::collections::HashMap;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use exn::Exn;
use goose_ir::ErrorCode;
use goose_vector::IoError;
use goose_vector::MemoryTableSource;
use goose_vector::STAGE_SOURCE_KIND_IO;
use goose_vector::STAGE_SOURCE_KIND_MEMORY;
use goose_vector::ShuffleStore;
use goose_vector::SinkRuntime;
use goose_vector::TableSource;
use goose_vector::WorkerStorageProvider;
use goose_vector::try_encode_row_vector_chunk_compressed;
use parking_lot::Mutex;

use super::ActiveTaskGuard;
use super::exchange_stream::StageStreamParams;
use super::exchange_stream::build_stage_exchange_stream_override;
use super::exchange_stream::virtual_bucket_assignments;
use super::open_worker_shuffle_store;
use super::open_worker_spill_runtime;
use crate::config::ExecutionConfig;
use crate::config::ExecutionMode;
use crate::distributed::DistributedError;
use crate::distributed::inbox::WorkerInbox;
use crate::distributed::partition_store::CompactPartitionTable;
use crate::distributed::partition_store::ShufflePartitionStore;
use crate::distributed::protocol::BucketStat;
use crate::distributed::protocol::EncodedStageScan;
use crate::distributed::protocol::IncomingExchangeSpec;
use crate::distributed::protocol::ObjectStoreShuffleSpec;
use crate::distributed::protocol::OutgoingExchange;
use crate::distributed::protocol::RpcLane;
use crate::distributed::protocol::ScanCreditEndpoint;
use crate::distributed::protocol::WireMessage;
use crate::distributed::result_stream::ResultChannel;
use crate::distributed::shuffle::ShuffleTransport;
use crate::distributed::shuffle::with_streaming_shuffle_with_transport;
use crate::distributed::slots::WorkerSlots;
use crate::distributed::slots::worker_capacity;
use crate::distributed::stage_sessions::StageSessions;
use crate::distributed::transport::ListenerThread;
use crate::distributed::transport::RpcAuthScope;
use crate::distributed::transport::RpcAuthToken;
use crate::distributed::transport::TUNNEL_FRAME_REPLY;
use crate::distributed::transport::TUNNEL_FRAME_REQUEST;
use crate::distributed::transport::TransferScopes;
use crate::distributed::transport::TunnelSender;
use crate::distributed::transport::clear_credit_connections;
use crate::distributed::transport::data_server::DataFetchServer;
use crate::distributed::transport::decode_tunnel_frame;
use crate::distributed::transport::encode_tunnel_frame;
use crate::distributed::transport::send_scan_charge;
use crate::distributed::transport::start_stage_listener_with_data;
use crate::distributed::transport::tunnel::PendingCall;
use crate::distributed::transport::tunnel::TunnelResultChannel;
use crate::engine::ExchangeStreamOverride;
use crate::engine::ExecutionContext;
use crate::engine::execute_physical_plan;
use crate::memory_pool::MemoryPool;
use crate::metrics::ExecutionProfileNode;
use crate::planner::PhysicalPlan;
use crate::pool::MorselThreadPool;

/// Multi-threaded Worker node executing physical stages over direct TCP and/or an outbound
/// coordinator control tunnel.
pub struct WorkerNode {
    addr: Option<SocketAddr>,
    pub(crate) state: Arc<WorkerState>,
    shutdown: Arc<AtomicBool>,
    listener: Option<ListenerThread>,
}

type TunnelStageCall = (u64, WireMessage, Option<Arc<PendingCall>>);

/// Dispatches coordinator-initiated RPCs arriving on an outbound worker control tunnel into the
/// worker's bounded stage and control thread pools without blocking the tunnel reader loop.
pub struct WorkerTunnelDispatcher {
    stages: Arc<StageSessions<TunnelStageCall>>,
    control: Arc<StageSessions<(u64, WireMessage)>>,
    data: Arc<StageSessions<(u64, WireMessage)>>,
    active_streams: Arc<Mutex<HashMap<u64, Arc<PendingCall>>>>,
    send_tx: TunnelSender,
    state: Arc<WorkerState>,
    generation: u64,
    closed: AtomicBool,
}

impl WorkerTunnelDispatcher {
    fn new(state: Arc<WorkerState>, shutdown: Arc<AtomicBool>, send_tx: TunnelSender) -> Self {
        let (stage_threads, _) =
            super::super::transport::pool_sizes(super::super::transport::host_cpus());
        let active_streams: Arc<Mutex<HashMap<u64, Arc<PendingCall>>>> =
            Arc::new(Mutex::new(HashMap::new()));

        let st_stage = Arc::clone(&state);
        let sh_stage = Arc::clone(&shutdown);
        let tx_stage = Arc::clone(&send_tx);
        let streams_stage = Arc::clone(&active_streams);
        let stages = StageSessions::new(
            1024,
            stage_threads,
            move |(call_id, msg, stream_rx): (u64, WireMessage, Option<Arc<PendingCall>>)| {
                let channel = stream_rx.map(|rx| {
                    ResultChannel::Tunnel(TunnelResultChannel::new(
                        call_id,
                        Arc::clone(&tx_stage),
                        rx,
                    ))
                });
                let reply = handle_stage_request(msg, &st_stage, &sh_stage, channel);
                streams_stage.lock().remove(&call_id);
                let frame = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
                let _ = (tx_stage)(frame);
            },
        );

        static NEXT_GENERATION: AtomicU64 = AtomicU64::new(1);
        let generation = NEXT_GENERATION.fetch_add(1, Ordering::Relaxed);
        let st_ctrl = Arc::clone(&state);
        let sh_ctrl = Arc::clone(&shutdown);
        let tx_ctrl = Arc::clone(&send_tx);
        let control = StageSessions::new(1024, stage_threads.clamp(2, 8), move |(call_id, msg)| {
            let reply = match msg {
                WireMessage::OpenJob { job_id, .. }
                | WireMessage::ClearJob { job_id }
                | WireMessage::CancelJob { job_id } => {
                    // Serialize changes of ownership with disconnect cleanup.
                    let mut owners = st_ctrl.tunnel_jobs.lock();
                    let open = matches!(msg, WireMessage::OpenJob { .. });
                    let clear = matches!(msg, WireMessage::ClearJob { .. });
                    if owners
                        .get(&job_id)
                        .is_some_and(|&owner| owner > generation || (!open && owner != generation))
                    {
                        WireMessage::error(ErrorCode::Cancelled, "Stale tunnel job")
                    } else {
                        if open {
                            owners.insert(job_id, generation);
                        }
                        let reply = handle_worker_request(msg, &st_ctrl, &sh_ctrl);
                        if clear && !matches!(reply, WireMessage::Error { .. }) {
                            owners.remove(&job_id);
                        }
                        reply
                    }
                }
                _ => handle_worker_request(msg, &st_ctrl, &sh_ctrl),
            };
            let frame = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
            let _ = (tx_ctrl)(frame);
        });

        let st_data = Arc::clone(&state);
        let sh_data = Arc::clone(&shutdown);
        let tx_data = Arc::clone(&send_tx);
        let data = StageSessions::new(1024, stage_threads.clamp(2, 8), move |(call_id, msg)| {
            let reply = handle_stage_request(msg, &st_data, &sh_data, None);
            let frame = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
            let _ = (tx_data)(frame);
        });

        Self {
            stages,
            control,
            data,
            active_streams,
            send_tx,
            state,
            generation,
            closed: AtomicBool::new(false),
        }
    }

    /// Dispatches one binary frame received from the coordinator over the control tunnel.
    pub fn dispatch_frame(&self, frame: &[u8]) -> exn::Result<(), DistributedError> {
        let (call_id, kind, payload) = decode_tunnel_frame(frame)?;
        match kind {
            TUNNEL_FRAME_REPLY => {
                let target = self.active_streams.lock().get(&call_id).cloned();
                if let Some(stream) = target {
                    stream.push_slice(payload);
                }
                Ok(())
            }
            TUNNEL_FRAME_REQUEST => {
                let msg = match WireMessage::decode(payload) {
                    Ok(msg) => msg,
                    Err(e) => {
                        let reply = WireMessage::error(e.code, e.message.clone());
                        let out = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
                        let _ = (self.send_tx)(out);
                        return Ok(());
                    }
                };
                if msg.lane() == RpcLane::Data {
                    if let Err(err) = self.data.push((call_id, msg)) {
                        let (_, reply) = err.into_item_and_wire_error("Worker data queue");
                        let out = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
                        let _ = (self.send_tx)(out);
                    }
                } else if msg.is_blocking_stage_message() {
                    let stream_rx = if matches!(
                        msg,
                        WireMessage::RunStage {
                            stream_results: true,
                            ..
                        }
                    ) {
                        let rx = Arc::new(PendingCall::default());
                        let mut streams = self.active_streams.lock();
                        if self.closed.load(Ordering::Acquire) {
                            return Err(DistributedError::transport("Control tunnel closed").into());
                        }
                        streams.insert(call_id, Arc::clone(&rx));
                        Some(rx)
                    } else {
                        None
                    };
                    if let Err(err) = self.stages.push((call_id, msg, stream_rx)) {
                        self.active_streams.lock().remove(&call_id);
                        let (_, reply) = err.into_item_and_wire_error("Worker request queue");
                        let out = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
                        let _ = (self.send_tx)(out);
                    }
                } else if let Err(err) = self.control.push((call_id, msg)) {
                    let (_, reply) = err.into_item_and_wire_error("Worker control queue");
                    let out = encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode());
                    let _ = (self.send_tx)(out);
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }

    /// Stops accepting new calls, wakes any blocked streaming stages, and joins worker threads.
    pub fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let streams: Vec<_> = self
            .active_streams
            .lock()
            .drain()
            .map(|(_, rx)| rx)
            .collect();
        for rx in streams {
            rx.close("Control tunnel disconnected".to_owned());
        }
        // Finish in-flight opens before taking the ownership snapshot.
        self.control.close();
        {
            let state = &self.state;
            let mut owners = state.tunnel_jobs.lock();
            // Wake all producers and consumers before waiting for any stage to drain.
            for (&id, &owner) in owners.iter() {
                if owner == self.generation {
                    if let Ok(flag) = state.inbox.flag(id) {
                        flag.store(true, Ordering::Release);
                    }
                    state.partition_store.cancel_job(id);
                }
            }
            owners.retain(|&id, owner| {
                if *owner != self.generation {
                    return true;
                }
                // A disconnected coordinator cannot accept credit refunds.
                handle_worker_request(
                    WireMessage::CancelJob { job_id: id },
                    state,
                    &state.shutdown,
                );
                state.partition_store.clear_job(id);
                false
            });
        }
        self.data.close();
        self.stages.close();
    }
}

impl Drop for WorkerTunnelDispatcher {
    fn drop(&mut self) {
        self.close();
    }
}

/// Observes only physical fragment dispatch and its terminal reply.
pub type FragmentObserver =
    Box<dyn Fn(u64, u64, usize, Option<u64>) -> Box<dyn FnOnce(&WireMessage) + Send> + Send + Sync>;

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
        let _auth = RpcAuthScope::enter(self.auth.as_ref());
        let msg = WireMessage::ChargeScanBytes {
            job_id: self.job_id,
            worker: self.worker.clone(),
            bytes,
            desired_bytes,
            refund_bytes,
        };
        let granted = send_scan_charge(&self.endpoint, &msg)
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
    tunnel_jobs: Mutex<HashMap<u64, u64>>,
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
    pub inbox: Arc<WorkerInbox>,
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
            crate::planner::BuildSide::Right => right,
            crate::planner::BuildSide::Left(_) => left,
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
        if let Some(bytes) = crate::operators::hash_join::estimated_replay_join_bytes(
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

    pub fn start(bind_addr: &str, config: ExecutionConfig) -> exn::Result<Self, DistributedError> {
        Self::start_inner(Some(bind_addr), config, None, None, None)
    }

    pub fn start_with_storage(
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_with_storage_and_token(bind_addr, config, storage, None)
    }

    pub fn start_with_storage_and_token(
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
        auth: Option<RpcAuthToken>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_inner(Some(bind_addr), config, Some(storage), auth, None)
    }

    pub fn start_with_optional_observer(
        bind_addr: &str,
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
        auth: Option<RpcAuthToken>,
        observer: Option<FragmentObserver>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_inner(Some(bind_addr), config, Some(storage), auth, observer)
    }

    /// Starts a worker without binding any inbound TCP listener (control-plane tunnel only).
    pub fn start_tunnel_only(
        config: ExecutionConfig,
        storage: Arc<dyn WorkerStorageProvider>,
        auth: Option<RpcAuthToken>,
        observer: Option<FragmentObserver>,
    ) -> exn::Result<Self, DistributedError> {
        Self::start_inner(None, config, Some(storage), auth, observer)
    }

    /// Creates a tunnel dispatcher bound to this worker's execution state.
    pub fn tunnel_dispatcher(&self, send_tx: TunnelSender) -> WorkerTunnelDispatcher {
        WorkerTunnelDispatcher::new(Arc::clone(&self.state), Arc::clone(&self.shutdown), send_tx)
    }

    fn start_inner(
        bind_addr: Option<&str>,
        config: ExecutionConfig,
        storage: Option<Arc<dyn WorkerStorageProvider>>,
        auth: Option<RpcAuthToken>,
        observer: Option<FragmentObserver>,
    ) -> exn::Result<Self, DistributedError> {
        let memory = MemoryPool::worker_root(
            super::super::slots::worker_memory_budget(config.memory_limit_bytes)
                .unwrap_or(usize::MAX),
        );
        let stage_shuffle_cap = config
            .memory_limit_bytes
            .map_or(usize::MAX, |limit| (limit / 2).max(1));
        let is_default_inbox = config.worker_inbox_limit_bytes
            == crate::config::default_worker_inbox_limit_bytes()
            || config.worker_inbox_limit_bytes == crate::config::DEFAULT_WORKER_INBOX_LIMIT_BYTES;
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
        let cpu_workers = config.num_drivers.min(super::super::transport::host_cpus());
        let local_addr = addr.map_or_else(String::new, |a| a.to_string());
        let state = Arc::new(WorkerState {
            tunnel_jobs: Mutex::default(),
            scan_credits: Mutex::default(),
            observer,
            local_addr,
            partition_store: ShufflePartitionStore::new(shuffle_pool, config.shuffle_force_spill),
            slots: Arc::new(WorkerSlots::new(worker_capacity(
                config.num_drivers,
                config.memory_limit_bytes,
            ))),
            cpu_pool: Arc::new(MorselThreadPool::for_worker(cpu_workers)),
            instance_id: super::next_distributed_job_id(),
            auth: auth.clone(),
            storage,
            config,
            inbox: Arc::new(WorkerInbox::default()),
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
                let listener = start_stage_listener_with_data(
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
                        handle_stage_request(msg, &st, &sh, socket.map(ResultChannel::Tcp))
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

pub fn handle_worker_request(
    msg: WireMessage,
    state: &WorkerState,
    shutdown: &AtomicBool,
) -> WireMessage {
    handle_stage_request(msg, state, shutdown, None)
}

pub fn handle_stage_request(
    msg: WireMessage,
    state: &WorkerState,
    shutdown: &AtomicBool,
    socket: Option<ResultChannel>,
) -> WireMessage {
    let finished = match (&state.observer, &msg) {
        (
            Some(observe),
            WireMessage::RunStage {
                job_id,
                stage_id,
                worker_id,
                outgoing,
                ..
            },
        ) => Some(observe(
            *job_id,
            *stage_id & !super::PREPARED_STAGE,
            *worker_id,
            outgoing.as_ref().and_then(|out| out.attempt),
        )),
        (
            Some(observe),
            WireMessage::RunSinkStage {
                job_id,
                stage_id,
                worker_id,
                ..
            },
        ) => Some(observe(
            *job_id,
            *stage_id & !super::PREPARED_STAGE,
            *worker_id,
            None,
        )),
        _ => None,
    };
    let reply = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        dispatch_worker_request(msg, state, shutdown, socket)
    }))
    .unwrap_or_else(|_| WireMessage::error(ErrorCode::Internal, "Worker request panicked"));
    if let Some(finish) = finished {
        finish(&reply);
    }
    reply
}

/// The listener bounds each shuffle transfer by its job's cancellation and query deadline
/// through the reply write.
fn transfer_scopes(inbox: &Arc<WorkerInbox>) -> TransferScopes {
    let inbox = Arc::clone(inbox);
    Arc::new(move |job| inbox.transfer_scope(job))
}

fn dispatch_worker_request(
    msg: WireMessage,
    state: &WorkerState,
    shutdown: &AtomicBool,
    socket: Option<ResultChannel>,
) -> WireMessage {
    let _auth = RpcAuthScope::enter(state.auth.as_ref());
    // Close admission at the job boundary. Leased queries may be between stages.
    if let WireMessage::OpenJob { job_id, .. } = &msg
        && !*state.accepting_stages.lock()
        && state.inbox.flag(*job_id).is_err()
    {
        return WireMessage::error(ErrorCode::Transport, "Worker is draining");
    }
    let _active_stage = if let Some((job_id, _)) = msg.stage_identity() {
        let accepting = state.accepting_stages.lock();
        if !*accepting && state.inbox.flag(job_id).is_err() {
            return WireMessage::error(ErrorCode::Transport, "Worker is draining");
        }
        Some(ActiveTaskGuard::new(&state.active_tasks))
    } else {
        None
    };
    let _job_stage = match &msg {
        WireMessage::RunCompactionTaskV2 { job_id, .. } => {
            match state.inbox.enter_stage(*job_id, false) {
                Ok(guard) => Some(guard),
                Err(e) => return WireMessage::error(e.code, e.message),
            }
        }
        WireMessage::RunStage {
            job_id, stage_id, ..
        }
        | WireMessage::RunSinkStage {
            job_id, stage_id, ..
        } => {
            let require_open = stage_id & super::PREPARED_STAGE != 0;
            match state.inbox.enter_stage(*job_id, require_open) {
                Ok(guard) => Some(guard),
                Err(e) => return WireMessage::error(e.code, e.message),
            }
        }
        _ => None,
    };
    let attempt = match &msg {
        WireMessage::RunStage {
            job_id, attempt, ..
        } => match state.inbox.enter_attempt(*job_id, *attempt) {
            Ok(guard) => Some(guard),
            Err(e) => return WireMessage::error(e.code, e.message),
        },
        WireMessage::RunCompactionTaskV2 { job_id, .. }
        | WireMessage::RunSinkStage { job_id, .. } => {
            match state.inbox.enter_attempt(*job_id, None) {
                Ok(guard) => Some(guard),
                Err(e) => return WireMessage::error(e.code, e.message),
            }
        }
        _ => None,
    };
    let _cpu = MorselThreadPool::enter_worker(Some(state.cpu_pool.clone()));
    let _stage_ticket = if let Some(work) = msg.stage_identity() {
        let cancelled = attempt
            .as_ref()
            .map_or_else(Arc::default, |attempt| Arc::clone(attempt.cancelled()));
        let reserved = match state.inbox.take_pipeline_ticket(work.0, work.1) {
            Ok(None) if work.1 & super::PREPARED_STAGE != 0 => {
                return WireMessage::error(
                    ErrorCode::Transport,
                    "Prepared stage missing on worker",
                );
            }
            Ok(ticket) => ticket,
            Err(e) => return WireMessage::error(e.code, e.message),
        };
        match reserved.map_or_else(
            || {
                state
                    .slots
                    .demand(msg.stage_tenant(), work, cancelled, msg.stage_deadline())
                    .and_then(|demand| demand.acquire())
            },
            Ok,
        ) {
            Ok(ticket) => Some(ticket),
            Err(e) => return WireMessage::error(e.code, e.message),
        }
    } else {
        None
    };
    let _tenant = msg.stage_tenant().enter();
    let deadline = msg.stage_deadline();
    let _scope = deadline.enter();
    if let Some((job, _)) = msg.stage_identity() {
        state.inbox.record_deadline(job, msg.query_deadline());
    }
    // A shuffle transfer runs under its job's query deadline and stops with the job.
    let transfer_scope = msg
        .transfer_job()
        .and_then(|job| state.inbox.transfer_scope(job));
    if let Some((cancelled, _)) = &transfer_scope
        && cancelled.load(Ordering::Acquire)
    {
        return WireMessage::error(ErrorCode::Cancelled, "Worker job cancelled");
    }
    let _transfer_deadline = transfer_scope.as_ref().map(|(_, job)| job.enter());
    let _transfer_interrupt = transfer_scope
        .as_ref()
        .map(|(cancelled, _)| crate::distributed::transport::InterruptScope::enter(&[cancelled]));
    if transfer_scope.is_some() && goose_vector::QueryDeadline::current().remaining_ms() == Some(0)
    {
        return WireMessage::error(ErrorCode::Cancelled, "Query deadline expired");
    }
    let scan_budget = match &msg {
        WireMessage::RunStage {
            job_id,
            stage_id,
            worker_id,
            num_workers,
            ..
        }
        | WireMessage::RunSinkStage {
            job_id,
            stage_id,
            worker_id,
            num_workers,
            ..
        } => state
            .inbox
            .static_progress(*job_id)
            .expect("active stage owns job")
            .with_stage_limit(msg.stage_scan_limit())
            .with_scan_shard(*job_id, *stage_id, *worker_id, *num_workers),
        _ => Default::default(),
    };
    let scan_budget = match msg.stage_identity() {
        Some((job, _)) => scan_budget.with_remote_charge(state.inbox.scan_charge(job)),
        None => scan_budget,
    };
    let scan_budget = match &attempt {
        Some(attempt) => scan_budget.with_cancellation(Arc::clone(attempt.cancelled())),
        None => scan_budget,
    };
    scan_budget.set_cpu_capacity(state.cpu_cores());
    let _query_cpu = scan_budget.enter_query_cpu();
    let _scan_scope = scan_budget.enter();
    if deadline.remaining_ms() == Some(0) {
        return WireMessage::error(ErrorCode::Cancelled, "Query deadline expired");
    }
    let wire_err = |e: DistributedError| WireMessage::from_distributed(e);
    let io_err = |e: Exn<IoError>| WireMessage::from_distributed(DistributedError::from_io_exn(&e));
    let require_storage = || -> exn::Result<&Arc<dyn WorkerStorageProvider>, IoError> {
        state.storage.as_ref().ok_or_else(|| {
            Exn::new(IoError::internal(
                "Worker has no WorkerStorageProvider configured",
            ))
        })
    };
    match msg {
        WireMessage::ReadStaticProgress { job_id } => {
            let budget = state.inbox.static_progress(job_id).unwrap_or_default();
            budget.set_cpu_capacity(state.cpu_cores());
            let mut sample = budget.worker_snapshot();
            let (mem_bytes, live_disk_bytes) = state.inbox.job_resource_bytes(job_id);
            sample.mem_bytes =
                mem_bytes.saturating_add(state.partition_store.job_hot_bytes(job_id) as u64);
            sample.live_disk_bytes = live_disk_bytes;
            WireMessage::StaticProgress { sample }
        }
        WireMessage::Shutdown => {
            state.signal_shutdown();
            shutdown.store(true, Ordering::Release);
            WireMessage::Ack
        }
        WireMessage::PreparePipelineStage {
            job_id,
            stage_id,
            reserve,
            tenant,
            deadline,
        } => {
            if !reserve {
                let _ = state.inbox.take_pipeline_ticket(job_id, stage_id);
                return WireMessage::Ack;
            }
            // Overlap is admitted only while both shuffle and root memory stay strictly below the
            // 45% low watermark; above it, return PipelineBusy so the coordinator materializes.
            let root_limit = state.memory.limit_bytes();
            let root_above_low = root_limit != usize::MAX
                && state.memory.reserved_bytes()
                    >= (root_limit / 100).saturating_mul(
                        crate::distributed::shuffle_reservoir::SHUFFLE_LOW_WATERMARK_PCT,
                    );
            if state.partition_store.is_above_low_watermark() || root_above_low {
                return WireMessage::PipelineBusy;
            }
            let flag = match state.inbox.pipeline_flag(job_id) {
                Ok(flag) => flag,
                Err(e) => return wire_err(e),
            };
            match state
                .slots
                .demand(
                    tenant,
                    (job_id, stage_id & !super::PREPARED_STAGE),
                    flag.clone(),
                    deadline,
                )
                .and_then(|demand| demand.request())
            {
                Ok(ticket) if ticket.granted() => {
                    match state
                        .inbox
                        .set_pipeline_ticket(job_id, stage_id, &flag, ticket, deadline)
                    {
                        Ok(()) if stage_id & super::PREPARED_STAGE != 0 => {
                            state.status_reply(state.active_tasks())
                        }
                        Ok(()) => WireMessage::Ack,
                        Err(e) => wire_err(e),
                    }
                }
                Ok(_) => WireMessage::PipelineBusy,
                Err(e) => WireMessage::error(e.code, e.message),
            }
        }
        WireMessage::ReadWorkerSlots { after } => WireMessage::WorkerSlots {
            instance_id: state.instance_id,
            snapshot: {
                let mut snapshot = state.slots.snapshot(after);
                snapshot.drivers = state.cpu_pool.worker_usage();
                snapshot
            },
        },
        WireMessage::Ping { version }
            if version != crate::distributed::protocol::PROTOCOL_VERSION =>
        {
            let error = crate::distributed::protocol::incompatible_version(version);
            WireMessage::error(error.code, error.message)
        }
        WireMessage::Ping { .. } if !*state.accepting_stages.lock() => {
            WireMessage::error(ErrorCode::Transport, "Worker is draining")
        }
        WireMessage::Ping { .. } => state.status_reply(state.active_tasks()),
        WireMessage::OpenJob {
            profile_shuffle,
            job_id,
            scan_credit: Some((worker, endpoint)),
            read_limits,
        } => {
            let spill = match open_worker_spill_runtime(state.storage.as_ref()) {
                Ok(rt) => rt,
                Err(e) => return wire_err(e),
            };
            let lease = {
                let mut credits = state.scan_credits.lock();
                let lease = credits.entry(job_id).or_insert_with(|| {
                    Arc::new(WorkerScanCreditLease {
                        remaining: AtomicU64::new(0),
                        next_chunk: AtomicU64::new(4 << 20),
                        refill_lock: Mutex::new(()),
                        worker,
                        endpoint,
                        auth: state.auth.clone(),
                        job_id,
                    })
                });
                Arc::clone(lease)
            };
            let charge = Arc::new(move |bytes| lease.charge(bytes));
            state.partition_store.open_job(job_id);
            state
                .inbox
                .open_with_read_limits(job_id, spill, Some(charge), read_limits, profile_shuffle)
                .map_or_else(io_err, |()| WireMessage::Ack)
        }
        WireMessage::OpenJob {
            profile_shuffle,
            job_id,
            scan_credit: None,
            read_limits,
        } => {
            let spill_rt = match open_worker_spill_runtime(state.storage.as_ref()) {
                Ok(rt) => rt,
                Err(e) => return wire_err(e),
            };
            state.partition_store.open_job(job_id);
            state
                .inbox
                .open_with_read_limits(job_id, spill_rt, None, read_limits, profile_shuffle)
                .map_or_else(io_err, |()| WireMessage::Ack)
        }
        WireMessage::ClearJob { job_id } | WireMessage::CancelJob { job_id } => {
            let profile = state.inbox.shuffle_profile(job_id);
            // Wake any blocked pipelined producers or consumers before draining active stages.
            state.partition_store.cancel_job(job_id);
            let drained = state.inbox.clear(job_id);
            if matches!(msg, WireMessage::ClearJob { .. }) {
                state.partition_store.clear_job(job_id);
            }
            let lease = state.scan_credits.lock().remove(&job_id);
            if drained.is_ok()
                && matches!(msg, WireMessage::ClearJob { .. })
                && let Some(lease) = lease
            {
                lease.refund_remaining();
            }
            clear_credit_connections(job_id);
            drained.map_or_else(wire_err, |()| {
                if matches!(msg, WireMessage::ClearJob { .. }) {
                    // A different pipeline can own a reserved ticket before its stage starts.
                    let active = state
                        .active_tasks()
                        .max(usize::from(state.slots.has_demand()));
                    match profile {
                        Some(recorder) => WireMessage::ShuffleProfile {
                            instance_id: state.instance_id,
                            active_tasks: u32::try_from(active).unwrap_or(u32::MAX),
                            edges: recorder.snapshot(),
                        },
                        None => state.status_reply(active),
                    }
                } else {
                    WireMessage::Ack
                }
            })
        }
        WireMessage::CancelAttempt { job_id, attempt } => {
            // Flag it before dropping sealed output, so an execution that is still running
            // cannot commit afterwards and one that already committed is released here.
            state.inbox.cancel_attempt(job_id, attempt);
            state.partition_store.discard_attempt(job_id, attempt);
            WireMessage::Ack
        }
        WireMessage::FetchShuffleChunk { req } => {
            crate::distributed::transport::data_server::handle_fetch_chunk(
                &state.partition_store,
                &state.inbox,
                req,
            )
        }
        WireMessage::FetchShuffleBatch {
            max_total_bytes,
            stop_on_incomplete,
            reqs,
        } => crate::distributed::transport::data_server::handle_fetch_batch(
            &state.partition_store,
            &state.inbox,
            max_total_bytes,
            stop_on_incomplete,
            reqs,
        ),
        stage @ (WireMessage::RunStage { .. } | WireMessage::RunSinkStage { .. }) => {
            let origin = match &stage {
                WireMessage::RunStage {
                    job_id,
                    stage_id,
                    worker_id,
                    outgoing,
                    ..
                } => goose_ir::ErrorContext {
                    query_id: Some(job_id.to_string()),
                    stage_id: Some(*stage_id),
                    attempt: outgoing.as_ref().and_then(|o| o.attempt),
                    worker_id: Some(format!("worker-{worker_id}")),
                    operator: None,
                },
                WireMessage::RunSinkStage {
                    job_id,
                    stage_id,
                    worker_id,
                    ..
                } => goose_ir::ErrorContext {
                    query_id: Some(job_id.to_string()),
                    stage_id: Some(*stage_id),
                    attempt: None,
                    worker_id: Some(format!("worker-{worker_id}")),
                    operator: None,
                },
                _ => Default::default(),
            };
            let cancelled = attempt
                .as_ref()
                .expect("a stage has an attempt")
                .cancelled();
            execute_worker_stage(state, stage, socket, Arc::clone(cancelled))
                .unwrap_or_else(|e| WireMessage::from_distributed(e.with_context(origin)))
        }
        WireMessage::RunCompactionTask { task_json, .. }
        | WireMessage::RunCompactionTaskV2 { task_json, .. } => {
            let result = state.cpu_pool.map(1, 1, |_| {
                require_storage().and_then(|s| s.execute_compaction_task_json(&task_json))
            });
            match result.into_iter().next().unwrap() {
                Ok(outcome_json) => WireMessage::CompactionTaskResult { outcome_json },
                Err(e) => io_err(e),
            }
        }
        WireMessage::CoalesceShuffleSegments {
            job_id,
            exchange_id,
            output_attempt,
            output_fragment,
            num_buckets,
            bucket_owners,
            input_runs,
            object_store,
            memory_limit_bytes,
            deadline,
        } => {
            let _deadline_guard = deadline.enter();
            let run = || -> Result<WireMessage, DistributedError> {
                let cancelled = state.inbox.flag(job_id)?;
                let mut store = open_worker_shuffle_store(
                    state.storage.as_ref(),
                    &object_store,
                    cancelled.clone(),
                )?;
                if let Some(recorder) = state.inbox.shuffle_profile(job_id) {
                    let peer = recorder.peer(crate::metrics::shuffle::ShuffleEdge {
                        exchange: exchange_id,
                        sender: None,
                        receiver: Some(output_fragment),
                    });
                    store = crate::metrics::shuffle::observe_store(&store, Some(peer));
                }
                let pool = state.job_stage_pool(job_id, memory_limit_bytes);
                let runs = crate::distributed::packed::coalesce_segments(
                    crate::distributed::packed::CoalesceRequest {
                        store: &store,
                        job: job_id,
                        input_runs: &input_runs,
                        output_attempt,
                        output_fragment,
                        num_buckets,
                        bucket_owners: &bucket_owners,
                        pool: &pool,
                        cancelled: &cancelled,
                    },
                )?;
                Ok(WireMessage::CoalescedShuffleResult { runs })
            };
            run().unwrap_or_else(WireMessage::from_distributed)
        }
        other => WireMessage::error(
            ErrorCode::Internal,
            format!("Unexpected message on worker: {other:?}"),
        ),
    }
}

/// The completion frame and its partitions share an attempt ID, allowing lost-reply recovery
/// to fetch the exact `StageResult` without re-executing the producer.
fn retain_completion(
    state: &WorkerState,
    job: u64,
    sealed: Option<crate::distributed::packed::SealedSegment>,
    output: &OutgoingExchange,
    response: &WireMessage,
) -> Result<(), DistributedError> {
    let Some(attempt) = output.attempt else {
        return Ok(());
    };
    let bytes = response.encode();
    if let Some(segment) = sealed {
        segment.publish(bytes)
    } else if !output.stream_overlap {
        state
            .partition_store
            .publish_completion(job, attempt, bytes)
    } else {
        Ok(())
    }
}

struct WorkerRemoteStagingCleanup {
    runtime: Arc<dyn SinkRuntime>,
    target_path: String,
    staging_dir: std::path::PathBuf,
    worker_id: usize,
}

impl Drop for WorkerRemoteStagingCleanup {
    fn drop(&mut self) {
        self.runtime.cleanup_worker_remote_staging(
            &self.target_path,
            &self.staging_dir,
            self.worker_id,
        );
    }
}

fn decode_stage_scans_for_worker(
    stage_scans: &[EncodedStageScan],
    storage: Option<&Arc<dyn WorkerStorageProvider>>,
    replay_off_owner: bool,
) -> Result<HashMap<String, Arc<dyn TableSource>>, DistributedError> {
    let mut stage_catalog = HashMap::with_capacity(stage_scans.len());
    for scan in stage_scans {
        let source: Arc<dyn TableSource> = match scan.kind_tag {
            STAGE_SOURCE_KIND_MEMORY => Arc::new(
                MemoryTableSource::decode_stage_source(
                    &scan.table_name,
                    scan.schema.clone(),
                    &scan.payload,
                )
                .map_err(|e| DistributedError::from_io_exn(&e))?,
            ),
            STAGE_SOURCE_KIND_IO => {
                let provider = storage.ok_or_else(|| {
                    DistributedError::internal("Worker has no WorkerStorageProvider configured")
                })?;
                provider
                    .decode_stage_source_for_attempt(
                        replay_off_owner,
                        &scan.table_name,
                        &scan.schema,
                        &scan.payload,
                        scan.credentials.clone(),
                    )
                    .map_err(|e| DistributedError::from_io_exn(&e))?
            }
            tag => {
                return Err(DistributedError::data_corruption(format!(
                    "Unknown stage scan kind tag {tag}"
                )));
            }
        };
        stage_catalog.insert(scan.table_name.clone(), source);
    }
    Ok(stage_catalog)
}

struct PreparedWorkerStageEnv {
    replay_spill_bytes: u64,
    shuffle_writer_store: Option<Arc<dyn ShuffleStore>>,
    overflow_shuffle_store: Option<Arc<dyn ShuffleStore>>,
    cancelled: Arc<AtomicBool>,
    stream_override: ExchangeStreamOverride,
    pool: Arc<MemoryPool>,
    operator_pool: Arc<MemoryPool>,
    stage_catalog: HashMap<String, Arc<dyn TableSource>>,
    local_cfg: ExecutionConfig,
    stage_spill: Option<Arc<dyn goose_vector::SpillRuntime>>,
    virtual_bucket_assignments: Arc<HashMap<u64, (usize, Vec<u16>)>>,
}

struct WorkerStageEnvParams<'a> {
    job_id: u64,
    cancelled: Arc<AtomicBool>,
    worker_id: usize,
    num_workers: usize,
    plan: &'a mut PhysicalPlan,
    stage_scans: &'a [EncodedStageScan],
    incoming_shuffle: Option<&'a ObjectStoreShuffleSpec>,
    incoming_object_store_exchanges: &'a [u64],
    incoming_exchanges: &'a [IncomingExchangeSpec],
    stage_memory_limit_bytes: Option<u64>,
    outgoing: Option<&'a OutgoingExchange>,
    sink_stage: bool,
    replay_off_owner: bool,
    stage_ttff_ns: Option<Arc<std::sync::atomic::AtomicU64>>,
}

fn prepare_worker_stage_env(
    state: &WorkerState,
    params: WorkerStageEnvParams<'_>,
) -> Result<PreparedWorkerStageEnv, DistributedError> {
    let cancelled = params.cancelled;
    if params.num_workers == 0 || params.worker_id >= params.num_workers {
        return Err(DistributedError::internal(
            "Worker index is outside the stage worker count",
        ));
    }
    validate_worker_stage_sinks(params.plan, params.sink_stage)?;
    let stage_catalog = decode_stage_scans_for_worker(
        params.stage_scans,
        state.storage.as_ref(),
        params.replay_off_owner,
    )?;
    // Build direction is derived locally from decoded scan metadata and never
    // changes the versioned stage payload. Each stage binds it once before its drivers start.
    crate::planner::build_side::prepare(params.plan, &stage_catalog);
    let mut local_cfg = state
        .config
        .clone()
        .with_execution_mode(ExecutionMode::Local);
    local_cfg.scan_byte_budget = goose_vector::ScanByteBudget::current();
    local_cfg.query_deadline = goose_vector::QueryDeadline::current();
    let pool = state.job_stage_pool(params.job_id, params.stage_memory_limit_bytes);
    // Both incoming exchange decoders and outgoing shuffle encoders need space
    // in the stage pool when a stateful operator fills its budget and spills.
    let mut needs_exchange = false;
    params
        .plan
        .visit(&mut |p| needs_exchange |= matches!(p, PhysicalPlan::ExchangeSource { .. }));
    let mut shuffle_writer_store = params
        .outgoing
        .and_then(|out| out.object_store.as_ref())
        .map(|spec| open_worker_shuffle_store(state.storage.as_ref(), spec, cancelled.clone()))
        .transpose()?;
    let mut overflow_shuffle_store = params
        .outgoing
        .filter(|out| out.object_store.is_none())
        .and_then(|out| out.overflow_object_store.as_ref())
        .map(|spec| open_worker_shuffle_store(state.storage.as_ref(), spec, cancelled.clone()))
        .transpose()?;
    if let (Some(store), Some(out), Some(recorder)) = (
        &shuffle_writer_store,
        params.outgoing,
        state.inbox.shuffle_profile(params.job_id),
    ) {
        let peer = recorder.peer(crate::metrics::shuffle::ShuffleEdge {
            exchange: out.exchange_id,
            sender: Some(params.worker_id as u32),
            receiver: None,
        });
        shuffle_writer_store = Some(crate::metrics::shuffle::observe_store(store, Some(peer)));
    }
    if let (Some(store), Some(out), Some(recorder)) = (
        &overflow_shuffle_store,
        params.outgoing,
        state.inbox.shuffle_profile(params.job_id),
    ) {
        let peer = recorder.peer(crate::metrics::shuffle::ShuffleEdge {
            exchange: out.exchange_id,
            sender: Some(params.worker_id as u32),
            receiver: None,
        });
        overflow_shuffle_store = Some(crate::metrics::shuffle::observe_store(store, Some(peer)));
    }
    let limit = pool.limit_bytes();
    let mut headroom = 0;
    if limit != usize::MAX {
        if needs_exchange {
            headroom = crate::distributed::shuffle::decode_headroom(limit, local_cfg.num_drivers);
            if params.incoming_shuffle.is_some() {
                headroom += crate::distributed::packed::directory_budget(limit);
            }
        }
        if let Some(store) = &shuffle_writer_store {
            headroom += crate::distributed::shuffle::encode_headroom(limit, local_cfg.num_drivers);
            headroom = headroom.saturating_add(crate::distributed::packed::writer_workspace(
                store.segment_block_bytes(),
            ));
            // Tiny exchanges can still finish with only a fraction of a full part.
            headroom = headroom.min(limit - limit / 4);
        } else if !needs_exchange && params.outgoing.is_some() {
            headroom = crate::distributed::shuffle::encode_headroom(limit, local_cfg.num_drivers);
        }
    }
    // Only shuffle bytes that compete with this stage for the same capacity
    // reduce its operator budget. The parent still charges every sibling.
    let stage_spill = open_worker_spill_runtime(state.storage.as_ref())?;
    let mut replay_spill_bytes = 0;
    let root = state.memory.limit_bytes();
    let reserved = state.partition_store.reserved_bytes();
    let mut retained_hot = shuffle_overlap(root, limit, headroom, reserved);
    let has_direct_inputs = params.incoming_shuffle.is_none()
        || (!params.incoming_object_store_exchanges.is_empty()
            && params.incoming_exchanges.iter().any(|s| {
                !params
                    .incoming_object_store_exchanges
                    .contains(&s.exchange_id)
            }));
    if retained_hot > 0
        && needs_exchange
        && has_direct_inputs
        && let Some(spill) = stage_spill.as_deref()
    {
        let required = join_working_set(params.plan, params.incoming_exchanges);
        let capacity = limit.saturating_sub(headroom);
        let target = replay_spill_target(root, limit, reserved, capacity, required);
        if required > capacity.saturating_sub(retained_hot) && target > 0 {
            replay_spill_bytes =
                state
                    .partition_store
                    .evict_hot(params.job_id, target, spill, &cancelled)?;
            retained_hot = shuffle_overlap(
                state.memory.limit_bytes(),
                limit,
                headroom,
                state.partition_store.reserved_bytes(),
            );
        }
    }
    let operator_pool = if headroom > 0 || retained_hot > 0 {
        pool.child(limit.saturating_sub(headroom).saturating_sub(retained_hot))
    } else {
        pool.clone()
    };
    local_cfg.memory_limit_bytes = operator_pool
        .is_bounded()
        .then_some(operator_pool.limit_bytes());
    let stream_override = build_stage_exchange_stream_override(StageStreamParams {
        worker_id: params.worker_id as u32,
        local_addr: state.local_addr.clone(),
        pool: pool.clone(),
        storage: state.storage.as_ref(),
        inbox: &state.inbox,
        job_id: params.job_id,
        auth: state.auth.clone(),
        partition_store: Arc::clone(&state.partition_store),
        needs_exchange,
        cancelled: &cancelled,
        incoming_shuffle: params.incoming_shuffle,
        incoming_object_store_exchanges: params.incoming_object_store_exchanges,
        incoming_exchanges: params.incoming_exchanges,
        stage_ttff_ns: params.stage_ttff_ns,
    })?;

    state
        .inbox
        .register_stage_resources(params.job_id, &pool, stage_spill.as_ref());
    let virtual_bucket_assignments =
        Arc::new(virtual_bucket_assignments(params.incoming_exchanges));
    Ok(PreparedWorkerStageEnv {
        replay_spill_bytes,
        shuffle_writer_store,
        overflow_shuffle_store,
        cancelled,
        stream_override,
        pool,
        operator_pool,
        stage_catalog,
        local_cfg,
        stage_spill,
        virtual_bucket_assignments,
    })
}

fn execute_worker_stage(
    state: &WorkerState,
    mut message: WireMessage,
    socket: Option<ResultChannel>,
    cancelled: Arc<AtomicBool>,
) -> Result<WireMessage, DistributedError> {
    let task_clock = message
        .stage_identity()
        .and_then(|(job, _)| state.inbox.shuffle_profile(job))
        .map(|_| {
            goose_ir::task_path::Attempt::begin(|| {
                static ORIGIN: std::sync::OnceLock<fastant::Instant> = std::sync::OnceLock::new();
                ORIGIN
                    .get_or_init(fastant::Instant::now)
                    .elapsed()
                    .as_nanos() as u64
            })
        });
    let stage_ttff_ns = task_clock
        .is_some()
        .then(|| Arc::new(std::sync::atomic::AtomicU64::new(0)));
    let setup_wait = goose_ir::task_path::wait(goose_ir::task_path::Wait::StageSetup);
    // Extract only the output-specific fields before destructuring the common stage envelope.
    let stream_results = matches!(
        &message,
        WireMessage::RunStage {
            stream_results: true,
            ..
        }
    );
    if stream_results && socket.is_none() {
        return Err(DistributedError::transport(
            "Missing root result connection",
        ));
    }
    let (outgoing, attempt) = match &mut message {
        WireMessage::RunStage {
            outgoing, attempt, ..
        } => (outgoing.take(), *attempt),
        _ => (None, None),
    };
    if outgoing
        .as_ref()
        .is_some_and(|out| out.target_addrs.is_empty())
    {
        return Err(DistributedError::internal(
            "Outgoing exchange has no destination workers",
        ));
    }
    let sink = if let WireMessage::RunSinkStage {
        run_id,
        sink_credentials,
        ..
    } = &mut message
    {
        let storage = state.storage.as_ref().ok_or_else(|| {
            DistributedError::internal("Worker has no WorkerStorageProvider configured")
        })?;
        storage
            .validate_run_id(run_id)
            .map_err(|e| DistributedError::from_io_exn(&e))?;
        Some((
            storage,
            std::mem::take(run_id),
            std::mem::take(sink_credentials),
        ))
    } else {
        None
    };
    let (WireMessage::RunStage {
        job_id,
        worker_id,
        num_workers,
        plan,
        stage_scans,
        incoming_shuffle,
        incoming_object_store_exchanges,
        incoming_exchanges,
        split_policy,
        memory_limit_bytes,
        ..
    }
    | WireMessage::RunSinkStage {
        job_id,
        worker_id,
        num_workers,
        plan,
        stage_scans,
        incoming_shuffle,
        incoming_object_store_exchanges,
        incoming_exchanges,
        split_policy,
        memory_limit_bytes,
        ..
    }) = message
    else {
        unreachable!()
    };
    let mut plan = Arc::unwrap_or_clone(plan);
    let env = prepare_worker_stage_env(
        state,
        WorkerStageEnvParams {
            job_id,
            cancelled: Arc::clone(&cancelled),
            worker_id,
            num_workers,
            plan: &mut plan,
            stage_scans: &stage_scans,
            incoming_shuffle: incoming_shuffle.as_ref(),
            incoming_object_store_exchanges: &incoming_object_store_exchanges,
            incoming_exchanges: &incoming_exchanges,
            stage_memory_limit_bytes: memory_limit_bytes,
            outgoing: outgoing.as_deref(),
            sink_stage: sink.is_some(),
            replay_off_owner: split_policy.as_ref().is_some_and(|p| p.replay_off_owner),
            stage_ttff_ns: stage_ttff_ns.clone(),
        },
    )?;
    let mut ctx = ExecutionContext::local(&env.local_cfg, &env.stage_catalog);
    ctx.cancelled = Some(&env.cancelled);
    ctx.shared_cancelled = Some(env.cancelled.clone());
    ctx.sink_runtime = state
        .storage
        .as_ref()
        .map(|s| s.clone() as Arc<dyn SinkRuntime>);
    ctx.memory_pool = Some(env.operator_pool.clone());
    ctx.spill_runtime = env.stage_spill.clone();
    ctx.worker_shard = Some((worker_id, num_workers));
    ctx.virtual_bucket_assignments = env.virtual_bucket_assignments.clone();
    ctx.exchange_membership_facts = Arc::new(
        incoming_exchanges
            .iter()
            .filter_map(|s| s.membership_facts.map(|f| (s.exchange_id, f)))
            .collect(),
    );
    if let [a, b] = incoming_exchanges.as_slice()
        && !a.is_broadcast
        && !b.is_broadcast
        && a.total_buckets == b.total_buckets
        && a.total_buckets > 0
        && a.assigned_buckets == b.assigned_buckets
        && a.skew_slices.is_empty()
        && b.skew_slices.is_empty()
        && !a.producer_addrs.is_empty()
        && !b.producer_addrs.is_empty()
    {
        ctx.paired_exchanges = Some([a.exchange_id, b.exchange_id]);
    }
    ctx.stage_split_policy = split_policy;
    ctx.stage_can_subdivide_scan_ranges = true;
    plan.visit(&mut |node| {
        if matches!(node, PhysicalPlan::HashJoin { .. }) {
            // One shard may spill or decline its local runtime filter while a
            // peer prunes and reslices the same storage group.
            ctx.stage_can_subdivide_scan_ranges = false;
        }
    });
    ctx.exchange_stream_override = Some(env.stream_override.clone());
    let cleanup = if let Some((storage, run_id, creds)) = sink {
        let runtime = storage
            .sink_runtime_with_credentials(creds)
            .map_err(|e| DistributedError::from_io_exn(&e))?
            .unwrap_or_else(|| storage.clone() as Arc<dyn SinkRuntime>);
        let PhysicalPlan::Sink { spec, .. } = &plan else {
            unreachable!("validated staged sink root")
        };
        let cleanup = WorkerRemoteStagingCleanup {
            staging_dir: runtime.staging_dir_for(&spec.target_path, &run_id),
            target_path: spec.target_path.clone(),
            runtime: runtime.clone(),
            worker_id,
        };
        ctx.sink_runtime = Some(runtime);
        ctx.staged_sink_run_id = Some(run_id);
        ctx.staged_sink_outcomes = Some(Default::default());
        Some(cleanup)
    } else {
        None
    };
    // A producer attempt that fails before its completion record is published can never be
    // selected by a consumer, so its partition buffers are released when this guard drops.
    let mut uncommitted = UncommittedAttempt {
        partition_store: &state.partition_store,
        job: job_id,
        attempt: outgoing.as_ref().and_then(|out| out.attempt).or(attempt),
    };
    drop(setup_wait);
    let (batches, profile, peak_memory_bytes, bucket_stats, sealed, partition_table) =
        if let Some(out) = &outgoing {
            let out = execute_worker_shuffle(state, job_id, worker_id, out, &plan, &ctx, &env)?;
            (
                Vec::new(),
                out.profile,
                env.pool.peak_bytes() as u64,
                out.bucket_stats,
                out.sealed,
                out.partition_table,
            )
        } else {
            let paged_threshold = ctx
                .stage_split_policy
                .as_ref()
                .and_then(|p| p.result_page_inline_threshold_bytes);
            if let Some(socket) = socket {
                let _result_socket_guard = match &socket {
                    ResultChannel::Tcp(stream) => stream.try_clone().ok().map(|cloned| {
                        let id = super::next_distributed_job_id();
                        state.active_result_sockets.lock().insert(id, cloned);
                        if state.shutdown.load(Ordering::Acquire)
                            && let Some(sock) = state.active_result_sockets.lock().remove(&id)
                        {
                            let _ = sock.shutdown(std::net::Shutdown::Both);
                        }
                        struct LocalSocketGuard<'a> {
                            sockets: &'a Mutex<HashMap<u64, std::net::TcpStream>>,
                            id: u64,
                        }
                        impl Drop for LocalSocketGuard<'_> {
                            fn drop(&mut self) {
                                self.sockets.lock().remove(&self.id);
                            }
                        }
                        LocalSocketGuard {
                            sockets: &state.active_result_sockets,
                            id,
                        }
                    }),
                    ResultChannel::Tunnel(_) => None,
                };
                let output = super::super::result_stream::sender_with_shutdown(
                    socket,
                    env.cancelled.clone(),
                    Some(Arc::clone(&state.shutdown)),
                    env.operator_pool.clone(),
                );
                let (rows, profile) = crate::engine::execute_to_output(&plan, &ctx, &output)
                    .map_err(|e| DistributedError::from_exec_exn(&e))?;
                let peak = profile.peak_memory_bytes.max(env.pool.peak_bytes() as u64);
                let root = profile
                    .root
                    .ok_or_else(|| DistributedError::internal("Stage returned no profile"))?;
                (rows, root, peak, Vec::new(), None, None)
            } else if let Some(threshold) = paged_threshold.filter(|&threshold| {
                let store_limit = state
                    .config
                    .worker_inbox_limit_bytes
                    .min(env.pool.limit_bytes());
                cleanup.is_none()
                    && (threshold == 0
                        || ctx.spill_runtime.is_some()
                        || (store_limit as u64) >= threshold.saturating_mul(4))
            }) {
                let (rows, profile, ptable) = execute_paged_root_stage(
                    state, job_id, worker_id, attempt, threshold, &plan, &ctx, &env,
                )?;
                let peak = profile.peak_memory_bytes.max(env.pool.peak_bytes() as u64);
                let root = profile
                    .root
                    .ok_or_else(|| DistributedError::internal("Stage returned no profile"))?;
                (rows, root, peak, Vec::new(), None, ptable)
            } else {
                let (rows, profile) = execute_physical_plan(&plan, &ctx)
                    .map_err(|e| DistributedError::from_exec_exn(&e))?;
                let peak = profile.peak_memory_bytes.max(env.pool.peak_bytes() as u64);
                let root = profile
                    .root
                    .ok_or_else(|| DistributedError::internal("Stage returned no profile"))?;
                (rows, root, peak, Vec::new(), None, None)
            }
        };
    let mut profile = profile;
    if env.replay_spill_bytes > 0 {
        profile.metrics.spilled_bytes = profile
            .metrics
            .spilled_bytes
            .saturating_add(env.replay_spill_bytes);
        profile.metrics.spill_files = profile.metrics.spill_files.saturating_add(1);
    }
    let limit = env.pool.limit_bytes();
    let effective_memory_limit_bytes = (limit != usize::MAX).then_some(limit as u64);
    let mut progress = goose_vector::ScanByteBudget::current().worker_snapshot();
    let (mem_bytes, live_disk_bytes) = state.inbox.job_resource_bytes(job_id);
    progress.mem_bytes =
        mem_bytes.saturating_add(state.partition_store.job_hot_bytes(job_id) as u64);
    progress.live_disk_bytes = live_disk_bytes;
    let finish_task_path = |clock: Option<goose_ir::task_path::Attempt>| {
        clock.map(|c| {
            let mut sample = c.finish();
            if let Some(slot) = &stage_ttff_ns {
                let raw = slot.load(Ordering::Relaxed);
                if raw > 0 {
                    sample.first_frame_ns = Some(raw - 1);
                }
            }
            sample
        })
    };
    if let Some(cleanup) = cleanup {
        let outcomes = ctx.staged_sink_outcomes.expect("staged collector");
        let outcomes = std::mem::take(&mut *outcomes.lock());
        let outcomes_json = cleanup
            .runtime
            .encode_worker_outcomes(&outcomes)
            .map_err(|e| DistributedError::from_io_exn(&e))?;
        return Ok(WireMessage::SinkStageResult {
            task_path: finish_task_path(task_clock),
            progress,
            outcomes_json,
            effective_memory_limit_bytes,
            profile,
            peak_memory_bytes,
        });
    }
    let batches_bytes = if stream_results || (outgoing.is_none() && partition_table.is_some()) {
        Vec::new()
    } else {
        try_encode_row_vector_chunk_compressed(&batches)
            .map_err(|e| DistributedError::from_vector_exn(&e))?
    };
    let response = WireMessage::StageResult {
        task_path: finish_task_path(task_clock),
        progress,
        batches_bytes,
        effective_memory_limit_bytes,
        profile,
        peak_memory_bytes,
        bucket_stats,
        partition_table,
    };
    if let Some(out) = outgoing {
        retain_completion(state, job_id, sealed, &out, &response)?;
    }
    // A cancellation that found nothing to discard, because this output was not sealed yet,
    // leaves the flag set. The guard then drops the output here.
    if cancelled.load(Ordering::Acquire) {
        return Err(DistributedError::cancelled("Stage attempt cancelled"));
    }
    uncommitted.attempt = None;
    Ok(response)
}

struct UncommittedAttempt<'a> {
    partition_store: &'a ShufflePartitionStore,
    job: u64,
    attempt: Option<u64>,
}

impl Drop for UncommittedAttempt<'_> {
    fn drop(&mut self) {
        if let Some(attempt) = self.attempt {
            self.partition_store.discard_attempt(self.job, attempt);
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Paged root execution carries the job, shard and attempt identities, threshold, plan and prepared environment"
)]
fn execute_paged_root_stage(
    state: &WorkerState,
    job_id: u64,
    worker_id: usize,
    attempt: Option<u64>,
    inline_threshold_bytes: u64,
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    env: &PreparedWorkerStageEnv,
) -> Result<
    (
        Vec<goose_vector::RowVector>,
        crate::metrics::ExecutionProfile,
        Option<CompactPartitionTable>,
    ),
    DistributedError,
> {
    let store_limit = state
        .config
        .worker_inbox_limit_bytes
        .min(env.pool.limit_bytes());
    let chunk_target_bytes = if store_limit < usize::MAX {
        crate::distributed::shuffle::COMMITTED_CHUNK_TARGET_BYTES
            .min((store_limit / 4).max(16 * 1024))
    } else {
        crate::distributed::shuffle::COMMITTED_CHUNK_TARGET_BYTES
    };
    struct PagedSinkState {
        inline_batches: Vec<goose_vector::RowVector>,
        inline_bytes: u64,
        writer: Option<crate::distributed::partition_store::ShuffleAttemptWriter>,
        encoder: goose_vector::RowVectorChunkEncoder,
        chunk_rows: usize,
        chunk_target_bytes: usize,
        total_rows: u64,
        spilled_bytes: u64,
        spill_files: u64,
    }

    impl PagedSinkState {
        fn flush_chunk(&mut self) -> Result<(), DistributedError> {
            if self.chunk_rows == 0 {
                return Ok(());
            }
            let encoder = std::mem::take(&mut self.encoder);
            self.chunk_rows = 0;
            let bytes = Arc::new(encoder.finish_maybe_compressed(true));
            if let Some(writer) = &self.writer {
                let outcome = writer.append_wire_outcome(0, bytes)?;
                self.spilled_bytes = self.spilled_bytes.saturating_add(outcome.spilled_bytes);
                if outcome.created_file {
                    self.spill_files = self.spill_files.saturating_add(1);
                }
            }
            Ok(())
        }

        fn push_to_writer(
            &mut self,
            batch: &goose_vector::RowVector,
        ) -> Result<(), DistributedError> {
            let active = batch.active_rows();
            if active == 0 {
                return Ok(());
            }
            self.total_rows = self.total_rows.saturating_add(active as u64);
            self.encoder
                .try_push(batch)
                .map_err(|e| DistributedError::from_vector_value(&e))?;
            self.chunk_rows += active;
            if self.chunk_rows >= 16_384 || self.encoder.encoded_bytes() >= self.chunk_target_bytes
            {
                self.flush_chunk()?;
            }
            Ok(())
        }
    }

    let sink_state = Arc::new(Mutex::new(PagedSinkState {
        inline_batches: Vec::new(),
        inline_bytes: 0,
        writer: None,
        encoder: goose_vector::RowVectorChunkEncoder::default(),
        chunk_rows: 0,
        chunk_target_bytes,
        total_rows: 0,
        spilled_bytes: 0,
        spill_files: 0,
    }));
    let sink_ref = Arc::clone(&sink_state);
    let partition_store = Arc::clone(&state.partition_store);
    let spill_runtime = ctx.spill_runtime.clone();
    let cancelled = Arc::clone(&env.cancelled);
    let output: crate::engine::RootOutput = Arc::new(move |batch| {
        if batch.active_rows() == 0 {
            return Ok(());
        }
        let mut st = sink_ref.lock();
        if st.writer.is_none() {
            let batch_bytes = batch.logical_byte_size() as u64;
            let next_bytes = st.inline_bytes.saturating_add(batch_bytes);
            if inline_threshold_bytes > 0 && next_bytes <= inline_threshold_bytes {
                st.inline_bytes = next_bytes;
                st.inline_batches.push(batch);
                return Ok(());
            }
            let attempt = attempt.unwrap_or_else(super::next_distributed_job_id);
            let writer = partition_store
                .begin_attempt(
                    job_id,
                    attempt,
                    worker_id as u32,
                    1,
                    spill_runtime.clone(),
                    Arc::clone(&cancelled),
                )
                .map_err(crate::error::ExecError::from)?;
            st.writer = Some(writer);
            let prior = std::mem::take(&mut st.inline_batches);
            for prev in &prior {
                st.push_to_writer(prev)
                    .map_err(crate::error::ExecError::from)?;
            }
        }
        st.push_to_writer(&batch)
            .map_err(crate::error::ExecError::from)?;
        Ok(())
    });

    let exec_result = crate::engine::execute_to_output(plan, ctx, &output);
    let mut st = sink_state.lock();
    match exec_result {
        Ok((_, mut profile)) => {
            if st.writer.is_some() {
                st.flush_chunk()?;
                let writer = st.writer.take().expect("checked is_some");
                writer.add_rows(st.total_rows);
                let table = writer.seal()?;
                if let Some(root) = &mut profile.root {
                    root.metrics.spilled_bytes =
                        root.metrics.spilled_bytes.saturating_add(st.spilled_bytes);
                    root.metrics.spill_files =
                        root.metrics.spill_files.saturating_add(st.spill_files);
                }
                Ok((Vec::new(), profile, Some(table)))
            } else {
                Ok((std::mem::take(&mut st.inline_batches), profile, None))
            }
        }
        Err(err) => {
            let dist_err = DistributedError::from_exec_exn(&err);
            if let Some(writer) = st.writer.take() {
                writer.abort(dist_err.clone());
            }
            Err(dist_err)
        }
    }
}

struct WorkerShuffleOutput {
    profile: ExecutionProfileNode,
    bucket_stats: Vec<BucketStat>,
    sealed: Option<crate::distributed::packed::SealedSegment>,
    partition_table: Option<CompactPartitionTable>,
}

fn execute_worker_shuffle(
    state: &WorkerState,
    job_id: u64,
    worker_id: usize,
    out: &OutgoingExchange,
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
    env: &PreparedWorkerStageEnv,
) -> Result<WorkerShuffleOutput, DistributedError> {
    let spilled = std::sync::atomic::AtomicU64::new(0);
    let files = std::sync::atomic::AtomicU64::new(0);
    let recorder = state.inbox.shuffle_profile(job_id);
    let force_spill = state.partition_store.force_spill() && ctx.spill_runtime.is_some();
    let num_partitions = if matches!(out.partitioning, goose_ir::Partitioning::Broadcast) {
        1
    } else {
        out.num_buckets.max(1)
    };
    let attempt_writer = if env.shuffle_writer_store.is_none() {
        let attempt = out
            .attempt
            .ok_or_else(|| DistributedError::internal("Missing pull shuffle attempt"))?;
        let writer = if out.stream_overlap {
            state
                .partition_store
                .begin_pipelined_attempt_with_overflow(
                    job_id,
                    attempt,
                    worker_id as u32,
                    num_partitions,
                    ctx.spill_runtime.clone(),
                    env.overflow_shuffle_store.clone(),
                    env.cancelled.clone(),
                )?
        } else {
            state.partition_store.begin_attempt_with_overflow(
                job_id,
                attempt,
                worker_id as u32,
                num_partitions,
                ctx.spill_runtime.clone(),
                env.overflow_shuffle_store.clone(),
                env.cancelled.clone(),
            )?
        };
        Some(writer)
    } else {
        None
    };
    let retain_local_cb =
        |bucket, seq: &std::sync::atomic::AtomicU64, batch: &goose_vector::RowVector| {
            let Some(writer) = &attempt_writer else {
                return Ok(false);
            };
            let admitted = writer.try_append_local_rows(bucket, batch)?;
            if admitted {
                seq.fetch_add(1, Ordering::Relaxed);
            }
            Ok(admitted)
        };
    let retain_cb = |bucket, _seq, bytes| {
        let writer = attempt_writer.as_ref().ok_or_else(|| {
            DistributedError::internal("Missing ShuffleAttemptWriter for pull shuffle")
        })?;
        let outcome = writer.append_wire_outcome(bucket, bytes)?;
        if outcome.spilled_bytes > 0 {
            if let Some(recorder) = &recorder {
                let peer = recorder.peer(crate::metrics::shuffle::ShuffleEdge {
                    exchange: out.exchange_id,
                    sender: Some(worker_id as u32),
                    receiver: out.profile_receiver(usize::from(bucket)),
                });
                crate::metrics::shuffle::record(
                    &peer,
                    &[(
                        crate::metrics::shuffle::ShuffleMetric::RetainedSpillBytes,
                        outcome.spilled_bytes,
                    )],
                );
            }
            spilled.fetch_add(outcome.spilled_bytes, Ordering::Relaxed);
        }
        if outcome.created_file {
            files.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    };
    let (mut profile, bucket_stats, sealed) = match with_streaming_shuffle_with_transport(
        out,
        job_id,
        &env.cancelled,
        ShuffleTransport {
            profile: recorder.as_deref(),
            stage_limit: env.pool.limit_bytes(),
            pool: &env.pool,
            retain_local: (!force_spill && attempt_writer.is_some()).then_some(&retain_local_cb),
            retain: attempt_writer.is_some().then_some(&retain_cb),
            producer_worker_id: worker_id,
            shuffle_store: env.shuffle_writer_store.as_ref(),
        },
        |stream| crate::engine::execute_streaming_stage(plan, ctx, stream),
    ) {
        Ok(output) => output,
        Err(err) => {
            if let Some(writer) = attempt_writer {
                writer.abort(err.clone());
            }
            return Err(err);
        }
    };
    let _finish_wait = goose_ir::task_path::wait(goose_ir::task_path::Wait::ExchangeFinish);
    let (partition_table, async_spilled_bytes, async_spill_files) =
        if let Some(writer) = attempt_writer {
            let total_rows: u64 = bucket_stats
                .iter()
                .fold(0u64, |acc, s| acc.saturating_add(s.rows));
            writer.add_rows(total_rows);
            let (table, ab, af) = writer.seal_with_async_stats()?;
            (Some(table), ab, af)
        } else {
            (None, 0, 0)
        };
    profile.metrics.spilled_bytes = profile
        .metrics
        .spilled_bytes
        .saturating_add(spilled.into_inner())
        .saturating_add(async_spilled_bytes);
    profile.metrics.spill_files = profile
        .metrics
        .spill_files
        .saturating_add(files.into_inner())
        .saturating_add(async_spill_files);
    Ok(WorkerShuffleOutput {
        profile,
        bucket_stats,
        sealed,
        partition_table,
    })
}

fn validate_worker_stage_sinks(
    plan: &PhysicalPlan,
    sink_stage: bool,
) -> Result<(), DistributedError> {
    let mut sinks = 0;
    plan.visit(&mut |node| sinks += usize::from(matches!(node, PhysicalPlan::Sink { .. })));
    if sinks != usize::from(sink_stage)
        || (sink_stage && !matches!(plan, PhysicalPlan::Sink { .. }))
    {
        return Err(DistributedError::internal(
            "A worker sink is only allowed at the root of a sink stage",
        ));
    }
    Ok(())
}
