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

//! Worker-side outbound WebSocket control channel client.

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::mpsc;
use goose_distributed::WorkerNode;
use goose_distributed::WorkerTunnelDispatcher;
use goose_distributed::transport::TUNNEL_FRAME_CONTROL;
use goose_distributed::transport::TUNNEL_FRAME_REPLY;
use goose_distributed::transport::TunnelSession;
use goose_distributed::transport::decode_tunnel_frame;
use goose_distributed::transport::register_worker_tunnel_in;
use goose_distributed::transport::tunnel_coordinator_addr;
use goose_distributed::transport::unregister_worker_tunnel_in;
use parking_lot::Mutex;

use crate::ControlError;
use crate::worker_channel::MAX_TUNNEL_MESSAGE_BYTES;
use crate::worker_channel::WorkerChannelClientMsg;
use crate::worker_channel::WorkerChannelConfig;
use crate::worker_channel::WorkerChannelServerMsg;
use crate::worker_channel::WorkerChannelTimeouts;
use crate::worker_channel::encode_control_frame;
use crate::worker_channel::peer_error;
use crate::worker_channel::queue::BoundedWsQueue;
use crate::worker_channel::queue::OutboundWs;
use crate::worker_channel::queue::WsWriterContext;
use crate::worker_channel::queue::bounded_tunnel_sender;
use crate::worker_channel::queue::spawn_ws_writer_loop;
use crate::worker_channel::queue::ws_timeout;
use crate::worker_channel::ws::WsMessage;
use crate::worker_channel::ws::connect_websocket;

type HeartbeatAckTx = mpsc::BoundedSender<Result<(), ControlError>>;

enum HeartbeatEntry {
    Untracked,
    Tracked { id: u64, tx: HeartbeatAckTx },
}

#[derive(Default)]
struct HeartbeatWaiterState {
    next_id: u64,
    entries: VecDeque<HeartbeatEntry>,
}

impl HeartbeatWaiterState {
    fn deliver_ack(&mut self) {
        if let Some(HeartbeatEntry::Tracked { tx, .. }) = self.entries.pop_front() {
            let _ = tx.try_send(Ok(()));
        }
    }

    fn fail_all(&mut self, message: &str) {
        self.fail_all_with(&ControlError::transport(message));
    }

    fn fail_all_with(&mut self, error: &ControlError) {
        for entry in self.entries.drain(..) {
            if let HeartbeatEntry::Tracked { tx, .. } = entry {
                let _ = tx.try_send(Err(error.clone()));
            }
        }
    }

    fn mark_untracked(&mut self, target_id: u64) {
        for entry in &mut self.entries {
            if matches!(entry, HeartbeatEntry::Tracked { id, .. } if *id == target_id) {
                *entry = HeartbeatEntry::Untracked;
                return;
            }
        }
    }

    fn remove_unsent(&mut self, target_id: u64) {
        if let Some(pos) = self
            .entries
            .iter()
            .position(|e| matches!(e, HeartbeatEntry::Tracked { id, .. } if *id == target_id))
        {
            self.entries.remove(pos);
        }
    }
}

struct HeartbeatWaiterGuard {
    waiters: Arc<Mutex<HeartbeatWaiterState>>,
    id: u64,
    active: bool,
}

impl Drop for HeartbeatWaiterGuard {
    fn drop(&mut self) {
        if self.active {
            // The Heartbeat frame is already on the wire; keep its FIFO slot as Untracked so its
            // eventual HeartbeatAck does not steal or misalign a subsequent heartbeat() waiter.
            self.waiters.lock().mark_untracked(self.id);
        }
    }
}

/// Live worker-side control channel connection returned by [`WorkerChannelClient::connect`].
pub struct WorkerChannelClient {
    host: Arc<goose_ir::GlobalContext>,
    memory_budget_bytes: Option<u64>,
    generation: u64,
    rpc_addr: String,
    coord_addr: String,
    queue: Arc<BoundedWsQueue>,
    closed: Arc<AtomicBool>,
    heartbeat_waiters: Arc<Mutex<HeartbeatWaiterState>>,
    coord_session: Arc<TunnelSession>,
    dispatcher: Option<Arc<WorkerTunnelDispatcher>>,
    dispatcher_close_lock: Arc<Mutex<()>>,
    cancel_pool: Arc<crate::jobs::ControlPool>,
    reader_task: Option<tokio::task::JoinHandle<()>>,
    writer_task: Option<tokio::task::JoinHandle<()>>,
}

impl WorkerChannelClient {
    /// Connects outbound to `<coordinator_url>/api/v1/internal/worker/channel`, completes the
    /// `Hello`/`Registered` handshake, and starts pumping stage & scan-credit RPCs.
    pub async fn connect(
        worker: &WorkerNode,
        cfg: &WorkerChannelConfig,
    ) -> exn::Result<Self, ControlError> {
        Self::connect_with_timeouts(worker, cfg, WorkerChannelTimeouts::default()).await
    }

    /// Connects outbound with explicit liveness and queue bounds.
    pub async fn connect_with_timeouts(
        worker: &WorkerNode,
        cfg: &WorkerChannelConfig,
        timeouts: WorkerChannelTimeouts,
    ) -> exn::Result<Self, ControlError> {
        Self::connect_with_global(worker, cfg, timeouts, Arc::clone(worker.host())).await
    }

    /// Connects outbound using an explicit [`goose_ir::GlobalContext`] for timers and cancel pools.
    pub async fn connect_with_global(
        worker: &WorkerNode,
        cfg: &WorkerChannelConfig,
        timeouts: WorkerChannelTimeouts,
        global: Arc<goose_ir::GlobalContext>,
    ) -> exn::Result<Self, ControlError> {
        let base = cfg.coordinator_url.trim_end_matches('/');
        let channel_url = format!("{base}/api/v1/internal/worker/channel");
        let auth_header = cfg.auth_token.as_deref().map(|t| format!("Bearer {t}"));
        let mut headers = Vec::new();
        if let Some(auth) = auth_header.as_deref() {
            headers.push(("Authorization", auth));
        }
        let ws = connect_websocket(&channel_url, &headers, timeouts.hello_timeout).await?;
        let (mut reader, mut writer) = ws.into_split();

        let hello = encode_control_frame(&WorkerChannelClientMsg::Hello {
            worker_id: cfg.worker_id.clone(),
            instance_id: worker.instance_id(),
            cpu_cores: worker.cpu_cores(),
            slot_capacity: worker.slot_capacity(),
            memory_budget_bytes: cfg.memory_budget_bytes,
            direct_tcp_addr: cfg.direct_tcp_addr.clone(),
            http_addr: cfg.http_addr.clone(),
            protocol_version: Some(crate::cluster::WORKER_PROTOCOL_VERSION),
            engine_version: Some(crate::cluster::ENGINE_VERSION.to_owned()),
            git_sha: Some(crate::cluster::GIT_SHA.to_owned()),
        })?;
        writer
            .write_binary_timeout(&hello, timeouts.write_timeout)
            .await?;

        let ack = reader
            .read_message_timeout(64 * 1024, timeouts.hello_timeout)
            .await
            .map_err(|e| {
                if e.code == goose_ir::ErrorCode::Timeout {
                    ControlError::transport("Timed out waiting for coordinator registration").into()
                } else {
                    e
                }
            })?;
        let WsMessage::Binary(ack_frame) = ack else {
            exn::bail!(ControlError::transport(
                "Coordinator closed channel before registration"
            ));
        };
        let (call_id, kind, payload) =
            decode_tunnel_frame(&ack_frame).map_err(ControlError::from_distributed)?;
        if call_id != 0 || kind != TUNNEL_FRAME_CONTROL {
            exn::bail!(ControlError::transport(
                "Unexpected non-control frame during worker registration"
            ));
        }
        let (generation, rpc_addr) = match serde_json::from_slice::<WorkerChannelServerMsg>(payload)
            .map_err(|e| ControlError::transport(format!("Invalid registration reply JSON: {e}")))?
        {
            WorkerChannelServerMsg::Registered {
                generation,
                rpc_addr,
            } => (generation, rpc_addr),
            WorkerChannelServerMsg::Error { message, code } => {
                exn::bail!(peer_error(
                    code.as_deref(),
                    message,
                    goose_ir::ErrorCode::CasConflict,
                ));
            }
            _ => exn::bail!(ControlError::transport(
                "Unexpected server control message during worker registration"
            )),
        };

        let queue = BoundedWsQueue::new(Arc::clone(&global), timeouts.outbound_queue_capacity);
        let closed = Arc::new(AtomicBool::new(false));
        let heartbeat_waiters: Arc<Mutex<HeartbeatWaiterState>> =
            Arc::new(Mutex::new(HeartbeatWaiterState::default()));
        let send_tx = bounded_tunnel_sender(
            Arc::clone(&queue),
            timeouts.outbound_send_timeout,
            Arc::clone(&closed),
        );
        let coord_session = TunnelSession::new_worker_client(Arc::clone(&send_tx));
        let coord_addr = tunnel_coordinator_addr(&rpc_addr);
        register_worker_tunnel_in(&global, coord_addr.clone(), Arc::clone(&coord_session));
        let dispatcher = Arc::new(worker.tunnel_dispatcher(send_tx));
        let dispatcher_close_lock = Arc::new(Mutex::new(()));

        let writer_waiters = Arc::clone(&heartbeat_waiters);
        let writer_task = spawn_ws_writer_loop(
            writer,
            WsWriterContext {
                global: Arc::clone(&global),
                queue: Arc::clone(&queue),
                closed: Arc::clone(&closed),
                session: Arc::clone(&coord_session),
                timeouts,
                worker_log_id: None,
            },
            move || {
                writer_waiters
                    .lock()
                    .fail_all("Worker control channel writer closed");
            },
        );

        // An outbound worker runs independently of any coordinator instance.
        let cancel_pool = crate::jobs::ControlPool::cancel(&global);
        let reader_pool = cancel_pool.clone();
        let reader_queue = Arc::clone(&queue);
        let reader_closed = Arc::clone(&closed);
        let reader_waiters = Arc::clone(&heartbeat_waiters);
        let reader_host = Arc::clone(&global);
        let reader_coord = Arc::clone(&coord_session);
        let reader_coord_addr = coord_addr.clone();
        let reader_dispatcher = Arc::clone(&dispatcher);
        let reader_close_lock = Arc::clone(&dispatcher_close_lock);
        let reader_task = tokio::spawn(global.scope(async move {
            let mut graceful_close = false;
            loop {
                if reader_closed.load(Ordering::Acquire) {
                    break;
                }
                let msg = match reader
                    .read_message_timeout(MAX_TUNNEL_MESSAGE_BYTES, timeouts.read_idle_timeout)
                    .await
                {
                    Ok(msg) => msg,
                    Err(err) => {
                        if err.code == goose_ir::ErrorCode::Timeout {
                            log::warn!(
                                "Worker control channel timed out after {:?} without coordinator frames/pong; closing for reconnect",
                                timeouts.read_idle_timeout
                            );
                        }
                        break;
                    }
                };
                match msg {
                    WsMessage::Close => {
                        graceful_close = true;
                        break;
                    }
                    WsMessage::Ping(payload) => {
                        if !reader_queue.push_pong(payload) {
                            break;
                        }
                    }
                    WsMessage::Pong(_) => {}
                    WsMessage::Binary(frame) => {
                        let Ok((call_id, kind, payload)) = decode_tunnel_frame(&frame) else {
                            break;
                        };
                        if call_id == 0 && kind == TUNNEL_FRAME_CONTROL {
                            match serde_json::from_slice::<WorkerChannelServerMsg>(payload) {
                                Ok(WorkerChannelServerMsg::HeartbeatAck) => {
                                    reader_waiters.lock().deliver_ack();
                                    continue;
                                }
                                Ok(WorkerChannelServerMsg::DrainAck) => continue,
                                Ok(WorkerChannelServerMsg::Error { message, code }) => {
                                    reader_waiters.lock().fail_all_with(&peer_error(
                                        code.as_deref(),
                                        message,
                                        goose_ir::ErrorCode::Transport,
                                    ));
                                    break;
                                }
                                Ok(WorkerChannelServerMsg::Registered { .. }) | Err(_) => continue,
                            }
                        }
                        if kind == TUNNEL_FRAME_REPLY && call_id.is_multiple_of(2) {
                            reader_coord.deliver_reply_slice(call_id, payload);
                        } else if reader_dispatcher.dispatch_frame(&frame).is_err() {
                            break;
                        }
                    }
                }
            }
            reader_closed.store(true, Ordering::Release);
            reader_waiters
                .lock()
                .fail_all("Coordinator control channel closed");
            reader_coord.close("Coordinator control channel closed");
            unregister_worker_tunnel_in(&reader_host, &reader_coord_addr, &reader_coord);
            // Close the outbound queue BEFORE joining dispatcher worker threads so any
            // stage/data thread blocked in `push_data_blocking` wakes immediately.
            if graceful_close {
                reader_queue.close_with_frame();
            } else {
                reader_queue.close_abort();
            }
            let _ = reader_pool.run(Default::default(), move || {
                let _guard = reader_close_lock.lock();
                reader_dispatcher.close();
            })
            .await;
        }));

        Ok(Self {
            host: global,
            memory_budget_bytes: cfg.memory_budget_bytes,
            generation,
            rpc_addr,
            coord_addr,
            queue,
            closed,
            heartbeat_waiters,
            coord_session,
            dispatcher: Some(dispatcher),
            dispatcher_close_lock,
            cancel_pool,
            reader_task: Some(reader_task),
            writer_task: Some(writer_task),
        })
    }

    pub fn generation(&self) -> u64 {
        self.generation
    }

    pub fn rpc_addr(&self) -> &str {
        &self.rpc_addr
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
            || self.coord_session.is_closed()
            || self
                .reader_task
                .as_ref()
                .is_some_and(tokio::task::JoinHandle::is_finished)
            || self
                .writer_task
                .as_ref()
                .is_some_and(tokio::task::JoinHandle::is_finished)
    }

    /// Sends a heartbeat frame and waits up to `timeout` for the coordinator's real
    /// `HeartbeatAck` response. Marks the channel closed on timeout or coordinator error so the
    /// worker reconnects promptly.
    pub async fn heartbeat(
        &self,
        active_tasks: usize,
        cpu_cores: usize,
        cache: Option<goose_io::caching::CacheStats>,
        timeout: Duration,
    ) -> exn::Result<(), ControlError> {
        if self.is_closed() {
            exn::bail!(ControlError::transport("Worker control channel is closed"));
        }
        let frame = encode_control_frame(&WorkerChannelClientMsg::Heartbeat {
            generation: self.generation,
            active_tasks,
            cpu_cores: Some(cpu_cores),
            memory_budget_bytes: self.memory_budget_bytes,
            cache,
        })?;
        let (ack_tx, mut ack_rx) = mpsc::bounded::<Result<(), ControlError>>(1);
        let waiter_id = {
            let mut waiters = self.heartbeat_waiters.lock();
            if self.is_closed() {
                exn::bail!(ControlError::transport("Worker control channel is closed"));
            }
            waiters.next_id = waiters.next_id.wrapping_add(1);
            let id = waiters.next_id;
            waiters
                .entries
                .push_back(HeartbeatEntry::Tracked { id, tx: ack_tx });
            if !self.queue.push_control(OutboundWs::Binary(frame)) {
                waiters.remove_unsent(id);
                drop(waiters);
                self.mark_unhealthy("Failed to enqueue worker heartbeat");
                exn::bail!(ControlError::transport(
                    "Worker control channel is closed or congested"
                ));
            }
            id
        };
        let mut guard = HeartbeatWaiterGuard {
            waiters: Arc::clone(&self.heartbeat_waiters),
            id: waiter_id,
            active: true,
        };
        let res = ws_timeout(timeout, ack_rx.recv()).await;
        match res {
            Ok(Ok(Ok(()))) => {
                guard.active = false;
                Ok(())
            }
            Ok(Ok(Err(err))) => {
                guard.active = false;
                self.mark_unhealthy("Coordinator rejected worker heartbeat");
                Err(err.into())
            }
            Ok(Err(_)) => {
                guard.active = false;
                self.mark_unhealthy("Coordinator closed channel before HeartbeatAck");
                exn::bail!(ControlError::transport(
                    "Coordinator closed channel before HeartbeatAck"
                ));
            }
            Err(_) => {
                guard.active = false;
                self.mark_unhealthy("Timed out waiting for coordinator HeartbeatAck");
                exn::bail!(ControlError::timeout(
                    "Timed out waiting for coordinator HeartbeatAck"
                ));
            }
        }
    }

    fn mark_unhealthy(&self, reason: &str) {
        self.closed.store(true, Ordering::Release);
        self.coord_session.close(reason);
        unregister_worker_tunnel_in(&self.host, &self.coord_addr, &self.coord_session);
        self.heartbeat_waiters.lock().fail_all(reason);
        self.queue.close_abort();
    }

    pub fn send_heartbeat(
        &self,
        active_tasks: usize,
        cpu_cores: usize,
        cache: Option<goose_io::caching::CacheStats>,
    ) -> exn::Result<(), ControlError> {
        if self.is_closed() {
            exn::bail!(ControlError::transport("Worker control channel is closed"));
        }
        let frame = encode_control_frame(&WorkerChannelClientMsg::Heartbeat {
            generation: self.generation,
            active_tasks,
            cpu_cores: Some(cpu_cores),
            memory_budget_bytes: self.memory_budget_bytes,
            cache,
        })?;
        let mut waiters = self.heartbeat_waiters.lock();
        if self.is_closed() {
            exn::bail!(ControlError::transport("Worker control channel is closed"));
        }
        if !self.queue.push_control(OutboundWs::Binary(frame)) {
            drop(waiters);
            self.mark_unhealthy("Worker control channel is closed or congested");
            exn::bail!(ControlError::transport(
                "Worker control channel is closed or congested"
            ));
        }
        waiters.entries.push_back(HeartbeatEntry::Untracked);
        Ok(())
    }

    pub fn send_drain(&self) -> exn::Result<(), ControlError> {
        let frame = encode_control_frame(&WorkerChannelClientMsg::Drain {
            generation: self.generation,
        })?;
        if !self.queue.push_control(OutboundWs::Binary(frame)) {
            exn::bail!(ControlError::transport(
                "Worker control channel is closed or congested"
            ));
        }
        Ok(())
    }

    pub async fn close(mut self) {
        self.closed.store(true, Ordering::Release);
        self.queue.close_with_frame();
        self.coord_session.close("Worker shutting down");
        unregister_worker_tunnel_in(&self.host, &self.coord_addr, &self.coord_session);
        self.heartbeat_waiters
            .lock()
            .fail_all("Worker shutting down");
        if let Some(writer) = self.writer_task.take() {
            let writer_abort = writer.abort_handle();
            if ws_timeout(Duration::from_secs(2), writer).await.is_err() {
                writer_abort.abort();
            }
        }
        if let Some(reader) = self.reader_task.take() {
            reader.abort();
            let _ = reader.await;
        }
        self.queue.close_abort();
        if let Some(dispatcher) = self.dispatcher.take() {
            let close_lock = Arc::clone(&self.dispatcher_close_lock);
            let _ = self
                .cancel_pool
                .run(Default::default(), move || {
                    let _guard = close_lock.lock();
                    dispatcher.close();
                })
                .await;
        }
    }
}

impl Drop for WorkerChannelClient {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        self.coord_session.close("Worker control channel dropped");
        unregister_worker_tunnel_in(&self.host, &self.coord_addr, &self.coord_session);
        self.heartbeat_waiters
            .lock()
            .fail_all("Worker control channel dropped");
        self.queue.close_abort();
        if let Some(reader) = self.reader_task.take() {
            reader.abort();
        }
        if let Some(writer) = self.writer_task.take() {
            writer.abort();
        }
        if let Some(dispatcher) = self.dispatcher.take() {
            let close_lock = Arc::clone(&self.dispatcher_close_lock);
            self.cancel_pool.submit(Default::default(), move || {
                let _guard = close_lock.lock();
                dispatcher.close();
            });
        }
    }
}
