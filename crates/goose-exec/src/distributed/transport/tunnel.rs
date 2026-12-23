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

//! Multiplexed logical RPC tunnel over worker-initiated bidirectional transport streams.

use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fastant::Instant;
use goose_vector::QueryDeadline;
use parking_lot::Condvar;
use parking_lot::Mutex;

use super::CONNECT_TIMEOUT;
use super::MAX_FRAME_BYTES;
use super::client::ResultReceiver;
use crate::distributed::DistributedError;
use crate::distributed::protocol::WireMessage;
use crate::distributed::result_stream;

/// Logical address scheme for workers connected via an outbound control-plane channel.
pub const TUNNEL_ADDR_PREFIX: &str = "tunnel://";
/// Prefix of the logical coordinator endpoint used by tunnel workers for scan-credit RPCs.
pub const TUNNEL_COORDINATOR_ADDR: &str = "tunnel://coordinator";

/// Builds the worker-scoped coordinator tunnel address for bidirectional scan-credit RPCs.
pub fn tunnel_coordinator_addr(worker_addr: &str) -> String {
    format!("{TUNNEL_COORDINATOR_ADDR}#{worker_addr}")
}

/// Binary tunnel frame kinds carried inside each multiplexed transport message.
pub const TUNNEL_FRAME_REQUEST: u8 = 0;
pub const TUNNEL_FRAME_REPLY: u8 = 1;
pub const TUNNEL_FRAME_CONTROL: u8 = 2;

const TUNNEL_HEADER_BYTES: usize = 9;
const MAX_INFLIGHT_CALLS: usize = 4096;

/// Returns `true` when `addr` refers to a worker-initiated control tunnel rather than a TCP socket.
pub fn is_tunnel_addr(addr: &str) -> bool {
    addr.starts_with(TUNNEL_ADDR_PREFIX)
}

/// Encodes a `[call_id: u64 LE][kind: u8][payload]` tunnel frame.
pub fn encode_tunnel_frame(call_id: u64, kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(TUNNEL_HEADER_BYTES + payload.len());
    out.extend_from_slice(&call_id.to_le_bytes());
    out.push(kind);
    out.extend_from_slice(payload);
    out
}

/// Decodes a `[call_id: u64 LE][kind: u8][payload]` tunnel frame.
pub fn decode_tunnel_frame(frame: &[u8]) -> exn::Result<(u64, u8, &[u8]), DistributedError> {
    if frame.len() < TUNNEL_HEADER_BYTES {
        exn::bail!(DistributedError::transport(
            "Truncated control tunnel frame"
        ));
    }
    let call_id = u64::from_le_bytes(frame[..8].try_into().expect("8-byte call_id"));
    let kind = frame[8];
    Ok((call_id, kind, &frame[TUNNEL_HEADER_BYTES..]))
}

/// Callback pushing an encoded tunnel frame onto the underlying async transport writer.
pub type TunnelSender = Arc<dyn Fn(Vec<u8>) -> bool + Send + Sync>;

struct AdmittedFrame {
    payload: Vec<u8>,
    reservation: Option<crate::MemoryReservation>,
}

#[derive(Default)]
struct PendingState {
    queue: VecDeque<Result<AdmittedFrame, DistributedError>>,
    closed: Option<String>,
}

/// Synchronization cell for one logical in-flight tunnel RPC or streaming call.
#[derive(Default)]
pub struct PendingCall {
    admission_pool: Option<Arc<crate::MemoryPool>>,
    state: Mutex<PendingState>,
    wake: Condvar,
}

impl PendingCall {
    /// Creates a pending call that reserves inbound reply bytes against `admission_pool`
    /// at tunnel ingress before enqueueing any payload.
    pub fn with_pool(admission_pool: Option<Arc<crate::MemoryPool>>) -> Self {
        Self {
            admission_pool,
            state: Mutex::default(),
            wake: Condvar::new(),
        }
    }

    fn reserve_ingress(
        &self,
        len: usize,
    ) -> Result<Option<crate::MemoryReservation>, DistributedError> {
        if len > MAX_FRAME_BYTES {
            return Err(DistributedError::transport(format!(
                "Tunnel reply exceeds {MAX_FRAME_BYTES} bytes"
            )));
        }
        let Some(pool) = &self.admission_pool else {
            return Ok(None);
        };
        let mut res = crate::MemoryReservation::new(Some(Arc::clone(pool)), "Tunnel RPC reply");
        res.try_grow(len)
            .map_err(|e| DistributedError::from_exec_value(&e))?;
        Ok(Some(res))
    }

    pub fn push(&self, payload: Vec<u8>) {
        match self.reserve_ingress(payload.len()) {
            Ok(reservation) => {
                let mut state = self.state.lock();
                if state.closed.is_none() {
                    state.queue.push_back(Ok(AdmittedFrame {
                        payload,
                        reservation,
                    }));
                    self.wake.notify_one();
                } else {
                    drop(state);
                    drop(payload);
                    drop(reservation);
                }
            }
            Err(err) => {
                drop(payload);
                let mut state = self.state.lock();
                if state.closed.is_none() {
                    state.queue.push_back(Err(err));
                    self.wake.notify_one();
                }
            }
        }
    }

    /// Reserves receive-pool budget from `payload.len()` before allocating a heap copy
    /// or enqueuing it on this call.
    pub fn push_slice(&self, payload: &[u8]) {
        match self.reserve_ingress(payload.len()) {
            Ok(reservation) => {
                let owned = payload.to_vec();
                let mut state = self.state.lock();
                if state.closed.is_none() {
                    state.queue.push_back(Ok(AdmittedFrame {
                        payload: owned,
                        reservation,
                    }));
                    self.wake.notify_one();
                } else {
                    drop(state);
                    drop(owned);
                    drop(reservation);
                }
            }
            Err(err) => {
                let mut state = self.state.lock();
                if state.closed.is_none() {
                    state.queue.push_back(Err(err));
                    self.wake.notify_one();
                }
            }
        }
    }

    pub fn close(&self, reason: String) {
        let dropped = {
            let mut state = self.state.lock();
            state.closed.get_or_insert(reason);
            let dropped = std::mem::take(&mut state.queue);
            self.wake.notify_all();
            dropped
        };
        drop(dropped);
    }

    fn recv_before(
        &self,
        deadline: Instant,
        cancelled: Option<&AtomicBool>,
        shutdown: Option<&AtomicBool>,
    ) -> exn::Result<AdmittedFrame, DistributedError> {
        let mut state = self.state.lock();
        loop {
            if let Some(entry) = state.queue.pop_front() {
                return entry.map_err(exn::Exn::new);
            }
            if let Some(reason) = &state.closed {
                exn::bail!(DistributedError::transport(reason.clone()));
            }
            if cancelled.is_some_and(|c| c.load(Ordering::Acquire))
                || shutdown.is_some_and(|s| s.load(Ordering::Acquire))
                || QueryDeadline::current().remaining_ms() == Some(0)
                || goose_vector::io_scheduler::interrupted()
            {
                exn::bail!(DistributedError::cancelled("Control tunnel call cancelled"));
            }
            let now = Instant::now();
            if now >= deadline {
                exn::bail!(DistributedError::transport(
                    "Timed out waiting for worker response over control tunnel"
                ));
            }
            let remaining = deadline.saturating_duration_since(now);
            let wait = remaining.min(Duration::from_millis(50));
            self.wake.wait_for(&mut state, wait);
        }
    }
}

/// Worker-side streaming channel used by `result_stream::sender` over a control tunnel.
pub struct TunnelResultChannel {
    call_id: u64,
    send_tx: TunnelSender,
    rx: Arc<PendingCall>,
}

impl TunnelResultChannel {
    pub(crate) fn new(call_id: u64, send_tx: TunnelSender, rx: Arc<PendingCall>) -> Self {
        Self {
            call_id,
            send_tx,
            rx,
        }
    }

    pub(crate) fn send_batch(&self, msg: &WireMessage) -> exn::Result<(), DistributedError> {
        let payload = msg.encode();
        if payload.len() > MAX_FRAME_BYTES {
            exn::bail!(DistributedError::transport(format!(
                "Tunnel frame exceeds {MAX_FRAME_BYTES} bytes"
            )));
        }
        let frame = encode_tunnel_frame(self.call_id, TUNNEL_FRAME_REPLY, &payload);
        if !(self.send_tx)(frame) {
            exn::bail!(DistributedError::cancelled(
                "Root result consumer disconnected"
            ));
        }
        Ok(())
    }

    pub(crate) fn wait_credit(
        &self,
        cancelled: &AtomicBool,
        shutdown: Option<&AtomicBool>,
    ) -> exn::Result<(), DistributedError> {
        let deadline = Instant::now() + Duration::from_secs(30);
        let frame = self.rx.recv_before(deadline, Some(cancelled), shutdown)?;
        match WireMessage::decode(&frame.payload)? {
            WireMessage::ResultCredit => Ok(()),
            WireMessage::StopResultStream => {
                exn::bail!(DistributedError::cancelled("Root result consumer stopped"))
            }
            _ => exn::bail!(DistributedError::data_corruption(
                "Unexpected root result acknowledgement"
            )),
        }
    }
}

#[derive(Default)]
struct SessionState {
    pending: HashMap<u64, Arc<PendingCall>>,
    closed: Option<String>,
}

/// Coordinator-side multiplexed RPC session backed by one worker-initiated WebSocket channel.
pub struct TunnelSession {
    next_call_id: AtomicU64,
    send_tx: TunnelSender,
    state: Mutex<SessionState>,
}

struct PendingGuard<'a> {
    session: &'a TunnelSession,
    call_id: u64,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        self.session.state.lock().pending.remove(&self.call_id);
    }
}

impl TunnelSession {
    /// Creates a coordinator-side session (odd call IDs: 1, 3, 5, ...).
    pub fn new(send_tx: TunnelSender) -> Arc<Self> {
        Arc::new(Self {
            next_call_id: AtomicU64::new(1),
            send_tx,
            state: Mutex::new(SessionState::default()),
        })
    }

    /// Creates a worker-side outbound session to the coordinator (even call IDs: 2, 4, 6, ...).
    pub fn new_worker_client(send_tx: TunnelSender) -> Arc<Self> {
        Arc::new(Self {
            next_call_id: AtomicU64::new(2),
            send_tx,
            state: Mutex::new(SessionState::default()),
        })
    }

    /// Delivers a reply or streaming frame sent by the worker for `call_id`.
    pub fn deliver_reply(&self, call_id: u64, payload: Vec<u8>) {
        let target = self.state.lock().pending.get(&call_id).cloned();
        if let Some(call) = target {
            call.push(payload);
        }
    }

    /// Delivers a reply or streaming frame from a borrowed buffer, admitting memory budget
    /// against the pending call's receive pool before allocating or enqueueing a copy.
    pub fn deliver_reply_slice(&self, call_id: u64, payload: &[u8]) {
        let target = self.state.lock().pending.get(&call_id).cloned();
        if let Some(call) = target {
            call.push_slice(payload);
        }
    }

    /// Closes this session and wakes every in-flight RPC immediately.
    pub fn close(&self, reason: impl Into<String>) {
        let reason = reason.into();
        let waiters: Vec<_> = {
            let mut state = self.state.lock();
            state.closed.get_or_insert_with(|| reason.clone());
            state.pending.drain().map(|(_, call)| call).collect()
        };
        for call in waiters {
            call.close(reason.clone());
        }
    }

    pub fn is_closed(&self) -> bool {
        self.state.lock().closed.is_some()
    }

    /// Sends a `WireMessage::ping()` over the tunnel and waits for `WireMessage::Pong`.
    pub(super) fn probe(&self, addr: &str) -> exn::Result<(), DistributedError> {
        let payload = WireMessage::ping().encode();
        let reply = self.call_rpc(addr, &payload, CONNECT_TIMEOUT, None, None)?;
        match reply {
            WireMessage::Pong { .. } => Ok(()),
            WireMessage::Error {
                code,
                message,
                report,
            } => {
                let mut err = DistributedError::new(code, message);
                if let Some(rep) = report {
                    err = err.with_report(*rep);
                }
                Err(err.into())
            }
            _ => exn::bail!(DistributedError::transport(
                "Unexpected health check response"
            )),
        }
    }

    pub(super) fn call_rpc(
        &self,
        addr: &str,
        payload: &[u8],
        timeout: Duration,
        mut output: Option<ResultReceiver<'_>>,
        receive_pool: Option<&Arc<crate::MemoryPool>>,
    ) -> exn::Result<WireMessage, DistributedError> {
        if payload.len() > MAX_FRAME_BYTES {
            exn::bail!(DistributedError::transport(format!(
                "Worker {addr}: RPC frame exceeds {MAX_FRAME_BYTES} bytes"
            )));
        }
        let call_id = self.next_call_id.fetch_add(2, Ordering::Relaxed);
        let admission_pool = receive_pool
            .or_else(|| output.as_ref().map(|receiver| &receiver.pool))
            .cloned();
        let pending = Arc::new(PendingCall::with_pool(admission_pool));
        {
            let mut state = self.state.lock();
            if let Some(reason) = &state.closed {
                exn::bail!(DistributedError::transport(format!(
                    "Worker {addr}: {reason}"
                )));
            }
            if state.pending.len() >= MAX_INFLIGHT_CALLS {
                exn::bail!(DistributedError::new(
                    goose_ir::ErrorCode::QuotaExceeded,
                    format!("Worker {addr}: too many concurrent tunnel RPCs")
                ));
            }
            state.pending.insert(call_id, Arc::clone(&pending));
        }
        let _guard = PendingGuard {
            session: self,
            call_id,
        };

        let frame = encode_tunnel_frame(call_id, TUNNEL_FRAME_REQUEST, payload);
        if !(self.send_tx)(frame) {
            exn::bail!(DistributedError::transport(format!(
                "Worker {addr}: control tunnel closed"
            )));
        }

        let effective_timeout = QueryDeadline::current().cap(timeout);
        if effective_timeout.is_zero() {
            exn::bail!(DistributedError::new(
                goose_ir::ErrorCode::Cancelled,
                "Query deadline expired"
            ));
        }
        let deadline = Instant::now() + effective_timeout;

        loop {
            let AdmittedFrame {
                payload: raw,
                reservation,
            } = pending
                .recv_before(deadline, None, None)
                .map_err(|e| super::client::prefix_worker_error(addr, e))?;
            if raw.len() > MAX_FRAME_BYTES {
                exn::bail!(DistributedError::transport(format!(
                    "Worker {addr}: tunnel reply exceeds {MAX_FRAME_BYTES} bytes"
                )));
            }
            let reply = WireMessage::decode(&raw)
                .map_err(|e| super::client::prefix_worker_error(addr, e))?;
            drop(raw);
            drop(reservation);
            let WireMessage::StageResultBatch { bytes } = reply else {
                return Ok(reply);
            };
            let Some(receiver) = output.as_mut() else {
                exn::bail!(DistributedError::data_corruption(
                    "Unrequested result stream"
                ));
            };
            if let Err(err) =
                result_stream::deliver(receiver.sink, Arc::clone(&receiver.pool), bytes)
            {
                (receiver.on_failure)(&err);
                let stop = encode_tunnel_frame(
                    call_id,
                    TUNNEL_FRAME_REPLY,
                    &WireMessage::StopResultStream.encode(),
                );
                let _ = (self.send_tx)(stop);
                return Err(err);
            }
            let credit = encode_tunnel_frame(
                call_id,
                TUNNEL_FRAME_REPLY,
                &WireMessage::ResultCredit.encode(),
            );
            if !(self.send_tx)(credit) {
                exn::bail!(DistributedError::transport(format!(
                    "Worker {addr}: control tunnel closed while streaming results"
                )));
            }
        }
    }
}

/// Registers a coordinator-side worker control tunnel in the current execution context's RPC pool.
pub fn register_worker_tunnel(addr: String, session: Arc<TunnelSession>) {
    crate::ExecGlobalContext::current()
        .rpc_pool()
        .register_tunnel(addr, session);
}

/// Unregisters a coordinator-side worker control tunnel if the registered session matches
/// `session`.
pub fn unregister_worker_tunnel(addr: &str, session: &Arc<TunnelSession>) {
    crate::ExecGlobalContext::current()
        .rpc_pool()
        .unregister_tunnel(addr, session);
}

/// Dispatches an inbound worker-initiated RPC (such as `ChargeScanBytes`) arriving on the
/// coordinator side of a worker control tunnel.
pub fn dispatch_coordinator_tunnel_request(
    expected_worker_addr: &str,
    call_id: u64,
    payload: &[u8],
) -> Vec<u8> {
    let reply = match WireMessage::decode(payload) {
        Ok(WireMessage::ChargeScanBytes {
            job_id,
            worker,
            bytes,
            desired_bytes,
            refund_bytes,
        }) => {
            if worker != expected_worker_addr {
                WireMessage::error(
                    goose_ir::ErrorCode::AccessDenied,
                    "Scan credit worker identity does not match tunnel",
                )
            } else {
                crate::ExecGlobalContext::current()
                    .rpc_pool()
                    .dispatch_tunnel_credit(
                        job_id,
                        WireMessage::ChargeScanBytes {
                            job_id,
                            worker,
                            bytes,
                            desired_bytes,
                            refund_bytes,
                        },
                    )
            }
        }
        Ok(_) => WireMessage::error(
            goose_ir::ErrorCode::AccessDenied,
            "Unsupported worker-initiated tunnel RPC",
        ),
        Err(e) => WireMessage::error(e.code, e.message.clone()),
    };
    encode_tunnel_frame(call_id, TUNNEL_FRAME_REPLY, &reply.encode())
}
