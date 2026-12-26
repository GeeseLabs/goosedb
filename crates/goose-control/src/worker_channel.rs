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

//! Worker-initiated outbound WebSocket control channel (`GET /api/v1/internal/worker/channel`).
//!
//! Workers behind NAT, proxies, or serverless container boundaries connect outbound to the
//! coordinator's HTTP/HTTPS endpoint over RFC 6455 WebSocket. Coordinator-to-worker stage RPCs,
//! streaming results, heartbeats, drain signals, and worker-to-coordinator scan-credit debits
//! multiplex over this single authenticated bidirectional channel.

use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::event::ManualResetEvent;
use asyncband::mpsc;
use goose_exec::WorkerNode;
use goose_exec::distributed::transport::TUNNEL_FRAME_CONTROL;
use goose_exec::distributed::transport::TUNNEL_FRAME_REPLY;
use goose_exec::distributed::transport::TUNNEL_FRAME_REQUEST;
use goose_exec::distributed::transport::TunnelSender;
use goose_exec::distributed::transport::TunnelSession;
use goose_exec::distributed::transport::decode_tunnel_frame;
use goose_exec::distributed::transport::dispatch_coordinator_tunnel_request;
use goose_exec::distributed::transport::encode_tunnel_frame;
use goose_exec::distributed::transport::register_worker_tunnel;
use goose_exec::distributed::transport::tunnel_coordinator_addr;
use goose_exec::distributed::transport::unregister_worker_tunnel;
use goose_io::websocket::WsMessage;
use goose_io::websocket::WsRole;
use goose_io::websocket::WsStream;
use goose_io::websocket::connect_websocket;
use goose_io::websocket::websocket_accept_key;
use parking_lot::Condvar;
use parking_lot::Mutex;
use serde::Deserialize;
use serde::Serialize;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use crate::ControlError;
use crate::ControlPlane;
use crate::cluster::TunnelWorkerRegistration;
use crate::http_protocol::ParsedHttpRequest;

const MAX_TUNNEL_MESSAGE_BYTES: usize = 256 * 1024 * 1024;
const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const READ_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const WRITE_TIMEOUT: Duration = Duration::from_secs(20);
const OUTBOUND_SEND_TIMEOUT: Duration = Duration::from_secs(10);
/// Default bounded frame capacity for each direction of a WebSocket worker tunnel.
pub const WS_OUTBOUND_QUEUE_CAPACITY: usize = 256;

/// Liveness and backpressure bounds for a WebSocket worker control channel.
#[derive(Debug, Clone, Copy)]
pub struct WorkerChannelTimeouts {
    pub hello_timeout: Duration,
    pub keepalive_interval: Duration,
    pub read_idle_timeout: Duration,
    pub write_timeout: Duration,
    pub outbound_send_timeout: Duration,
    pub outbound_queue_capacity: usize,
}

impl Default for WorkerChannelTimeouts {
    fn default() -> Self {
        Self {
            hello_timeout: HELLO_TIMEOUT,
            keepalive_interval: KEEPALIVE_INTERVAL,
            read_idle_timeout: READ_IDLE_TIMEOUT,
            write_timeout: WRITE_TIMEOUT,
            outbound_send_timeout: OUTBOUND_SEND_TIMEOUT,
            outbound_queue_capacity: WS_OUTBOUND_QUEUE_CAPACITY,
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn configure_ws_tcp_keepalive(stream: &TcpStream) {
    use std::os::fd::AsRawFd;

    let fd = stream.as_raw_fd();
    let enable: libc::c_int = 1;
    let idle_secs: libc::c_int = 15;
    let interval_secs: libc::c_int = 5;
    let probe_count: libc::c_int = 3;
    // SAFETY: `fd` is an open socket owned by `stream`, and each value pointer refers to a
    // valid `c_int` matching the documented size for `setsockopt`.
    unsafe {
        let _ = libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_KEEPALIVE,
            (&enable as *const libc::c_int).cast::<libc::c_void>(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
        #[cfg(target_os = "linux")]
        let idle_opt = libc::TCP_KEEPIDLE;
        #[cfg(target_os = "macos")]
        let idle_opt = libc::TCP_KEEPALIVE;
        let _ = libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            idle_opt,
            (&idle_secs as *const libc::c_int).cast::<libc::c_void>(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
        let _ = libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_KEEPINTVL,
            (&interval_secs as *const libc::c_int).cast::<libc::c_void>(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
        let _ = libc::setsockopt(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_KEEPCNT,
            (&probe_count as *const libc::c_int).cast::<libc::c_void>(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        );
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn configure_ws_tcp_keepalive(_stream: &TcpStream) {}

async fn ws_timeout<F: Future>(
    duration: Duration,
    future: F,
) -> Result<F::Output, tokio::time::error::Elapsed> {
    tokio::time::timeout(duration, future).await
}

fn ws_interval(duration: Duration) -> tokio::time::Interval {
    let mut interval = tokio::time::interval(duration);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    interval
}

const MAX_CONTROL_QUEUE_FRAMES: usize = 1024;
const MAX_PRIORITY_CONTROL_PAYLOAD_BYTES: usize = 64 * 1024;

struct BoundedWsQueueState {
    pending_pong: Option<Vec<u8>>,
    control_frames: VecDeque<OutboundWs>,
    data_frames: VecDeque<OutboundWs>,
    closing_gracefully: bool,
    closed: bool,
    pop_waiter: Option<Arc<ManualResetEvent>>,
}

/// Bounded outbound WebSocket frame queue with a strict-priority control lane (`Pong`,
/// `Heartbeat`/`HeartbeatAck`, `Drain`, `ResultCredit`, `CancelJob`/`ClearJob`, and fast error
/// replies) ahead of backpressured bulk data frames so control/liveness traffic never starves
/// or deadlocks `reader_task`.
struct BoundedWsQueue {
    capacity: usize,
    state: Mutex<BoundedWsQueueState>,
    space_available_sync: Condvar,
}

impl BoundedWsQueue {
    fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            capacity: capacity.max(1),
            state: Mutex::new(BoundedWsQueueState {
                pending_pong: None,
                control_frames: VecDeque::new(),
                data_frames: VecDeque::new(),
                closing_gracefully: false,
                closed: false,
                pop_waiter: None,
            }),
            space_available_sync: Condvar::new(),
        })
    }

    fn wake_pop_waiter(waiter: &mut Option<Arc<ManualResetEvent>>) {
        if let Some(ev) = waiter.take() {
            ev.set();
        }
    }

    fn close_abort_locked(&self, st: &mut BoundedWsQueueState) {
        st.closed = true;
        st.closing_gracefully = false;
        st.pending_pong = None;
        st.control_frames.clear();
        st.data_frames.clear();
        Self::wake_pop_waiter(&mut st.pop_waiter);
        self.space_available_sync.notify_all();
    }

    /// Coalesces outbound `Pong` frames into a single highest-priority slot without blocking.
    fn push_pong(&self, payload: Vec<u8>) -> bool {
        let mut st = self.state.lock();
        if st.closed || st.closing_gracefully {
            return false;
        }
        st.pending_pong = Some(payload);
        Self::wake_pop_waiter(&mut st.pop_waiter);
        true
    }

    /// Enqueues a high-priority control frame without blocking `reader_task`.
    /// If even the control lane exceeds [`MAX_CONTROL_QUEUE_FRAMES`], aborts the channel
    /// explicitly rather than silently dropping frames.
    fn push_control(&self, msg: OutboundWs) -> bool {
        let mut st = self.state.lock();
        if st.closed || st.closing_gracefully {
            return false;
        }
        if st.control_frames.len() >= MAX_CONTROL_QUEUE_FRAMES {
            log::warn!(
                "WebSocket tunnel control queue exceeded {MAX_CONTROL_QUEUE_FRAMES} frames; aborting unhealthy channel"
            );
            self.close_abort_locked(&mut st);
            return false;
        }
        st.control_frames.push_back(msg);
        Self::wake_pop_waiter(&mut st.pop_waiter);
        true
    }

    fn try_push_data(&self, msg: OutboundWs) -> Result<(), Option<OutboundWs>> {
        let mut st = self.state.lock();
        if st.closed || st.closing_gracefully {
            return Err(None);
        }
        if st.data_frames.len() >= self.capacity {
            return Err(Some(msg));
        }
        st.data_frames.push_back(msg);
        Self::wake_pop_waiter(&mut st.pop_waiter);
        Ok(())
    }

    fn push_data_blocking(&self, msg: OutboundWs, timeout: Duration) -> bool {
        let clock = goose_ir::GlobalContext::current();
        let deadline_ns = clock
            .monotonic_ns()
            .saturating_add(u64::try_from(timeout.as_nanos()).unwrap_or(u64::MAX));
        let mut st = self.state.lock();
        loop {
            if st.closed || st.closing_gracefully {
                return false;
            }
            if st.data_frames.len() < self.capacity {
                st.data_frames.push_back(msg);
                Self::wake_pop_waiter(&mut st.pop_waiter);
                return true;
            }
            let now_ns = clock.monotonic_ns();
            if now_ns >= deadline_ns {
                self.close_abort_locked(&mut st);
                return false;
            }
            let remaining = Duration::from_nanos(deadline_ns - now_ns);
            let _ = self.space_available_sync.wait_for(&mut st, remaining);
        }
    }

    async fn pop(&self) -> Option<OutboundWs> {
        loop {
            let wait = {
                let mut st = self.state.lock();
                if st.closed {
                    return None;
                }
                if let Some(payload) = st.pending_pong.take() {
                    return Some(OutboundWs::Pong(payload));
                }
                if let Some(frame) = st.control_frames.pop_front() {
                    return Some(frame);
                }
                if let Some(frame) = st.data_frames.pop_front() {
                    if st.data_frames.len() < self.capacity {
                        self.space_available_sync.notify_one();
                    }
                    return Some(frame);
                }
                if st.closing_gracefully {
                    st.closed = true;
                    return Some(OutboundWs::Close);
                }
                let ev = Arc::new(ManualResetEvent::new());
                st.pop_waiter = Some(Arc::clone(&ev));
                ev
            };
            wait.wait().await;
        }
    }

    /// Graceful shutdown: finishes queued control/data frames, emits a WebSocket `Close`, and
    /// stops.
    fn close_with_frame(&self) {
        let mut st = self.state.lock();
        if !st.closed && !st.closing_gracefully {
            st.closing_gracefully = true;
            Self::wake_pop_waiter(&mut st.pop_waiter);
            self.space_available_sync.notify_all();
        }
    }

    /// Abrupt shutdown on timeout, write error, or protocol failure: discards pending frames
    /// immediately so `writer_task` exits without draining stale data.
    fn close_abort(&self) {
        let mut st = self.state.lock();
        if !st.closed {
            self.close_abort_locked(&mut st);
        }
    }
}

fn is_priority_tunnel_frame(bytes: &[u8]) -> bool {
    let Ok((_call_id, kind, payload)) = decode_tunnel_frame(bytes) else {
        return true;
    };
    kind == TUNNEL_FRAME_CONTROL
        || (!goose_exec::distributed::protocol::WireMessage::is_bulk_payload(payload)
            && payload.len() <= MAX_PRIORITY_CONTROL_PAYLOAD_BYTES)
}

fn bounded_tunnel_sender(
    queue: Arc<BoundedWsQueue>,
    send_timeout: Duration,
    closed: Arc<AtomicBool>,
) -> TunnelSender {
    Arc::new(move |bytes| {
        if closed.load(Ordering::Acquire) {
            return false;
        }
        if is_priority_tunnel_frame(&bytes) {
            if queue.push_control(OutboundWs::Binary(bytes)) {
                return true;
            }
            closed.store(true, Ordering::Release);
            return false;
        }
        let msg = match queue.try_push_data(OutboundWs::Binary(bytes)) {
            Ok(()) => return true,
            Err(None) => {
                closed.store(true, Ordering::Release);
                return false;
            }
            Err(Some(msg)) => msg,
        };
        if tokio::runtime::Handle::try_current().is_ok() {
            log::warn!(
                "WebSocket tunnel outbound data queue full on async caller; aborting channel"
            );
            closed.store(true, Ordering::Release);
            queue.close_abort();
            return false;
        }
        if queue.push_data_blocking(msg, send_timeout) {
            true
        } else {
            log::warn!(
                "WebSocket tunnel outbound data queue backpressure timed out after {:?}; aborting stalled channel",
                send_timeout
            );
            closed.store(true, Ordering::Release);
            queue.close_abort();
            false
        }
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkerChannelClientMsg {
    Hello {
        worker_id: String,
        instance_id: u64,
        cpu_cores: usize,
        #[serde(default)]
        slot_capacity: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        direct_tcp_addr: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        http_addr: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        protocol_version: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        engine_version: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        git_sha: Option<String>,
    },
    Heartbeat {
        #[serde(with = "crate::cluster::generation_json")]
        generation: u64,
        active_tasks: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cpu_cores: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache: Option<goose_io::caching::CacheStats>,
    },
    Drain {
        #[serde(with = "crate::cluster::generation_json")]
        generation: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkerChannelServerMsg {
    Registered {
        #[serde(with = "crate::cluster::generation_json")]
        generation: u64,
        rpc_addr: String,
    },
    HeartbeatAck,
    DrainAck,
    Error {
        message: String,
    },
}

enum OutboundWs {
    Binary(Vec<u8>),
    Pong(Vec<u8>),
    Close,
}

fn encode_control_frame<T: Serialize>(msg: &T) -> exn::Result<Vec<u8>, ControlError> {
    let body = serde_json::to_vec(msg)
        .map_err(|e| ControlError::internal(format!("Control frame JSON encode error: {e}")))?;
    Ok(encode_tunnel_frame(0, TUNNEL_FRAME_CONTROL, &body))
}

/// Validates WebSocket upgrade headers and returns the `Sec-WebSocket-Accept` value.
pub(crate) fn validate_ws_upgrade(req: &ParsedHttpRequest) -> exn::Result<String, ControlError> {
    if req.headers.contains_key("origin") {
        exn::bail!(ControlError::access_denied(
            "Origin header is not allowed on worker control channel"
        ));
    }
    let upgrade = req
        .headers
        .get("upgrade")
        .map(String::as_str)
        .unwrap_or_default();
    if !upgrade.eq_ignore_ascii_case("websocket") {
        exn::bail!(ControlError::invalid_sql(
            "Expected Upgrade: websocket header"
        ));
    }
    let connection = req
        .headers
        .get("connection")
        .map(String::as_str)
        .unwrap_or_default();
    if !connection
        .split(',')
        .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
    {
        exn::bail!(ControlError::invalid_sql(
            "Expected Connection: Upgrade header"
        ));
    }
    let version = req
        .headers
        .get("sec-websocket-version")
        .map(|s| s.trim())
        .unwrap_or_default();
    if version != "13" {
        exn::bail!(ControlError::invalid_sql(
            "Unsupported Sec-WebSocket-Version (expected 13)"
        ));
    }
    let key = req
        .headers
        .get("sec-websocket-key")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ControlError::invalid_sql("Missing Sec-WebSocket-Key header"))?;
    Ok(websocket_accept_key(key))
}

struct TunnelRegistrationGuard {
    control: ControlPlane,
    worker_id: String,
    tunnel_addr: String,
    generation: u64,
    session: Arc<TunnelSession>,
}

impl Drop for TunnelRegistrationGuard {
    fn drop(&mut self) {
        self.session.close("Worker control channel disconnected");
        let _global = self.control.global.enter();
        unregister_worker_tunnel(&self.tunnel_addr, &self.session);
        self.control.cluster.mark_worker_offline_if_generation(
            &self.worker_id,
            self.generation,
            "tunnel_disconnected",
        );
    }
}

/// Completes the HTTP 101 WebSocket upgrade on the coordinator and serves a connected worker
/// until the channel closes.
pub(crate) async fn accept_worker_channel(
    stream: TcpStream,
    leftover: Vec<u8>,
    accept_key: String,
    control: ControlPlane,
) -> exn::Result<(), ControlError> {
    accept_worker_channel_with_timeouts(
        stream,
        leftover,
        accept_key,
        control,
        WorkerChannelTimeouts::default(),
    )
    .await
}

/// Completes the HTTP 101 WebSocket upgrade with explicit liveness and queue bounds.
pub async fn accept_worker_channel_with_timeouts(
    mut stream: TcpStream,
    leftover: Vec<u8>,
    accept_key: String,
    control: ControlPlane,
    timeouts: WorkerChannelTimeouts,
) -> exn::Result<(), ControlError> {
    let _ = stream.set_nodelay(true);
    configure_ws_tcp_keepalive(&stream);
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept_key}\r\n\
         \r\n"
    );
    ws_timeout(timeouts.write_timeout, async {
        stream.write_all(response.as_bytes()).await?;
        stream.flush().await
    })
    .await
    .map_err(|_| ControlError::timeout("Timed out writing WebSocket 101 response"))?
    .map_err(|e| ControlError::transport(format!("WebSocket 101 write error: {e}")))?;

    let ws = WsStream::new(stream, WsRole::Server, leftover);
    let (mut reader, mut writer) = ws.into_split();

    let hello_msg = reader
        .read_message_timeout(64 * 1024, timeouts.hello_timeout)
        .await
        .map_err(|e| {
            if e.code == goose_ir::ErrorCode::Timeout {
                ControlError::transport("Timed out waiting for worker channel Hello").into()
            } else {
                ControlError::from_io(e)
            }
        })?;
    let WsMessage::Binary(hello_frame) = hello_msg else {
        exn::bail!(ControlError::transport(
            "Expected binary Hello frame on worker control channel"
        ));
    };
    let (call_id, kind, payload) =
        decode_tunnel_frame(&hello_frame).map_err(ControlError::from_distributed)?;
    if call_id != 0 || kind != TUNNEL_FRAME_CONTROL {
        exn::bail!(ControlError::transport(
            "Expected control Hello frame on worker control channel"
        ));
    }
    let WorkerChannelClientMsg::Hello {
        worker_id,
        instance_id,
        cpu_cores,
        slot_capacity,
        direct_tcp_addr,
        http_addr,
        protocol_version,
        engine_version,
        git_sha,
    } = serde_json::from_slice(payload).map_err(|e| {
        ControlError::invalid_sql(format!("Invalid worker channel Hello JSON: {e}"))
    })?
    else {
        exn::bail!(ControlError::invalid_sql(
            "First worker channel message must be Hello"
        ));
    };

    if let Err(err) = crate::cluster::validate_worker_version_with_git_sha(
        &worker_id,
        protocol_version,
        engine_version.as_deref(),
        git_sha.as_deref(),
    ) {
        let err_frame = encode_control_frame(&WorkerChannelServerMsg::Error {
            message: err.message.clone(),
        })?;
        let _ = writer
            .write_binary_timeout(&err_frame, timeouts.write_timeout)
            .await;
        let _ = writer.write_close_timeout(timeouts.write_timeout).await;
        return Err(err);
    }

    let queue = BoundedWsQueue::new(timeouts.outbound_queue_capacity);
    let closed = Arc::new(AtomicBool::new(false));
    let send_tx = bounded_tunnel_sender(
        Arc::clone(&queue),
        timeouts.outbound_send_timeout,
        Arc::clone(&closed),
    );
    let session = TunnelSession::new(send_tx);
    let generation = control.cluster.next_worker_generation();
    let tunnel_addr = format!("tunnel://{worker_id}#{generation}");
    let slots = if slot_capacity > 0 {
        slot_capacity
    } else {
        goose_exec::distributed::worker_capacity(cpu_cores.max(1), None)
    };

    {
        let _global = control.global.enter();
        register_worker_tunnel(tunnel_addr.clone(), Arc::clone(&session));
    }
    let reg_result = control
        .cluster
        .register_tunnel_worker(TunnelWorkerRegistration {
            worker_id: worker_id.clone(),
            tunnel_addr: tunnel_addr.clone(),
            direct_tcp_addr,
            http_addr,
            cpu_cores,
            slot_capacity: slots,
            instance_id,
            generation,
            build: crate::cluster::WorkerBuildInfo::from_registration(
                protocol_version,
                engine_version,
                git_sha,
            ),
        });
    if let Err(err) = reg_result {
        {
            let _global = control.global.enter();
            unregister_worker_tunnel(&tunnel_addr, &session);
        }
        let err_frame = encode_control_frame(&WorkerChannelServerMsg::Error {
            message: err.message.clone(),
        })?;
        let _ = writer
            .write_binary_timeout(&err_frame, timeouts.write_timeout)
            .await;
        let _ = writer.write_close_timeout(timeouts.write_timeout).await;
        return Err(err);
    }

    let _guard = TunnelRegistrationGuard {
        control: control.clone(),
        worker_id: worker_id.clone(),
        tunnel_addr: tunnel_addr.clone(),
        generation,
        session: Arc::clone(&session),
    };

    let registered = encode_control_frame(&WorkerChannelServerMsg::Registered {
        generation,
        rpc_addr: tunnel_addr.clone(),
    })?;
    writer
        .write_binary_timeout(&registered, timeouts.write_timeout)
        .await
        .map_err(ControlError::from_io)?;

    let writer_closed = Arc::clone(&closed);
    let writer_session = Arc::clone(&session);
    let writer_worker_id = worker_id.clone();
    let writer_queue = Arc::clone(&queue);
    let writer_task = tokio::spawn(async move {
        let mut ping_interval = ws_interval(timeouts.keepalive_interval);
        ping_interval.tick().await;
        loop {
            tokio::select! {
                outbound = writer_queue.pop() => {
                    let Some(msg) = outbound else {
                        break;
                    };
                    let res = match msg {
                        OutboundWs::Binary(bytes) => {
                            writer.write_binary_timeout(&bytes, timeouts.write_timeout).await
                        }
                        OutboundWs::Pong(bytes) => {
                            writer.write_pong_timeout(&bytes, timeouts.write_timeout).await
                        }
                        OutboundWs::Close => {
                            let _ = writer.write_close_timeout(timeouts.write_timeout).await;
                            break;
                        }
                    };
                    if let Err(err) = res {
                        log::warn!(
                            "Closing worker tunnel for '{writer_worker_id}' after write failure: {err}"
                        );
                        break;
                    }
                }
                _ = ping_interval.tick() => {
                    if let Err(err) = writer.write_ping_timeout(b"goose", timeouts.write_timeout).await {
                        log::warn!(
                            "Closing worker tunnel for '{writer_worker_id}' after keepalive ping write failure: {err}"
                        );
                        break;
                    }
                }
            }
        }
        writer_closed.store(true, Ordering::Release);
        writer_queue.close_abort();
        writer_session.close("Worker control channel writer closed");
    });

    let mut graceful_close = false;
    loop {
        if closed.load(Ordering::Acquire) {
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
                        "Worker tunnel '{worker_id}' (generation={generation}) timed out after {:?} without frames/pong; closing half-open channel",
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
                if !queue.push_pong(payload) {
                    break;
                }
            }
            WsMessage::Pong(_) => {}
            WsMessage::Binary(frame) => {
                let Ok((call_id, kind, payload)) = decode_tunnel_frame(&frame) else {
                    break;
                };
                match kind {
                    TUNNEL_FRAME_REPLY => {
                        session.deliver_reply_slice(call_id, payload);
                    }
                    TUNNEL_FRAME_REQUEST => {
                        let reply = {
                            let _global = control.global.enter();
                            dispatch_coordinator_tunnel_request(&tunnel_addr, call_id, payload)
                        };
                        if !queue.push_control(OutboundWs::Binary(reply)) {
                            break;
                        }
                    }
                    TUNNEL_FRAME_CONTROL if call_id == 0 => {
                        let Ok(ctrl) = serde_json::from_slice::<WorkerChannelClientMsg>(payload)
                        else {
                            break;
                        };
                        let response = match ctrl {
                            WorkerChannelClientMsg::Heartbeat {
                                generation: hb_gen,
                                active_tasks,
                                cpu_cores,
                                cache,
                            } => match control.cluster.heartbeat_with_cache(
                                &worker_id,
                                Some(hb_gen),
                                active_tasks,
                                cpu_cores,
                                cache,
                            ) {
                                Ok(_) => WorkerChannelServerMsg::HeartbeatAck,
                                Err(e) => WorkerChannelServerMsg::Error {
                                    message: e.message.clone(),
                                },
                            },
                            WorkerChannelClientMsg::Drain { generation: d_gen } => {
                                match control
                                    .cluster
                                    .drain_worker_generation(&worker_id, Some(d_gen))
                                {
                                    Ok(_) => WorkerChannelServerMsg::DrainAck,
                                    Err(e) => WorkerChannelServerMsg::Error {
                                        message: e.message.clone(),
                                    },
                                }
                            }
                            WorkerChannelClientMsg::Hello { .. } => WorkerChannelServerMsg::Error {
                                message: "Duplicate Hello on active worker channel".into(),
                            },
                        };
                        if let Ok(encoded) = encode_control_frame(&response)
                            && !queue.push_control(OutboundWs::Binary(encoded))
                        {
                            break;
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    closed.store(true, Ordering::Release);
    if graceful_close {
        queue.close_with_frame();
    } else {
        queue.close_abort();
    }
    let writer_abort = writer_task.abort_handle();
    if tokio::time::timeout(timeouts.write_timeout, writer_task)
        .await
        .is_err()
    {
        writer_abort.abort();
    }
    Ok(())
}

/// Configuration for connecting a worker process to a coordinator over an outbound WebSocket
/// control channel.
pub struct WorkerChannelConfig {
    pub coordinator_url: String,
    pub worker_id: String,
    pub direct_tcp_addr: Option<String>,
    pub http_addr: Option<String>,
    pub auth_token: Option<String>,
}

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
        for entry in self.entries.drain(..) {
            if let HeartbeatEntry::Tracked { tx, .. } = entry {
                let _ = tx.try_send(Err(ControlError::transport(message)));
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
    generation: u64,
    rpc_addr: String,
    coord_addr: String,
    queue: Arc<BoundedWsQueue>,
    closed: Arc<AtomicBool>,
    heartbeat_waiters: Arc<Mutex<HeartbeatWaiterState>>,
    coord_session: Arc<TunnelSession>,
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
        let base = cfg.coordinator_url.trim_end_matches('/');
        let channel_url = format!("{base}/api/v1/internal/worker/channel");
        let auth_header = cfg.auth_token.as_deref().map(|t| format!("Bearer {t}"));
        let mut headers = Vec::new();
        if let Some(auth) = auth_header.as_deref() {
            headers.push(("Authorization", auth));
        }
        let ws = connect_websocket(&channel_url, &headers, timeouts.hello_timeout)
            .await
            .map_err(ControlError::from_io)?;
        let (mut reader, mut writer) = ws.into_split();

        let hello = encode_control_frame(&WorkerChannelClientMsg::Hello {
            worker_id: cfg.worker_id.clone(),
            instance_id: worker.instance_id(),
            cpu_cores: worker.cpu_cores(),
            slot_capacity: worker.slot_capacity(),
            direct_tcp_addr: cfg.direct_tcp_addr.clone(),
            http_addr: cfg.http_addr.clone(),
            protocol_version: Some(crate::cluster::WORKER_PROTOCOL_VERSION),
            engine_version: Some(crate::cluster::ENGINE_VERSION.to_owned()),
            git_sha: Some(crate::cluster::GIT_SHA.to_owned()),
        })?;
        writer
            .write_binary_timeout(&hello, timeouts.write_timeout)
            .await
            .map_err(ControlError::from_io)?;

        let ack = reader
            .read_message_timeout(64 * 1024, timeouts.hello_timeout)
            .await
            .map_err(|e| {
                if e.code == goose_ir::ErrorCode::Timeout {
                    ControlError::transport("Timed out waiting for coordinator registration").into()
                } else {
                    ControlError::from_io(e)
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
            WorkerChannelServerMsg::Error { message } => {
                exn::bail!(ControlError::cas_conflict(message));
            }
            _ => exn::bail!(ControlError::transport(
                "Unexpected server control message during worker registration"
            )),
        };

        let queue = BoundedWsQueue::new(timeouts.outbound_queue_capacity);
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
        register_worker_tunnel(coord_addr.clone(), Arc::clone(&coord_session));
        let dispatcher = worker.tunnel_dispatcher(send_tx);

        let writer_closed = Arc::clone(&closed);
        let writer_coord = Arc::clone(&coord_session);
        let writer_waiters = Arc::clone(&heartbeat_waiters);
        let writer_queue = Arc::clone(&queue);
        let writer_task = tokio::spawn(async move {
            let mut ping_interval = ws_interval(timeouts.keepalive_interval);
            ping_interval.tick().await;
            loop {
                tokio::select! {
                    outbound = writer_queue.pop() => {
                        let Some(msg) = outbound else {
                            break;
                        };
                        let res = match msg {
                            OutboundWs::Binary(bytes) => {
                                writer.write_binary_timeout(&bytes, timeouts.write_timeout).await
                            }
                            OutboundWs::Pong(bytes) => {
                                writer.write_pong_timeout(&bytes, timeouts.write_timeout).await
                            }
                            OutboundWs::Close => {
                                let _ = writer.write_close_timeout(timeouts.write_timeout).await;
                                break;
                            }
                        };
                        if res.is_err() {
                            break;
                        }
                    }
                    _ = ping_interval.tick() => {
                        if writer.write_ping_timeout(b"goose", timeouts.write_timeout).await.is_err() {
                            break;
                        }
                    }
                }
            }
            writer_closed.store(true, Ordering::Release);
            writer_queue.close_abort();
            writer_coord.close("Worker control channel writer closed");
            writer_waiters
                .lock()
                .fail_all("Worker control channel writer closed");
        });

        let reader_queue = Arc::clone(&queue);
        let reader_closed = Arc::clone(&closed);
        let reader_waiters = Arc::clone(&heartbeat_waiters);
        let reader_coord = Arc::clone(&coord_session);
        let reader_coord_addr = coord_addr.clone();
        let global = goose_ir::GlobalContext::current();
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
                                Ok(WorkerChannelServerMsg::Error { message }) => {
                                    reader_waiters.lock().fail_all(&message);
                                    break;
                                }
                                Ok(WorkerChannelServerMsg::Registered { .. }) | Err(_) => continue,
                            }
                        }
                        if kind == TUNNEL_FRAME_REPLY && call_id.is_multiple_of(2) {
                            reader_coord.deliver_reply_slice(call_id, payload);
                        } else if dispatcher.dispatch_frame(&frame).is_err() {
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
            unregister_worker_tunnel(&reader_coord_addr, &reader_coord);
            dispatcher.close();
            if graceful_close {
                reader_queue.close_with_frame();
            } else {
                reader_queue.close_abort();
            }
        }));

        Ok(Self {
            generation,
            rpc_addr,
            coord_addr,
            queue,
            closed,
            heartbeat_waiters,
            coord_session,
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
        unregister_worker_tunnel(&self.coord_addr, &self.coord_session);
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
        unregister_worker_tunnel(&self.coord_addr, &self.coord_session);
        self.heartbeat_waiters
            .lock()
            .fail_all("Worker shutting down");
        if let Some(writer) = self.writer_task.take() {
            let writer_abort = writer.abort_handle();
            if tokio::time::timeout(Duration::from_secs(2), writer)
                .await
                .is_err()
            {
                writer_abort.abort();
            }
        }
        if let Some(reader) = self.reader_task.take() {
            reader.abort();
            let _ = reader.await;
        }
    }
}

impl Drop for WorkerChannelClient {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        self.coord_session.close("Worker control channel dropped");
        unregister_worker_tunnel(&self.coord_addr, &self.coord_session);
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
    }
}
