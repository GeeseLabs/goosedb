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

//! Bounded priority outbound frame queue, socket keepalive, and shared writer loop.

use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::event::ManualResetEvent;
use goose_exec::distributed::transport::TUNNEL_FRAME_CONTROL;
use goose_exec::distributed::transport::TunnelSender;
use goose_exec::distributed::transport::TunnelSession;
use goose_exec::distributed::transport::decode_tunnel_frame;
use parking_lot::Condvar;
use parking_lot::Mutex;
use tokio::io::AsyncWrite;
use tokio::net::TcpStream;

use crate::worker_channel::WorkerChannelTimeouts;
use crate::worker_channel::ws::WsWriter;

const MAX_CONTROL_QUEUE_FRAMES: usize = 1024;
const MAX_PRIORITY_CONTROL_PAYLOAD_BYTES: usize = 64 * 1024;

pub(crate) enum OutboundWs {
    Binary(Vec<u8>),
    Pong(Vec<u8>),
    Close,
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(crate) fn configure_ws_tcp_keepalive(stream: &TcpStream) {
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
pub(crate) fn configure_ws_tcp_keepalive(_stream: &TcpStream) {}

pub(crate) async fn ws_timeout<F: Future>(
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
pub(crate) struct BoundedWsQueue {
    global: Arc<goose_ir::GlobalContext>,
    capacity: usize,
    state: Mutex<BoundedWsQueueState>,
    space_available_sync: Condvar,
}

impl BoundedWsQueue {
    pub(crate) fn new(global: Arc<goose_ir::GlobalContext>, capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            global,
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
    pub(crate) fn push_pong(&self, payload: Vec<u8>) -> bool {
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
    pub(crate) fn push_control(&self, msg: OutboundWs) -> bool {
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
        let deadline_ns = self
            .global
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
            let now_ns = self.global.monotonic_ns();
            if now_ns >= deadline_ns {
                self.close_abort_locked(&mut st);
                return false;
            }
            let remaining = Duration::from_nanos(deadline_ns - now_ns);
            let _ = self.space_available_sync.wait_for(&mut st, remaining);
        }
    }

    pub(crate) async fn pop(&self) -> Option<OutboundWs> {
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
    pub(crate) fn close_with_frame(&self) {
        let mut st = self.state.lock();
        if !st.closed && !st.closing_gracefully {
            st.closing_gracefully = true;
            Self::wake_pop_waiter(&mut st.pop_waiter);
            self.space_available_sync.notify_all();
        }
    }

    /// Abrupt shutdown on timeout, write error, or protocol failure: discards pending frames
    /// immediately so `writer_task` exits without draining stale data.
    pub(crate) fn close_abort(&self) {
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

pub(crate) fn bounded_tunnel_sender(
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

pub(crate) struct WsWriterContext {
    pub(crate) global: Arc<goose_ir::GlobalContext>,
    pub(crate) queue: Arc<BoundedWsQueue>,
    pub(crate) closed: Arc<AtomicBool>,
    pub(crate) session: Arc<TunnelSession>,
    pub(crate) timeouts: WorkerChannelTimeouts,
    pub(crate) worker_log_id: Option<String>,
}

/// Spawns the outbound WebSocket frame and keepalive writer task inside `global.scope(...)`.
pub(crate) fn spawn_ws_writer_loop<W, F>(
    mut writer: WsWriter<W>,
    ctx: WsWriterContext,
    on_exit: F,
) -> tokio::task::JoinHandle<()>
where
    W: AsyncWrite + Unpin + Send + 'static,
    F: FnOnce() + Send + 'static,
{
    let WsWriterContext {
        global,
        queue,
        closed,
        session,
        timeouts,
        worker_log_id,
    } = ctx;
    tokio::spawn(global.scope(async move {
        let mut ping_interval = ws_interval(timeouts.keepalive_interval);
        ping_interval.tick().await;
        loop {
            tokio::select! {
                outbound = queue.pop() => {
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
                        if let Some(worker_id) = worker_log_id.as_deref() {
                            log::warn!(
                                "Closing worker tunnel for '{worker_id}' after write failure: {err}"
                            );
                        }
                        break;
                    }
                }
                _ = ping_interval.tick() => {
                    if let Err(err) = writer.write_ping_timeout(b"goose", timeouts.write_timeout).await {
                        if let Some(worker_id) = worker_log_id.as_deref() {
                            log::warn!(
                                "Closing worker tunnel for '{worker_id}' after keepalive ping write failure: {err}"
                            );
                        }
                        break;
                    }
                }
            }
        }
        closed.store(true, Ordering::Release);
        queue.close_abort();
        session.close("Worker control channel writer closed");
        on_exit();
    }))
}
