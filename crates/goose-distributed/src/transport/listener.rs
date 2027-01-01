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

//! Worker TCP listener loops, bounded request queues, and stage/control lane dispatching.

use std::io::Write;
use std::io::{self};
use std::net::Shutdown;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;
use std::thread::{self};
use std::time::Duration;

use fastant::Instant;

use crate::protocol::WireMessage;
use crate::stage_sessions;
use crate::transport::FRAME_TIMEOUT;
use crate::transport::INITIAL_FRAME_MAX_WAIT;
use crate::transport::InterruptScope;
use crate::transport::MAX_FRAME_BYTES;
use crate::transport::MAX_QUEUED_CONNECTIONS;
use crate::transport::MAX_QUEUED_STAGES;
use crate::transport::MAX_SPLIT_FRAME_BYTES;
use crate::transport::TRANSFER_TIMEOUT;
use crate::transport::TimeoutCache;
use crate::transport::client::RpcAuthToken;
use crate::transport::data_server;
use crate::transport::framing::credit_pool_size;
use crate::transport::framing::deadline_after;
use crate::transport::framing::interrupted;
use crate::transport::host_cpus;
use crate::transport::pool_sizes;
use crate::transport::reactor::IdleReturn;
use crate::transport::reactor::QueuedConn;
use crate::transport::reactor::ReadyQueue;

/// Finds the cancellation flag and query deadline of an open job. They bound a shuffle
/// transfer for the job from the moment its request identifies the job through its reply.
pub type TransferScopes =
    Arc<dyn Fn(u64) -> Option<(Arc<AtomicBool>, goose_vector::QueryDeadline)> + Send + Sync>;

type StageSessions = stage_sessions::StageSessions<(TcpStream, TimeoutCache, WireMessage)>;
type ScopedSessions = stage_sessions::StageSessions<(TcpStream, TimeoutCache, IncomingRequest)>;

/// The cancellation flag and query deadline of the job generation a transfer belongs to.
type JobScope = (Arc<AtomicBool>, goose_vector::QueryDeadline);

struct IncomingRequest {
    /// A decoded request and, for a shuffle transfer, the deadline of its handling and
    /// reply and its job's scope. Job cancellation and cleanup always run.
    msg: Box<WireMessage>,
    deadline: Option<Instant>,
    scope: Option<JobScope>,
}

impl IncomingRequest {
    fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    fn scope(&self) -> Option<&JobScope> {
        self.scope.as_ref()
    }
}

/// How long a transfer thread tries to write a terminal error reply after its job stopped.
const TERMINAL_REPLY_TIMEOUT: Duration = Duration::from_secs(1);

/// Writes a small terminal reply, such as a cancellation, outside any job scope: the job's
/// expired deadline or set cancellation flag must not stop the reply that reports them.
fn write_terminal_reply(stream: &mut TcpStream, timeouts: &mut TimeoutCache, reply: &WireMessage) {
    let _cleanup = goose_vector::QueryDeadline::default().replace();
    let _no_interrupt = InterruptScope::isolate();
    let _ = timeouts.write_frame_before(stream, reply, Instant::now() + TERMINAL_REPLY_TIMEOUT);
}

/// The scope of `job`'s current generation. With `scopes` configured, an absent job yields a
/// lost-job error reply instead: its transfers have nothing left to bound them.
fn resolve_scope(
    scopes: Option<&TransferScopes>,
    job: Option<u64>,
) -> Result<Option<JobScope>, Box<WireMessage>> {
    match (scopes, job) {
        (Some(scopes), Some(job)) => scopes(job).map(Some).ok_or_else(|| {
            // The inbox reports a job it does not know the same way, as a lost job.
            Box::new(WireMessage::error(
                goose_ir::ErrorCode::Transport,
                "Prepared job missing on worker",
            ))
        }),
        _ => Ok(None),
    }
}
#[derive(Clone)]
struct ListenerQueues {
    stages: Arc<StageSessions>,
    drains: Arc<StageSessions>,
    transfers: Option<Arc<ScopedSessions>>,
}

/// Fresh and idle keep-alive sockets wait in the readiness reactor rather than occupying RPC
/// worker threads. Unserved sockets are capped at `timeout.min(INITIAL_FRAME_MAX_WAIT)` so silent
/// connections cannot stay open for the full 60s keep-alive window.
/// Blocking stage/compaction requests are handed off to a separate bounded stage-execution pool
/// so inbound `CancelJob` / `Ping` / `LeaseWork` control RPCs can never deadlock behind them.
struct ListenerPolicy {
    data_server: Option<Arc<data_server::DataFetchServer>>,
    max_frame: usize,
    timeout: Duration,
    auth: Option<RpcAuthToken>,
    /// Resolves the job scope of a shuffle transfer when it arrives, before it queues.
    scopes: Option<TransferScopes>,
}

fn authenticate_connection(
    stream: &mut TcpStream,
    timeouts: &mut TimeoutCache,
    expected: &RpcAuthToken,
    initial_timeout: Duration,
) -> bool {
    let authenticated = matches!(
        timeouts.read_frame_bounded(stream, 4096, initial_timeout),
        Ok(WireMessage::Authenticate { token }) if expected.accepts(&token)
    );
    let response = if authenticated {
        WireMessage::Ack
    } else {
        WireMessage::error(
            goose_ir::ErrorCode::AuthRequired,
            "Worker RPC authentication required",
        )
    };
    if timeouts.write_frame(stream, &response).is_err() {
        return false;
    }
    if !authenticated {
        let _ = stream.flush();
        let _ = stream.shutdown(Shutdown::Write);
    }
    authenticated
}

fn serve_connection(
    conn: QueuedConn,
    shutdown: &Arc<AtomicBool>,
    idle_return: &IdleReturn,
    work_queues: Option<&ListenerQueues>,
    policy: &ListenerPolicy,
    respond: &impl Fn(WireMessage, Option<TcpStream>) -> WireMessage,
) {
    let QueuedConn {
        mut stream,
        served_any,
        mut timeouts,
        ..
    } = conn;
    if shutdown.load(Ordering::Acquire) {
        return;
    }
    let initial_timeout = policy.timeout.min(INITIAL_FRAME_MAX_WAIT);
    if !served_any && let Some(expected) = policy.auth.as_ref() {
        // Treat an immediate clean EOF before any auth byte as a normal close.
        if timeouts
            .ensure_read_timeout(&stream, initial_timeout)
            .is_err()
        {
            return;
        }
        match stream.peek(&mut [0]) {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
        if !authenticate_connection(&mut stream, &mut timeouts, expected, initial_timeout) {
            return;
        }
        if !shutdown.load(Ordering::Acquire) {
            return_idle_conn(idle_return, stream, timeouts);
        }
        return;
    }
    let Ok(header) = timeouts.read_header(&mut stream, policy.max_frame, policy.timeout) else {
        return;
    };
    let msg = match timeouts.read_body(&mut stream, header) {
        Ok(msg) => msg,
        Err(e) if e.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
            let _ =
                timeouts.write_frame(&mut stream, &WireMessage::error(e.code, e.message.clone()));
            return;
        }
        Err(_) => return,
    };
    if matches!(msg, WireMessage::OpenDataChannel) {
        if let Some(data_server) = &policy.data_server {
            data_server.accept(stream, shutdown.clone());
        } else if timeouts
            .write_frame(&mut stream, &WireMessage::OpenDataChannelAck)
            .is_ok()
            && !shutdown.load(Ordering::Acquire)
        {
            return_idle_conn(idle_return, stream, timeouts);
        }
        return;
    }
    if let Some(queues) = work_queues
        && (msg.is_blocking_stage_message() || msg.drains_job() || msg.transfers_shuffle())
    {
        let accepted = if msg.drains_job() {
            queues.drains.push((stream, timeouts, msg)).map_err(|err| {
                let ((s, tc, _), reply) = err.into_item_and_wire_error("Worker request queue");
                (s, tc, reply)
            })
        } else if msg.transfers_shuffle() {
            // A committed chunk may be read back from spill. One transfer deadline from the
            // request's arrival bounds queueing, reading and the reply.
            let Ok(deadline) = deadline_after(TRANSFER_TIMEOUT) else {
                return;
            };
            // The job generation is fixed on arrival: clearing the job while the request
            // queues cancels it rather than leaving it unbounded.
            let scope = match resolve_scope(policy.scopes.as_ref(), msg.transfer_job()) {
                Ok(scope) => scope,
                Err(reply) => {
                    write_terminal_reply(&mut stream, &mut timeouts, &reply);
                    if !shutdown.load(Ordering::Acquire) {
                        return_idle_conn(idle_return, stream, timeouts);
                    }
                    return;
                }
            };
            let request = IncomingRequest {
                msg: Box::new(msg),
                deadline: Some(deadline),
                scope,
            };
            if let Some(transfers) = &queues.transfers {
                transfers.push((stream, timeouts, request)).map_err(|err| {
                    let ((s, tc, _), reply) = err.into_item_and_wire_error("Worker request queue");
                    (s, tc, reply)
                })
            } else {
                serve_scoped_request(stream, timeouts, request, shutdown, idle_return, respond);
                return;
            }
        } else {
            queues.stages.push((stream, timeouts, msg)).map_err(|err| {
                let ((s, tc, _), reply) = err.into_item_and_wire_error("Worker request queue");
                (s, tc, reply)
            })
        };
        if let Err((mut s, mut tc, reply)) = accepted {
            let _ = tc.write_frame(&mut s, &reply);
        }
        return;
    }
    if timeouts
        .write_frame(&mut stream, &respond(msg, None))
        .is_err()
    {
        return;
    }
    if !shutdown.load(Ordering::Acquire) {
        return_idle_conn(idle_return, stream, timeouts);
    }
}

fn serve_scoped_request(
    mut stream: TcpStream,
    mut timeouts: TimeoutCache,
    request: IncomingRequest,
    shutdown: &AtomicBool,
    idle_return: &IdleReturn,
    respond: &(impl Fn(WireMessage, Option<TcpStream>) -> WireMessage + ?Sized),
) {
    // The request's deadline bounds handling and the reply. Work that expired in the
    // queue is dropped; its caller has given up on this connection.
    let deadline = request.deadline();
    let remaining = deadline.map(|deadline| deadline.saturating_duration_since(Instant::now()));
    if remaining.is_some_and(|left| left.is_zero()) {
        return;
    }
    let _deadline = remaining
        .map(|left| {
            let millis = u64::try_from(left.as_millis()).unwrap_or(u64::MAX).max(1);
            goose_vector::QueryDeadline::after_ms(Some(millis))
        })
        .unwrap_or_default()
        .enter();
    // A shuffle transfer stops with its job: cancelling the job or passing its deadline
    // interrupts reading the body, handling and writing the reply, whose payload is
    // released when the write stops. The job generation was fixed when the request arrived.
    let job_scope = request.scope().cloned();
    let _job_deadline = job_scope.as_ref().map(|(_, deadline)| deadline.enter());
    let _job_interrupt = job_scope
        .as_ref()
        .map(|(cancelled, _)| InterruptScope::enter(&[cancelled]));
    let stopped = job_scope.is_some()
        && (interrupted() || goose_vector::QueryDeadline::current().remaining_ms() == Some(0));
    let reply = if stopped {
        Err(WireMessage::error(
            goose_ir::ErrorCode::Cancelled,
            "Worker job cancelled",
        ))
    } else {
        Ok(respond(*request.msg, None))
    };
    let reply = match reply {
        // An error reply, such as a cancellation, is written outside the job scope that it
        // reports.
        Ok(reply @ WireMessage::Error { .. }) | Err(reply) => {
            drop((_job_interrupt, _job_deadline));
            write_terminal_reply(&mut stream, &mut timeouts, &reply);
            if !shutdown.load(Ordering::Acquire) {
                return_idle_conn(idle_return, stream, timeouts);
            }
            return;
        }
        Ok(reply) => reply,
    };
    let written = match deadline {
        Some(deadline) => timeouts.write_frame_before(&mut stream, &reply, deadline),
        None => timeouts.write_frame(&mut stream, &reply),
    };
    if written.is_ok() && !shutdown.load(Ordering::Acquire) {
        return_idle_conn(idle_return, stream, timeouts);
    }
}

fn return_idle_conn(
    idle_return: &crate::transport::reactor::IdleReturn,
    stream: TcpStream,
    timeouts: TimeoutCache,
) {
    let _ = idle_return.return_idle(QueuedConn {
        stream,
        last_activity: Instant::now(),
        served_any: true,
        timeouts,
    });
}

/// A running listener whose reactor can be woken to stop.
pub struct ListenerThread {
    thread: JoinHandle<()>,
    shutdown: Arc<AtomicBool>,
    reactor: Arc<IdleReturn>,
}

impl ListenerThread {
    /// Stops accepting requests and joins the listener and its request threads. The reactor
    /// blocks in `poll`, so setting the flag alone would wait out its poll interval.
    pub fn stop(self) {
        self.shutdown.store(true, Ordering::Release);
        self.reactor.close();
        let _ = self.thread.join();
    }
}

#[cfg(feature = "test-utils")]
pub fn start_listener(
    listener: TcpListener,
    shutdown: Arc<AtomicBool>,
    credit_server: bool,
    respond: impl Fn(WireMessage) -> WireMessage + Send + Sync + 'static,
) -> io::Result<JoinHandle<()>> {
    start_stage_listener(
        listener,
        shutdown,
        credit_server,
        None,
        None,
        move |msg, _| respond(msg),
    )
}

pub fn start_listener_with_auth(
    listener: TcpListener,
    shutdown: Arc<AtomicBool>,
    credit_server: bool,
    auth: Option<RpcAuthToken>,
    respond: impl Fn(WireMessage) -> WireMessage + Send + Sync + 'static,
) -> io::Result<ListenerThread> {
    start_stage_listener_with_data(
        listener,
        shutdown,
        credit_server,
        auth,
        None,
        None,
        move |msg, _| (respond(msg), ()),
    )
}

#[cfg(feature = "test-utils")]
pub fn start_stage_listener(
    listener: TcpListener,
    shutdown: Arc<AtomicBool>,
    credit_server: bool,
    auth: Option<RpcAuthToken>,
    scopes: Option<TransferScopes>,
    respond: impl Fn(WireMessage, Option<TcpStream>) -> WireMessage + Send + Sync + 'static,
) -> io::Result<JoinHandle<()>> {
    start_stage_listener_with_data(
        listener,
        shutdown,
        credit_server,
        auth,
        scopes,
        None,
        move |msg, socket| (respond(msg, socket), ()),
    )
    .map(|listener| listener.thread)
}

pub(crate) fn start_stage_listener_with_data<Guard: 'static>(
    listener: TcpListener,
    shutdown: Arc<AtomicBool>,
    credit_server: bool,
    auth: Option<RpcAuthToken>,
    scopes: Option<TransferScopes>,
    data_server: Option<Arc<data_server::DataFetchServer>>,
    respond: impl Fn(WireMessage, Option<TcpStream>) -> (WireMessage, Guard) + Send + Sync + 'static,
) -> io::Result<ListenerThread> {
    start_stage_listener_with_data_for_host(
        goose_exec::pool::try_active_driver_host(),
        listener,
        shutdown,
        credit_server,
        auth,
        scopes,
        data_server,
        respond,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "listener startup threads explicit host context alongside socket, auth, and handlers"
)]
pub(crate) fn start_stage_listener_with_data_for_host<Guard: 'static>(
    context: Option<Arc<goose_ir::GlobalContext>>,
    listener: TcpListener,
    shutdown: Arc<AtomicBool>,
    credit_server: bool,
    auth: Option<RpcAuthToken>,
    scopes: Option<TransferScopes>,
    data_server: Option<Arc<data_server::DataFetchServer>>,
    respond: impl Fn(WireMessage, Option<TcpStream>) -> (WireMessage, Guard) + Send + Sync + 'static,
) -> io::Result<ListenerThread> {
    listener.set_nonblocking(true)?;
    let (idle_return, mut idle_rx) = IdleReturn::channel(MAX_QUEUED_CONNECTIONS)?;
    let reactor = Arc::clone(&idle_return);
    let stop = Arc::clone(&shutdown);
    let stage_respond = Arc::new(respond);
    let control = Arc::clone(&stage_respond);
    let respond = Arc::new(move |msg, socket| control(msg, socket).0);
    let cpus = context
        .as_deref()
        .map_or_else(host_cpus, goose_ir::GlobalContext::available_parallelism);
    let (stage_threads, transfer_threads) = pool_sizes(cpus);
    let pool_size = if credit_server {
        credit_pool_size(cpus)
    } else {
        stage_threads
    };
    let (limit, timeout) = if credit_server {
        (MAX_SPLIT_FRAME_BYTES, Duration::from_secs(2))
    } else {
        (MAX_FRAME_BYTES, FRAME_TIMEOUT)
    };
    let policy = Arc::new(ListenerPolicy {
        data_server,
        max_frame: limit,
        timeout,
        auth,
        scopes,
    });
    let initial_timeout = policy.timeout.min(INITIAL_FRAME_MAX_WAIT);
    let listener_name = if credit_server {
        "goose-credit-listener"
    } else {
        "goose-worker-listener"
    };
    let thread = thread::Builder::new()
        .name(listener_name.into())
        .spawn(move || {
            let _driver = context
                .as_ref()
                .map(|host| goose_exec::pool::enter_driver_host(Arc::clone(host)));
            let _context = context.as_ref().map(goose_ir::GlobalContext::enter);
            let ready_queue = Arc::new(ReadyQueue::new(MAX_QUEUED_CONNECTIONS));
            let work_queues = (!credit_server).then(|| {
                let idle = Arc::clone(&idle_return);
                let sh = shutdown.clone();
                let stage = StageSessions::new(
                    MAX_QUEUED_STAGES,
                    stage_threads,
                    move |(mut stream, mut timeouts, msg)| {
                        let output = match msg {
                            WireMessage::RunStage {
                                stream_results: true,
                                ..
                            } => match stream.try_clone() {
                                Ok(socket) => Some(socket),
                                Err(_) => return,
                            },
                            _ => None,
                        };
                        let streaming = output.is_some();
                        let response = stage_respond(msg, output);
                        let reusable =
                            !streaming || matches!(&response.0, WireMessage::StageResult { .. });
                        let sent = timeouts.write_frame(&mut stream, &response.0).is_ok();
                        drop(response);
                        if sent && reusable && !sh.load(Ordering::Acquire) {
                            return_idle_conn(&idle, stream, timeouts);
                        }
                    },
                );
                let drain_idle = Arc::clone(&idle_return);
                let drain_respond = respond.clone();
                let drain_sh = shutdown.clone();
                let drains = StageSessions::new(
                    MAX_QUEUED_STAGES,
                    2,
                    move |(mut stream, mut timeouts, msg)| {
                        let reply = drain_respond(msg, None);
                        if timeouts.write_frame(&mut stream, &reply).is_ok()
                            && !drain_sh.load(Ordering::Acquire)
                        {
                            return_idle_conn(&drain_idle, stream, timeouts);
                        }
                    },
                );
                // Real workers isolate pull-shuffle traffic onto `DataFetchServer` via
                // `OpenDataChannel`; only legacy listeners without a data server create
                // on-demand transfer sessions (zero threads spawned until first transfer).
                let transfers = policy.data_server.is_none().then(|| {
                    let xfer_idle = Arc::clone(&idle_return);
                    let xfer_respond = respond.clone();
                    let xfer_sh = shutdown.clone();
                    ScopedSessions::new(
                        MAX_QUEUED_STAGES,
                        transfer_threads,
                        move |(stream, timeouts, request)| {
                            serve_scoped_request(
                                stream,
                                timeouts,
                                request,
                                &xfer_sh,
                                &xfer_idle,
                                xfer_respond.as_ref(),
                            );
                        },
                    )
                });
                ListenerQueues {
                    stages: stage,
                    drains,
                    transfers,
                }
            });
            let mut workers = Vec::with_capacity(pool_size);
            for idx in 0..pool_size {
                let rq = Arc::clone(&ready_queue);
                let idle = Arc::clone(&idle_return);
                let queues = work_queues.clone();
                let sh = Arc::clone(&shutdown);
                let policy = Arc::clone(&policy);
                let resp = Arc::clone(&respond);
                let name = if credit_server {
                    format!("goose-credit-rpc-{idx}")
                } else {
                    format!("goose-worker-rpc-{idx}")
                };
                let context = context.clone();
                if let Ok(handle) = thread::Builder::new().name(name).spawn(move || {
                    let _driver = context
                        .as_ref()
                        .map(|host| goose_exec::pool::enter_driver_host(Arc::clone(host)));
                    let _context = context.as_ref().map(goose_ir::GlobalContext::enter);
                    while let Some(conn) = rq.pop(&sh) {
                        serve_connection(conn, &sh, &idle, queues.as_ref(), &policy, resp.as_ref());
                    }
                }) {
                    workers.push(handle);
                }
            }
            crate::transport::reactor::run_reactor(
                listener,
                &shutdown,
                &mut idle_rx,
                &ready_queue,
                MAX_QUEUED_CONNECTIONS,
                initial_timeout,
            );
            idle_return.close();
            ready_queue.close();
            if let Some(queues) = &work_queues {
                queues.stages.close();
                queues.drains.close();
                if let Some(transfers) = &queues.transfers {
                    transfers.close();
                }
            }
            for handle in workers {
                let _ = handle.join();
            }
            if let Some(data_server) = &policy.data_server {
                data_server.close();
            }
        })?;
    Ok(ListenerThread {
        thread,
        shutdown: stop,
        reactor,
    })
}

pub(crate) fn is_loopback_worker_addr(addr: &str) -> bool {
    addr.starts_with("127.0.0.1:") || addr.starts_with("localhost:") || addr.starts_with("[::1]:")
}

/// Resolves `(bind_addr, advertise_host)` for a coordinator callback listener serving
/// `worker_addrs`, returning `None` when remote workers need `advertise_host` but none is set.
pub(crate) fn resolve_callback_bind<'a>(
    worker_addrs: &[String],
    advertise_host: Option<&'a str>,
) -> Option<(&'static str, &'a str)> {
    let needs_advertise = worker_addrs.iter().any(|addr| {
        !is_loopback_worker_addr(addr) && !crate::transport::tunnel::is_tunnel_addr(addr)
    });
    let host = if !needs_advertise {
        "127.0.0.1"
    } else {
        advertise_host?
    };
    let bind = if !needs_advertise {
        "127.0.0.1:0"
    } else if host
        .trim_matches(['[', ']'])
        .parse::<std::net::Ipv6Addr>()
        .is_ok()
    {
        "[::]:0"
    } else {
        "0.0.0.0:0"
    };
    Some((bind, host))
}

/// Shared control-lane callback listener used by coordinator scan-credit and work-lease servers.
pub(crate) struct CallbackServer {
    addr: String,
    listener: Option<ListenerThread>,
}

impl CallbackServer {
    pub(crate) fn start(
        kind: &str,
        bind_addr: &str,
        advertise_host: Option<&str>,
        auth: Option<RpcAuthToken>,
        respond: impl Fn(WireMessage) -> WireMessage + Send + Sync + 'static,
    ) -> exn::Result<Self, crate::DistributedError> {
        let listener = TcpListener::bind(bind_addr).map_err(|e| {
            crate::DistributedError::transport(format!(
                "Failed to bind {kind} listener on {bind_addr}: {e}"
            ))
        })?;
        let local = listener.local_addr().map_err(|e| {
            crate::DistributedError::transport(format!(
                "Failed to inspect {kind} listener address: {e}"
            ))
        })?;
        let addr = match advertise_host {
            Some(host) => match host.trim_matches(['[', ']']).parse::<std::net::IpAddr>() {
                Ok(ip) => std::net::SocketAddr::new(ip, local.port()).to_string(),
                Err(_) => format!("{host}:{}", local.port()),
            },
            None => local.to_string(),
        };
        let shutdown = Arc::new(AtomicBool::new(false));
        let listener =
            start_listener_with_auth(listener, shutdown, true, auth, respond).map_err(|e| {
                crate::DistributedError::transport(format!(
                    "Failed to start {kind} listener thread: {e}"
                ))
            })?;
        Ok(Self {
            addr,
            listener: Some(listener),
        })
    }

    pub(crate) fn addr(&self) -> &str {
        &self.addr
    }
}

impl Drop for CallbackServer {
    fn drop(&mut self) {
        if let Some(listener) = self.listener.take() {
            listener.stop();
        }
    }
}
