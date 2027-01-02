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

//! Worker RPC authentication context, connection pooling, and outbound RPC / shuffle push clients.

use std::collections::HashMap;
use std::hash::BuildHasher;
use std::io::{self};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use exn::Exn;
use fastant::Instant;
use parking_lot::Mutex;
use parking_lot::RwLock;

use crate::DistributedError;
use crate::partition_store::FetchChunkRequest;
use crate::partition_store::FetchChunkResponse;
use crate::protocol::RpcLane;
use crate::protocol::ScanCreditEndpoint;
use crate::protocol::WireMessage;
use crate::pull_stream::ShuffleChunkFetcher;
use crate::result_stream;
use crate::transport::CONNECT_TIMEOUT;
use crate::transport::FRAME_TIMEOUT;
use crate::transport::MAX_FRAME_BYTES;
use crate::transport::STAGE_TIMEOUT;
use crate::transport::TRANSFER_TIMEOUT;
use crate::transport::TimeoutCache;
use crate::transport::framing::connect;
use crate::transport::framing::connect_before;
#[cfg(feature = "test-utils")]
use crate::transport::framing::deadline_after;
use crate::transport::framing::link_error;
use crate::transport::framing::payload_length;
use crate::transport::framing::with_scheduled_write;

/// Shared bearer token used to authenticate each fresh direct worker connection.
#[derive(Clone)]
pub struct RpcAuthToken {
    value: Arc<str>,
    // Only the primary value is ever serialized.
    additional: Arc<[Arc<str>]>,
    fingerprint: u64,
}

impl rkyv::Archive for RpcAuthToken {
    type Archived = rkyv::string::ArchivedString;
    type Resolver = rkyv::string::StringResolver;

    fn resolve(&self, resolver: Self::Resolver, out: rkyv::Place<Self::Archived>) {
        rkyv::string::ArchivedString::resolve_from_str(&self.value, resolver, out);
    }
}

impl<S: rkyv::rancor::Fallible + rkyv::ser::Writer + ?Sized> rkyv::Serialize<S> for RpcAuthToken
where
    S::Error: rkyv::rancor::Source,
{
    fn serialize(&self, serializer: &mut S) -> Result<Self::Resolver, S::Error> {
        rkyv::string::ArchivedString::serialize_from_str(&self.value, serializer)
    }
}

impl<D: rkyv::rancor::Fallible + ?Sized> rkyv::Deserialize<RpcAuthToken, D>
    for rkyv::string::ArchivedString
{
    fn deserialize(&self, _: &mut D) -> Result<RpcAuthToken, D::Error> {
        Ok(RpcAuthToken::new(self.as_str()))
    }
}

impl std::fmt::Debug for RpcAuthToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RpcAuthToken([redacted])")
    }
}

impl PartialEq for RpcAuthToken {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value && self.additional == other.additional
    }
}

impl Eq for RpcAuthToken {}

impl RpcAuthToken {
    fn matches_value(&self, expected: &str) -> bool {
        let a = self.value.as_bytes();
        let b = expected.as_bytes();
        // In a handshake self is the presented value. Visit every supplied byte,
        // regardless of the expected length or first mismatching position.
        let mut diff = a.len() ^ b.len();
        for (i, &byte) in a.iter().enumerate() {
            diff |= usize::from(std::hint::black_box(byte ^ b.get(i).copied().unwrap_or(0)));
        }
        std::hint::black_box(diff) == 0
    }

    pub(crate) fn accepts(&self, presented: &Self) -> bool {
        let mut matched = presented.matches_value(&self.value);
        for value in self.additional.iter() {
            matched |= presented.matches_value(value);
        }
        matched
    }

    pub fn with_additional(
        mut self,
        tokens: impl IntoIterator<Item = impl Into<Arc<str>>>,
    ) -> Self {
        self.additional = tokens.into_iter().map(Into::into).collect();
        self
    }

    pub fn new(value: impl Into<Arc<str>>) -> Self {
        let value = value.into();
        let fingerprint = goose_ir::hash::TableHashBuilder.hash_one(&value);
        Self {
            value,
            additional: Arc::default(),
            fingerprint,
        }
    }
}

pub fn spawn_rpc<'scope, 'env, T: Send + 'scope>(
    scope: &'scope std::thread::Scope<'scope, 'env>,
    run: impl FnOnce() -> T + Send + 'scope,
) -> std::thread::ScopedJoinHandle<'scope, T> {
    let host = goose_exec::pool::try_active_driver_host();
    let deadline = goose_vector::QueryDeadline::current();
    let budget = goose_vector::ScanByteBudget::current();
    scope.spawn(move || {
        let _driver = host
            .as_ref()
            .map(|h| goose_exec::pool::enter_driver_host(Arc::clone(h)));
        let _context = host.as_ref().map(goose_ir::GlobalContext::enter);
        let _deadline = deadline.enter_for_optional_host(host);
        let _budget = budget.enter();
        run()
    })
}

fn cluster_auth_error() -> DistributedError {
    DistributedError::internal("Worker RPC authentication failed. Check cluster credentials")
}

// A peer requiring a key can reject the first ordinary frame when no key was configured.
fn check_handshake(reply: WireMessage) -> exn::Result<WireMessage, DistributedError> {
    if matches!(&reply, WireMessage::Error {
        code: goose_ir::ErrorCode::AuthRequired, message, ..
    } if message == "Worker RPC authentication required")
    {
        exn::bail!(cluster_auth_error());
    }
    Ok(reply)
}

/// Authenticates within [`CONNECT_TIMEOUT`] and the caller's `deadline`.
fn authenticate_stream(
    stream: &mut TcpStream,
    timeouts: &mut TimeoutCache,
    token: &RpcAuthToken,
    deadline: Instant,
) -> exn::Result<(), DistributedError> {
    let deadline = deadline.min(Instant::now() + CONNECT_TIMEOUT);
    timeouts.write_frame_before(
        stream,
        &WireMessage::Authenticate {
            token: token.clone(),
        },
        deadline,
    )?;
    let wait = remaining_before(deadline, "Worker RPC authentication")?;
    match timeouts.read_frame_bounded(stream, 4096, wait)? {
        WireMessage::Ack => Ok(()),
        _ => exn::bail!(cluster_auth_error()),
    }
}

#[derive(Clone, Default)]
pub struct ConnectionScope {
    credit: Option<u64>,
    lane: RpcLane,
    auth: Option<RpcAuthToken>,
}

impl ConnectionScope {
    #[cfg(feature = "test-utils")]
    pub fn current(credit: Option<u64>) -> Self {
        Self::with_auth(credit, RpcLane::Control, None)
    }

    #[cfg(feature = "test-utils")]
    pub fn with_token(credit: Option<u64>, auth: Option<&RpcAuthToken>) -> Self {
        Self::with_auth(credit, RpcLane::Control, auth)
    }

    pub(crate) fn with_auth(
        credit: Option<u64>,
        lane: RpcLane,
        auth: Option<&RpcAuthToken>,
    ) -> Self {
        Self {
            credit,
            lane,
            auth: auth.cloned(),
        }
    }

    pub(crate) fn matches(&self, other: &Self) -> bool {
        self.credit == other.credit
            && self.lane == other.lane
            && self.auth.as_ref().map(|auth| auth.fingerprint)
                == other.auth.as_ref().map(|auth| auth.fingerprint)
            && self.auth == other.auth
    }
}

pub struct PooledStream {
    pub(crate) stream: TcpStream,
    pub(crate) timeouts: TimeoutCache,
}

impl std::ops::Deref for PooledStream {
    type Target = TcpStream;

    fn deref(&self) -> &Self::Target {
        &self.stream
    }
}

impl std::ops::DerefMut for PooledStream {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.stream
    }
}

pub type IdleEntry<T> = (String, ConnectionScope, Instant, T);
type IdleConnection = IdleEntry<PooledStream>;

/// Idle keep-alive sockets retained for one peer in a small cluster.
pub const MAX_IDLE_PER_PEER: usize = 8;
/// Fallback total idle budget across peers and authentication scopes when `RLIMIT_NOFILE` is
/// unavailable.
pub const MAX_IDLE_CONNECTIONS: usize = 256;

fn max_idle_connections() -> usize {
    goose_exec::pool::try_active_driver_host()
        .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build())
        .open_file_limit()
        .map_or(MAX_IDLE_CONNECTIONS, |limit| (limit / 4).clamp(16, 1024))
}
/// An idle socket older than this is closed rather than reused.
pub const IDLE_CONNECTION_TTL: Duration = Duration::from_secs(30);

pub fn retain_idle<T>(
    idle: &mut Vec<IdleEntry<T>>,
    addr: &str,
    scope: ConnectionScope,
    now: Instant,
    conn: T,
) -> bool {
    idle.retain(|(_, _, since, _)| now.saturating_duration_since(*since) < IDLE_CONNECTION_TTL);
    let same_peer = idle
        .iter()
        .filter(|entry| entry.0 == addr && entry.1.lane == scope.lane)
        .count();
    // A return below either cap needs no census of the other endpoints.
    let wide = same_peer >= 4
        && idle.len() >= 32
        && idle
            .iter()
            .map(|entry| entry.0.as_str())
            .collect::<goose_ir::hash::TableSet<_>>()
            .len()
            > 32;
    let cap = if wide { 4 } else { MAX_IDLE_PER_PEER };
    if same_peer >= cap {
        // Retire excess sockets within the same (peer, lane) so bulk data sockets can
        // never evict or starve control-plane keep-alive connections.
        let mut excess = same_peer - cap;
        idle.retain(|entry| {
            if entry.0 == addr && entry.1.lane == scope.lane && excess != 0 {
                excess -= 1;
                false
            } else {
                true
            }
        });
        if let Some(i) = idle.iter().position(|entry| {
            entry.0 == addr && entry.1.lane == scope.lane && !entry.1.matches(&scope)
        }) {
            idle.remove(i);
        } else {
            return false;
        }
    } else if idle.len() >= 16 {
        let limit = max_idle_connections();
        while idle.len() >= limit {
            // Prefer evicting non-control sockets before ever touching a control socket.
            if let Some(pos) = idle
                .iter()
                .position(|entry| entry.1.lane != RpcLane::Control)
            {
                idle.remove(pos);
            } else {
                idle.remove(0);
            }
        }
    }
    idle.push((addr.to_owned(), scope, now, conn));
    true
}

// Bound idle connections across worker and coordinator endpoints.
pub(crate) type TunnelCreditHandler = Arc<dyn Fn(WireMessage) -> WireMessage + Send + Sync>;

#[derive(Default)]
pub struct ConnectionPool {
    idle: Mutex<Vec<IdleConnection>>,
    tunnels: RwLock<HashMap<String, Arc<crate::transport::tunnel::TunnelSession>>>,
    credit_handlers: RwLock<HashMap<u64, TunnelCreditHandler>>,
}

impl ConnectionPool {
    pub(crate) fn register_tunnel(
        &self,
        addr: String,
        session: Arc<crate::transport::tunnel::TunnelSession>,
    ) {
        self.tunnels.write().insert(addr, session);
    }

    pub(crate) fn unregister_tunnel(
        &self,
        addr: &str,
        session: &Arc<crate::transport::tunnel::TunnelSession>,
    ) {
        let mut tunnels = self.tunnels.write();
        if tunnels
            .get(addr)
            .is_some_and(|existing| Arc::ptr_eq(existing, session))
        {
            tunnels.remove(addr);
        }
    }

    pub(crate) fn get_tunnel(
        &self,
        addr: &str,
    ) -> Option<Arc<crate::transport::tunnel::TunnelSession>> {
        self.tunnels.read().get(addr).cloned()
    }

    pub(crate) fn register_tunnel_credit(&self, job_id: u64, handler: TunnelCreditHandler) {
        self.credit_handlers.write().insert(job_id, handler);
    }

    pub(crate) fn unregister_tunnel_credit(&self, job_id: u64) {
        self.credit_handlers.write().remove(&job_id);
    }

    pub(crate) fn dispatch_tunnel_credit(&self, job_id: u64, msg: WireMessage) -> WireMessage {
        let handler = self.credit_handlers.read().get(&job_id).cloned();
        match handler {
            Some(handler) => handler(msg),
            None => WireMessage::error(goose_ir::ErrorCode::Cancelled, "Scan budget is closed"),
        }
    }
    #[cfg(feature = "test-utils")]
    pub fn checkout(
        &self,
        addr: &str,
        scope: &ConnectionScope,
    ) -> exn::Result<PooledStream, DistributedError> {
        self.checkout_before(addr, scope, deadline_after(CONNECT_TIMEOUT)?)
    }

    /// Checks out a connection, connecting and authenticating a fresh one before `deadline`.
    #[cfg(feature = "test-utils")]
    pub(crate) fn checkout_before(
        &self,
        addr: &str,
        scope: &ConnectionScope,
        deadline: Instant,
    ) -> exn::Result<PooledStream, DistributedError> {
        self.checkout_with_status(addr, scope, deadline)
            .map(|(pooled, _)| pooled)
    }

    fn checkout_with_status(
        &self,
        addr: &str,
        scope: &ConnectionScope,
        deadline: Instant,
    ) -> exn::Result<(PooledStream, bool), DistributedError> {
        remaining_before(deadline, &format!("Connect to worker {addr}"))?;
        loop {
            let cached = {
                let mut idle = self.idle.lock();
                idle.iter()
                    .rposition(|(peer, job, _, _)| peer == addr && job.matches(scope))
                    .map(|i| idle.swap_remove(i))
            };
            let Some((_, _, since, pooled)) = cached else {
                return Self::connect_fresh(addr, scope, deadline).map(|conn| (conn, false));
            };
            if since.elapsed() < IDLE_CONNECTION_TTL && pooled.stream.set_nonblocking(true).is_ok()
            {
                let healthy = matches!(pooled.stream.peek(&mut [0]), Err(e) if e.kind() == io::ErrorKind::WouldBlock);
                if healthy && pooled.stream.set_nonblocking(false).is_ok() {
                    return Ok((pooled, true));
                }
            }
        }
    }

    fn connect_fresh(
        addr: &str,
        scope: &ConnectionScope,
        deadline: Instant,
    ) -> exn::Result<PooledStream, DistributedError> {
        let context = format!("Failed to connect to worker {addr}");
        remaining_before(deadline, &context)?;
        let mut stream =
            connect_before(addr, deadline).map_err(|error| link_error(&context, error))?;
        let mut timeouts = TimeoutCache::default();
        if let Some(token) = &scope.auth {
            authenticate_stream(&mut stream, &mut timeouts, token, deadline)?;
        }
        if scope.lane == RpcLane::Data {
            timeouts.write_frame(&mut stream, &WireMessage::OpenDataChannel)?;
            match check_handshake(timeouts.read_frame_bounded(
                &mut stream,
                4096,
                CONNECT_TIMEOUT,
            )?)? {
                WireMessage::OpenDataChannelAck => {}
                WireMessage::Error {
                    code,
                    message,
                    report,
                } => {
                    let mut err = DistributedError::new(
                        code,
                        format!("Worker {addr} rejected data channel: {message}"),
                    );
                    if let Some(rep) = report {
                        err = err.with_report(*rep);
                    }
                    exn::bail!(err);
                }
                _ => exn::bail!(DistributedError::transport(format!(
                    "Worker {addr}: unexpected response to OpenDataChannel"
                ))),
            }
        }
        Ok(PooledStream { stream, timeouts })
    }

    #[cfg(feature = "test-utils")]
    pub fn send_request(
        &self,
        addr: &str,
        scope: &ConnectionScope,
        prefix: &[u8],
        body: &[&[u8]],
        deadline: Instant,
    ) -> exn::Result<(PooledStream, bool), DistributedError> {
        self.send_request_for(&Default::default(), addr, scope, prefix, body, deadline)
    }

    fn send_request_for(
        &self,
        tenant: &goose_ir::TenantTag,
        addr: &str,
        scope: &ConnectionScope,
        prefix: &[u8],
        body: &[&[u8]],
        deadline: Instant,
    ) -> exn::Result<(PooledStream, bool), DistributedError> {
        let length = payload_length(prefix, body)?;
        // Admit the transfer before taking a socket: a connection that sat unused through a
        // long admission wait could be closed by the receiver's initial-frame timeout.
        with_scheduled_write(tenant, prefix.first().copied(), length, deadline, || {
            let (mut conn, mut reused) = self.checkout_with_status(addr, scope, deadline)?;
            loop {
                let mut disconnected = false;
                match conn.timeouts.write_admitted_payload_parts(
                    &mut conn.stream,
                    prefix,
                    body,
                    &mut disconnected,
                    deadline,
                ) {
                    Ok(()) => return Ok((conn, reused)),
                    Err(_) if reused && disconnected => {
                        drop(conn);
                        conn = Self::connect_fresh(addr, scope, deadline)?;
                        reused = false;
                    }
                    Err(err) => return Err(prefix_worker_error(addr, err)),
                }
            }
        })
    }

    pub fn release(&self, addr: &str, scope: ConnectionScope, stream: PooledStream) {
        let now = Instant::now();
        retain_idle(&mut self.idle.lock(), addr, scope, now, stream);
    }
}

// A scan credit listener belongs to one job. Its port can be rebound before the
// previous accepted socket has observed shutdown.
pub(crate) fn clear_credit_connections_in(host: &goose_ir::GlobalContext, job: u64) {
    crate::DistributedGlobalContext::of(host)
        .rpc_pool()
        .idle
        .lock()
        .retain(|(_, owner, _, _)| owner.credit != Some(job));
}

pub(crate) fn prefix_worker_error(addr: &str, err: Exn<DistributedError>) -> Exn<DistributedError> {
    let code = err.code;
    let msg = format!("Worker {addr}: {}", err.message);
    err.raise(DistributedError::new(code, msg))
}

pub fn unwrap_rpc_response(
    addr: &str,
    resp: WireMessage,
) -> exn::Result<WireMessage, DistributedError> {
    match resp {
        WireMessage::Error {
            code,
            message,
            report,
        } => {
            let mut err =
                DistributedError::new(code, format!("Remote worker {addr} error: {message}"));
            if let Some(mut rep) = report {
                rep.context.merge_missing(&goose_ir::ErrorContext {
                    worker_id: Some(addr.to_owned()),
                    ..Default::default()
                });
                rep.enforce_bounds();
                err = err.with_report(*rep);
            } else {
                err = err.with_context(goose_ir::ErrorContext {
                    worker_id: Some(addr.to_owned()),
                    ..Default::default()
                });
            }
            exn::bail!(err);
        }
        resp => Ok(resp),
    }
}

pub(crate) struct ResultReceiver<'a> {
    pub(crate) sink: &'a goose_exec::engine::RootOutput,
    pub(crate) pool: Arc<goose_exec::MemoryPool>,
    pub(crate) on_failure: &'a mut dyn FnMut(&DistributedError),
}

/// Sends `msg` and reads its reply within `timeout`. Writing the request, including
/// connecting, gets at most `write_timeout` of it.
#[expect(
    clippy::too_many_arguments,
    reason = "internal RPC exchange threads explicit auth, timeouts, and receive pool without TLS"
)]
fn exchange_payload_typed(
    addr: &str,
    msg: &WireMessage,
    (timeout, write_timeout): (Duration, Duration),
    credit_scope: Option<u64>,
    tenant: &goose_ir::TenantTag,
    auth: Option<&RpcAuthToken>,
    mut output: Option<ResultReceiver<'_>>,
    receive_pool: Option<&Arc<goose_exec::MemoryPool>>,
) -> exn::Result<WireMessage, DistributedError> {
    let host = receive_pool
        .and_then(|p| p.host().cloned())
        .or_else(goose_exec::pool::try_active_driver_host)
        .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build());
    let pool = crate::DistributedGlobalContext::of(&host).rpc_pool();
    if crate::transport::tunnel::is_tunnel_addr(addr) {
        let session = pool.get_tunnel(addr).ok_or_else(|| {
            DistributedError::transport(format!("Worker {addr}: control tunnel is not connected"))
        })?;
        return session.call_rpc(addr, &msg.encode(), timeout, output, receive_pool);
    }
    // Never replay a partially written request. A checkout error precedes every byte.
    let scope = ConnectionScope::with_auth(credit_scope, msg.lane(), auth);
    // One deadline bounds writing the request and reading its reply. Each frame of a
    // result stream gets its own timeout instead.
    let now = Instant::now();
    let deadline = now + timeout;
    let write_deadline = deadline.min(now + write_timeout);
    let (prefix, body) = msg.payload_parts();
    let (mut pooled, _reused) =
        pool.send_request_for(tenant, addr, &scope, &prefix, &body, write_deadline)?;
    // The worker may run for minutes before it replies.
    drop(prefix);
    let result = (|| loop {
        let wait = if output.is_some() {
            goose_vector::QueryDeadline::current().cap(timeout)
        } else {
            remaining_before(deadline, &format!("Worker {addr} reply"))?
        };
        let reply = pooled
            .timeouts
            .read_frame_bounded_in(
                &mut pooled.stream,
                MAX_FRAME_BYTES,
                wait,
                receive_pool.or_else(|| output.as_ref().map(|receiver| &receiver.pool)),
                tenant,
            )
            .map_err(|e| prefix_worker_error(addr, e))?;
        let WireMessage::StageResultBatch { bytes } = reply else {
            return check_handshake(reply);
        };
        deliver_stream_batch(&mut output, bytes, |ctrl| {
            pooled.timeouts.write_frame(&mut pooled.stream, ctrl)
        })?;
    })();
    // A failed worker can have a credit frame in flight. Only the successful
    // terminal stage frame proves that both ends finished this conversation.
    if matches!(&result, Ok(WireMessage::StageResult { .. }))
        || (output.is_none() && result.is_ok())
    {
        pool.release(addr, scope, pooled);
    }
    result
}

/// A fresh, idempotent health check independent of any stale pooled socket.
#[cfg(feature = "test-utils")]
pub fn probe_worker(addr: &str) -> exn::Result<(), DistributedError> {
    probe_worker_with_auth(addr, None)
}

/// A fresh, idempotent health check using optional cluster RPC authentication.
pub(crate) fn probe_worker_with_auth(
    addr: &str,
    auth: Option<&RpcAuthToken>,
) -> exn::Result<(), DistributedError> {
    let host = goose_exec::pool::try_active_driver_host();
    probe_worker_inner(host.as_deref(), addr, auth)
}

/// A fresh, idempotent health check using `host`'s RPC pool and optional cluster RPC
/// authentication.
pub fn probe_worker_in_with_auth(
    host: &goose_ir::GlobalContext,
    addr: &str,
    auth: Option<&RpcAuthToken>,
) -> exn::Result<(), DistributedError> {
    probe_worker_inner(Some(host), addr, auth)
}

fn probe_worker_inner(
    host: Option<&goose_ir::GlobalContext>,
    addr: &str,
    auth: Option<&RpcAuthToken>,
) -> exn::Result<(), DistributedError> {
    if crate::transport::tunnel::is_tunnel_addr(addr) {
        let Some(host) = host else {
            exn::bail!(DistributedError::transport(format!(
                "Worker {addr}: control tunnel is not connected"
            )));
        };
        let session = crate::DistributedGlobalContext::of(host)
            .rpc_pool()
            .get_tunnel(addr)
            .ok_or_else(|| {
                DistributedError::transport(format!(
                    "Worker {addr}: control tunnel is not connected"
                ))
            })?;
        return session.probe(addr);
    }
    let mut stream = connect(addr).map_err(|e| DistributedError::transport(e.to_string()))?;
    let mut timeouts = TimeoutCache::default();
    if let Some(token) = auth {
        authenticate_stream(
            &mut stream,
            &mut timeouts,
            token,
            Instant::now() + CONNECT_TIMEOUT,
        )?;
    }
    timeouts.write_frame(&mut stream, &WireMessage::ping())?;
    check_probe_reply(check_handshake(timeouts.read_frame_bounded(
        &mut stream,
        4096,
        CONNECT_TIMEOUT,
    )?)?)
}

pub(crate) fn deliver_stream_batch(
    output: &mut Option<ResultReceiver<'_>>,
    bytes: crate::protocol::ChunkPayload,
    send_ctrl: impl FnOnce(&WireMessage) -> exn::Result<(), DistributedError>,
) -> exn::Result<(), DistributedError> {
    let Some(receiver) = output.as_mut() else {
        exn::bail!(DistributedError::data_corruption(
            "Unrequested result stream"
        ));
    };
    if let Err(err) = result_stream::deliver(receiver.sink, Arc::clone(&receiver.pool), bytes) {
        // Stopping this stream can immediately cancel an overlapping producer.
        // Preserve the delivery error before the producer can report cancellation.
        (receiver.on_failure)(&err);
        let _ = send_ctrl(&WireMessage::StopResultStream);
        return Err(err);
    }
    send_ctrl(&WireMessage::ResultCredit)
}

pub(crate) fn check_probe_reply(reply: WireMessage) -> exn::Result<(), DistributedError> {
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

#[cfg(feature = "test-utils")]
pub fn send_rpc_typed_in_pool(
    addr: &str,
    msg: &WireMessage,
    receive_pool: &Arc<goose_exec::MemoryPool>,
) -> exn::Result<WireMessage, DistributedError> {
    send_rpc_typed_in_pool_with_auth(addr, msg, receive_pool, None)
}

pub fn send_rpc_typed_in_pool_with_auth(
    addr: &str,
    msg: &WireMessage,
    receive_pool: &Arc<goose_exec::MemoryPool>,
    auth: Option<&RpcAuthToken>,
) -> exn::Result<WireMessage, DistributedError> {
    send_rpc_typed_with_pool(addr, msg, Some(receive_pool), auth)
}

fn send_rpc_typed_with_pool(
    addr: &str,
    msg: &WireMessage,
    receive_pool: Option<&Arc<goose_exec::MemoryPool>>,
    auth: Option<&RpcAuthToken>,
) -> exn::Result<WireMessage, DistributedError> {
    let cleanup = matches!(
        msg,
        WireMessage::CancelJob { .. } | WireMessage::ClearJob { .. }
    );
    let _cleanup = cleanup.then(|| goose_vector::QueryDeadline::default().replace());
    let deadline = msg.stage_deadline();
    let _scope = deadline.enter();
    let timeout = reply_timeout(msg);
    let credit_scope = match msg {
        WireMessage::ChargeScanBytes { job_id, .. } => Some(*job_id),
        _ => None,
    };
    let result = send_scoped_rpc_typed_in_pool(
        addr,
        msg,
        timeout,
        request_write_timeout(msg),
        &msg.stage_tenant(),
        credit_scope,
        auth,
        receive_pool,
    );
    if result.is_err() && goose_vector::QueryDeadline::current().remaining_ms() == Some(0) {
        exn::bail!(DistributedError::new(
            goose_ir::ErrorCode::Cancelled,
            "Query deadline expired"
        ));
    }
    result
}

/// How long a caller waits for the reply to `msg` before the query deadline caps it.
pub fn reply_timeout(msg: &WireMessage) -> Duration {
    match msg {
        WireMessage::RunStage { .. } | WireMessage::RunSinkStage { .. } => msg
            .stage_deadline()
            .remaining_ms()
            .map(Duration::from_millis)
            .unwrap_or(STAGE_TIMEOUT),
        // Pull shuffle fetches can read back from local NVMe/object-store spill files.
        WireMessage::FetchShuffleChunk { .. } | WireMessage::FetchShuffleBatch { .. } => {
            TRANSFER_TIMEOUT
        }
        _ => FRAME_TIMEOUT,
    }
}

/// How long writing the request `msg` may take.
pub fn request_write_timeout(_msg: &WireMessage) -> Duration {
    FRAME_TIMEOUT
}

/// The time left before `deadline`, capped by the query deadline. None left fails at once
/// as a timeout rather than starting a wait that cannot finish.
pub fn remaining_before(
    deadline: Instant,
    context: &str,
) -> exn::Result<Duration, DistributedError> {
    let left = goose_vector::QueryDeadline::current()
        .cap(deadline.saturating_duration_since(Instant::now()));
    if left.is_zero() {
        return Err(link_error(
            context,
            io::Error::new(io::ErrorKind::TimedOut, "RPC deadline expired"),
        ));
    }
    Ok(left)
}

#[cfg(feature = "test-utils")]
pub fn send_rpc(addr: &str, msg: &WireMessage) -> exn::Result<WireMessage, DistributedError> {
    send_rpc_with_auth(addr, msg, None)
}

pub fn send_rpc_with_auth(
    addr: &str,
    msg: &WireMessage,
    auth: Option<&RpcAuthToken>,
) -> exn::Result<WireMessage, DistributedError> {
    send_rpc_typed_with_pool(addr, msg, None, auth)
}

/// Sends a control-plane RPC strictly on `RpcLane::Control` (heartbeats, cancel/clear, leases).
#[cfg(feature = "test-utils")]
pub fn send_control_rpc(
    addr: &str,
    msg: &WireMessage,
) -> exn::Result<WireMessage, DistributedError> {
    send_control_rpc_with_auth(addr, msg, None)
}

/// Sends a control-plane RPC strictly on `RpcLane::Control` with explicit optional auth.
pub fn send_control_rpc_with_auth(
    addr: &str,
    msg: &WireMessage,
    auth: Option<&RpcAuthToken>,
) -> exn::Result<WireMessage, DistributedError> {
    if msg.lane() != RpcLane::Control {
        exn::bail!(DistributedError::internal(
            "send_control_rpc requires a Control-lane WireMessage"
        ));
    }
    send_scoped_rpc_typed(addr, msg, FRAME_TIMEOUT, None, auth)
}

/// Sends a pull-shuffle data RPC strictly on the isolated `RpcLane::Data` channel.
#[cfg(feature = "test-utils")]
pub fn send_data_rpc(
    addr: &str,
    msg: &WireMessage,
    receive_pool: Option<&Arc<goose_exec::MemoryPool>>,
) -> exn::Result<WireMessage, DistributedError> {
    send_data_for(addr, msg, receive_pool, &Default::default(), None)
}

fn send_data_for(
    addr: &str,
    msg: &WireMessage,
    receive_pool: Option<&Arc<goose_exec::MemoryPool>>,
    tenant: &goose_ir::TenantTag,
    auth: Option<&RpcAuthToken>,
) -> exn::Result<WireMessage, DistributedError> {
    if msg.lane() != RpcLane::Data {
        exn::bail!(DistributedError::internal(
            "send_data_rpc requires a Data-lane WireMessage"
        ));
    }
    send_scoped_rpc_typed_in_pool(
        addr,
        msg,
        TRANSFER_TIMEOUT,
        FRAME_TIMEOUT,
        tenant,
        None,
        auth,
        receive_pool,
    )
}

/// TCP `RpcLane::Data` fetcher for [`crate::pull_stream::PullShuffleStream`].
pub struct DataLaneShuffleFetcher {
    tenant: goose_ir::TenantTag,
    auth: Option<RpcAuthToken>,
    receive_pool: Option<Arc<goose_exec::MemoryPool>>,
}

impl DataLaneShuffleFetcher {
    /// Creates a fetcher sending `FetchShuffleChunk` requests over isolated data-plane sockets.
    #[cfg(feature = "test-utils")]
    pub fn new(
        auth: Option<RpcAuthToken>,
        receive_pool: Option<Arc<goose_exec::MemoryPool>>,
    ) -> Arc<Self> {
        Self::for_tenant(auth, receive_pool, Default::default())
    }

    pub fn for_tenant(
        auth: Option<RpcAuthToken>,
        receive_pool: Option<Arc<goose_exec::MemoryPool>>,
        tenant: goose_ir::TenantTag,
    ) -> Arc<Self> {
        Arc::new(Self {
            auth,
            receive_pool,
            tenant,
        })
    }
}

impl ShuffleChunkFetcher for DataLaneShuffleFetcher {
    fn fetch_remote(
        &self,
        addr: &str,
        req: FetchChunkRequest,
    ) -> exn::Result<FetchChunkResponse, goose_exec::error::ExecError> {
        let msg = WireMessage::FetchShuffleChunk { req };
        let reply = send_data_for(
            addr,
            &msg,
            self.receive_pool.as_ref(),
            &self.tenant,
            self.auth.as_ref(),
        )?;
        match reply {
            WireMessage::FetchShuffleChunkReply { resp } => Ok(resp),
            other => Err(goose_exec::error::ExecError::internal(format!(
                "Worker {addr}: unexpected pull shuffle reply {other:?}"
            ))
            .into()),
        }
    }

    fn fetch_remote_batch(
        &self,
        addr: &str,
        mut reqs: Vec<FetchChunkRequest>,
        max_total_bytes: u32,
        stop_on_incomplete: bool,
    ) -> exn::Result<Vec<FetchChunkResponse>, goose_exec::error::ExecError> {
        if reqs.is_empty() {
            return Ok(Vec::new());
        }
        if reqs.len() == 1 {
            let mut req = reqs.pop().expect("checked len == 1");
            req.max_bytes = req.max_bytes.min(max_total_bytes.max(1)).max(1);
            return Ok(vec![self.fetch_remote(addr, req)?]);
        }
        let msg = WireMessage::FetchShuffleBatch {
            max_total_bytes: max_total_bytes.max(1),
            stop_on_incomplete,
            reqs,
        };
        let reply = send_data_for(
            addr,
            &msg,
            self.receive_pool.as_ref(),
            &self.tenant,
            self.auth.as_ref(),
        )?;
        match reply {
            WireMessage::FetchShuffleBatchReply { resps } => Ok(resps),
            other => Err(goose_exec::error::ExecError::internal(format!(
                "Worker {addr}: unexpected pull shuffle batch reply {other:?}"
            ))
            .into()),
        }
    }
}

#[cfg(feature = "test-utils")]
pub fn send_scan_charge(
    endpoint: &ScanCreditEndpoint,
    msg: &WireMessage,
) -> exn::Result<u64, DistributedError> {
    send_scan_charge_with_auth(endpoint, msg, None)
}

pub fn send_scan_charge_with_auth(
    endpoint: &ScanCreditEndpoint,
    msg: &WireMessage,
    auth: Option<&RpcAuthToken>,
) -> exn::Result<u64, DistributedError> {
    match send_scoped_rpc_typed(
        &endpoint.addr,
        msg,
        FRAME_TIMEOUT,
        Some(endpoint.instance),
        auth,
    )? {
        WireMessage::ScanCreditGranted { granted_bytes } => Ok(granted_bytes),
        _ => exn::bail!(DistributedError::transport(
            "Unexpected scan credit response"
        )),
    }
}

pub(crate) fn read_static_progress(
    addr: &str,
    job_id: u64,
    auth: Option<&RpcAuthToken>,
) -> exn::Result<WireMessage, DistributedError> {
    send_scoped_rpc_typed(
        addr,
        &WireMessage::ReadStaticProgress { job_id },
        Duration::from_millis(100),
        None,
        auth,
    )
}

#[cfg(feature = "test-utils")]
pub fn send_result_stage(
    addr: &str,
    msg: &WireMessage,
    output: &goose_exec::engine::RootOutput,
    pool: Arc<goose_exec::MemoryPool>,
    on_failure: impl FnMut(&DistributedError),
) -> exn::Result<WireMessage, DistributedError> {
    send_result_stage_with_auth(addr, msg, output, pool, None, on_failure)
}

pub fn send_result_stage_with_auth(
    addr: &str,
    msg: &WireMessage,
    output: &goose_exec::engine::RootOutput,
    pool: Arc<goose_exec::MemoryPool>,
    auth: Option<&RpcAuthToken>,
    mut on_failure: impl FnMut(&DistributedError),
) -> exn::Result<WireMessage, DistributedError> {
    let _deadline = msg.stage_deadline().enter();
    let reply = exchange_payload_typed(
        addr,
        msg,
        (STAGE_TIMEOUT, FRAME_TIMEOUT),
        None,
        &msg.stage_tenant(),
        auth,
        Some(ResultReceiver {
            sink: output,
            pool,
            on_failure: &mut on_failure,
        }),
        None,
    )?;
    unwrap_rpc_response(addr, reply)
}

fn send_scoped_rpc_typed(
    addr: &str,
    msg: &WireMessage,
    timeout: Duration,
    credit_scope: Option<u64>,
    auth: Option<&RpcAuthToken>,
) -> exn::Result<WireMessage, DistributedError> {
    send_scoped_rpc_typed_in_pool(
        addr,
        msg,
        timeout,
        FRAME_TIMEOUT,
        &msg.stage_tenant(),
        credit_scope,
        auth,
        None,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal RPC helper threads explicit auth, timeouts, and receive pool without TLS"
)]
fn send_scoped_rpc_typed_in_pool(
    addr: &str,
    msg: &WireMessage,
    timeout: Duration,
    write_timeout: Duration,
    tenant: &goose_ir::TenantTag,
    credit_scope: Option<u64>,
    auth: Option<&RpcAuthToken>,
    receive_pool: Option<&Arc<goose_exec::MemoryPool>>,
) -> exn::Result<WireMessage, DistributedError> {
    let timeout = goose_vector::QueryDeadline::current().cap(timeout);
    if timeout.is_zero() {
        exn::bail!(DistributedError::new(
            goose_ir::ErrorCode::Cancelled,
            "Query deadline expired"
        ));
    }
    let resp = exchange_payload_typed(
        addr,
        msg,
        (timeout, write_timeout),
        credit_scope,
        tenant,
        auth,
        None,
        receive_pool,
    )?;
    // A credit denial is the query's scan error. Preserve its exact message.
    if credit_scope.is_some()
        && let WireMessage::Error { code, message, .. } = resp
    {
        exn::bail!(DistributedError::new(code, message));
    }
    unwrap_rpc_response(addr, resp)
}
