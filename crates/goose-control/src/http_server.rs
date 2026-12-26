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

mod admin;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod discovery;
#[cfg(not(feature = "test-utils"))]
mod discovery;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod jobs;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod jobs;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod query;
#[cfg(not(feature = "test-utils"))]
mod query;
mod router;
mod uploads;

use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use asyncband::semaphore::Semaphore;
use asyncband::shutdown::ShutdownWatch;
pub use discovery::LocalDataFile;
pub use discovery::LocalFilesResponse;
pub use discovery::scan_local_data_files;
use router::request_timeout_ms;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use router::routes_for_test;
use router::unknown_route;
use tokio::net::TcpListener;
use tokio::net::TcpStream;

use crate::ControlError;
use crate::ControlPlane;
pub(crate) use crate::http_protocol::HttpOut;
use crate::http_protocol::ParsedHttpRequest;
use crate::http_protocol::read_http_request;
use crate::http_protocol::spawn_checked;
use crate::http_protocol::write_http_response;

/// Self-contained Console bundle, also used for offline query profiles.
pub const CONSOLE_HTML: &str = include_str!("../assets/console.html");
const HTTP_IO_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_MAX_EXTERNAL_CONNECTIONS: usize = 256;
const DEFAULT_MAX_INTERNAL_CONNECTIONS: usize = 256;

pub(crate) fn default_http_connection_limits() -> (usize, usize) {
    match goose_ir::GlobalContext::current().open_file_limit() {
        Some(limit) => {
            let per_lane = (limit / 8).clamp(8, 512);
            (per_lane, per_lane)
        }
        None => (
            DEFAULT_MAX_EXTERNAL_CONNECTIONS,
            DEFAULT_MAX_INTERNAL_CONNECTIONS,
        ),
    }
}
const WORKER_PREFIX: &str = "/api/v1/internal/worker/";
/// Pause after a failed accept. A pending connection that cannot be accepted (for example at
/// the descriptor limit) keeps the listener readable, so retrying at once would spin.
pub(crate) const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(50);

impl ControlPlane {
    /// Stage a new operator baseline without tightening the running generation.
    pub fn workspace_loader(&self, memory: Option<usize>) -> Self {
        let mut loader = self.clone();
        if let Some(bytes) = memory {
            let mut session = self.catalog.read_session().fork();
            session.clamp_memory_limit(bytes);
            loader.catalog = crate::ControlCatalog::from_session(session);
        }
        loader
    }

    /// Applies the limits of the generation pinned for authentication, including across
    /// reloads. Explicit server limits replace workspace defaults. A request or quota can
    /// only tighten the effective ceiling.
    pub(crate) fn apply_workspace_quota(&self, principal: &mut goose_io::auth::Principal) {
        let options = &self.jobs.options;
        let baseline = self.baseline();
        let limits = baseline.runtime.workspace_limits();
        let quota = &mut principal.quota;
        if let Some(bytes) = baseline
            .tables
            .as_ref()
            .and_then(|tables| tables.config().remote_stage_memory_limit_bytes)
        {
            quota.max_memory_bytes =
                Some(quota.max_memory_bytes.unwrap_or(u64::MAX).min(bytes as u64));
        }
        if options.default_timeout_ms.is_none() {
            quota.max_timeout_ms = quota
                .max_timeout_ms
                .into_iter()
                .chain(limits.timeout_ms)
                .min();
        }
        if options.default_max_scan_bytes.is_none() {
            quota.max_scan_bytes = quota
                .max_scan_bytes
                .into_iter()
                .chain(limits.max_scan_bytes)
                .min();
        }
        if options.default_max_recursion_depth.is_none() {
            quota.max_recursion_depth = quota
                .max_recursion_depth
                .into_iter()
                .chain(limits.max_recursion_depth.filter(|&d| d > 0))
                .min();
        }
    }
}

/// Async HTTP/1.1 Control Plane API + Embedded White-Box Web Console server.
pub struct HttpControlServer {
    listener: TcpListener,
    local_addr: SocketAddr,
    control: ControlPlane,
    max_external_connections: usize,
    max_internal_connections: usize,
}

impl HttpControlServer {
    pub async fn bind(bind_addr: &str, control: ControlPlane) -> exn::Result<Self, ControlError> {
        let listener = TcpListener::bind(bind_addr)
            .await
            .map_err(|e| ControlError::transport(format!("HTTP bind error on {bind_addr}: {e}")))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| ControlError::transport(format!("HTTP local_addr error: {e}")))?;
        if !local_addr.ip().to_canonical().is_loopback()
            && !control.auth_state().requires_auth()
            && !control.jobs.options.insecure_no_auth
        {
            return Err(ControlError::auth_required("Non-loopback HTTP requires [auth], --token-file, --dev-token or explicit --insecure-no-auth").into());
        }
        let (max_external_connections, max_internal_connections) = default_http_connection_limits();
        Ok(Self {
            listener,
            local_addr,
            control,
            max_external_connections,
            max_internal_connections,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub async fn serve(self, shutdown: ShutdownWatch) -> exn::Result<(), ControlError> {
        let sweep = http_delay(Duration::from_secs(60));
        tokio::pin!(sweep);
        let mut handlers = tokio::task::JoinSet::new();
        let total_connections = self
            .max_external_connections
            .saturating_add(self.max_internal_connections);
        let connections = Arc::new(Semaphore::new(total_connections));
        let external = Arc::new(Semaphore::new(self.max_external_connections));
        let internal = Arc::new(Semaphore::new(self.max_internal_connections));
        loop {
            tokio::select! {
                biased;
                _ = shutdown.shutdown_requested() => {
                    break;
                }
                _ = &mut sweep => {
                    self.control.jobs.uploads.prune();
                    self.control.jobs.prune_expired_results();
                    sweep.set(http_delay(Duration::from_secs(60)));
                }
                _ = handlers.join_next(), if !handlers.is_empty() => {}
                accept_res = self.listener.accept() => {
                    match accept_res {
                        Ok((stream, peer)) => {
                            let _ = stream.set_nodelay(true);
                            let Some(permit) = connections.clone().try_acquire_owned(1) else {
                                log::warn!("HTTP connection limit reached; rejecting connection from {peer}");
                                continue;
                            };
                            let external = external.clone();
                            let internal = internal.clone();
                            let ctrl = self.control.clone();
                            let global = ctrl.global.clone();
                            handlers.spawn(global.scope(async move {
                                let _permit = permit;
                                if let Err(e) = handle_http_connection(stream, peer, ctrl, external, internal).await {
                                    log::warn!("HTTP connection error from {peer}: {e}");
                                }
                            }));
                        }
                        // A failed accept concerns one pending connection or a transient
                        // resource limit such as the descriptor limit. The listener stays
                        // usable, so back off briefly instead of stopping the coordinator.
                        Err(e) => {
                            log::warn!("HTTP accept error: {e}");
                            http_delay(ACCEPT_ERROR_BACKOFF).await;
                        }
                    }
                }
            }
        }
        handlers.shutdown().await;
        Ok(())
    }
}

/// Tracks client requests for jobs, including the response body, so a drain can tell when
/// clients are done with the results.
#[derive(Default)]
pub struct JobRequests(parking_lot::Mutex<JobRequestState>);

#[derive(Default)]
struct JobRequestState {
    active: usize,
    last_finished_ns: Option<u64>,
}

pub(crate) struct JobRequestGuard(Arc<JobRequests>);

impl JobRequests {
    pub(crate) fn begin(self: &Arc<Self>) -> JobRequestGuard {
        self.0.lock().active += 1;
        JobRequestGuard(self.clone())
    }

    /// No request is in progress and none finished within `period`.
    pub fn quiet_for(&self, period: Duration) -> bool {
        let state = self.0.lock();
        state.active == 0
            && state.last_finished_ns.is_none_or(|finished| {
                let quiet = crate::cluster::monotonic_now_ns().saturating_sub(finished);
                Duration::from_nanos(quiet) >= period
            })
    }
}

impl Drop for JobRequestGuard {
    fn drop(&mut self) {
        let mut state = self.0.0.lock();
        state.active -= 1;
        state.last_finished_ns = Some(crate::cluster::monotonic_now_ns());
    }
}

pub(crate) fn http_delay(duration: Duration) -> tokio::time::Sleep {
    tokio::time::sleep(duration)
}

pub(crate) async fn http_timeout<T>(
    future: impl Future<Output = T>,
) -> Result<T, tokio::time::error::Elapsed> {
    timeout_after(HTTP_IO_TIMEOUT, future).await
}

pub(crate) async fn timeout_after<T>(
    limit: Duration,
    future: impl Future<Output = T>,
) -> Result<T, tokio::time::error::Elapsed> {
    tokio::time::timeout(limit, future).await
}

pub(crate) fn box_future<'a, T>(
    fut: impl Future<Output = T> + Send + 'a,
) -> Pin<Box<dyn Future<Output = T> + Send + 'a>> {
    Box::pin(fut)
}

async fn handle_http_connection(
    mut stream: TcpStream,
    peer: SocketAddr,
    control: ControlPlane,
    external: Arc<Semaphore>,
    internal: Arc<Semaphore>,
) -> exn::Result<(), ControlError> {
    let local = stream
        .local_addr()
        .map_err(|e| ControlError::transport(format!("HTTP socket address: {e}")))?;
    let mut leftover = Vec::with_capacity(4096);
    let mut connection = None;
    let refuses_credential = |path: &str, authorization: Option<&str>| {
        let internal = path.starts_with(WORKER_PREFIX);
        (path == "/api/v1" || path.starts_with("/api/v1/") || path == "/metrics")
            && !control
                .auth_state()
                .may_authenticate(internal, authorization)
    };
    loop {
        // Held until the response is written.
        let mut _job_request = None;
        let (resp, keep_alive, chunked) = match http_timeout(read_http_request(
            &mut stream,
            &mut leftover,
            refuses_credential,
        ))
        .await
        {
            Ok(Ok(Some(req))) => {
                // Keep the permit through idle reads and WebSocket upgrades. A
                // keep-alive peer switching routes must enter the new pool.
                let worker = req.path.starts_with(WORKER_PREFIX);
                if connection.as_ref().map(|(kind, _)| *kind) != Some(worker) {
                    let (pool, error) = if worker {
                        (&internal, "Too many concurrent worker connections")
                    } else {
                        (&external, "Too many concurrent client connections")
                    };
                    let Some(permit) = Arc::clone(pool).try_acquire_owned(1) else {
                        let response = HttpOut::error(&ControlError::transport(error));
                        return write_http_response(&mut stream, response, false, req.http_11)
                            .await;
                    };
                    connection = Some((worker, permit));
                }
                if req.method == "GET" && req.path == router::WORKER_CHANNEL {
                    if let Err(resp) =
                        router::authorize_internal_worker_request(&req, local, Some(peer), &control)
                    {
                        write_http_response(&mut stream, resp, false, true).await?;
                        return Ok(());
                    }
                    match crate::worker_channel::validate_ws_upgrade(&req) {
                        Ok(accept_key) => {
                            return box_future(crate::worker_channel::accept_worker_channel(
                                stream, leftover, accept_key, control,
                            ))
                            .await;
                        }
                        Err(err) => {
                            let resp = HttpOut::error(&err);
                            write_http_response(&mut stream, resp, false, true).await?;
                            return Ok(());
                        }
                    }
                }
                if req.method == "POST" && req.path == uploads::PATH {
                    let _upload = control.job_requests.begin();
                    let http_11 = req.http_11;
                    let response = box_future(router::route_with_cors(
                        req,
                        local,
                        Some(peer),
                        &control.request_snapshot(),
                        Some((&mut stream, leftover)),
                    ))
                    .await;
                    return write_http_response(
                        &mut stream,
                        response
                            .with_header("X-Goose-Coordinator-Id", &control.jobs.coordinator_id),
                        false,
                        http_11,
                    )
                    .await;
                }
                if req.path == "/api/v1/jobs"
                    || req.path.starts_with("/api/v1/jobs/")
                    || req.path == query::PATH
                {
                    _job_request = Some(control.job_requests.begin());
                }
                let ka = req.keep_alive;
                let chunked = req.http_11;
                let abandon = crate::notebooks::abandons_on_disconnect(&req);
                let route = box_future(router::route_request_with_peer(
                    req,
                    local,
                    Some(peer),
                    &control,
                ));
                let response = if abandon {
                    match route_unless_disconnected(&stream, route).await {
                        Some(response) => response,
                        None => return Ok(()),
                    }
                } else {
                    route.await
                };
                (response, ka, chunked)
            }
            Ok(Ok(None)) => return Ok(()),
            Ok(Err(
                ref e @ crate::http_protocol::HttpFrameError::Unauthorized {
                    ref method,
                    ref path,
                    auth_scheme,
                },
            )) => {
                let reason = if path.starts_with(WORKER_PREFIX) {
                    "invalid_cluster_credential"
                } else if auth_scheme == "none" {
                    "missing_bearer_token"
                } else {
                    "invalid_bearer_token"
                };
                router::audit_auth_failure_scheme(
                    401,
                    method,
                    path,
                    Some(peer),
                    reason,
                    auth_scheme,
                );
                (
                    HttpOut::error_with_status(
                        e.http_status(),
                        &ControlError::auth_required(e.to_string()),
                    )
                    .with_header("WWW-Authenticate", "Bearer"),
                    false,
                    true,
                )
            }
            Ok(Err(e)) => (
                HttpOut::error_with_status(
                    e.http_status(),
                    &ControlError::new(e.error_code(), e.to_string()),
                ),
                false,
                true,
            ),
            Err(_) if connection.is_some() && leftover.is_empty() => return Ok(()),
            Err(_) => (
                HttpOut::error_with_status(
                    408,
                    &ControlError::timeout("HTTP request deadline expired"),
                ),
                false,
                true,
            ),
        };
        // A close-delimited HTTP/1.0 stream also ends the connection.
        let keep_alive = keep_alive && (chunked || resp.stream.is_none());
        write_http_response(&mut stream, resp, keep_alive, chunked).await?;
        if !keep_alive {
            return Ok(());
        }
    }
}

/// Drives `route` until it completes or the peer closes its side of the connection. A dropped
/// route releases its request-scoped work; the caller then closes the connection.
async fn route_unless_disconnected(
    stream: &TcpStream,
    route: impl std::future::Future<Output = HttpOut>,
) -> Option<HttpOut> {
    let mut route = std::pin::pin!(route);
    let mut probe = [0u8; 1];
    tokio::select! {
        response = &mut route => return Some(response),
        // Pipelined bytes are the next request, not a disconnect.
        peeked = stream.peek(&mut probe) => {
            if !matches!(peeked, Ok(n) if n > 0) {
                return None;
            }
        }
    }
    Some(route.await)
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
impl HttpControlServer {
    pub fn set_max_external_connections_for_test(&mut self, max: usize) {
        self.max_external_connections = max;
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub async fn route_request_for_test(
    req: ParsedHttpRequest,
    local: SocketAddr,
    control: &ControlPlane,
) -> HttpOut {
    router::route_request_with_peer(req, local, None, control).await
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn request_timeout_ms_for_test(req: &ParsedHttpRequest, body: Option<u64>) -> Option<u64> {
    request_timeout_ms(req, body)
}
