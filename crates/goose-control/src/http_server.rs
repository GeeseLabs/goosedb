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
mod uploads;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use asyncband::semaphore::Semaphore;
use asyncband::shutdown::ShutdownWatch;
pub use discovery::LocalDataFile;
pub use discovery::LocalFilesResponse;
pub use discovery::scan_local_data_files;
use fastant::Instant;
use goose_exec::distributed::protocol::WireMessage;
use goose_exec::distributed::transport;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;
use tokio::net::TcpListener;
use tokio::net::TcpStream;

use crate::ControlError;
use crate::ControlPlane;
use crate::http_protocol::Authority;
pub(crate) use crate::http_protocol::HttpOut;
use crate::http_protocol::ParsedHttpRequest;
use crate::http_protocol::read_http_request;
use crate::http_protocol::spawn_checked;
use crate::http_protocol::write_http_response;

/// Self-contained Console bundle, also used for offline query profiles.
pub const CONSOLE_HTML: &str = include_str!("../assets/console.html");
pub(super) const HTTP_IO_TIMEOUT: Duration = Duration::from_secs(15);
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

#[derive(Serialize)]
struct LocalEngineStatus {
    threads: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    local_files_root: Option<String>,
}

#[derive(Serialize)]
struct ClusterResponse {
    #[serde(flatten)]
    cluster: crate::ClusterSnapshot,
    cache: serde_json::Value,
    sandbox: SandboxPosture,
    local_engine: LocalEngineStatus,
}

#[derive(Serialize)]
struct SandboxPosture {
    local_path_confinement: bool,
    auth_required: bool,
    read_only: bool,
    memory_limit_bytes: Option<usize>,
    default_max_scan_bytes: Option<u64>,
    default_timeout_ms: Option<u64>,
    scratch_enabled: bool,
    pub job_store_tier: String,
    object_cache_enabled: bool,
    max_cell_input_rows: usize,
    max_cell_input_bytes: usize,
    notebooks_enabled: bool,
}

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

impl SandboxPosture {
    fn from_control(control: &ControlPlane) -> Self {
        let _global = control.global_context().enter();
        let session = control.catalog.read_session();
        let job = &control.jobs.options;
        let baseline = control.baseline();
        let limits = baseline.runtime.workspace_limits();
        Self {
            local_path_confinement: matches!(
                session.location_policy().local,
                goose_io::LocalPathPolicy::Confined { .. }
            ),
            auth_required: control.auth_state().requires_auth(),
            read_only: job.read_only,
            memory_limit_bytes: baseline.tables.as_ref().map_or_else(
                || session.config().memory_limit_bytes,
                |tables| tables.config().memory_limit_bytes,
            ),
            default_max_scan_bytes: job.default_max_scan_bytes.or(limits.max_scan_bytes),
            default_timeout_ms: job.default_timeout_ms.or(limits.timeout_ms),
            scratch_enabled: control.spill_dir.is_some(),
            job_store_tier: job.job_store_tier.as_str().into(),
            object_cache_enabled: goose_io::caching::process_cache().is_some(),
            max_cell_input_rows: job.max_input_rows,
            max_cell_input_bytes: job.max_input_bytes,
            notebooks_enabled: job.notebooks_dir.is_some(),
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

fn redacted_auth_scheme(header: Option<&str>) -> &'static str {
    let Some(raw) = header.map(str::trim).filter(|s| !s.is_empty()) else {
        return "none";
    };
    if raw
        .split_once(' ')
        .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("Bearer"))
    {
        "bearer_redacted"
    } else {
        "other_redacted"
    }
}

fn audit_auth_failure(
    status: u16,
    method: &str,
    path: &str,
    peer: Option<SocketAddr>,
    reason: &str,
    auth_header: Option<&str>,
) {
    audit_auth_failure_scheme(
        status,
        method,
        path,
        peer,
        reason,
        redacted_auth_scheme(auth_header),
    );
}

fn audit_auth_failure_scheme(
    status: u16,
    method: &str,
    path: &str,
    peer: Option<SocketAddr>,
    reason: &str,
    auth_scheme: &'static str,
) {
    let source = peer.map(|addr| addr.ip().to_string());
    log::warn!(
        "http_auth_denied status={} method={} path={:?} reason={} source={} auth={}",
        status,
        method,
        path,
        reason,
        source.as_deref().unwrap_or("unknown"),
        auth_scheme,
    );
    goose_io::execution_log::warning("http_auth_denied", || {
        json!({
            "http_status": status,
            "method": method,
            "path": path,
            "reason": reason,
            "source": source,
            "auth": auth_scheme,
        })
    });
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
    let options = &control.jobs.options;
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
                if req.method == "GET" && req.path == WORKER_CHANNEL {
                    let authority = req.headers.get("host").and_then(|v| Authority::parse(v));
                    let auth = control.auth_state();
                    let header = req.headers.get("authorization").map(String::as_str);
                    if !control.allows_remote_workers() {
                        audit_auth_failure(
                            403,
                            &req.method,
                            &req.path,
                            Some(peer),
                            "remote_workers_disabled",
                            header,
                        );
                        let resp = HttpOut::error(&ControlError::access_denied(
                            "Remote worker registration is disabled in ui mode",
                        ));
                        write_http_response(&mut stream, resp, false, true).await?;
                        return Ok(());
                    }
                    if !auth.requires_cluster_auth()
                        && !options.insecure_no_auth
                        && !authority.is_some_and(|host| host.matches_socket(local))
                    {
                        audit_auth_failure(
                            403,
                            &req.method,
                            &req.path,
                            Some(peer),
                            "host_mismatch",
                            header,
                        );
                        let resp = HttpOut::error(&ControlError::access_denied(
                            "Host does not match the local HTTP endpoint",
                        ));
                        write_http_response(&mut stream, resp, false, true).await?;
                        return Ok(());
                    }
                    if req.headers.contains_key("origin") {
                        audit_auth_failure(
                            403,
                            &req.method,
                            &req.path,
                            Some(peer),
                            "origin_not_allowed",
                            header,
                        );
                        let resp = HttpOut::error(&ControlError::access_denied(
                            "Origin header is not allowed on worker control channel",
                        ));
                        write_http_response(&mut stream, resp, false, true).await?;
                        return Ok(());
                    }
                    let authorized = auth.may_authenticate(true, header);
                    if !authorized {
                        audit_auth_failure(
                            401,
                            &req.method,
                            &req.path,
                            Some(peer),
                            "invalid_cluster_credential",
                            header,
                        );
                        let resp = HttpOut::error(&ControlError::auth_required(
                            "Bearer authorization required",
                        ))
                        .with_header("WWW-Authenticate", "Bearer");
                        write_http_response(&mut stream, resp, false, true).await?;
                        return Ok(());
                    }
                    match crate::worker_channel::validate_ws_upgrade(&req) {
                        Ok(accept_key) => {
                            return crate::worker_channel::accept_worker_channel(
                                stream, leftover, accept_key, control,
                            )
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
                    let response = route_with_cors(
                        req,
                        local,
                        Some(peer),
                        &control.request_snapshot(),
                        Some((&mut stream, leftover)),
                    )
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
                let route = route_request_with_peer(req, local, Some(peer), &control);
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
                audit_auth_failure_scheme(401, method, path, Some(peer), reason, auth_scheme);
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

#[derive(Deserialize)]
struct RegisterWorkerRequest {
    #[serde(default, deserialize_with = "crate::cluster::id_json::optional")]
    instance_id: Option<u64>,
    worker_id: String,
    rpc_addr: String,
    #[serde(default)]
    http_addr: Option<String>,
    #[serde(default = "default_cores")]
    cpu_cores: usize,
    #[serde(default)]
    memory_budget_bytes: Option<u64>,
    #[serde(default)]
    protocol_version: Option<u32>,
    #[serde(default)]
    engine_version: Option<String>,
    #[serde(default)]
    git_sha: Option<String>,
}

fn default_cores() -> usize {
    goose_ir::GlobalContext::current().available_parallelism()
}

#[derive(Deserialize)]
struct HeartbeatRequest {
    cache: Option<goose_io::caching::CacheStats>,
    worker_id: String,
    #[serde(deserialize_with = "crate::cluster::generation_json::deserialize")]
    generation: u64,
    #[serde(default)]
    active_tasks: usize,
    #[serde(default)]
    cpu_cores: Option<usize>,
    #[serde(default)]
    memory_budget_bytes: Option<u64>,
    #[serde(default)]
    shuffle_reservoir: Option<crate::cluster::WorkerShuffleReservoirStats>,
}

async fn route_request_with_peer(
    req: ParsedHttpRequest,
    local: SocketAddr,
    peer: Option<SocketAddr>,
    control: &ControlPlane,
) -> HttpOut {
    let needs_affinity = req.path == query::PATH
        || req.path == "/api/v1/jobs"
        || req.path.starts_with("/api/v1/jobs/")
        || req.path.starts_with("/api/v1/uploads/");
    let response = route_with_cors(req, local, peer, &control.request_snapshot(), None).await;
    if !needs_affinity {
        return response;
    }
    let response = response.with_header("X-Goose-Coordinator-Id", &control.jobs.coordinator_id);
    match control.jobs.state_id() {
        Some(state) => response.with_header("X-Goose-State-Id", state),
        None => response,
    }
}

async fn route_with_cors(
    req: ParsedHttpRequest,
    local: SocketAddr,
    peer: Option<SocketAddr>,
    control: &ControlPlane,
    upload: Option<(&mut TcpStream, Vec<u8>)>,
) -> HttpOut {
    let authority = req.headers.get("host").and_then(|v| Authority::parse(v));
    let auth_header = req.headers.get("authorization").map(String::as_str);
    let internal = req.path.starts_with(WORKER_PREFIX);
    let public_without_auth = if internal {
        !control.auth_state().requires_cluster_auth()
    } else {
        !control.auth_state().requires_auth()
    };
    if public_without_auth
        && !control.jobs.options.insecure_no_auth
        && !authority.is_some_and(|host| host.matches_socket(local))
    {
        audit_auth_failure(
            403,
            &req.method,
            &req.path,
            peer,
            "host_mismatch",
            auth_header,
        );
        return req.api_error(&ControlError::access_denied(
            "Host does not match the local HTTP endpoint",
        ));
    }
    if internal && req.headers.contains_key("origin") {
        audit_auth_failure(
            403,
            &req.method,
            &req.path,
            peer,
            "origin_not_allowed",
            auth_header,
        );
        return req.api_error(&ControlError::access_denied(
            "Origin header is not allowed on internal worker routes",
        ));
    }
    let origin = req
        .headers
        .get("origin")
        .filter(|origin| {
            control.cors_allow_origins.contains(origin)
                && origin.as_str() != "*"
                && !origin.eq_ignore_ascii_case("null")
        })
        .cloned();
    if matches!(req.method.as_str(), "POST" | "DELETE" | "PUT" | "PATCH")
        && origin.is_none()
        && req
            .headers
            .get("origin")
            .is_some_and(|value| !authority.is_some_and(|host| host.matches_origin(value)))
    {
        audit_auth_failure(
            403,
            &req.method,
            &req.path,
            peer,
            "origin_not_allowed",
            auth_header,
        );
        return req.api_error(&ControlError::access_denied(
            "Origin is not allowed for this request",
        ));
    }
    let response = if req.method == "OPTIONS" {
        if origin.is_none() {
            audit_auth_failure(
                403,
                &req.method,
                &req.path,
                peer,
                "cors_preflight_denied",
                auth_header,
            );
        }
        HttpOut::empty(if origin.is_some() { 204 } else { 403 })
    } else {
        route_authorized_request(req, local, peer, control, upload).await
    };
    if let Some(origin) = origin {
        response
            .with_header("Access-Control-Allow-Origin", origin)
            .with_header("Vary", "Origin")
            .with_header(
                "Access-Control-Expose-Headers",
                "X-Goose-Coordinator-Id, X-Goose-State-Id, X-Goose-Schema, ETag",
            )
            .with_header("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS")
            .with_header(
                "Access-Control-Allow-Headers",
                "Authorization, Content-Type, X-Goose-Tenant, X-Goose-Timeout-Ms, X-Goose-Coordinator-Id, If-Match, Idempotency-Key",
            )
    } else {
        response
    }
}

// Every dispatched method must be listed here. The integration matrix checks this
// inventory independently, including the streaming upload and worker upgrade.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Route {
    Public,
    Manifest,
    Metrics,
    Query,
    Submit,
    Jobs,
    Upload,
    Validate,
    Discovery,
    NotebookRead,
    NotebookWrite,
    Admin,
    EditWorkspace,
    Worker,
}

const WORKER_CHANNEL: &str = "/api/v1/internal/worker/channel";
const ROUTES: &[(&str, &str, Route)] = &[
    ("GET", "/", Route::Public),
    ("GET", "/index.html", Route::Public),
    ("GET", "/favicon.ico", Route::Public),
    ("GET", "/healthz", Route::Public),
    ("GET", "/readyz", Route::Public),
    ("GET", "/metrics", Route::Metrics),
    ("GET", "/api/v1", Route::Manifest),
    ("POST", query::PATH, Route::Query),
    ("POST", "/api/v1/jobs", Route::Submit),
    ("GET", "/api/v1/jobs", Route::Jobs),
    ("GET", "/api/v1/jobs/{}", Route::Jobs),
    ("DELETE", "/api/v1/jobs/{}", Route::Jobs),
    ("GET", "/api/v1/jobs/{}/profile", Route::Jobs),
    ("GET", "/api/v1/jobs/{}/results", Route::Jobs),
    ("POST", "/api/v1/jobs/{}/results", Route::Jobs),
    ("POST", "/api/v1/jobs/{}/column-stats", Route::Jobs),
    ("POST", uploads::PATH, Route::Upload),
    ("DELETE", "/api/v1/uploads/{}", Route::Upload),
    ("POST", "/api/v1/workspaces/validate", Route::Validate),
    ("GET", "/api/v1/workspace", Route::Admin),
    ("PUT", "/api/v1/workspace", Route::EditWorkspace),
    ("GET", "/api/v1/tables", Route::Discovery),
    ("GET", "/api/v1/tables/{}", Route::Discovery),
    ("GET", "/api/v1/tables/{}/sample", Route::Discovery),
    ("GET", "/api/v1/functions", Route::Discovery),
    ("GET", "/api/v1/local-files", Route::Discovery),
    ("GET", "/api/v1/notebooks", Route::NotebookRead),
    ("GET", "/api/v1/notebooks/", Route::NotebookRead),
    ("GET", "/api/v1/notebooks/{}", Route::NotebookRead),
    (
        "POST",
        "/api/v1/notebooks/check-versions",
        Route::NotebookRead,
    ),
    ("PUT", "/api/v1/notebooks/{}", Route::NotebookWrite),
    ("DELETE", "/api/v1/notebooks/{}", Route::NotebookWrite),
    ("GET", "/api/v1/cluster", Route::Admin),
    ("POST", "/api/v1/cluster/reload", Route::Admin),
    ("GET", "/api/v1/workers/{}", Route::Admin),
    ("PATCH", "/api/v1/workers/{}", Route::Admin),
    ("GET", WORKER_CHANNEL, Route::Worker),
    ("GET", "/api/v1/internal/worker/bootstrap", Route::Worker),
    ("POST", "/api/v1/internal/worker/register", Route::Worker),
    ("POST", "/api/v1/internal/worker/heartbeat", Route::Worker),
    ("POST", "/api/v1/internal/worker/{}/drain", Route::Worker),
    ("POST", "/api/v1/internal/worker/{}/undrain", Route::Worker),
];

impl Route {
    fn lookup(req: &ParsedHttpRequest) -> Option<Self> {
        ROUTES.iter().find_map(|&(method, pattern, route)| {
            if method != req.method {
                return None;
            }
            if let Some((prefix, suffix)) = pattern.split_once("{}") {
                let id = req.path.strip_prefix(prefix)?.strip_suffix(suffix)?;
                if id.is_empty() || id.contains('/') {
                    return None;
                }
            } else if pattern != req.path {
                return None;
            }
            Some(if pattern == "/" && query::prefers_json(req) {
                Self::Manifest
            } else {
                route
            })
        })
    }

    // None is reserved for non-client routes. An empty allowlist denies every scope.
    fn scopes(self, read_only: bool) -> Option<&'static [&'static str]> {
        match self {
            Self::Public | Self::Worker => None,
            Self::Manifest | Self::Jobs => Some(&[
                "query:read",
                "query:maintain",
                "query:write",
                "cluster:admin",
            ]),
            Self::Metrics => Some(&["metrics:read", "cluster:admin"]),
            Self::Query | Self::Submit => Some(&["query:read", "query:maintain", "query:write"]),
            Self::Validate if read_only => Some(&["query:read", "workspace:override"]),
            Self::Validate => Some(&[
                "query:read",
                "query:maintain",
                "query:write",
                "workspace:override",
            ]),
            Self::Discovery => Some(&["query:read"]),
            Self::NotebookRead => Some(&["notebook:read"]),
            Self::Upload | Self::NotebookWrite | Self::EditWorkspace if read_only => Some(&[]),
            Self::Upload => Some(&["query:write"]),
            Self::NotebookWrite => Some(&["notebook:write"]),
            Self::Admin | Self::EditWorkspace => Some(&["cluster:admin"]),
        }
    }
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn routes_for_test() -> impl Iterator<Item = (&'static str, &'static str)> {
    ROUTES.iter().map(|&(method, path, _)| (method, path))
}

async fn route_authorized_request(
    req: ParsedHttpRequest,
    local: SocketAddr,
    peer: Option<SocketAddr>,
    control: &ControlPlane,
    upload: Option<(&mut TcpStream, Vec<u8>)>,
) -> HttpOut {
    let started = Instant::now();
    let options = &control.jobs.options;
    let header = req.headers.get("authorization").map(String::as_str);
    let internal = req.path.starts_with(WORKER_PREFIX);
    if internal && !control.allows_remote_workers() {
        audit_auth_failure(
            403,
            &req.method,
            &req.path,
            peer,
            "remote_workers_disabled",
            header,
        );
        return req.api_error(&ControlError::access_denied(
            "Remote worker registration is disabled in ui mode",
        ));
    }
    let auth = control.auth_state();
    let route = Route::lookup(&req);
    if route.is_some_and(|r| (r == Route::Worker) != internal) {
        return unknown_route(&req);
    }
    let principal = if internal {
        auth.may_authenticate(true, header)
            .then(|| (goose_io::auth::Principal::operator(), None))
    } else if route.map_or_else(
        || {
            req.path == "/api/v1"
                || req.path.starts_with("/api/v1/")
                || req.path == "/metrics"
                || (req.path == "/" && query::prefers_json(&req))
        },
        |r| r != Route::Public,
    ) {
        auth.caller(header).await
    } else {
        Some((goose_io::auth::Principal::operator(), None))
    };
    let Some((mut principal, caller)) = principal else {
        let reason = if internal {
            "invalid_cluster_credential"
        } else if header.is_none() {
            "missing_bearer_token"
        } else {
            "invalid_bearer_token"
        };
        audit_auth_failure(401, &req.method, &req.path, peer, reason, header);
        return req
            .api_error(&ControlError::auth_required(
                "Bearer authorization required",
            ))
            .with_header("WWW-Authenticate", "Bearer");
    };

    let allowed_method = match req.path.as_str() {
        "/" | "/api/v1" => Some("GET"),
        query::PATH => Some("POST"),
        _ => None,
    };
    if let Some(method) = allowed_method.filter(|method| req.method != *method) {
        return req
            .api_error_with_status(405, &ControlError::invalid_request("Unsupported method"))
            .with_header("Allow", method);
    }

    let worker_id = req
        .path
        .strip_prefix("/api/v1/workers/")
        .filter(|id| !id.is_empty() && !id.contains('/'));
    let json_post = matches!(
        req.path.as_str(),
        "/api/v1/jobs"
            | query::PATH
            | "/api/v1/workspaces/validate"
            | "/api/v1/notebooks/check-versions"
            | "/api/v1/internal/worker/register"
            | "/api/v1/internal/worker/heartbeat"
    ) || (req.path == "/api/v1/cluster/reload" && !req.body.is_empty())
        || (req.path.starts_with("/api/v1/jobs/")
            && (req.path.ends_with("/results") || req.path.ends_with("/column-stats")))
        || ((!req.body.is_empty() || req.headers.contains_key("content-type"))
            && internal
            && (req.path.ends_with("/drain") || req.path.ends_with("/undrain")));
    if ((req.method == "POST" && json_post)
        || (req.method == "PATCH" && worker_id.is_some())
        || (req.method == "PUT" && req.path == "/api/v1/workspace"))
        && !req.is_json_content_type()
    {
        return req.api_error_with_status(
            415,
            &ControlError::invalid_request("Expected Content-Type application/json"),
        );
    }
    let mut tenant = control.tenant();
    let explicit_tenant = req.headers.get("x-goose-tenant").map(String::as_str);
    if req.path == "/api/v1" || req.path.starts_with("/api/v1/") {
        let id = explicit_tenant;
        if auth.requires_auth()
            && !principal.scopes.contains("cluster:admin")
            && id.is_some_and(|id| id != principal.tenant)
        {
            audit_auth_failure(
                403,
                &req.method,
                &req.path,
                peer,
                "tenant_override_denied",
                header,
            );
            return req.api_error(&ControlError::access_denied(
                "Tenant override requires cluster:admin",
            ));
        }
        if id.is_some() || auth.requires_auth() {
            tenant = match crate::parse_tenant(id.or(Some(&principal.tenant))) {
                Ok(t) => t,
                Err(e) => return req.api_error(&e),
            };
        }
    }
    let admin = principal.scopes.contains("cluster:admin");
    let Some(route) = route else {
        // Preserve errors for unsupported methods and malformed names without dispatching.
        if req.path == "/api/v1/workspace" {
            return req
                .api_error_with_status(405, &ControlError::invalid_request("Unsupported method"))
                .with_header("Allow", "GET, PUT");
        }
        if req.path == "/api/v1/jobs" || req.path.starts_with("/api/v1/notebooks/") {
            if req
                .path
                .strip_prefix("/api/v1/notebooks/")
                .is_some_and(|name| name.contains('/'))
            {
                return req.api_error(&ControlError::invalid_request("Invalid notebook name"));
            }
            return req
                .api_error_with_status(405, &ControlError::invalid_request("Unsupported method"));
        }
        if !admin && (req.path == "/api/v1/tables" || req.path.starts_with("/api/v1/tables/")) {
            return req.api_error(&ControlError::access_denied("Requires cluster:admin"));
        }
        return unknown_route(&req);
    };
    if let Some(scopes) = route.scopes(options.read_only)
        && !scopes.iter().any(|&scope| principal.scopes.contains(scope))
    {
        let (reason, message) = if scopes.is_empty() {
            (
                "read_only_mode",
                "Server is running in read-only mode".to_owned(),
            )
        } else {
            (
                "insufficient_scope",
                format!("Requires {}", scopes.join(" or ")),
            )
        };
        audit_auth_failure(403, &req.method, &req.path, peer, reason, header);
        return req.api_error(&ControlError::access_denied(message));
    }
    control.apply_workspace_quota(&mut principal);
    principal.tenant = tenant.id().into();
    match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/api/v1") => return query::manifest(control),
        ("GET", "/") => {
            let response = if route == Route::Manifest {
                query::manifest(control)
            } else {
                HttpOut::html(200, CONSOLE_HTML)
            };
            return response.with_header("Vary", "Accept");
        }
        ("GET", "/index.html") => return HttpOut::html(200, CONSOLE_HTML),
        ("GET", "/favicon.ico") => return HttpOut::empty(204),
        ("GET", "/metrics") => return HttpOut::text(200, control.prometheus_metrics()),
        ("GET", "/healthz") => {
            return HttpOut::json(
                200,
                &json!({"status":"ok", "draining":control.is_draining()}),
            );
        }
        ("GET", "/api/v1/internal/worker/bootstrap") => {
            return HttpOut::json(200, &control.worker_bootstrap());
        }
        ("GET", "/readyz") => {
            let draining = control.is_draining();
            return HttpOut::json(
                if draining { 503 } else { 200 },
                &json!({"status": if draining { "draining" } else { "ok" }, "draining": draining}),
            );
        }
        _ => {}
    }

    if req.path.starts_with("/api/v1/") {
        if req
            .headers
            .get("x-goose-timeout-ms")
            .is_some_and(|raw| raw.parse::<u64>().is_err())
        {
            return req.api_error(&ControlError::invalid_request("Invalid X-Goose-Timeout-Ms"));
        }
        if req
            .query
            .get("limit")
            .is_some_and(|raw| raw.parse::<usize>().is_err())
        {
            return req.api_error(&ControlError::invalid_request("Invalid limit"));
        }
        if req
            .query
            .get("offset")
            .is_some_and(|raw| raw.parse::<usize>().is_err())
        {
            return HttpOut::error(&ControlError::invalid_request("Invalid offset"));
        }
    }

    if control.is_draining()
        && req.method == "POST"
        && matches!(
            req.path.as_str(),
            "/api/v1/jobs" | uploads::PATH | query::PATH | "/api/v1/internal/worker/register"
        )
    {
        let draining = ControlError::transport("Coordinator is draining");
        if route == Route::Query {
            return query::error(&draining);
        }
        return HttpOut::error(&draining);
    }
    control.cluster.touch_activity();
    if let Some(id) = worker_id {
        return match req.method.as_str() {
            "GET" => worker_slots(id, &req, control).await,
            "PATCH" => patch_worker(id, &req.body, control),
            _ => unknown_route(&req),
        };
    }
    let request_control = || {
        let mut scoped = control.clone().with_tenant(tenant.clone());
        scoped.caller = caller;
        scoped.principal = std::sync::Arc::new(principal);
        scoped
    };
    let response = if route == Route::Discovery {
        let Some(discovery) = discovery::Route::parse(&req) else {
            return unknown_route(&req);
        };
        discovery.respond(&req, request_control()).await
    } else {
        match (req.method.as_str(), req.path.as_str()) {
            _ if route == Route::Upload => uploads::route(&req, request_control(), upload).await,
            _ if matches!(route, Route::NotebookRead | Route::NotebookWrite) => {
                let scoped = request_control();
                crate::notebooks::route(&req, local, &scoped).await
            }
            _ if route == Route::Validate => jobs::validate_workspace(&req, &request_control()),
            _ if route == Route::Query => {
                query::run(&req, &request_control(), tenant.clone(), started).await
            }
            _ if matches!(route, Route::Submit | Route::Jobs) => {
                let scoped = request_control();
                let mut response = jobs::route(
                    &req,
                    &scoped,
                    tenant.clone(),
                    if admin {
                        explicit_tenant
                    } else {
                        Some(tenant.id())
                    },
                )
                .await;
                if req.method == "GET"
                    && req.path == "/api/v1/jobs"
                    && response.status == 200
                    && response.body.last() == Some(&b'}')
                {
                    // Extend the compact list object without decoding every job profile again.
                    let suffix: &[u8] = if scoped.jobs.state_id().is_some() {
                        br#","listing_scope":"hot_cache"}"#
                    } else {
                        br#","listing_scope":"memory"}"#
                    };
                    response.body.pop();
                    response.body.extend_from_slice(suffix);
                }
                response
            }
            ("GET", "/api/v1/workspace") => {
                let ctrl = control.clone();
                match spawn_checked("Read workspace task failed", move || {
                    crate::workspace_api::get_workspace(&ctrl)
                })
                .await
                {
                    Ok(doc) => {
                        let out = HttpOut::json(200, &doc);
                        if doc.etag.is_empty() {
                            out
                        } else {
                            out.with_header("ETag", format!("\"{}\"", doc.etag))
                        }
                    }
                    Err(error) => HttpOut::error(&error),
                }
            }
            ("PUT", "/api/v1/workspace") => {
                let dry_run = match req.query.get("dry_run").map(String::as_str) {
                    None => false,
                    Some("true" | "1") => true,
                    Some("false" | "0") => false,
                    Some(_) => {
                        return HttpOut::error(&ControlError::invalid_request(
                            "Invalid dry_run query parameter; expected true or false",
                        ));
                    }
                };
                let parsed: crate::workspace_api::PutWorkspaceRequest = match parse_json(&req.body)
                {
                    Ok(v) => v,
                    Err(resp) => return resp,
                };
                let ctrl = control.clone();
                match spawn_checked("Save workspace task failed", move || {
                    crate::workspace_api::put_workspace(&ctrl, parsed, dry_run)
                })
                .await
                {
                    Ok(res) => {
                        let out = HttpOut::json(200, &res);
                        if res.etag.is_empty() {
                            out
                        } else {
                            out.with_header("ETag", format!("\"{}\"", res.etag))
                        }
                    }
                    Err(error) => HttpOut::error(&error),
                }
            }
            ("POST", "/api/v1/cluster/reload") => {
                if !req.body.is_empty()
                    && serde_json::from_slice::<serde_json::Value>(&req.body).ok()
                        != Some(json!({}))
                {
                    return HttpOut::error(&ControlError::invalid_request(
                        "Expected an empty body or empty JSON object",
                    ));
                }
                let ctrl = control.clone();
                match spawn_checked("Server reload task failed", move || ctrl.reload()).await {
                    Ok(summary) => HttpOut::json(200, &summary),
                    Err(error) => HttpOut::error(&error),
                }
            }
            ("GET", "/api/v1/cluster") => {
                let threads = control.catalog.read_session().config().num_drivers;
                HttpOut::json(
                    200,
                    &ClusterResponse {
                        cluster: control.cluster.snapshot(&control.mode),
                        cache: control.cache_stats(),
                        sandbox: SandboxPosture::from_control(control),
                        local_engine: LocalEngineStatus {
                            threads,
                            local_files_root: control
                                .local_files_root
                                .as_ref()
                                .map(|p| p.display().to_string()),
                        },
                    },
                )
            }
            ("POST", "/api/v1/internal/worker/register") => {
                let parsed: RegisterWorkerRequest = match parse_json(&req.body) {
                    Ok(v) => v,
                    Err(resp) => return resp,
                };
                if let Err(err) = crate::cluster::validate_worker_version_with_git_sha(
                    &parsed.worker_id,
                    parsed.protocol_version,
                    parsed.engine_version.as_deref(),
                    parsed.git_sha.as_deref(),
                ) {
                    let response = HttpOut::error(&err);
                    let log_id = parsed.worker_id;
                    goose_io::execution_log::warning("registration_failed", || {
                        let id = crate::ClusterState::valid_worker_id(&log_id).then_some(&log_id);
                        json!({"role":"serve","worker_id":id,"http_status":response.status,
                        "error_code":err.code.as_str()})
                    });
                    return response;
                }
                let ctrl = control.clone();
                let worker_id = parsed.worker_id;
                let log_id = worker_id.clone();
                let memory_budget_bytes = parsed.memory_budget_bytes;
                let build = crate::cluster::WorkerBuildInfo::from_registration(
                    parsed.protocol_version,
                    parsed.engine_version,
                    parsed.git_sha,
                );
                let res = spawn_checked("Join error", move || {
                    let mut entry = ctrl.register_worker_instance(
                        worker_id.clone(),
                        parsed.rpc_addr,
                        parsed.http_addr,
                        parsed.cpu_cores,
                        parsed.instance_id,
                        build,
                    )?;
                    if memory_budget_bytes.is_some() {
                        ctrl.cluster
                            .set_worker_memory_budget(&worker_id, memory_budget_bytes);
                        entry.memory_budget_bytes = memory_budget_bytes;
                    }
                    Ok(entry)
                })
                .await;
                match res {
                    Ok(entry) => HttpOut::json(200, &entry),
                    Err(e) => {
                        let response = HttpOut::error(&e);
                        goose_io::execution_log::warning("registration_failed", || {
                            // Omit malformed identifiers and never log the request body.
                            let id =
                                crate::ClusterState::valid_worker_id(&log_id).then_some(&log_id);
                            json!({"role":"serve","worker_id":id,"http_status":response.status,
                            "error_code":e.code.as_str(),"errno":goose_io::execution_log::os_errno(&e.message)})
                        });
                        response
                    }
                }
            }
            ("POST", "/api/v1/internal/worker/heartbeat") => {
                let parsed: HeartbeatRequest = match parse_json(&req.body) {
                    Ok(v) => v,
                    Err(resp) => return resp,
                };
                match control.cluster.heartbeat_with_cache_and_memory(
                    &parsed.worker_id,
                    Some(parsed.generation),
                    parsed.active_tasks,
                    parsed.cpu_cores,
                    parsed.cache,
                    parsed.memory_budget_bytes,
                ) {
                    Ok(entry) => {
                        if let Some(reservoir) = parsed.shuffle_reservoir {
                            control.cluster.set_worker_shuffle_reservoir(
                                &parsed.worker_id,
                                entry.generation,
                                reservoir,
                            );
                        }
                        HttpOut::json(200, &entry)
                    }
                    Err(e) => HttpOut::error(&e),
                }
            }
            ("POST", path) if internal => {
                if let Some(id) = path
                    .strip_prefix("/api/v1/internal/worker/")
                    .and_then(|rest| rest.strip_suffix("/drain"))
                    .filter(|id| !id.is_empty() && !id.contains('/'))
                {
                    #[derive(Default, Deserialize)]
                    struct DrainRequest {
                        #[serde(
                            default,
                            deserialize_with = "crate::cluster::generation_json::optional"
                        )]
                        generation: Option<u64>,
                        active_tasks: Option<usize>,
                    }
                    let request = if req.body.is_empty() {
                        DrainRequest::default()
                    } else {
                        match parse_json(&req.body) {
                            Ok(request) => request,
                            Err(resp) => return resp,
                        }
                    };
                    if let (Some(generation), Some(active)) =
                        (request.generation, request.active_tasks)
                        && let Err(e) =
                            control
                                .cluster
                                .heartbeat_generation(id, Some(generation), active, None)
                    {
                        return HttpOut::error(&e);
                    }
                    return drain_worker(id, request.generation, control);
                }
                if let Some(id) = path
                    .strip_prefix("/api/v1/internal/worker/")
                    .and_then(|rest| rest.strip_suffix("/undrain"))
                    .filter(|id| !id.is_empty() && !id.contains('/'))
                {
                    #[derive(Default, Deserialize)]
                    struct UndrainRequest {
                        #[serde(
                            default,
                            deserialize_with = "crate::cluster::generation_json::optional"
                        )]
                        generation: Option<u64>,
                    }
                    let request = if req.body.is_empty() {
                        UndrainRequest::default()
                    } else {
                        match parse_json(&req.body) {
                            Ok(request) => request,
                            Err(resp) => return resp,
                        }
                    };
                    return undrain_worker(id, request.generation, control);
                }
                unknown_route(&req)
            }
            _ => unknown_route(&req),
        }
    };
    if matches!(response.status, 401 | 403) {
        let reason = if response.status == 401 {
            "auth_required"
        } else {
            "access_denied"
        };
        audit_auth_failure(
            response.status,
            &req.method,
            &req.path,
            peer,
            reason,
            header,
        );
    }
    response
}

fn parse_json<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, HttpOut> {
    serde_json::from_slice(body).map_err(HttpOut::bad_json)
}

fn request_timeout_ms(req: &ParsedHttpRequest, body: Option<u64>) -> Option<u64> {
    let header = req
        .headers
        .get("x-goose-timeout-ms")
        .and_then(|v| v.parse::<u64>().ok());
    header.into_iter().chain(body).min()
}

async fn worker_slots(id: &str, req: &ParsedHttpRequest, control: &ControlPlane) -> HttpOut {
    let Some(worker) = control.cluster.registration_snapshot(id) else {
        return HttpOut::not_found("Unknown worker");
    };
    let after = match req.query.get("after").map(|s| s.parse::<u64>()).transpose() {
        Ok(seq) => seq.unwrap_or(0),
        Err(_) => {
            return HttpOut::error(&ControlError::invalid_request("Invalid slot event cursor"));
        }
    };
    let auth = control.cluster.rpc_auth();
    let result = spawn_checked("Read worker slot counters", move || {
        let _auth = transport::RpcAuthScope::enter(auth.as_ref());
        let message = transport::send_rpc(&worker.rpc_addr, &WireMessage::ReadWorkerSlots { after })
            .map_err(ControlError::from_distributed)?;
        match message {
            WireMessage::WorkerSlots { instance_id, snapshot } if instance_id == worker.instance_id => {
                let drivers: Vec<_> = snapshot.drivers.into_iter().map(|d| {
                    json!({
                        "tenant": d.tenant, "weight": d.weight,
                        "service_ns": d.service_ns, "runnable": d.runnable,
                    })
                }).collect();
                let events: Vec<_> = snapshot.events.into_iter().map(|e| {
                    json!({
                        "sequence": e.sequence, "elapsed_ns": e.elapsed_ns, "ticket": e.ticket,
                        "job": e.job, "stage": e.stage, "tenant": e.tenant, "action": e.action as u8,
                        "occupied": e.occupied, "pending": e.pending,
                    })
                }).collect();
                Ok(json!({
                    "worker_id": worker.worker_id, "instance_id": instance_id.to_string(),
                    "capacity": snapshot.capacity, "occupied": snapshot.occupied,
                    "pending": snapshot.pending, "drivers": drivers,
                    "thread_cpu_clock": snapshot.thread_cpu_clock,
                    "remote_payload_bytes": snapshot.remote_payload_bytes,
                    "remote_read_ns": snapshot.remote_read_ns, "elapsed_ns": snapshot.elapsed_ns,
                    "peak": snapshot.peak, "weight_conflicts": snapshot.conflicts, "events": events,
                }))
            }
            WireMessage::Error {
                code,
                message,
                report,
            } => {
                let mut err = ControlError::new(code, message);
                if let Some(rep) = report {
                    err = err.with_report(*rep);
                }
                Err(err.into())
            }
            _ => Err(ControlError::transport("Worker changed during slot sampling").into())
        }
    }).await;
    match result {
        Ok(data) => HttpOut::json(200, &data),
        Err(e) => HttpOut::error(&e),
    }
}

fn patch_worker(id: &str, body: &[u8], control: &ControlPlane) -> HttpOut {
    #[derive(Deserialize)]
    struct WorkerPatch {
        state: String,
        generation: Option<serde_json::Value>,
    }

    let Ok(patch) = serde_json::from_slice::<WorkerPatch>(body) else {
        return HttpOut::error(&ControlError::invalid_request("Expected a worker state"));
    };
    if !matches!(patch.state.as_str(), "draining" | "healthy") {
        return HttpOut::error(&ControlError::invalid_request(
            "Only 'draining' and 'healthy' states are supported",
        ));
    }
    // The cluster snapshot uses decimal strings so browsers can round-trip every u64.
    let generation = match patch.generation {
        None => None,
        Some(value) => {
            let Some(generation) = value.as_u64().or_else(|| value.as_str()?.parse().ok()) else {
                return HttpOut::error(&ControlError::invalid_request("Invalid worker generation"));
            };
            Some(generation)
        }
    };
    match patch.state.as_str() {
        "draining" => drain_worker(id, generation, control),
        "healthy" => undrain_worker(id, generation, control),
        _ => unreachable!(),
    }
}

fn drain_worker(id: &str, generation: Option<u64>, control: &ControlPlane) -> HttpOut {
    match control.cluster.drain_worker_generation(id, generation) {
        Ok(entry) => {
            let cluster = &control.cluster;
            let releasable = cluster.pool.get().map_or_else(
                || entry.idle_for_extra_work() && cluster.active_queries() == 0,
                |pool| pool.is_worker_idle(&entry),
            );
            let mut response = json!(entry);
            response["releasable"] = json!(releasable);
            HttpOut::json(200, &response)
        }
        Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => HttpOut::not_found(&e.message),
        Err(e) => HttpOut::error(&e),
    }
}

fn undrain_worker(id: &str, generation: Option<u64>, control: &ControlPlane) -> HttpOut {
    match control.cluster.undrain_worker_generation(id, generation) {
        Ok(entry) => HttpOut::json(200, &entry),
        Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => HttpOut::not_found(&e.message),
        Err(e) => HttpOut::error(&e),
    }
}

fn unknown_route(req: &ParsedHttpRequest) -> HttpOut {
    HttpOut::not_found(format!("Route not found: {} {}", req.method, req.path))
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
    route_request_with_peer(req, local, None, control).await
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn request_timeout_ms_for_test(req: &ParsedHttpRequest, body: Option<u64>) -> Option<u64> {
    request_timeout_ms(req, body)
}
