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

use std::net::SocketAddr;

use serde_json::json;
use tokio::net::TcpStream;

use super::CONSOLE_HTML;
use super::HttpOut;
use super::ParsedHttpRequest;
use super::WORKER_PREFIX;
use super::admin;
use super::discovery;
use super::jobs;
use super::query;
use super::uploads;
use crate::ControlError;
use crate::ControlPlane;
use crate::http_protocol::Authority;
use crate::http_protocol::redacted_auth_scheme;

pub(super) const WORKER_CHANNEL: &str = "/api/v1/internal/worker/channel";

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

pub(super) fn audit_auth_failure(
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

pub(super) fn audit_auth_failure_scheme(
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

/// Authorizes an internal worker HTTP or WebSocket upgrade request against UI mode,
/// local host confinement, Origin prohibition, and cluster credentials.
pub(super) fn authorize_internal_worker_request(
    req: &ParsedHttpRequest,
    local: SocketAddr,
    peer: Option<SocketAddr>,
    control: &ControlPlane,
) -> Result<(), HttpOut> {
    let authority = req.headers.get("host").and_then(|v| Authority::parse(v));
    let auth = control.auth_state();
    let header = req.headers.get("authorization").map(String::as_str);
    if !control.allows_remote_workers() {
        audit_auth_failure(
            403,
            &req.method,
            &req.path,
            peer,
            "remote_workers_disabled",
            header,
        );
        return Err(req.api_error(&ControlError::access_denied(
            "Remote worker registration is disabled in ui mode",
        )));
    }
    if !auth.requires_cluster_auth()
        && !control.jobs.options.insecure_no_auth
        && !authority.is_some_and(|host| host.matches_socket(local))
    {
        audit_auth_failure(403, &req.method, &req.path, peer, "host_mismatch", header);
        return Err(req.api_error(&ControlError::access_denied(
            "Host does not match the local HTTP endpoint",
        )));
    }
    if req.headers.contains_key("origin") {
        audit_auth_failure(
            403,
            &req.method,
            &req.path,
            peer,
            "origin_not_allowed",
            header,
        );
        return Err(req.api_error(&ControlError::access_denied(
            "Origin header is not allowed on internal worker routes",
        )));
    }
    if !auth.may_authenticate(true, header) {
        audit_auth_failure(
            401,
            &req.method,
            &req.path,
            peer,
            "invalid_cluster_credential",
            header,
        );
        return Err(req
            .api_error(&ControlError::auth_required(
                "Bearer authorization required",
            ))
            .with_header("WWW-Authenticate", "Bearer"));
    }
    Ok(())
}

pub(super) async fn route_request_with_peer(
    req: ParsedHttpRequest,
    local: SocketAddr,
    peer: Option<SocketAddr>,
    control: &ControlPlane,
) -> HttpOut {
    let needs_affinity = req.path == query::PATH
        || req.path == "/api/v1/jobs"
        || req.path.starts_with("/api/v1/jobs/")
        || req.path.starts_with("/api/v1/uploads/");
    let response = super::box_future(route_with_cors(
        req,
        local,
        peer,
        &control.request_snapshot(),
        None,
    ))
    .await;
    if !needs_affinity {
        return response;
    }
    let response = response.with_header("X-Goose-Coordinator-Id", &control.jobs.coordinator_id);
    match control.jobs.state_id() {
        Some(state) => response.with_header("X-Goose-State-Id", state),
        None => response,
    }
}

pub(super) async fn route_with_cors(
    req: ParsedHttpRequest,
    local: SocketAddr,
    peer: Option<SocketAddr>,
    control: &ControlPlane,
    upload: Option<(&mut TcpStream, Vec<u8>)>,
) -> HttpOut {
    let auth_header = req.headers.get("authorization").map(String::as_str);
    if req.path.starts_with(WORKER_PREFIX) {
        if let Err(resp) = authorize_internal_worker_request(&req, local, peer, control) {
            return resp;
        }
        if req.method == "OPTIONS" {
            audit_auth_failure(
                403,
                &req.method,
                &req.path,
                peer,
                "cors_preflight_denied",
                auth_header,
            );
            return HttpOut::empty(403);
        }
        return route_authorized_request(req, local, peer, control, upload).await;
    }
    let authority = req.headers.get("host").and_then(|v| Authority::parse(v));
    if !control.auth_state().requires_auth()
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
            .with_header(
                "Access-Control-Allow-Methods",
                "GET, POST, PUT, PATCH, DELETE, OPTIONS",
            )
            .with_header(
                "Access-Control-Allow-Headers",
                "Authorization, Content-Type, X-Goose-Tenant, X-Goose-Timeout-Ms, X-Goose-Coordinator-Id, If-Match, Idempotency-Key",
            )
    } else {
        response
    }
}

async fn route_authorized_request(
    req: ParsedHttpRequest,
    local: SocketAddr,
    peer: Option<SocketAddr>,
    control: &ControlPlane,
    upload: Option<(&mut TcpStream, Vec<u8>)>,
) -> HttpOut {
    let started_ns = crate::cluster::monotonic_now_ns();
    let options = &control.jobs.options;
    let header = req.headers.get("authorization").map(String::as_str);
    let internal = req.path.starts_with(WORKER_PREFIX);
    let auth = control.auth_state();
    let route = Route::lookup(&req);
    if route.is_some_and(|r| (r == Route::Worker) != internal) {
        return unknown_route(&req);
    }
    let principal = if internal {
        // Internal worker requests were already verified by `authorize_internal_worker_request`.
        Some((goose_io::auth::Principal::operator(), None))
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
        let reason = if header.is_none() {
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
            return req.api_error(&ControlError::invalid_request("Invalid offset"));
        }
    }

    if control.is_draining()
        && req.method == "POST"
        && matches!(
            req.path.as_str(),
            "/api/v1/jobs" | uploads::PATH | query::PATH | "/api/v1/internal/worker/register"
        )
    {
        return req.api_error(&ControlError::transport("Coordinator is draining"));
    }
    control.cluster.touch_activity();
    if let Some(id) = worker_id {
        return match req.method.as_str() {
            "GET" => admin::worker_slots(id, &req, control).await,
            "PATCH" => admin::patch_worker(id, &req.body, control),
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
                query::run(&req, &request_control(), tenant.clone(), started_ns).await
            }
            _ if matches!(route, Route::Submit | Route::Jobs) => {
                let scoped = request_control();
                jobs::route(
                    &req,
                    &scoped,
                    tenant.clone(),
                    if admin {
                        explicit_tenant
                    } else {
                        Some(tenant.id())
                    },
                )
                .await
            }
            ("GET", "/api/v1/workspace") => admin::get_workspace(control).await,
            ("PUT", "/api/v1/workspace") => admin::put_workspace(&req, control).await,
            ("POST", "/api/v1/cluster/reload") => admin::cluster_reload(&req, control).await,
            ("GET", "/api/v1/cluster") => admin::cluster_status(control),
            ("POST", "/api/v1/internal/worker/register") => {
                admin::register_worker(&req, control).await
            }
            ("POST", "/api/v1/internal/worker/heartbeat") => admin::worker_heartbeat(&req, control),
            ("POST", path) if internal => admin::worker_drain_or_undrain(path, &req, control),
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

pub(super) fn parse_json<T: serde::de::DeserializeOwned>(body: &[u8]) -> Result<T, HttpOut> {
    serde_json::from_slice(body).map_err(HttpOut::bad_json)
}

pub(super) fn request_timeout_ms(req: &ParsedHttpRequest, body: Option<u64>) -> Option<u64> {
    let header = req
        .headers
        .get("x-goose-timeout-ms")
        .and_then(|v| v.parse::<u64>().ok());
    header.into_iter().chain(body).min()
}

pub(super) fn unknown_route(req: &ParsedHttpRequest) -> HttpOut {
    HttpOut::not_found(format!("Route not found: {} {}", req.method, req.path))
}
