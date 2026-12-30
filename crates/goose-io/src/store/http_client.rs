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
use std::pin::Pin;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use aws_lc_rs::digest;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use reqwest::Method;
use reqwest::Url;
use reqwest::header::CONNECTION;
use reqwest::header::HeaderName;
use reqwest::header::HeaderValue;
use reqwest::header::UPGRADE;
use serde::Serialize;
use tokio::io::AsyncRead;
use tokio::io::AsyncWrite;
use tokio::io::ReadBuf;

use crate::IoError;
use crate::object_store::before_deadline;
use crate::object_store::io_deadline;
use crate::opendal_store::http_request_error;
use crate::opendal_store::send_admitted;
use crate::opendal_store::send_admitted_for_host;

const MAX_RESPONSE_BODY_BYTES: usize = 32 * 1024 * 1024;
const HTTP_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone)]
pub struct HttpResponse {
    pub status: u16,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

impl std::fmt::Debug for HttpResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpResponse")
            .field("status", &self.status)
            .finish_non_exhaustive()
    }
}

/// Shared async HTTP/HTTPS client backed by `reqwest` with connection pooling,
/// rustls, strict redirect disabling, and bounded response buffering.
pub async fn http_request(
    method: &str,
    url: &str,
    body: Option<&[u8]>,
    extra_headers: &[(&str, &str)],
) -> exn::Result<HttpResponse, IoError> {
    http_request_with_timeout(method, url, body, extra_headers, None).await
}

pub async fn http_request_in(
    io: &crate::IoGlobalContext,
    method: &str,
    url: &str,
    body: Option<&[u8]>,
    extra_headers: &[(&str, &str)],
) -> exn::Result<HttpResponse, IoError> {
    http_request_with_timeout_in(io, method, url, body, extra_headers, None).await
}

/// Variant of [`http_request`] allowing callers (such as long-running coordinator compaction)
/// to override the default per-request timeout.
pub async fn http_request_with_timeout(
    method: &str,
    url: &str,
    body: Option<&[u8]>,
    extra_headers: &[(&str, &str)],
    timeout: Option<std::time::Duration>,
) -> exn::Result<HttpResponse, IoError> {
    request_with_policy(
        method,
        url,
        body,
        extra_headers,
        timeout,
        crate::HttpUrlPolicy::default(),
        RequestMode::Single,
    )
    .await
}

pub async fn http_request_with_timeout_in(
    io: &crate::IoGlobalContext,
    method: &str,
    url: &str,
    body: Option<&[u8]>,
    extra_headers: &[(&str, &str)],
    timeout: Option<std::time::Duration>,
) -> exn::Result<HttpResponse, IoError> {
    request_with_policy_in(
        io,
        None,
        OutboundRequest {
            method,
            url,
            body,
            extra_headers,
            timeout,
            policy: crate::HttpUrlPolicy::default(),
        },
        RequestMode::Single,
    )
    .await
}

/// Catalog and credential requests can complete while data transfer slots are saturated.
pub(crate) async fn catalog_request(
    method: &str,
    url: &str,
    body: Option<&[u8]>,
    headers: &[(&str, &str)],
    timeout: Option<Duration>,
    policy: crate::HttpUrlPolicy,
    retry: bool,
) -> exn::Result<HttpResponse, IoError> {
    request_with_policy(
        method,
        url,
        body,
        headers,
        timeout,
        policy,
        RequestMode::Catalog { retry },
    )
    .await
}

pub(crate) async fn catalog_request_in(
    io: &crate::IoGlobalContext,
    method: &str,
    url: &str,
    body: Option<&[u8]>,
    headers: &[(&str, &str)],
    policy: crate::HttpUrlPolicy,
) -> exn::Result<HttpResponse, IoError> {
    request_with_policy_in(
        io,
        None,
        OutboundRequest {
            method,
            url,
            body,
            extra_headers: headers,
            timeout: None,
            policy,
        },
        RequestMode::Catalog { retry: false },
    )
    .await
}

enum RequestMode {
    Single,
    Catalog { retry: bool },
}

struct OutboundRequest<'a> {
    method: &'a str,
    url: &'a str,
    body: Option<&'a [u8]>,
    extra_headers: &'a [(&'a str, &'a str)],
    timeout: Option<Duration>,
    policy: crate::HttpUrlPolicy,
}

async fn request_with_policy(
    method: &str,
    url: &str,
    body: Option<&[u8]>,
    extra_headers: &[(&str, &str)],
    timeout: Option<Duration>,
    policy: crate::HttpUrlPolicy,
    mode: RequestMode,
) -> exn::Result<HttpResponse, IoError> {
    let host = crate::caching::ambient_host();
    let io = crate::IoGlobalContext::of(&host);
    request_with_policy_in(
        &io,
        Some(&host),
        OutboundRequest {
            method,
            url,
            body,
            extra_headers,
            timeout,
            policy,
        },
        mode,
    )
    .await
}

async fn request_with_policy_in(
    io: &crate::IoGlobalContext,
    host_ctx: Option<&goose_ir::GlobalContext>,
    outbound: OutboundRequest<'_>,
    mode: RequestMode,
) -> exn::Result<HttpResponse, IoError> {
    let OutboundRequest {
        method,
        url,
        body,
        extra_headers,
        timeout,
        policy,
    } = outbound;
    before_deadline(io_deadline(), async {
        let method = Method::from_bytes(method.as_bytes())
            .map_err(|_| IoError::invalid_sql("Invalid HTTP method"))?;
        let parsed = validate_http_url(url)?;
        policy.validate_http_url(parsed.as_str())?;
        let client = io.http_client(policy, false);
        let mut req = client
            .request(method, parsed)
            .timeout(timeout.unwrap_or(HTTP_TIMEOUT));
        let mut has_content_type = false;
        for (k, v) in extra_headers {
            if ["host", "connection", "content-length", "transfer-encoding"]
                .iter()
                .any(|reserved| k.eq_ignore_ascii_case(reserved))
            {
                return Err(exn::Exn::new(IoError::invalid_sql(
                    "Invalid HTTP request header",
                )));
            }
            let name = HeaderName::from_bytes(k.as_bytes())
                .map_err(|_| IoError::invalid_sql("Invalid HTTP request header"))?;
            let mut value = HeaderValue::from_str(v)
                .map_err(|_| IoError::invalid_sql("Invalid HTTP request header"))?;
            value.set_sensitive(
                k.eq_ignore_ascii_case("authorization")
                    || k.eq_ignore_ascii_case("x-amz-security-token"),
            );
            if k.eq_ignore_ascii_case("content-type") {
                has_content_type = true;
            }
            req = req.header(name, value);
        }
        if let Some(b) = body {
            if !has_content_type {
                req = req.header("content-type", "application/json");
            }
            req = req.body(b.to_vec());
        }

        let sent = body.map_or(0, |b| b.len() as u64);
        let host;
        let (mut resp, mut permit) = match mode {
            RequestMode::Single => (
                req.send()
                    .await
                    .map_err(|error| http_request_error(error, "HTTP request failed"))?,
                None,
            ),
            RequestMode::Catalog { retry } => {
                let request = crate::object_store::IoRequestContext::for_poll().await;
                host = match host_ctx {
                    Some(h) => goose_vector::io_scheduler::HostIoScheduler::current_for_host(h),
                    None => goose_vector::io_scheduler::HostIoScheduler::current(),
                };
                let admit = || async {
                    let mut permit = host.catalog.acquire(request.tenant(), sent).await;
                    permit.set_service(Some(sent));
                    Ok(permit)
                };
                let (resp, permit) = match host_ctx {
                    Some(h) => {
                        send_admitted_for_host(
                            h,
                            req,
                            "HTTP request failed",
                            retry,
                            |status| matches!(status.as_u16(), 429 | 502 | 503 | 504),
                            admit,
                        )
                        .await?
                    }
                    None => {
                        send_admitted(
                            req,
                            "HTTP request failed",
                            retry,
                            |status| matches!(status.as_u16(), 429 | 502 | 503 | 504),
                            admit,
                        )
                        .await?
                    }
                };
                (resp, Some(permit))
            }
        };
        let status = resp.status().as_u16();
        let mut headers = HashMap::new();
        for (k, v) in resp.headers() {
            if let Ok(val) = v.to_str() {
                headers.insert(k.as_str().to_ascii_lowercase(), val.to_owned());
            }
        }
        if let Some(len) = resp.content_length()
            && len as usize > MAX_RESPONSE_BODY_BYTES
        {
            return Err(exn::Exn::new(IoError::transport(
                "HTTP response body exceeds the size limit",
            )));
        }
        let mut body = Vec::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|error| http_request_error(error, "HTTP body read failed"))?
        {
            if body.len().saturating_add(chunk.len()) > MAX_RESPONSE_BODY_BYTES {
                return Err(exn::Exn::new(IoError::transport(
                    "HTTP response body exceeds the size limit",
                )));
            }
            if let Some(permit) = &mut permit {
                permit.set_service(Some(
                    sent.saturating_add(body.len() as u64)
                        .saturating_add(chunk.len() as u64),
                ));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(HttpResponse {
            status,
            headers,
            body,
        })
    })
    .await
}

pub async fn http_post_json<T: Serialize>(
    url: &str,
    payload: &T,
) -> exn::Result<HttpResponse, IoError> {
    let body = serde_json::to_vec(payload)
        .map_err(|e| IoError::transport(format!("Failed to serialize JSON request body: {e}")))?;
    http_request("POST", url, Some(&body), &[("Accept", "application/json")]).await
}

pub(crate) fn validate_http_url(url: &str) -> exn::Result<Url, IoError> {
    if !url.bytes().all(|b| b.is_ascii_graphic()) || url.contains('#') {
        return Err(exn::Exn::new(IoError::invalid_sql(
            "Invalid characters in HTTP URL",
        )));
    }
    let parsed = Url::parse(url).map_err(|_| IoError::invalid_sql("Invalid HTTP URL"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(exn::Exn::new(IoError::transport(
            "Only http:// and https:// URLs are supported",
        )));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() || parsed.host_str().is_none() {
        return Err(exn::Exn::new(IoError::invalid_sql(
            "Invalid host in HTTP URL",
        )));
    }
    crate::HttpUrlPolicy::default().validate_http_url(parsed.as_str())
}

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/// Upgraded HTTP/1.1 byte stream returned by [`upgrade_websocket_transport`].
///
/// Wrapping `reqwest::Upgraded` keeps `reqwest` out of downstream crate APIs.
pub struct UpgradedStream(reqwest::Upgraded);

impl AsyncRead for UpgradedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for UpgradedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

/// Computes the RFC 6455 `Sec-WebSocket-Accept` response header for a client key.
pub fn websocket_accept_key(client_key: &str) -> String {
    let mut ctx = digest::Context::new(&digest::SHA1_FOR_LEGACY_USE_ONLY);
    ctx.update(client_key.trim().as_bytes());
    ctx.update(WS_GUID.as_bytes());
    BASE64.encode(ctx.finish().as_ref())
}

/// Generates a random 4-byte RFC 6455 client masking key.
pub fn random_websocket_mask() -> exn::Result<[u8; 4], IoError> {
    let mut mask = [0u8; 4];
    aws_lc_rs::rand::fill(&mut mask)
        .map_err(|_| IoError::transport("Failed to generate WebSocket frame mask"))?;
    Ok(mask)
}

fn random_websocket_key() -> exn::Result<String, IoError> {
    let mut raw = [0u8; 16];
    aws_lc_rs::rand::fill(&mut raw)
        .map_err(|_| IoError::transport("Failed to generate WebSocket handshake key"))?;
    Ok(BASE64.encode(raw))
}

/// Performs an HTTP/HTTPS `101 Switching Protocols` RFC 6455 WebSocket upgrade using `reqwest`
/// (rustls, HTTP/1.1) and returns the raw upgraded byte stream.
pub async fn upgrade_websocket_transport(
    url: &str,
    extra_headers: &[(&str, &str)],
    connect_timeout: Duration,
) -> exn::Result<UpgradedStream, IoError> {
    let http_url = if let Some(rest) = url.strip_prefix("wss://") {
        format!("https://{rest}")
    } else if let Some(rest) = url.strip_prefix("ws://") {
        format!("http://{rest}")
    } else {
        url.to_owned()
    };
    let key = random_websocket_key()?;
    let expected_accept = websocket_accept_key(&key);

    let client = crate::build_http_client(|| {
        reqwest::Client::builder()
            .http1_only()
            .redirect(reqwest::redirect::Policy::none())
            .tcp_keepalive(Some(Duration::from_secs(15)))
            .connect_timeout(connect_timeout)
            .timeout(connect_timeout)
    })
    .map_err(|e| IoError::transport(format!("WebSocket HTTP client error: {e}")))?;

    let mut req = client
        .get(&http_url)
        .header(CONNECTION, "Upgrade")
        .header(UPGRADE, "websocket")
        .header("Sec-WebSocket-Key", &key)
        .header("Sec-WebSocket-Version", "13");
    for (name, value) in extra_headers {
        let header_name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|e| IoError::invalid_sql(format!("Invalid WebSocket header name: {e}")))?;
        let header_val = HeaderValue::from_str(value)
            .map_err(|e| IoError::invalid_sql(format!("Invalid WebSocket header value: {e}")))?;
        req = req.header(header_name, header_val);
    }

    let resp = req
        .send()
        .await
        .map_err(|e| IoError::transport(format!("WebSocket handshake failed: {e}")))?;
    if resp.status().as_u16() != 101 {
        let status = resp.status().as_u16();
        let body = resp.text().await.unwrap_or_default();
        let detail = body.trim();
        let msg = if detail.is_empty() {
            format!("WebSocket upgrade rejected with HTTP {status}")
        } else {
            format!("WebSocket upgrade rejected with HTTP {status}: {detail}")
        };
        if status == 401 {
            exn::bail!(IoError::auth_required(msg));
        }
        if status == 403 {
            exn::bail!(IoError::access_denied(msg));
        }
        exn::bail!(IoError::transport(msg));
    }
    let accept = resp
        .headers()
        .get("sec-websocket-accept")
        .and_then(|v| v.to_str().ok())
        .map(str::trim);
    if accept != Some(expected_accept.as_str()) {
        exn::bail!(IoError::transport(
            "WebSocket server returned invalid Sec-WebSocket-Accept header"
        ));
    }
    let upgraded = resp
        .upgrade()
        .await
        .map_err(|e| IoError::transport(format!("WebSocket connection upgrade failed: {e}")))?;
    Ok(UpgradedStream(upgraded))
}
