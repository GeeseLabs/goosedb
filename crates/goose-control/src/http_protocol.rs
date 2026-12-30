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

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::time::Duration;

use goose_io::http_client as io_http;
pub use goose_io::http_client::HttpResponse;
use goose_io::percent;
use serde::Serialize;
use serde_json::json;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use crate::ControlError;

pub async fn http_request(
    method: &str,
    url: &str,
    body: Option<&[u8]>,
    headers: &[(&str, &str)],
) -> exn::Result<HttpResponse, ControlError> {
    io_http::http_request(method, url, body, headers)
        .await
        .map_err(ControlError::from_io)
}

pub(crate) async fn http_request_with_timeout(
    method: &str,
    url: &str,
    body: Option<&[u8]>,
    headers: &[(&str, &str)],
    timeout: Option<Duration>,
) -> exn::Result<HttpResponse, ControlError> {
    io_http::http_request_with_timeout(method, url, body, headers, timeout)
        .await
        .map_err(ControlError::from_io)
}

pub async fn http_post_json<T: serde::Serialize>(
    url: &str,
    payload: &T,
) -> exn::Result<HttpResponse, ControlError> {
    io_http::http_post_json(url, payload)
        .await
        .map_err(ControlError::from_io)
}

pub(crate) fn redacted_auth_scheme(header: Option<&str>) -> &'static str {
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

pub(crate) const MAX_HTTP_HEADER_BYTES: usize = 64 * 1024;
pub const MAX_HTTP_BODY_BYTES: usize = 16 * 1024 * 1024;
/// A declared `Content-Length` reserves at most this much before body bytes arrive. Larger
/// bodies grow as the peer actually sends them, so idle connections cannot claim the body limit.
pub const INITIAL_HTTP_BODY_CAPACITY: usize = 64 * 1024;

#[derive(Debug)]
pub enum HttpFrameError {
    HeadersTooLarge,
    BodyTooLarge(usize),
    /// A large body arrived without the bearer credential its route requires.
    Unauthorized {
        method: String,
        path: String,
        auth_scheme: &'static str,
    },
    BadRequest(String),
    Io(String),
}

impl HttpFrameError {
    pub const fn http_status(&self) -> u16 {
        match self {
            Self::HeadersTooLarge => 431,
            Self::BodyTooLarge(_) => 413,
            Self::Unauthorized { .. } => 401,
            Self::BadRequest(_) | Self::Io(_) => 400,
        }
    }

    pub const fn error_code(&self) -> goose_ir::ErrorCode {
        match self {
            Self::Unauthorized { .. } => goose_ir::ErrorCode::AuthRequired,
            Self::HeadersTooLarge | Self::BodyTooLarge(_) | Self::BadRequest(_) => {
                goose_ir::ErrorCode::InvalidRequest
            }
            Self::Io(_) => goose_ir::ErrorCode::Transport,
        }
    }
}

impl fmt::Display for HttpFrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HeadersTooLarge => f.write_str("HTTP request headers too large"),
            Self::BodyTooLarge(len) => {
                write!(f, "HTTP body too large ({len} > {MAX_HTTP_BODY_BYTES})")
            }
            Self::Unauthorized { .. } => f.write_str("Bearer authorization required"),
            Self::BadRequest(msg) | Self::Io(msg) => f.write_str(msg),
        }
    }
}

#[derive(Clone, Copy)]
pub struct Authority<'a> {
    host: &'a str,
    port: Option<u16>,
}

impl<'a> Authority<'a> {
    pub fn parse(value: &'a str) -> Option<Self> {
        let (host, port) = if let Some(ip) = value.strip_prefix('[') {
            let (host, suffix) = ip.split_once(']')?;
            host.parse::<std::net::Ipv6Addr>().ok()?;
            (
                host,
                if suffix.is_empty() {
                    None
                } else {
                    Some(suffix.strip_prefix(':')?)
                },
            )
        } else {
            let (host, port) = value
                .split_once(':')
                .map_or((value, None), |(h, p)| (h, Some(p)));
            let name = host.strip_suffix('.').unwrap_or(host);
            if name.len() > 253
                || !name.split('.').all(|label| {
                    !label.is_empty()
                        && label.len() <= 63
                        && !label.starts_with('-')
                        && !label.ends_with('-')
                        && label
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                })
            {
                return None;
            }
            (host, port)
        };
        let port = match port {
            Some(raw) if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) => {
                Some(raw.parse().ok()?)
            }
            Some(_) => return None,
            None => None,
        };
        Some(Self { host, port })
    }

    pub fn matches_socket(self, local: std::net::SocketAddr) -> bool {
        if self.port.is_some_and(|port| port != local.port()) {
            return false;
        }
        let ip = local.ip().to_canonical();
        self.host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|host| host.to_canonical() == ip)
            || (ip.is_loopback()
                && (self.host.eq_ignore_ascii_case("localhost")
                    || matches!(self.host, "127.0.0.1" | "::1")))
    }

    pub fn matches_origin(self, origin: &str) -> bool {
        let Some((scheme, authority)) = origin.split_once("://") else {
            return false;
        };
        let port = if scheme.eq_ignore_ascii_case("http") {
            80
        } else if scheme.eq_ignore_ascii_case("https") {
            443
        } else {
            return false;
        };
        Authority::parse(authority).is_some_and(|other| {
            self.host.eq_ignore_ascii_case(other.host)
                && self.port.unwrap_or(port) == other.port.unwrap_or(port)
        })
    }
}

pub struct ParsedHttpRequest {
    pub method: String,
    pub path: String,
    pub query: HashMap<String, String>,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
    pub keep_alive: bool,
    /// HTTP/1.0 peers cannot decode chunked transfer coding.
    pub http_11: bool,
}

impl ParsedHttpRequest {
    pub(crate) fn is_json_content_type(&self) -> bool {
        self.headers.get("content-type").is_some_and(|value| {
            value
                .split(';')
                .next()
                .unwrap_or("")
                .trim()
                .eq_ignore_ascii_case("application/json")
        })
    }
}

/// Reads one request. `refuses_credential(path, authorization)` reports whether the route
/// rejects the presented credential without further I/O; such requests are refused before a
/// large body is read.
pub async fn read_http_request<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    buf: &mut Vec<u8>,
    refuses_credential: impl FnOnce(&str, Option<&str>) -> bool,
) -> Result<Option<ParsedHttpRequest>, HttpFrameError> {
    let mut tmp = [0u8; 4096];

    let header_end = loop {
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            if pos + 4 > MAX_HTTP_HEADER_BYTES {
                return Err(HttpFrameError::HeadersTooLarge);
            }
            break pos;
        }
        if buf.len() >= MAX_HTTP_HEADER_BYTES {
            return Err(HttpFrameError::HeadersTooLarge);
        }
        let n = stream
            .read(&mut tmp)
            .await
            .map_err(|e| HttpFrameError::Io(format!("HTTP read error: {e}")))?;
        if n == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            return Err(HttpFrameError::Io(
                "Unexpected EOF while reading HTTP headers".into(),
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
    };

    let header_text = std::str::from_utf8(&buf[..header_end])
        .map_err(|_| HttpFrameError::BadRequest("Invalid UTF-8 in HTTP headers".into()))?;
    let mut lines = header_text.split("\r\n");
    let req_line = lines
        .next()
        .ok_or_else(|| HttpFrameError::BadRequest("Missing HTTP request line".into()))?;
    let mut req_parts = req_line.split(' ');
    let method = req_parts
        .next()
        .ok_or_else(|| HttpFrameError::BadRequest("Missing HTTP method".into()))?
        .to_ascii_uppercase();
    let target = req_parts
        .next()
        .ok_or_else(|| HttpFrameError::BadRequest("Missing HTTP target".into()))?;
    let version = req_parts.next();
    let is_http_11 = version == Some("HTTP/1.1");
    if method.is_empty()
        || !method.bytes().all(is_header_name_byte)
        || !target.starts_with('/')
        || !target.bytes().all(|b| b.is_ascii_graphic() && b != b'#')
        || !matches!(version, Some("HTTP/1.0" | "HTTP/1.1"))
        || req_parts.next().is_some()
    {
        return Err(HttpFrameError::BadRequest(
            "Invalid HTTP request line".into(),
        ));
    }

    let (raw_path_str, raw_query_str) = match target.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (target, None),
    };
    let raw_path = raw_path_str.to_owned();

    let path = percent::decode_lossy(&raw_path);
    let mut query = HashMap::new();
    if let Some(qs) = raw_query_str {
        for pair in qs.split('&') {
            if pair.is_empty() {
                continue;
            }
            match pair.split_once('=') {
                Some((k, v)) => {
                    query.insert(
                        percent::decode_query_lossy(k),
                        percent::decode_query_lossy(v),
                    );
                }
                None => {
                    query.insert(percent::decode_query_lossy(pair), String::new());
                }
            }
        }
    }

    let mut headers = HashMap::new();
    for line in lines {
        let (key, val) = line
            .split_once(':')
            .ok_or_else(|| HttpFrameError::BadRequest("Malformed HTTP header".into()))?;
        if key.is_empty()
            || !key.bytes().all(is_header_name_byte)
            || !val.bytes().all(|b| b == b'\t' || (b >= b' ' && b != 127))
        {
            return Err(HttpFrameError::BadRequest("Invalid HTTP header".into()));
        }
        let key = key.to_ascii_lowercase();
        if matches!(
            key.as_str(),
            "authorization"
                | "host"
                | "origin"
                | "content-type"
                | "content-length"
                | "transfer-encoding"
                | "idempotency-key"
        ) && headers.contains_key(&key)
        {
            return Err(HttpFrameError::BadRequest(format!("Duplicate HTTP {key}")));
        }
        if key.as_str() == "x-goose-tenant" && headers.contains_key(&key) {
            return Err(HttpFrameError::BadRequest("Duplicate tenant header".into()));
        }
        headers.insert(key, val.trim().to_string());
    }

    match headers.get("host") {
        Some(host) if Authority::parse(host).is_none() => {
            return Err(HttpFrameError::BadRequest("Invalid Host header".into()));
        }
        None if is_http_11 => return Err(HttpFrameError::BadRequest("Missing Host header".into())),
        _ => {}
    }
    let upload = method == "POST" && path == "/api/v1/uploads";
    if let Some(encoding) = headers.get("transfer-encoding")
        && (!upload
            || !is_http_11
            || headers.contains_key("content-length")
            || !encoding.eq_ignore_ascii_case("chunked"))
    {
        return Err(HttpFrameError::BadRequest(
            "HTTP Transfer-Encoding is unsupported".into(),
        ));
    }
    let content_len = match headers.get("content-length") {
        None => 0,
        Some(raw) if !raw.is_empty() && raw.bytes().all(|b| b.is_ascii_digit()) => raw
            .parse::<usize>()
            .map_err(|_| HttpFrameError::BadRequest("Invalid HTTP Content-Length".into()))?,
        Some(_) => {
            return Err(HttpFrameError::BadRequest(
                "Invalid HTTP Content-Length".into(),
            ));
        }
    };
    if upload {
        // Defer body reads and 100 Continue until routing has checked auth and size.
        buf.drain(..header_end + 4);
        return Ok(Some(ParsedHttpRequest {
            method,
            path,
            query,
            headers,
            body: Vec::new(),
            keep_alive: false,
            http_11: is_http_11,
        }));
    }
    if content_len > MAX_HTTP_BODY_BYTES {
        return Err(HttpFrameError::BodyTooLarge(content_len));
    }
    if content_len > INITIAL_HTTP_BODY_CAPACITY {
        let auth_header = headers.get("authorization").map(String::as_str);
        if refuses_credential(path.as_str(), auth_header) {
            return Err(HttpFrameError::Unauthorized {
                method,
                path,
                auth_scheme: redacted_auth_scheme(auth_header),
            });
        }
    }
    if headers
        .get("expect")
        .is_some_and(|v| v.eq_ignore_ascii_case("100-continue"))
    {
        stream
            .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
            .await
            .map_err(|e| HttpFrameError::Io(e.to_string()))?;
    }

    let body_start = header_end + 4;
    let available = buf.len() - body_start;
    let take_from_buf = available.min(content_len);
    let mut body = body_buffer(content_len, &buf[body_start..body_start + take_from_buf]);
    buf.drain(..body_start + take_from_buf);
    while body.len() < content_len {
        let remaining = content_len - body.len();
        let to_read = remaining.min(tmp.len());
        let n = stream
            .read(&mut tmp[..to_read])
            .await
            .map_err(|e| HttpFrameError::Io(format!("HTTP body read error: {e}")))?;
        if n == 0 {
            return Err(HttpFrameError::Io(
                "Unexpected EOF while reading HTTP body".into(),
            ));
        }
        body.extend_from_slice(&tmp[..n]);
    }
    let conn_hdr = headers.get("connection").map(String::as_str);
    let keep_alive = if is_http_11 {
        !conn_hdr.is_some_and(|v| {
            v.split(',')
                .any(|tok| tok.trim().eq_ignore_ascii_case("close"))
        })
    } else {
        conn_hdr.is_some_and(|v| {
            v.split(',')
                .any(|tok| tok.trim().eq_ignore_ascii_case("keep-alive"))
        })
    };

    Ok(Some(ParsedHttpRequest {
        method,
        path,
        query,
        headers,
        body,
        keep_alive,
        http_11: is_http_11,
    }))
}

/// Starts a body of declared length `content_len` with the bytes already received.
pub fn body_buffer(content_len: usize, received: &[u8]) -> Vec<u8> {
    let mut body = Vec::with_capacity(content_len.min(INITIAL_HTTP_BODY_CAPACITY));
    body.extend_from_slice(received);
    body
}

pub(crate) fn is_header_name_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

pub struct HttpOut {
    pub status: u16,
    pub content_type: Cow<'static, str>,
    pub body: Vec<u8>,
    pub extra_headers: Vec<(String, String)>,
    pub live: Option<crate::jobs::live::LiveBody>,
    pub stream: Option<crate::jobs::live::Body>,
}

impl HttpOut {
    fn bytes(status: u16, content_type: &'static str, body: Vec<u8>) -> Self {
        Self {
            status,
            content_type: Cow::Borrowed(content_type),
            body,
            extra_headers: Vec::new(),
            stream: None,
            live: None,
        }
    }

    pub(crate) fn json<T: Serialize>(status: u16, value: &T) -> Self {
        let body = serde_json::to_vec(value).unwrap_or_else(|e| {
            format!(
                r#"{{"error":{{"code":"internal","message":"serialize error: {e}","retryable":false}}}}"#
            )
            .into_bytes()
        });
        Self::bytes(status, "application/json; charset=utf-8", body)
    }

    pub(crate) fn with_header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.extra_headers.push((name.into(), value.into()));
        self
    }

    pub(crate) fn with_vary(mut self, token: &str) -> Self {
        if let Some((_, existing)) = self
            .extra_headers
            .iter_mut()
            .find(|(k, _)| k.eq_ignore_ascii_case("vary"))
        {
            if !existing
                .split(',')
                .any(|part| part.trim().eq_ignore_ascii_case(token))
            {
                existing.push_str(", ");
                existing.push_str(token);
            }
            self
        } else {
            self.with_header("Vary", token)
        }
    }

    pub(crate) fn html(status: u16, content: &str) -> Self {
        Self::bytes(
            status,
            "text/html; charset=utf-8",
            content.as_bytes().to_vec(),
        )
    }

    pub(crate) fn text(status: u16, content: String) -> Self {
        Self::bytes(
            status,
            "text/plain; version=0.0.4; charset=utf-8",
            content.into_bytes(),
        )
    }

    pub(crate) fn ndjson(status: u16, content: String) -> Self {
        Self::bytes(
            status,
            "application/x-ndjson; charset=utf-8",
            content.into_bytes(),
        )
    }

    pub(crate) fn streamed(
        content_type: &'static str,
        stream: crate::jobs::live::Body,
        live: Option<crate::jobs::live::LiveBody>,
    ) -> Self {
        Self {
            status: 200,
            content_type: Cow::Borrowed(content_type),
            body: Vec::new(),
            extra_headers: vec![("Vary".into(), "Accept".into())],
            stream: Some(stream),
            live,
        }
    }

    pub(crate) fn not_found(message: impl ToString) -> Self {
        let envelope = crate::error::ErrorEnvelope::not_found(message);
        Self::json(404, &json!({ "error": envelope }))
    }

    pub(crate) fn error_with_status(status: u16, err: &ControlError) -> Self {
        const MAX_HTTP_ERROR_BYTES: usize = 8192;
        Self::error_with_budget(status, err, MAX_HTTP_ERROR_BYTES)
    }

    pub(crate) fn error_with_budget(status: u16, err: &ControlError, max_bytes: usize) -> Self {
        let mut envelope = crate::error::ErrorEnvelope::from_control_error(status, err);
        let mut response = Self::json(status, &json!({ "error": &envelope }));
        if response.body.len() > max_bytes {
            // 1. Shed verbose cause frames first so `message` is never wiped while `causes`
            //    dominates the wire budget.
            while response.body.len() > max_bytes
                && envelope
                    .detail
                    .as_ref()
                    .is_some_and(|d| !d.causes.is_empty())
            {
                if let Some(detail) = &mut envelope.detail {
                    detail.causes.pop();
                    detail.truncated = true;
                }
                response = Self::json(status, &json!({ "error": &envelope }));
            }
            // 2. If still over budget, drop `detail` before shrinking a short `message`.
            if response.body.len() > max_bytes && envelope.detail.is_some() {
                let message_is_short = envelope.message.len() <= 128;
                if message_is_short {
                    envelope.detail = None;
                    response = Self::json(status, &json!({ "error": &envelope }));
                }
            }
            // 3. Bound oversized diagnostic messages cleanly on UTF-8 char boundaries while keeping
            //    structured fields (`code`, `span`, `hint`, `suggestions`, `retryable`).
            if response.body.len() > max_bytes && !envelope.message.is_empty() {
                let orig = envelope.message.clone();
                let limit_byte = orig.floor_char_boundary(orig.len().min(max_bytes));
                let boundaries: Vec<usize> = orig[..limit_byte]
                    .char_indices()
                    .map(|(i, _)| i)
                    .chain(std::iter::once(limit_byte))
                    .collect();
                if let Some(fitted) = fit_error_message_to_budget(
                    status,
                    &mut envelope,
                    &orig,
                    &boundaries,
                    1,
                    max_bytes,
                ) {
                    response = fitted;
                } else {
                    // Last resort: drop optional `detail` and refit `message` on char boundaries.
                    envelope.detail = None;
                    response = fit_error_message_to_budget(
                        status,
                        &mut envelope,
                        &orig,
                        &boundaries,
                        0,
                        max_bytes,
                    )
                    .unwrap_or_else(|| Self::json(status, &json!({ "error": &envelope })));
                }
            }
        }
        if status == 429 {
            response.with_header("Retry-After", "1")
        } else {
            response
        }
    }

    pub(crate) fn bad_json(err: impl fmt::Display) -> Self {
        Self::error(&ControlError::invalid_request(format!(
            "Invalid JSON: {err}"
        )))
    }

    pub fn error(err: &ControlError) -> Self {
        Self::error_with_status(err.code.http_status(), err)
    }

    pub fn empty(status: u16) -> Self {
        Self::bytes(status, "text/plain; charset=utf-8", Vec::new())
    }
}

fn fit_error_message_to_budget(
    status: u16,
    envelope: &mut crate::error::ErrorEnvelope,
    orig: &str,
    boundaries: &[usize],
    min_idx: usize,
    max_bytes: usize,
) -> Option<HttpOut> {
    let mut lo = min_idx;
    let mut hi = boundaries.len().saturating_sub(1);
    let mut best = None;
    while lo <= hi {
        let mid_idx = lo + (hi - lo) / 2;
        let cut = boundaries[mid_idx];
        envelope.message.clear();
        envelope.message.push_str(&orig[..cut]);
        let candidate = HttpOut::json(status, &json!({ "error": &envelope }));
        if candidate.body.len() <= max_bytes {
            best = Some(candidate);
            lo = mid_idx + 1;
        } else if mid_idx == 0 {
            break;
        } else {
            hi = mid_idx - 1;
        }
    }
    best
}

pub(crate) fn conflict_reason(err: &ControlError) -> &'static str {
    match (err.code, err.message.as_str()) {
        (goose_ir::ErrorCode::Conflict, crate::jobs::IDEMPOTENCY_MISMATCH) => {
            "idempotency_mismatch"
        }
        (
            goose_ir::ErrorCode::Conflict,
            "Job inputs belong to another coordinator"
            | "Job belongs to another coordinator"
            | "Upload belongs to another coordinator"
            | "Worker pool belongs to another coordinator",
        ) => "state_id_mismatch",
        _ => err.code.as_str(),
    }
}

fn find_rust_source_loc(text: &str) -> Option<(usize, usize)> {
    let bytes = text.as_bytes();
    let mut search = 0;
    while let Some(rel) = text[search..].find(".rs:") {
        let dot = search + rel;
        let line_start = dot + 4;
        if line_start < bytes.len() && bytes[line_start].is_ascii_digit() {
            // Scan backwards over the file path preceding `.rs:<line>`.
            let mut start = dot;
            while start > 0 {
                let b = bytes[start - 1];
                if b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b'/' | b'\\') {
                    start -= 1;
                } else {
                    break;
                }
            }
            // Strip an optional leading `" at "` / `" in "` / `" ("` / `"at "` / `"in "` marker.
            for prefix in [" at ", " in ", " (", "at ", "in "] {
                if text[..start].ends_with(prefix) {
                    let candidate = start - prefix.len();
                    if candidate == 0 || !bytes[candidate - 1].is_ascii_alphanumeric() {
                        start = candidate;
                        break;
                    }
                }
            }
            // Scan forwards over `:line[:col]` and optional trailing `)` or `:` separator.
            let mut end = line_start;
            while end < bytes.len() && bytes[end].is_ascii_digit() {
                end += 1;
            }
            if end < bytes.len()
                && bytes[end] == b':'
                && end + 1 < bytes.len()
                && bytes[end + 1].is_ascii_digit()
            {
                end += 1;
                while end < bytes.len() && bytes[end].is_ascii_digit() {
                    end += 1;
                }
            }
            if end < bytes.len() && bytes[end] == b')' && text[start..].starts_with(" (") {
                end += 1;
            }
            if end < bytes.len() && bytes[end] == b':' {
                end += 1;
                while end < bytes.len() && bytes[end] == b' ' {
                    end += 1;
                }
            }
            return Some((start, end));
        }
        search = dot + 4;
    }
    None
}

fn strip_rust_source_paths(text: &str) -> String {
    let lines: Vec<String> = text
        .lines()
        .filter_map(|line| {
            let mut scrubbed = line.to_owned();
            while let Some((start, end)) = find_rust_source_loc(&scrubbed) {
                scrubbed.replace_range(start..end, "");
            }
            let cleaned = scrubbed.trim();
            (!cleaned.is_empty()).then(|| cleaned.to_owned())
        })
        .collect();
    lines.join("\n")
}

fn sanitize_local_access_message(message: &str) -> Option<&'static str> {
    if !message.contains("Cannot access '") {
        return None;
    }
    let lower = message.to_ascii_lowercase();
    if lower.contains("no space left on device")
        || lower.contains("enospc")
        || lower.contains("os error 28")
        || lower.contains("os error 112")
        || lower.contains("not enough space on the disk")
        || lower.contains("disk quota exceeded")
        || lower.contains("edquot")
    {
        return Some("Server filesystem out of space (ENOSPC)");
    }
    if lower.contains("read-only file system")
        || lower.contains("read-only filesystem")
        || lower.contains("erofs")
        || lower.contains("os error 30")
        || lower.contains("os error 19")
        || lower.contains("write protected")
    {
        return Some("Server filesystem is read-only (EROFS)");
    }
    Some("Server filesystem permission denied")
}

fn sanitize_http_error_text(
    code: Option<goose_ir::ErrorCode>,
    fallback_code: &str,
    message: &str,
) -> String {
    if let Some(code) = code
        && matches!(
            code,
            goose_ir::ErrorCode::Internal
                | goose_ir::ErrorCode::QuotaExceeded
                | goose_ir::ErrorCode::Transport
        )
        && let Some(sanitized) = sanitize_local_access_message(message)
        && (code == goose_ir::ErrorCode::Internal
            || sanitized != "Server filesystem permission denied")
    {
        return sanitized.to_owned();
    }
    let redacted = goose_io::redact_uri_in_text(message);
    let stripped = strip_rust_source_paths(&redacted);
    if stripped.is_empty() {
        fallback_code.to_owned()
    } else {
        stripped
    }
}

pub(crate) fn sanitize_http_error_message(code: goose_ir::ErrorCode, message: &str) -> String {
    sanitize_http_error_text(Some(code), code.as_str(), message)
}

pub(crate) fn sanitize_http_error_detail(
    mut detail: crate::error::ErrorDetailDto,
) -> crate::error::ErrorDetailDto {
    for frame in &mut detail.causes {
        frame.message = sanitize_http_error_text(
            goose_ir::ErrorCode::from_str_name(&frame.code),
            &frame.code,
            &frame.message,
        );
    }
    detail
}

pub(crate) fn error_next_action(code: goose_ir::ErrorCode, retryable: bool) -> &'static str {
    match code {
        goose_ir::ErrorCode::AuthRequired => "Supply a bearer token.",
        goose_ir::ErrorCode::AccessDenied => "Check permissions and tenant.",
        goose_ir::ErrorCode::MemoryLimitExceeded | goose_ir::ErrorCode::Timeout => {
            "Reduce the query workload."
        }
        goose_ir::ErrorCode::CommitUnknown => {
            "Inspect target table state before retrying; the commit may have succeeded."
        }
        goose_ir::ErrorCode::Internal | goose_ir::ErrorCode::DataCorruption => {
            "Contact the server operator."
        }
        _ if retryable => "Retry after a delay.",
        _ => "Check the request and SQL before resubmitting.",
    }
}

pub(crate) async fn spawn_checked<T: Send + 'static>(
    global: &std::sync::Arc<goose_ir::GlobalContext>,
    panic_ctx: &'static str,
    f: impl FnOnce() -> exn::Result<T, ControlError> + Send + 'static,
) -> exn::Result<T, ControlError> {
    crate::spawn_blocking(global, f)
        .await
        .map_err(|e| exn::Exn::new(ControlError::internal(format!("{panic_ctx}: {e}"))))
        .and_then(|r| r)
}

pub(crate) async fn spawn_control_checked<T: Send + 'static>(
    control: &crate::ControlPlane,
    tenant: goose_ir::TenantTag,
    panic_ctx: &'static str,
    f: impl FnOnce() -> exn::Result<T, ControlError> + Send + 'static,
) -> exn::Result<T, ControlError> {
    control
        .cancel_pool
        .run(tenant, f)
        .await
        .map_err(|e| exn::Exn::new(ControlError::internal(format!("{panic_ctx}: {e}"))))
        .and_then(|r| r)
}

fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        401 => "Unauthorized",
        409 => "Conflict",
        410 => "Gone",
        204 => "No Content",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        406 => "Not Acceptable",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        412 => "Precondition Failed",
        413 => "Content Too Large",
        415 => "Unsupported Media Type",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        507 => "Insufficient Storage",
        _ => "OK",
    }
}

async fn write_part(stream: &mut TcpStream, bytes: &[u8]) -> exn::Result<(), ControlError> {
    crate::http_server::http_timeout(stream.write_all(bytes))
        .await
        .map_err(|_| ControlError::transport("HTTP response write timed out"))?
        .map_err(|e| ControlError::transport(format!("HTTP response write: {e}")).into())
}

async fn write_chunk(stream: &mut TcpStream, bytes: &[u8]) -> exn::Result<(), ControlError> {
    if !bytes.is_empty() {
        write_part(stream, format!("{:x}\r\n", bytes.len()).as_bytes()).await?;
        write_part(stream, bytes).await?;
        write_part(stream, b"\r\n").await?;
    }
    Ok(())
}

/// HTTP/1.0 has no success terminator. Only send a stored result after its
/// encoder finishes, and require chunked framing for live or oversized results.
async fn buffer_http_10(mut resp: HttpOut, mut body: crate::jobs::live::Body) -> HttpOut {
    let unsupported = || {
        HttpOut::error(&ControlError::stream_unsupported(
            "Use HTTP/1.1 for streaming or request a smaller stored result window",
        ))
    };
    if resp.live.is_some() {
        return unsupported();
    }
    while let Ok(packet) = body.recv().await {
        let bytes = match packet {
            Ok(
                crate::jobs::live::ResultChunk::Data(bytes)
                | crate::jobs::live::ResultChunk::Final(bytes),
            ) => bytes,
            Err(_) => return HttpOut::error(&ControlError::internal("Result encoding failed")),
        };
        if resp.body.len() + bytes.len() > MAX_HTTP_BODY_BYTES {
            return unsupported();
        }
        resp.body.extend_from_slice(&bytes);
    }
    resp
}

pub async fn write_http_response(
    stream: &mut TcpStream,
    mut resp: HttpOut,
    keep_alive: bool,
    chunked: bool,
) -> exn::Result<(), ControlError> {
    let keep_alive = keep_alive && (chunked || resp.stream.is_none());
    if !chunked && let Some(body) = resp.stream.take() {
        resp = buffer_http_10(resp, body).await;
    }
    let conn = if keep_alive { "keep-alive" } else { "close" };
    let length = if resp.stream.is_some() {
        "Transfer-Encoding: chunked\r\n".to_owned()
    } else {
        format!("Content-Length: {}\r\n", resp.body.len())
    };
    let mut header = format!(
        "HTTP/1.1 {} {}\r\n\
         Content-Type: {}\r\n\
         {length}\
         X-Content-Type-Options: nosniff\r\n\
         X-Frame-Options: DENY\r\n\
         Connection: {}\r\n",
        resp.status,
        reason_phrase(resp.status),
        resp.content_type,
        conn
    );
    for (k, v) in &resp.extra_headers {
        header.push_str(k);
        header.push_str(": ");
        header.push_str(v);
        header.push_str("\r\n");
    }
    header.push_str("\r\n");
    write_part(stream, header.as_bytes()).await?;
    if let Some(ref mut stream_body) = resp.stream {
        // The request has been read. Notice a remote close even if the next
        // output batch is blocked in a scan, rather than waiting to write it.
        let mut tail = Vec::new();
        let mut monitor = resp.live.is_some();
        let mut byte = [0u8];
        loop {
            let next = if monitor {
                tokio::select! {
                    next = stream_body.recv() => next,
                    read = stream.peek(&mut byte) => match read {
                        // A queued pipelined request remains untouched.
                        Ok(1..) => {monitor = false; continue},
                        _ => return Err(ControlError::transport("Result consumer disconnected").into()),
                    }
                }
            } else {
                stream_body.recv().await
            };
            let Ok(chunk) = next else { break };
            match chunk.map_err(|e| ControlError::transport(e.to_string()))? {
                crate::jobs::live::ResultChunk::Data(bytes) => write_chunk(stream, &bytes).await?,
                // Only encoder.finish emits these bytes (Arrow EOS, or the final
                // bounded text buffer). Do not expose codec-level success early.
                crate::jobs::live::ResultChunk::Final(bytes) => tail.extend_from_slice(&bytes),
            }
        }
        if resp.live.as_ref().is_some_and(|s| !s.complete()) {
            exn::bail!(ControlError::transport("Incomplete result stream"));
        }
        write_chunk(stream, &tail).await?;
        write_part(stream, b"0\r\n\r\n").await?;
    } else {
        write_part(stream, &resp.body).await?;
    }
    Ok(())
}
