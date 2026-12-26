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

//! Minimal RFC 6455 binary WebSocket client and framing codec over HTTP/HTTPS upgrades.

use std::time::Duration;

use aws_lc_rs::digest;
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use reqwest::header::CONNECTION;
use reqwest::header::HeaderName;
use reqwest::header::HeaderValue;
use reqwest::header::UPGRADE;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio::io::ReadHalf;
use tokio::io::WriteHalf;

use crate::IoError;

const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_CONTROL_PAYLOAD: usize = 125;
const OPCODE_CONTINUATION: u8 = 0x0;
const OPCODE_BINARY: u8 = 0x2;
const OPCODE_CLOSE: u8 = 0x8;
const OPCODE_PING: u8 = 0x9;
const OPCODE_PONG: u8 = 0xA;

async fn ws_timeout<T>(
    timeout: Duration,
    label: &'static str,
    future: impl std::future::Future<Output = exn::Result<T, IoError>>,
) -> exn::Result<T, IoError> {
    let ms = if timeout.is_zero() {
        0
    } else {
        u64::try_from(timeout.as_millis().max(1)).unwrap_or(u64::MAX)
    };
    let deadline = goose_vector::QueryDeadline::after_ms(Some(ms));
    crate::object_store::before_deadline(deadline, future)
        .await
        .map_err(|err| {
            if err.code == goose_ir::ErrorCode::Cancelled
                && err.message == "Storage deadline expired"
            {
                exn::Exn::new(IoError::new(goose_ir::ErrorCode::Timeout, label))
            } else {
                err
            }
        })
}

/// Endpoint role determining RFC 6455 masking requirements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WsRole {
    Client,
    Server,
}

/// Decoded WebSocket message or control frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsMessage {
    Binary(Vec<u8>),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close,
}

/// Computes the RFC 6455 `Sec-WebSocket-Accept` response header for a client key.
pub fn websocket_accept_key(client_key: &str) -> String {
    let mut ctx = digest::Context::new(&digest::SHA1_FOR_LEGACY_USE_ONLY);
    ctx.update(client_key.trim().as_bytes());
    ctx.update(WS_GUID.as_bytes());
    BASE64.encode(ctx.finish().as_ref())
}

/// Generates a random 16-byte base64-encoded `Sec-WebSocket-Key`.
fn random_websocket_key() -> exn::Result<String, IoError> {
    let mut raw = [0u8; 16];
    aws_lc_rs::rand::fill(&mut raw)
        .map_err(|_| IoError::transport("Failed to generate WebSocket handshake key"))?;
    Ok(BASE64.encode(raw))
}

fn random_mask_key() -> exn::Result<[u8; 4], IoError> {
    let mut mask = [0u8; 4];
    aws_lc_rs::rand::fill(&mut mask)
        .map_err(|_| IoError::transport("Failed to generate WebSocket frame mask"))?;
    Ok(mask)
}

fn apply_mask(bytes: &mut [u8], mask: [u8; 4]) {
    for (i, b) in bytes.iter_mut().enumerate() {
        *b ^= mask[i & 3];
    }
}

/// Connects to an HTTP/HTTPS WebSocket endpoint using `reqwest` (rustls, HTTP/1.1 upgrade).
pub async fn connect_websocket(
    url: &str,
    extra_headers: &[(&str, &str)],
    connect_timeout: Duration,
) -> exn::Result<WsStream<reqwest::Upgraded>, IoError> {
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
    Ok(WsStream::new(upgraded, WsRole::Client, Vec::new()))
}

/// Full-duplex RFC 6455 WebSocket stream.
pub struct WsStream<S> {
    reader: WsReader<ReadHalf<S>>,
    writer: WsWriter<WriteHalf<S>>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> WsStream<S> {
    pub fn new(stream: S, role: WsRole, leftover: Vec<u8>) -> Self {
        let (read_half, write_half) = tokio::io::split(stream);
        Self {
            reader: WsReader::new(read_half, role, leftover),
            writer: WsWriter::new(write_half, role),
        }
    }

    pub fn into_split(self) -> (WsReader<ReadHalf<S>>, WsWriter<WriteHalf<S>>) {
        (self.reader, self.writer)
    }

    pub async fn read_message(&mut self, max_bytes: usize) -> exn::Result<WsMessage, IoError> {
        self.reader.read_message(max_bytes).await
    }

    pub async fn read_message_timeout(
        &mut self,
        max_bytes: usize,
        timeout: Duration,
    ) -> exn::Result<WsMessage, IoError> {
        self.reader.read_message_timeout(max_bytes, timeout).await
    }

    pub async fn write_binary(&mut self, payload: &[u8]) -> exn::Result<(), IoError> {
        self.writer.write_binary(payload).await
    }

    pub async fn write_binary_timeout(
        &mut self,
        payload: &[u8],
        timeout: Duration,
    ) -> exn::Result<(), IoError> {
        self.writer.write_binary_timeout(payload, timeout).await
    }

    pub async fn write_ping(&mut self, payload: &[u8]) -> exn::Result<(), IoError> {
        self.writer.write_ping(payload).await
    }

    pub async fn write_pong(&mut self, payload: &[u8]) -> exn::Result<(), IoError> {
        self.writer.write_pong(payload).await
    }

    pub async fn write_close(&mut self) -> exn::Result<(), IoError> {
        self.writer.write_close().await
    }
}

/// Reader half of an RFC 6455 WebSocket stream.
pub struct WsReader<R> {
    inner: R,
    role: WsRole,
    leftover: Vec<u8>,
    leftover_pos: usize,
    fragmented: Option<Vec<u8>>,
}

impl<R: AsyncRead + Unpin> WsReader<R> {
    pub fn new(inner: R, role: WsRole, leftover: Vec<u8>) -> Self {
        Self {
            inner,
            role,
            leftover,
            leftover_pos: 0,
            fragmented: None,
        }
    }

    async fn read_exact_bytes(&mut self, out: &mut [u8]) -> exn::Result<bool, IoError> {
        let mut filled = 0;
        if self.leftover_pos < self.leftover.len() {
            let avail = self.leftover.len() - self.leftover_pos;
            let take = avail.min(out.len());
            out[..take]
                .copy_from_slice(&self.leftover[self.leftover_pos..self.leftover_pos + take]);
            self.leftover_pos += take;
            filled += take;
            if self.leftover_pos == self.leftover.len() {
                self.leftover.clear();
                self.leftover_pos = 0;
            }
        }
        while filled < out.len() {
            let n = self
                .inner
                .read(&mut out[filled..])
                .await
                .map_err(|e| IoError::transport(format!("WebSocket read error: {e}")))?;
            if n == 0 {
                if filled == 0 {
                    return Ok(false);
                }
                exn::bail!(IoError::transport("Unexpected EOF inside WebSocket frame"));
            }
            filled += n;
        }
        Ok(true)
    }

    /// Reads the next complete binary message or control frame within `timeout`.
    ///
    /// On timeout the underlying stream may have been partially read; callers must tear down the
    /// WebSocket connection rather than reusing the reader.
    pub async fn read_message_timeout(
        &mut self,
        max_bytes: usize,
        timeout: Duration,
    ) -> exn::Result<WsMessage, IoError> {
        ws_timeout(
            timeout,
            "WebSocket read timed out",
            self.read_message(max_bytes),
        )
        .await
    }

    /// Reads the next complete binary message or control frame, bounded by `max_bytes`.
    pub async fn read_message(&mut self, max_bytes: usize) -> exn::Result<WsMessage, IoError> {
        loop {
            let mut head = [0u8; 2];
            if !self.read_exact_bytes(&mut head).await? {
                return Ok(WsMessage::Close);
            }
            let fin = head[0] & 0x80 != 0;
            let rsv = head[0] & 0x70;
            if rsv != 0 {
                exn::bail!(IoError::transport("Unsupported WebSocket RSV bits"));
            }
            let opcode = head[0] & 0x0f;
            let masked = head[1] & 0x80 != 0;
            match self.role {
                WsRole::Server if !masked => {
                    exn::bail!(IoError::transport("Client WebSocket frames must be masked"));
                }
                WsRole::Client if masked => {
                    exn::bail!(IoError::transport(
                        "Server WebSocket frames must not be masked"
                    ));
                }
                _ => {}
            }

            let len_code = head[1] & 0x7f;
            let payload_len: usize = match len_code {
                0..=125 => usize::from(len_code),
                126 => {
                    let mut ext = [0u8; 2];
                    if !self.read_exact_bytes(&mut ext).await? {
                        exn::bail!(IoError::transport(
                            "Unexpected EOF reading WebSocket length"
                        ));
                    }
                    usize::from(u16::from_be_bytes(ext))
                }
                127 => {
                    let mut ext = [0u8; 8];
                    if !self.read_exact_bytes(&mut ext).await? {
                        exn::bail!(IoError::transport(
                            "Unexpected EOF reading WebSocket length"
                        ));
                    }
                    let raw = u64::from_be_bytes(ext);
                    if raw & (1u64 << 63) != 0 {
                        exn::bail!(IoError::transport("Invalid 64-bit WebSocket frame length"));
                    }
                    usize::try_from(raw)
                        .map_err(|_| IoError::transport("WebSocket frame length overflow"))?
                }
                _ => unreachable!(),
            };

            let is_control = opcode & 0x08 != 0;
            if is_control {
                if !fin || payload_len > MAX_CONTROL_PAYLOAD {
                    exn::bail!(IoError::transport("Invalid WebSocket control frame"));
                }
            } else {
                let existing = self.fragmented.as_ref().map_or(0, Vec::len);
                if existing.saturating_add(payload_len) > max_bytes {
                    exn::bail!(IoError::transport(format!(
                        "WebSocket message exceeds maximum size ({max_bytes} bytes)"
                    )));
                }
            }

            let mask = if masked {
                let mut key = [0u8; 4];
                if !self.read_exact_bytes(&mut key).await? {
                    exn::bail!(IoError::transport("Unexpected EOF reading WebSocket mask"));
                }
                Some(key)
            } else {
                None
            };

            let mut payload = vec![0u8; payload_len];
            if payload_len > 0 && !self.read_exact_bytes(&mut payload).await? {
                exn::bail!(IoError::transport(
                    "Unexpected EOF reading WebSocket payload"
                ));
            }
            if let Some(key) = mask {
                apply_mask(&mut payload, key);
            }

            match opcode {
                OPCODE_CLOSE => return Ok(WsMessage::Close),
                OPCODE_PING => return Ok(WsMessage::Ping(payload)),
                OPCODE_PONG => return Ok(WsMessage::Pong(payload)),
                OPCODE_BINARY => {
                    if self.fragmented.is_some() {
                        exn::bail!(IoError::transport(
                            "Unexpected binary frame during fragmented WebSocket message"
                        ));
                    }
                    if fin {
                        return Ok(WsMessage::Binary(payload));
                    }
                    self.fragmented = Some(payload);
                }
                OPCODE_CONTINUATION => {
                    let Some(mut buf) = self.fragmented.take() else {
                        exn::bail!(IoError::transport(
                            "Unexpected WebSocket continuation frame"
                        ));
                    };
                    buf.extend_from_slice(&payload);
                    if fin {
                        return Ok(WsMessage::Binary(buf));
                    }
                    self.fragmented = Some(buf);
                }
                other => {
                    exn::bail!(IoError::transport(format!(
                        "Unsupported WebSocket opcode 0x{other:x}"
                    )));
                }
            }
        }
    }
}

/// Writer half of an RFC 6455 WebSocket stream.
pub struct WsWriter<W> {
    inner: W,
    role: WsRole,
}

impl<W: AsyncWrite + Unpin> WsWriter<W> {
    pub fn new(inner: W, role: WsRole) -> Self {
        Self { inner, role }
    }

    pub async fn write_binary(&mut self, payload: &[u8]) -> exn::Result<(), IoError> {
        self.write_frame(OPCODE_BINARY, payload).await
    }

    pub async fn write_binary_timeout(
        &mut self,
        payload: &[u8],
        timeout: Duration,
    ) -> exn::Result<(), IoError> {
        ws_timeout(
            timeout,
            "WebSocket write timed out",
            self.write_binary(payload),
        )
        .await
    }

    pub async fn write_ping(&mut self, payload: &[u8]) -> exn::Result<(), IoError> {
        let len = payload.len().min(MAX_CONTROL_PAYLOAD);
        self.write_frame(OPCODE_PING, &payload[..len]).await
    }

    pub async fn write_ping_timeout(
        &mut self,
        payload: &[u8],
        timeout: Duration,
    ) -> exn::Result<(), IoError> {
        ws_timeout(
            timeout,
            "WebSocket ping write timed out",
            self.write_ping(payload),
        )
        .await
    }

    pub async fn write_pong(&mut self, payload: &[u8]) -> exn::Result<(), IoError> {
        let len = payload.len().min(MAX_CONTROL_PAYLOAD);
        self.write_frame(OPCODE_PONG, &payload[..len]).await
    }

    pub async fn write_pong_timeout(
        &mut self,
        payload: &[u8],
        timeout: Duration,
    ) -> exn::Result<(), IoError> {
        ws_timeout(
            timeout,
            "WebSocket pong write timed out",
            self.write_pong(payload),
        )
        .await
    }

    pub async fn write_close(&mut self) -> exn::Result<(), IoError> {
        self.write_frame(OPCODE_CLOSE, &[]).await
    }

    pub async fn write_close_timeout(&mut self, timeout: Duration) -> exn::Result<(), IoError> {
        ws_timeout(
            timeout,
            "WebSocket close write timed out",
            self.write_close(),
        )
        .await
    }

    async fn write_frame(&mut self, opcode: u8, payload: &[u8]) -> exn::Result<(), IoError> {
        let mut header = [0u8; 14];
        header[0] = 0x80 | (opcode & 0x0f);
        let mask_bit = match self.role {
            WsRole::Client => 0x80,
            WsRole::Server => 0x00,
        };
        let mut pos = 2;
        if payload.len() < 126 {
            header[1] = mask_bit | (payload.len() as u8);
        } else if payload.len() <= u16::MAX as usize {
            header[1] = mask_bit | 126;
            header[2..4].copy_from_slice(&(payload.len() as u16).to_be_bytes());
            pos = 4;
        } else {
            header[1] = mask_bit | 127;
            header[2..10].copy_from_slice(&(payload.len() as u64).to_be_bytes());
            pos = 10;
        }

        match self.role {
            WsRole::Server => {
                self.inner
                    .write_all(&header[..pos])
                    .await
                    .map_err(|e| IoError::transport(format!("WebSocket write error: {e}")))?;
                if !payload.is_empty() {
                    self.inner
                        .write_all(payload)
                        .await
                        .map_err(|e| IoError::transport(format!("WebSocket write error: {e}")))?;
                }
            }
            WsRole::Client => {
                let mask = random_mask_key()?;
                header[pos..pos + 4].copy_from_slice(&mask);
                pos += 4;
                let mut masked = payload.to_vec();
                apply_mask(&mut masked, mask);
                self.inner
                    .write_all(&header[..pos])
                    .await
                    .map_err(|e| IoError::transport(format!("WebSocket write error: {e}")))?;
                if !masked.is_empty() {
                    self.inner
                        .write_all(&masked)
                        .await
                        .map_err(|e| IoError::transport(format!("WebSocket write error: {e}")))?;
                }
            }
        }
        self.inner
            .flush()
            .await
            .map_err(|e| IoError::transport(format!("WebSocket flush error: {e}")))?;
        Ok(())
    }
}
