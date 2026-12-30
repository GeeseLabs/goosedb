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

pub use goose_io::http_client::UpgradedStream;
use goose_io::http_client::random_websocket_mask;
use goose_io::http_client::upgrade_websocket_transport;
pub use goose_io::http_client::websocket_accept_key;
use tokio::io::AsyncRead;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tokio::io::ReadHalf;
use tokio::io::WriteHalf;

use crate::ControlError;

const MAX_CONTROL_PAYLOAD: usize = 125;
const OPCODE_CONTINUATION: u8 = 0x0;
const OPCODE_BINARY: u8 = 0x2;
const OPCODE_CLOSE: u8 = 0x8;
const OPCODE_PING: u8 = 0x9;
const OPCODE_PONG: u8 = 0xA;

async fn frame_timeout<T>(
    timeout: Duration,
    label: &'static str,
    future: impl std::future::Future<Output = exn::Result<T, ControlError>>,
) -> exn::Result<T, ControlError> {
    if timeout.is_zero() {
        exn::bail!(ControlError::timeout(label));
    }
    match crate::worker_channel::queue::ws_timeout(timeout, future).await {
        Ok(result) => result,
        Err(_) => exn::bail!(ControlError::timeout(label)),
    }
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

fn apply_mask(bytes: &mut [u8], mask: [u8; 4]) {
    for (i, b) in bytes.iter_mut().enumerate() {
        *b ^= mask[i & 3];
    }
}

/// Connects to an HTTP/HTTPS WebSocket endpoint using `goose_io::http_client` HTTP/1.1 upgrade.
pub async fn connect_websocket(
    url: &str,
    extra_headers: &[(&str, &str)],
    connect_timeout: Duration,
) -> exn::Result<WsStream<UpgradedStream>, ControlError> {
    let upgraded = upgrade_websocket_transport(url, extra_headers, connect_timeout)
        .await
        .map_err(ControlError::from_io)?;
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

    pub async fn read_message(&mut self, max_bytes: usize) -> exn::Result<WsMessage, ControlError> {
        self.reader.read_message(max_bytes).await
    }

    pub async fn read_message_timeout(
        &mut self,
        max_bytes: usize,
        timeout: Duration,
    ) -> exn::Result<WsMessage, ControlError> {
        self.reader.read_message_timeout(max_bytes, timeout).await
    }

    pub async fn write_binary(&mut self, payload: &[u8]) -> exn::Result<(), ControlError> {
        self.writer.write_binary(payload).await
    }

    pub async fn write_binary_timeout(
        &mut self,
        payload: &[u8],
        timeout: Duration,
    ) -> exn::Result<(), ControlError> {
        self.writer.write_binary_timeout(payload, timeout).await
    }

    pub async fn write_ping(&mut self, payload: &[u8]) -> exn::Result<(), ControlError> {
        self.writer.write_ping(payload).await
    }

    pub async fn write_pong(&mut self, payload: &[u8]) -> exn::Result<(), ControlError> {
        self.writer.write_pong(payload).await
    }

    pub async fn write_close(&mut self) -> exn::Result<(), ControlError> {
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

    async fn read_exact_bytes(&mut self, out: &mut [u8]) -> exn::Result<bool, ControlError> {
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
                .map_err(|e| ControlError::transport(format!("WebSocket read error: {e}")))?;
            if n == 0 {
                if filled == 0 {
                    return Ok(false);
                }
                exn::bail!(ControlError::transport(
                    "Unexpected EOF inside WebSocket frame"
                ));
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
    ) -> exn::Result<WsMessage, ControlError> {
        frame_timeout(
            timeout,
            "WebSocket read timed out",
            self.read_message(max_bytes),
        )
        .await
    }

    /// Reads the next complete binary message or control frame, bounded by `max_bytes`.
    pub async fn read_message(&mut self, max_bytes: usize) -> exn::Result<WsMessage, ControlError> {
        loop {
            let mut head = [0u8; 2];
            if !self.read_exact_bytes(&mut head).await? {
                return Ok(WsMessage::Close);
            }
            let fin = head[0] & 0x80 != 0;
            let rsv = head[0] & 0x70;
            if rsv != 0 {
                exn::bail!(ControlError::transport("Unsupported WebSocket RSV bits"));
            }
            let opcode = head[0] & 0x0f;
            let masked = head[1] & 0x80 != 0;
            match self.role {
                WsRole::Server if !masked => {
                    exn::bail!(ControlError::transport(
                        "Client WebSocket frames must be masked"
                    ));
                }
                WsRole::Client if masked => {
                    exn::bail!(ControlError::transport(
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
                        exn::bail!(ControlError::transport(
                            "Unexpected EOF reading WebSocket length"
                        ));
                    }
                    usize::from(u16::from_be_bytes(ext))
                }
                127 => {
                    let mut ext = [0u8; 8];
                    if !self.read_exact_bytes(&mut ext).await? {
                        exn::bail!(ControlError::transport(
                            "Unexpected EOF reading WebSocket length"
                        ));
                    }
                    let raw = u64::from_be_bytes(ext);
                    if raw & (1u64 << 63) != 0 {
                        exn::bail!(ControlError::transport(
                            "Invalid 64-bit WebSocket frame length"
                        ));
                    }
                    usize::try_from(raw)
                        .map_err(|_| ControlError::transport("WebSocket frame length overflow"))?
                }
                _ => unreachable!(),
            };

            let is_control = opcode & 0x08 != 0;
            if is_control {
                if !fin || payload_len > MAX_CONTROL_PAYLOAD {
                    exn::bail!(ControlError::transport("Invalid WebSocket control frame"));
                }
            } else {
                let existing = self.fragmented.as_ref().map_or(0, Vec::len);
                if existing.saturating_add(payload_len) > max_bytes {
                    exn::bail!(ControlError::transport(format!(
                        "WebSocket message exceeds maximum size ({max_bytes} bytes)"
                    )));
                }
            }

            let mask = if masked {
                let mut key = [0u8; 4];
                if !self.read_exact_bytes(&mut key).await? {
                    exn::bail!(ControlError::transport(
                        "Unexpected EOF reading WebSocket mask"
                    ));
                }
                Some(key)
            } else {
                None
            };

            let mut payload = vec![0u8; payload_len];
            if payload_len > 0 && !self.read_exact_bytes(&mut payload).await? {
                exn::bail!(ControlError::transport(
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
                        exn::bail!(ControlError::transport(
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
                        exn::bail!(ControlError::transport(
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
                    exn::bail!(ControlError::transport(format!(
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

    pub async fn write_binary(&mut self, payload: &[u8]) -> exn::Result<(), ControlError> {
        self.write_frame(OPCODE_BINARY, payload).await
    }

    pub async fn write_binary_timeout(
        &mut self,
        payload: &[u8],
        timeout: Duration,
    ) -> exn::Result<(), ControlError> {
        frame_timeout(
            timeout,
            "WebSocket write timed out",
            self.write_binary(payload),
        )
        .await
    }

    pub async fn write_ping(&mut self, payload: &[u8]) -> exn::Result<(), ControlError> {
        let len = payload.len().min(MAX_CONTROL_PAYLOAD);
        self.write_frame(OPCODE_PING, &payload[..len]).await
    }

    pub async fn write_ping_timeout(
        &mut self,
        payload: &[u8],
        timeout: Duration,
    ) -> exn::Result<(), ControlError> {
        frame_timeout(
            timeout,
            "WebSocket ping write timed out",
            self.write_ping(payload),
        )
        .await
    }

    pub async fn write_pong(&mut self, payload: &[u8]) -> exn::Result<(), ControlError> {
        let len = payload.len().min(MAX_CONTROL_PAYLOAD);
        self.write_frame(OPCODE_PONG, &payload[..len]).await
    }

    pub async fn write_pong_timeout(
        &mut self,
        payload: &[u8],
        timeout: Duration,
    ) -> exn::Result<(), ControlError> {
        frame_timeout(
            timeout,
            "WebSocket pong write timed out",
            self.write_pong(payload),
        )
        .await
    }

    pub async fn write_close(&mut self) -> exn::Result<(), ControlError> {
        self.write_frame(OPCODE_CLOSE, &[]).await
    }

    pub async fn write_close_timeout(
        &mut self,
        timeout: Duration,
    ) -> exn::Result<(), ControlError> {
        frame_timeout(
            timeout,
            "WebSocket close write timed out",
            self.write_close(),
        )
        .await
    }

    async fn write_frame(&mut self, opcode: u8, payload: &[u8]) -> exn::Result<(), ControlError> {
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
                    .map_err(|e| ControlError::transport(format!("WebSocket write error: {e}")))?;
                if !payload.is_empty() {
                    self.inner.write_all(payload).await.map_err(|e| {
                        ControlError::transport(format!("WebSocket write error: {e}"))
                    })?;
                }
            }
            WsRole::Client => {
                let mask = random_websocket_mask().map_err(ControlError::from_io)?;
                header[pos..pos + 4].copy_from_slice(&mask);
                pos += 4;
                let mut masked = payload.to_vec();
                apply_mask(&mut masked, mask);
                self.inner
                    .write_all(&header[..pos])
                    .await
                    .map_err(|e| ControlError::transport(format!("WebSocket write error: {e}")))?;
                if !masked.is_empty() {
                    self.inner.write_all(&masked).await.map_err(|e| {
                        ControlError::transport(format!("WebSocket write error: {e}"))
                    })?;
                }
            }
        }
        self.inner
            .flush()
            .await
            .map_err(|e| ControlError::transport(format!("WebSocket flush error: {e}")))?;
        Ok(())
    }
}
