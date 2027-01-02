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

//! Worker-initiated outbound WebSocket control channel (`GET /api/v1/internal/worker/channel`).
//!
//! Workers behind NAT, proxies, or serverless container boundaries connect outbound to the
//! coordinator's HTTP/HTTPS endpoint over RFC 6455 WebSocket. Coordinator-to-worker stage RPCs,
//! streaming results, heartbeats, drain signals, and worker-to-coordinator scan-credit debits
//! multiplex over this single authenticated bidirectional channel.

mod client;
mod queue;
mod server;
#[cfg(feature = "test-utils")]
pub mod ws;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod ws;

use std::time::Duration;

use goose_distributed::transport::TUNNEL_FRAME_CONTROL;
use goose_distributed::transport::encode_tunnel_frame;
use serde::Deserialize;
use serde::Serialize;

pub use self::client::WorkerChannelClient;
pub(crate) use self::server::accept_worker_channel;
#[cfg(feature = "test-utils")]
pub use self::server::accept_worker_channel_with_timeouts;
use self::ws::websocket_accept_key;
use crate::ControlError;
use crate::http_protocol::ParsedHttpRequest;

const MAX_TUNNEL_MESSAGE_BYTES: usize = 256 * 1024 * 1024;
const HELLO_TIMEOUT: Duration = Duration::from_secs(10);
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const READ_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const WRITE_TIMEOUT: Duration = Duration::from_secs(20);
const OUTBOUND_SEND_TIMEOUT: Duration = Duration::from_secs(10);
/// Default bounded frame capacity for each direction of a WebSocket worker tunnel.
pub const WS_OUTBOUND_QUEUE_CAPACITY: usize = 256;

/// Liveness and backpressure bounds for a WebSocket worker control channel.
#[derive(Debug, Clone, Copy)]
pub struct WorkerChannelTimeouts {
    pub hello_timeout: Duration,
    pub keepalive_interval: Duration,
    pub read_idle_timeout: Duration,
    pub write_timeout: Duration,
    pub outbound_send_timeout: Duration,
    pub outbound_queue_capacity: usize,
}

impl Default for WorkerChannelTimeouts {
    fn default() -> Self {
        Self {
            hello_timeout: HELLO_TIMEOUT,
            keepalive_interval: KEEPALIVE_INTERVAL,
            read_idle_timeout: READ_IDLE_TIMEOUT,
            write_timeout: WRITE_TIMEOUT,
            outbound_send_timeout: OUTBOUND_SEND_TIMEOUT,
            outbound_queue_capacity: WS_OUTBOUND_QUEUE_CAPACITY,
        }
    }
}

/// Configuration for connecting a worker process to a coordinator over an outbound WebSocket
/// control channel.
pub struct WorkerChannelConfig {
    pub coordinator_url: String,
    pub memory_budget_bytes: Option<u64>,
    pub worker_id: String,
    pub direct_tcp_addr: Option<String>,
    pub http_addr: Option<String>,
    pub auth_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkerChannelClientMsg {
    Hello {
        worker_id: String,
        instance_id: u64,
        cpu_cores: usize,
        #[serde(default)]
        slot_capacity: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        memory_budget_bytes: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        direct_tcp_addr: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        http_addr: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        protocol_version: Option<u32>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        engine_version: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        git_sha: Option<String>,
    },
    Heartbeat {
        #[serde(with = "crate::cluster::generation_json")]
        generation: u64,
        active_tasks: usize,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cpu_cores: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        memory_budget_bytes: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cache: Option<goose_io::caching::CacheStats>,
    },
    Drain {
        #[serde(with = "crate::cluster::generation_json")]
        generation: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkerChannelServerMsg {
    Registered {
        #[serde(with = "crate::cluster::generation_json")]
        generation: u64,
        rpc_addr: String,
    },
    HeartbeatAck,
    DrainAck,
    Error {
        message: String,
        /// The name of the `ErrorCode`. Older peers neither send nor read it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<String>,
    },
}

impl WorkerChannelServerMsg {
    fn error(err: &ControlError) -> Self {
        Self::Error {
            message: err.message.clone(),
            code: Some(err.code.as_str().to_owned()),
        }
    }
}

/// Rebuilds the coordinator's error. `fallback` stands for a code that this peer does not know.
fn peer_error(
    code: Option<&str>,
    message: impl Into<String>,
    fallback: goose_ir::ErrorCode,
) -> ControlError {
    let code = code
        .and_then(goose_ir::ErrorCode::from_str_name)
        .unwrap_or(fallback);
    ControlError::new(code, message)
}

fn encode_control_frame<T: Serialize>(msg: &T) -> exn::Result<Vec<u8>, ControlError> {
    let body = serde_json::to_vec(msg)
        .map_err(|e| ControlError::internal(format!("Control frame JSON encode error: {e}")))?;
    Ok(encode_tunnel_frame(0, TUNNEL_FRAME_CONTROL, &body))
}

/// Validates WebSocket upgrade headers and returns the `Sec-WebSocket-Accept` value.
pub(crate) fn validate_ws_upgrade(req: &ParsedHttpRequest) -> exn::Result<String, ControlError> {
    if req.headers.contains_key("origin") {
        exn::bail!(ControlError::access_denied(
            "Origin header is not allowed on worker control channel"
        ));
    }
    let upgrade = req
        .headers
        .get("upgrade")
        .map(String::as_str)
        .unwrap_or_default();
    if !upgrade.eq_ignore_ascii_case("websocket") {
        exn::bail!(ControlError::invalid_sql(
            "Expected Upgrade: websocket header"
        ));
    }
    let connection = req
        .headers
        .get("connection")
        .map(String::as_str)
        .unwrap_or_default();
    if !connection
        .split(',')
        .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
    {
        exn::bail!(ControlError::invalid_sql(
            "Expected Connection: Upgrade header"
        ));
    }
    let version = req
        .headers
        .get("sec-websocket-version")
        .map(|s| s.trim())
        .unwrap_or_default();
    if version != "13" {
        exn::bail!(ControlError::invalid_sql(
            "Unsupported Sec-WebSocket-Version (expected 13)"
        ));
    }
    let key = req
        .headers
        .get("sec-websocket-key")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ControlError::invalid_sql("Missing Sec-WebSocket-Key header"))?;
    Ok(websocket_accept_key(key))
}
