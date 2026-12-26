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

//! Synchronous framed TCP transport, RPC connection pooling, pull-shuffle data channels,
//! and worker listener queues for distributed execution.

pub(crate) mod client;
pub(crate) mod data_server;
pub(crate) mod framing;
pub(crate) mod listener;
pub(crate) mod reactor;

pub mod tunnel;

use std::time::Duration;

#[cfg(not(feature = "test-utils"))]
pub(crate) use client::DataLaneShuffleFetcher;
#[cfg(not(feature = "test-utils"))]
pub(crate) use client::send_control_rpc;
#[cfg(not(feature = "test-utils"))]
pub(crate) use framing::write_frame;
#[cfg(not(feature = "test-utils"))]
pub(crate) use tunnel::TUNNEL_COORDINATOR_ADDR;

pub(crate) const MAX_FRAME_BYTES: usize = 256 * 1024 * 1024;
pub(crate) const MAX_SPLIT_FRAME_BYTES: usize = 16 * 1024;
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const FRAME_TIMEOUT: Duration = Duration::from_secs(15);
/// Bulk shuffle frames (committed chunk pulls, pushed and restored chunks, credited mux
/// chunks) can wait behind local spill I/O on either peer. They get this budget instead of
/// [`FRAME_TIMEOUT`], always capped by the query deadline.
pub(crate) const TRANSFER_TIMEOUT: Duration = Duration::from_secs(60);
/// Once a transfer body is admitted and arriving, a wait this long for its next byte fails
/// the transfer as stalled, well before [`TRANSFER_TIMEOUT`] runs out.
pub(super) const TRANSFER_IDLE_TIMEOUT: Duration = FRAME_TIMEOUT;
const STAGE_TIMEOUT: Duration = Duration::from_secs(600);
const MAX_QUEUED_CONNECTIONS: usize = 2048;
const MAX_QUEUED_STAGES: usize = 1024;
const INITIAL_FRAME_MAX_WAIT: Duration = Duration::from_secs(5);

pub(crate) use client::ConnectionPool;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use client::DataLaneShuffleFetcher;
pub use client::RpcAuthScope;
pub use client::RpcAuthToken;
pub(super) use client::clear_credit_connections;
pub(crate) use client::current_rpc_auth;
pub use client::probe_worker;
pub(super) use client::read_static_progress;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use client::send_control_rpc;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use client::send_data_rpc;
pub(super) use client::send_result_stage;
pub use client::send_rpc;
pub(super) use client::send_rpc_typed_in_pool;
pub(super) use client::send_scan_charge;
pub use client::spawn_rpc;
pub(super) use framing::InterruptScope;
pub(super) use framing::TimeoutCache;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use framing::connect;
pub(super) use framing::host_cpus;
pub(super) use framing::pool_sizes;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use framing::read_frame;
pub(crate) use framing::read_frame_bounded;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use framing::write_frame;
pub(crate) use listener::CallbackServer;
pub(crate) use listener::ListenerThread;
pub(crate) use listener::TransferScopes;
pub(crate) use listener::is_loopback_worker_addr;
pub(crate) use listener::resolve_callback_bind;
pub(crate) use listener::start_stage_listener_with_data;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use tunnel::TUNNEL_ADDR_PREFIX;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use tunnel::TUNNEL_COORDINATOR_ADDR;
pub use tunnel::TUNNEL_FRAME_CONTROL;
pub use tunnel::TUNNEL_FRAME_REPLY;
pub use tunnel::TUNNEL_FRAME_REQUEST;
pub use tunnel::TunnelSender;
pub use tunnel::TunnelSession;
pub use tunnel::decode_tunnel_frame;
pub use tunnel::dispatch_coordinator_tunnel_request;
pub use tunnel::encode_tunnel_frame;
pub use tunnel::is_tunnel_addr;
pub use tunnel::register_worker_tunnel;
pub use tunnel::tunnel_coordinator_addr;
pub use tunnel::unregister_worker_tunnel;
