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

//! Run a physical plan across a cluster. Start with [`Coordinator::execute_plan`].
//!
//! `cluster/stage_dag` compiles and schedules stages. `cluster/worker/stage_exec.rs`
//! enters the local engine on each worker. The `shuffle` and `partition_store`
//! modules carry data between stages through [`transport`].

pub mod cluster;
#[cfg(feature = "test-utils")]
pub mod dispatch;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod dispatch;
mod global;

#[cfg(feature = "test-utils")]
pub mod partition_store;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod partition_store;
pub mod protocol;
#[cfg(feature = "test-utils")]
pub mod pull_stream;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod pull_stream;
#[cfg(feature = "test-utils")]
pub mod range_sort;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod range_sort;
#[cfg(feature = "test-utils")]
pub mod result_stream;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod result_stream;
#[cfg(feature = "test-utils")]
pub use protocol::key_range_codec as runtime_filter_codec;
#[cfg(feature = "test-utils")]
pub mod shuffle_reservoir;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod shuffle_reservoir;
pub(crate) mod slots;
pub use slots::worker_capacity;
#[cfg(feature = "test-utils")]
pub mod stage_sessions;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod stage_sessions;
pub mod transport;
#[cfg(feature = "test-utils")]
pub mod work_lease;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod work_lease;

pub use cluster::Coordinator;
pub use cluster::WorkerNode;
pub use cluster::WorkerTunnelDispatcher;
#[cfg(feature = "test-utils")]
pub use cluster::verify_plan_layouts;
pub use dispatch::DispatchEvent;
pub use dispatch::DispatchObserver;
pub use global::DistributedGlobalContext;
#[cfg(not(feature = "test-utils"))]
pub(crate) use protocol::key_range_codec as runtime_filter_codec;
#[cfg(feature = "test-utils")]
pub use wire_codec::FormatWireColumnCodec;
#[cfg(feature = "test-utils")]
pub use wire_codec::MAX_DECOMPRESSED_CHUNK_BYTES;
#[cfg(feature = "test-utils")]
pub use wire_codec::decode_wire_chunk;
#[cfg(feature = "test-utils")]
pub use wire_codec::encode_wire_chunk_compressed;
#[cfg(feature = "test-utils")]
pub use wire_codec::finish_wire_chunk;
#[cfg(feature = "test-utils")]
pub use wire_codec::try_encode_wire_chunk_compressed;

pub(crate) mod job_registry;
pub(crate) mod packed;
pub(crate) mod shuffle;
#[cfg(feature = "test-utils")]
pub mod test_utils;
pub(crate) mod wire_codec;

/// Distributed stage execution and wire RPC error type (unified with
/// [`goose_exec::error::ExecError`]).
pub type DistributedError = goose_exec::error::ExecError;
