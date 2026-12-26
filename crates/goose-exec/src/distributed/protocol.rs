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

//! Binary wire protocol codecs and RPC message definitions for distributed execution.

pub(crate) mod buf;
pub(crate) mod exchange;
pub(crate) mod key_range;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod key_range_codec;
#[cfg(not(feature = "test-utils"))]
pub(crate) mod key_range_codec;
pub(crate) mod plan_codec;
mod validate;

#[cfg(not(feature = "test-utils"))]
pub(crate) use buf::BufReader;
#[cfg(not(feature = "test-utils"))]
pub(crate) use buf::BufWriter;
#[cfg(not(feature = "test-utils"))]
pub(crate) use wire::BucketStat;
#[cfg(not(feature = "test-utils"))]
pub(crate) use wire::COMPLETION_BUCKET;
#[cfg(not(feature = "test-utils"))]
pub(crate) use wire::ChunkPayload;
#[cfg(not(feature = "test-utils"))]
pub(crate) use wire::ChunkRun;
#[cfg(not(feature = "test-utils"))]
pub(crate) use wire::EncodedStageScan;
#[cfg(not(feature = "test-utils"))]
pub(crate) use wire::IncomingExchangeSpec;
#[cfg(not(feature = "test-utils"))]
pub(crate) use wire::KeyRange;
#[cfg(not(feature = "test-utils"))]
pub(crate) use wire::ObjectStoreShuffleSpec;
#[cfg(not(feature = "test-utils"))]
pub(crate) use wire::OutgoingExchange;
#[cfg(not(feature = "test-utils"))]
pub(crate) use wire::RpcLane;
#[cfg(not(feature = "test-utils"))]
pub(crate) use wire::ScanCreditEndpoint;
#[cfg(not(feature = "test-utils"))]
pub(crate) use wire::SkewChunkSlice;

pub(crate) mod wire;

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use buf::BufReader;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use buf::BufWriter;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::decode_datatype;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::decode_expr;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::decode_partitioning;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::decode_physical_plan;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::decode_profile_node;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::decode_scalar;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::decode_schema;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::decode_sink_spec;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::encode_datatype;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::encode_expr;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::encode_partitioning;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::encode_physical_plan;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::encode_profile_node;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::encode_scalar;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::encode_schema;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use plan_codec::encode_sink_spec;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use wire::BucketStat;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use wire::COMPLETION_BUCKET;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use wire::ChunkPayload;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use wire::ChunkRun;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use wire::EncodedStageScan;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use wire::IncomingExchangeSpec;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use wire::KeyRange;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use wire::ObjectStoreShuffleSpec;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use wire::OutgoingExchange;
pub use wire::PROTOCOL_VERSION;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use wire::RpcLane;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use wire::ScanCreditEndpoint;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub use wire::SkewChunkSlice;
pub use wire::WireMessage;
pub(crate) use wire::incompatible_version;
