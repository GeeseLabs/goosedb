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

//! Vector execution primitives.
//!
//! Start at [`lane_ir::lower`] for binding checked DAG nodes to registers and
//! [`lane_ir::operators`] for projecting those registers into output columns.
//! [`fused_filter_project`] and [`pipeline`] connect the same tile evaluator to
//! physical operators and own replay on unsupported input or errors.
//!
//! - [`span`]: `#[repr(C)]` plain-old-data column, batch, error-bitmap, and 128/192-bit fixed-point
//!   descriptors with contiguous single-slab UTF-8 views.
//! - [`lane_ir`]: typed lane-level SSA micro-instruction IR and exception-free 64-lane
//!   register-file CPU executor.
//! - [`compact`]: prefix-popcount selection compaction.
//! - [`hash`]: deterministic 64-bit and 128-bit avalanche hash mixers.
//! - [`key_pack`]: fixed-width and inline-string key packing into `u64` / `Wide128`.
//! - [`open_addr`]: power-of-two flat linear-probing open-addressing hash tables.
//! - [`radix_scatter`]: two-level orthogonal radix partitioning, 64B write-combining index staging,
//!   and Chao1 skew guard.
//! - [`scatter_agg`]: SoA POD accumulators with global, scatter, and segmented-run primitives.
//! - [`tuple_arena`]: paged variable-length storage and row bitmap helpers.
//! - `pipeline`: single-pipeline integration into `goose-exec` with `MemoryPool` accounting and
//!   seamless fallback to general `HashAggExec`.

pub(crate) mod compact;
pub(crate) mod fused_filter_project;
pub(crate) mod hash;
pub(crate) mod key_pack;
pub(crate) mod lane_ir;
pub(crate) mod open_addr;
pub(crate) mod pipeline;
pub(crate) mod pipeline_finalize;
pub(crate) mod radix_scatter;
pub(crate) mod scatter_agg;
pub(crate) mod scatter_agg_acc;
pub(crate) mod span;
pub(crate) mod tuple_arena;
