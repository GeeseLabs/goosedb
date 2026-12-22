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

//! Device- and JIT-ready execution primitives:
//!
//! - [`span`]: `#[repr(C)]` plain-old-data column, batch, error-bitmap, and 128/192-bit fixed-point
//!   descriptors with contiguous single-slab UTF-8 views.
//! - [`lane_ir`]: typed lane-level SSA micro-instruction IR, exception-free 64-lane register-file
//!   CPU executor, and C-ABI kernel contract.
//! - [`cuda_codegen`]: zero-dependency CUDA C emitter for [`lane_ir::LaneProgram`].
//! - [`compact`]: prefix-popcount selection compaction.
//! - [`hash`]: deterministic 64-bit and 128-bit avalanche hash mixers.
//! - [`key_pack`]: fixed-width and inline-string key packing into `u64` / `Wide128`.
//! - [`open_addr`]: power-of-two flat linear-probing open-addressing hash tables.
//! - [`radix_scatter`]: two-level orthogonal radix partitioning, 64B write-combining staging, 64
//!   KiB paged row-store scatter with `MemoryPool`/`SpillRuntime` flushing, and Chao1 skew guard.
//! - [`scatter_agg`]: SoA POD accumulators with global, scatter, segmented-run, and fused
//!   single-pass filter/project/hash/aggregate primitives.
//! - `pipeline`: single-pipeline integration into `goose-exec` with `MemoryPool` accounting and
//!   seamless fallback to general `HashAggExec`.

pub mod compact;
pub mod cuda_codegen;
pub(crate) mod fused_filter_project;
pub mod hash;
pub mod key_pack;
pub mod lane_ir;
pub mod open_addr;
pub(crate) mod pipeline;
pub mod radix_scatter;
pub mod scatter_agg;
pub mod span;
