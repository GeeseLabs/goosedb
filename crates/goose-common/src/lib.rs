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

//! Runtime and host foundation shared by every Goose crate: `IrError`/`ErrorCode`
//! reporting, the `GlobalContext` host boundary, XXH3 query hashing (`hashcrew`), tenant
//! tags, WFQ clocks, timeline observers, task paths, and `StageExecutionMode`.

pub mod byte_size;
pub mod duration;
pub mod error;
mod global;
pub mod hash;
pub mod limits;
pub mod rkyv_ext;
pub mod simd;
mod stage_mode;
pub mod syntax;
pub mod task_path;
pub mod tenant;
pub mod timeline;
pub mod wfq;

/// Package semantic version of this GooseDB build.
pub const ENGINE_VERSION: &str = env!("CARGO_PKG_VERSION");
/// Short Git commit SHA (with `-dirty` suffix when tracked files are modified), or `"unknown"`
/// when built outside a Git repository.
pub const GIT_SHA: &str = env!("GOOSE_GIT_SHA");
/// Human-readable build version string (`<engine_version> (<git_sha>)`).
pub const BUILD_VERSION: &str =
    concat!(env!("CARGO_PKG_VERSION"), " (", env!("GOOSE_GIT_SHA"), ")");

pub use byte_size::ByteSizeParseError;
pub use byte_size::parse_byte_size;
pub use duration::DurationParseError;
pub use duration::DurationSpec;
pub use error::ErrorCategory;
pub use error::ErrorCode;
pub use error::ErrorContext;
pub use error::ErrorFrame;
pub use error::ErrorReport;
pub use error::IrError;
pub use global::GlobalContext;
pub use global::GlobalContextBuilder;
pub use global::GlobalContextGuard;
pub use global::WithGlobalContext;
pub use global::register_allocator_purge_hook;
#[cfg(feature = "test-utils")]
pub fn parse_cgroup_limit(raw: &str) -> Option<usize> {
    global::parse_cgroup_limit(raw)
}
pub use global::runtime;
pub use global::sample_bits;
pub use limits::ExecutionLimits;
pub use limits::SpillTargets;
pub use limits::clamp_limit;
pub use simd::SimdKernel;
pub use stage_mode::StageExecutionMode;
pub use syntax::ColumnName;
pub use syntax::ExplainFormat;
pub use syntax::ExplainOptions;
pub use syntax::IdentRef;
pub use syntax::PartitionTransform;
pub use syntax::SourceSpan;
pub use tenant::TenantTag;
pub use tenant::TenantTagError;
pub use wfq::TenantWfqSnapshot;
pub use wfq::WfqClock;
