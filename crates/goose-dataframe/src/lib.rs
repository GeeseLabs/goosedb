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

//! Embedded databases and concurrent SQL sessions with pull-based Arrow results.

#[cfg(all(
    target_os = "linux",
    target_env = "gnu",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod allocator;
mod database;
pub mod ffi;
/// Deterministic SQL fixture evaluation helpers used across engine test suites.
#[cfg(feature = "test-utils")]
pub mod sql_fixture;

/// Registers the Linux jemalloc arena purge hook with the engine runtime when enabled.
pub fn register_allocator_purge_hook() {
    #[cfg(all(
        target_os = "linux",
        target_env = "gnu",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    allocator::register_purge_hook();
}

/// Supporting value, schema, error-code, and Arrow C Data Interface types used by embedding
/// signatures.
pub mod internal {
    pub use goose_io::ArrowArray;
    pub use goose_io::ArrowArrayStream;
    pub use goose_io::ArrowSchema;
    pub use goose_io::LocationPolicy;
    pub use goose_ir::DataType;
    pub use goose_ir::ErrorCode;
    pub use goose_ir::Field;
    pub use goose_ir::ScalarValue;
    pub use goose_ir::Schema;
    pub use goose_ir::VariantValue;
    pub use goose_vector::RowVector;
    pub use goose_vector::Vector;

    #[cfg(feature = "test-utils")]
    pub use crate::database::bind_params_for_test;
}

pub use database::Database;
pub use database::DatabaseOptions;
pub use database::ExecutionProgressSnapshot;
pub use database::FromScalar;
pub use database::IntoParam;
pub use database::IntoParams;
pub use database::Query;
pub use database::QueryCancelHandle;
pub use database::QueryStream;
pub use database::Row;
pub use database::RowIndex;
pub use database::Session;
pub use database::SessionOptions;
pub use goose_session::SessionError as DataFrameError;
