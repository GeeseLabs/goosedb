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
#[doc(hidden)]
pub mod context;
mod database;
#[doc(hidden)]
pub mod error;
pub mod ffi;
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub mod sql_fixture;
#[doc(hidden)]
pub fn register_allocator_purge_hook() {
    #[cfg(all(
        target_os = "linux",
        target_env = "gnu",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    allocator::register_purge_hook();
}

#[doc(hidden)]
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

    pub use crate::context::RuntimeContext;
    pub use crate::context::SampleLoadTable;
    pub use crate::context::SessionContext;
    pub use crate::context::SqlOutput;
    pub use crate::context::format_ir_data_type;
    pub use crate::database::CatalogMetadata;
    #[cfg(feature = "test-utils")]
    pub use crate::database::bind_params_for_test;
    #[cfg(feature = "test-utils")]
    pub use crate::stream::RecordBatchStream;
}
#[doc(hidden)]
mod stream;

// Kept hidden at root so external test crates that stay untouched compile unchanged.
#[doc(hidden)]
pub use context::SessionContext;
pub use database::Database;
pub use database::DatabaseOptions;
pub use database::ExecutionProgressSnapshot;
pub use database::QueryCancelHandle;
pub use database::QueryStream;
pub use database::Session;
pub use database::SessionOptions;
pub use error::DataFrameError;
