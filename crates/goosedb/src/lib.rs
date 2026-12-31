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

//! Minimal embedded Rust facade for GooseDB.
//!
//! The crate root exposes the core embedding types:
//!
//! - [`Database`] and [`DatabaseOptions`]
//! - [`Session`] and [`SessionOptions`]
//! - [`Query`], [`QueryStream`], [`Row`], and [`IntoParam`]
//! - [`ExecutionProgressSnapshot`]
//! - [`Error`] (and convenience alias [`Result`])
//!
//! Supporting value, extraction, parameter-collection, schema, error-code, and Arrow C Stream
//! types live under [`types`] so embedders only need to depend on `goosedb`.
//!
//! # Quick start
//!
//! ```rust
//! use goosedb::Database;
//!
//! # fn main() -> goosedb::Result<()> {
//! let db = Database::in_memory()?;
//! let answer: i64 = db.sql("SELECT $x + 1").bind("x", 41_i64).scalar()?;
//! assert_eq!(answer, 42);
//! # Ok(())
//! # }
//! ```

pub use goose_dataframe::DataFrameError as Error;
pub use goose_dataframe::Database;
pub use goose_dataframe::DatabaseOptions;
pub use goose_dataframe::ExecutionProgressSnapshot;
pub use goose_dataframe::IntoParam;
pub use goose_dataframe::Query;
pub use goose_dataframe::QueryStream;
pub use goose_dataframe::Row;
pub use goose_dataframe::Session;
pub use goose_dataframe::SessionOptions;

/// Convenience result alias for embedded GooseDB operations.
pub type Result<T> = exn::Result<T, Error>;

/// Supporting value, schema, error-code, extraction, and Arrow C Stream types used by
/// [`Database`], [`Session`], [`Query`], [`QueryStream`], and [`Row`] signatures.
pub mod types {
    pub use exn::Exn;
    pub use goose_dataframe::FromScalar;
    pub use goose_dataframe::IntoParams;
    pub use goose_dataframe::QueryCancelHandle;
    pub use goose_dataframe::RowIndex;
    pub use goose_dataframe::internal::ArrowArray;
    pub use goose_dataframe::internal::ArrowArrayStream;
    pub use goose_dataframe::internal::ArrowSchema;
    pub use goose_dataframe::internal::DataType;
    pub use goose_dataframe::internal::ErrorCode;
    pub use goose_dataframe::internal::Field;
    pub use goose_dataframe::internal::LocationPolicy;
    pub use goose_dataframe::internal::RowVector;
    pub use goose_dataframe::internal::ScalarValue;
    pub use goose_dataframe::internal::Schema;
    pub use goose_dataframe::internal::VariantValue;
    pub use goose_dataframe::internal::Vector;
}
