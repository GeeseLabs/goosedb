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
//! This crate exposes only the seven core embedding types:
//!
//! - [`Database`] and [`DatabaseOptions`]
//! - [`Session`] and [`SessionOptions`]
//! - [`QueryStream`]
//! - [`ExecutionProgressSnapshot`]
//! - [`Error`] (and convenience alias [`Result`])
//!
//! # Quick start
//!
//! ```rust
//! use goosedb::Database;
//! use goosedb::DatabaseOptions;
//! use goosedb::SessionOptions;
//!
//! # fn main() -> goosedb::Result<()> {
//! let db = Database::open(":memory:", DatabaseOptions::default())?;
//! let session = db.session(SessionOptions::default())?;
//! let mut stream = session.query("SELECT 42 AS answer", &[])?;
//! let batch = stream.next_batch()?.expect("one result batch");
//! assert_eq!(batch.active_rows(), 1);
//! # Ok(())
//! # }
//! ```

pub use goose_dataframe::DataFrameError as Error;
pub use goose_dataframe::Database;
pub use goose_dataframe::DatabaseOptions;
pub use goose_dataframe::ExecutionProgressSnapshot;
pub use goose_dataframe::QueryStream;
pub use goose_dataframe::Session;
pub use goose_dataframe::SessionOptions;

/// Convenience result alias for embedded GooseDB operations.
pub type Result<T> = exn::Result<T, Error>;
